//! The `--where` row filter: a grammar layer (tokenizer + parser producing an
//! inspectable AST with SQL precedence) and a semantics layer (a pure
//! three-valued evaluator against a row).
//!
//! Grammar: `expr := or`, `or := and (OR and)*`, `and := primary (AND primary)*`,
//! `primary := NOT primary | '(' expr ')' | comparison`,
//! `comparison := col IS [NOT] (NULL | TRUE | FALSE | UNKNOWN)
//! | value (OP value | IS [NOT] (NULL | DISTINCT FROM value)
//! | [NOT] IN (value, …)
//! | [NOT] BETWEEN [SYMMETRIC | ASYMMETRIC] value AND value)
//! | value [NOT] (LIKE | ILIKE) 'pattern' [ESCAPE 'c']`, where a
//! `value` is a literal, a column of the same row
//! (`updated_at > created_at`), or an exact-decimal arithmetic
//! expression over numeric literals/columns (`qty * price > 100`,
//! `total > qty * price`, `a > b + 1`; `+`/`-`/`*`/`/`/`%`/`^`,
//! unary sign, parentheses — `/` is PG numeric division,
//! `%` is `MOD`; a quotient that does not terminate in
//! decimal (`1 / 3`) or a zero divisor is unknown rather
//! than PG numeric's rounded result or error, the same
//! exact-or-unknown rule as `POWER(3, -1)`), or a string
//! concatenation
//! (`first_name || ' ' || last_name = 'Ada Lovelace'`; `||` binds
//! looser than `+`/`-`/`*` and tighter than comparisons, as in PG,
//! and a NULL operand makes the whole concatenation NULL), or a
//! `CASE` expression (searched `CASE WHEN amount > 100 THEN 'big'
//! ELSE 'small' END` and simple `CASE status WHEN 'a' THEN 1 END`;
//! the first true `WHEN` wins, an unknown `WHEN` is skipped, and
//! no match without `ELSE` is NULL, as in PG), or `COALESCE(a, b, …)`
//! (first non-NULL argument, NULL when all are) / `NULLIF(a, b)`
//! (NULL when `a = b`, else `a`, as in PG), or a text function
//! `LOWER(x)` / `UPPER(x)` / `TRIM(x)` / `LENGTH(x)` (one text
//! argument, NULL in NULL out; `TRIM` removes spaces as in PG,
//! `LENGTH` counts characters and compares numerically), or
//! `ABS(x)` / `CEIL(x)` (alias `CEILING`) / `FLOOR(x)` /
//! `ROUND(x[, scale])` / `TRUNC(x[, scale])` over a numeric
//! literal/column/arithmetic expression (exact-decimal
//! results, themselves usable in arithmetic; `CEIL`/`FLOOR`
//! round toward +inf/-inf as in PG, so `CEIL(-1.5)` is -1 and
//! `FLOOR(-1.5)` is -2; `ROUND` is half away from zero and
//! `TRUNC` toward zero at `scale` decimal places).
//! `IN` desugars to an `OR` of equalities (and `NOT IN` to
//! its Kleene negation), which is exactly SQL's semantics including the
//! NULL-in-list case: no match plus a NULL element is unknown, not false.
//! `NOT` binds tighter than `AND`, which binds tighter than `OR`, and
//! parentheses override both (SQL precedence).
//!
//! NULL semantics (three-valued): a comparison with a NULL operand is NULL
//! (never true), so `col = NULL` and `col != NULL` never match. A missing
//! column and an `Unchanged` column both count as NULL. `IS NULL` / `IS NOT
//! NULL` (and PG's postfix `ISNULL` / `NOTNULL`) never propagate NULL. `AND`/`OR` follow Kleene logic. Boolean
//! literals (`TRUE`/`FALSE`) compare against PostgreSQL's boolean text
//! output (`t`/`f`), so `active = true` works even though the cell text
//! is never the word `true`. Numeric
//! comparison parses both sides as exact decimals when both parse (never
//! `f64`: a bigint id above 2^53 must not compare equal to its neighbour),
//! else falls back to a string comparison. PostgreSQL float/numeric
//! special values keep PG ordering (`-Infinity` < finite < `Infinity` <
//! `NaN`, and `NaN = NaN`), so `x > 1e308` matches an `Infinity` cell
//! and `x = 'NaN'` matches a `NaN` cell instead of comparing text.

use anyhow::{bail, Context, Result};

use super::table_prefix::{split_table_prefix, TableKey};
use crate::replication::event::{ColVal, Row, WalEvent};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Str(String),
    /// Numeric literal kept as its source text: converting to `f64`
    /// would round bigints/decimals before the comparison ever runs.
    Num(String),
    Bool(bool),
    Null,
    /// A reference to another column of the same row
    /// (`updated_at > created_at`): resolved against the row at
    /// evaluation time, with the same NULL/missing/Unchanged
    /// unknown semantics as the left-hand column.
    Col(String),
    /// An arithmetic expression over numeric literals and columns
    /// (`qty * price + 1`), evaluated in exact decimal — never
    /// `f64`, so `0.1 + 0.2 = 0.3` and bigint products stay exact.
    /// A NULL/missing/unchanged/non-numeric/non-finite operand
    /// makes the whole expression unknown, as a NULL operand
    /// would in SQL.
    Arith(Box<Arith>),
    /// A string concatenation (`first || ' ' || last`), evaluated
    /// as PG text: cell text as-is, numeric literals as written,
    /// boolean literals as `true`/`false`, arithmetic results in
    /// normalized decimal form. A NULL/missing/unchanged operand
    /// (or an unknown arithmetic operand) makes the whole
    /// concatenation NULL, as in PG.
    Concat(Box<Value>, Box<Value>),
    /// A `CASE` expression. The simple form is desugared at parse
    /// time to searched branches comparing the operand for
    /// equality, so one semantics covers both. Evaluation picks
    /// the first branch whose condition is true (unknown counts
    /// as not true, as in PG), else the `ELSE` value, else NULL.
    Case {
        branches: Vec<(FilterExpr, Value)>,
        otherwise: Option<Box<Value>>,
    },
    /// `COALESCE(a, b, …)`: the first non-NULL argument, or NULL
    /// when every argument is NULL, as in PG. Arguments are full
    /// values; a NULL/missing/unchanged column and an unknown
    /// arithmetic/concatenation/CASE argument all count as NULL,
    /// matching how those values compare everywhere else here.
    Coalesce(Vec<Value>),
    /// `NULLIF(a, b)`: NULL when `a = b` (the same equality as a
    /// comparison, so exact-decimal and boolean rules apply),
    /// else `a` — including when `b` is NULL (equality unknown)
    /// or `a` itself is NULL, as in PG.
    NullIf(Box<Value>, Box<Value>),
    /// A one-argument text function (`LOWER(email) = 'a@b.c'`,
    /// `LENGTH(name) > 3`): the argument renders as PG text the
    /// same way concatenation renders it, and a NULL argument
    /// makes the result NULL, as in PG. `LENGTH` counts Unicode
    /// characters (PG `char_length`) and resolves numerically;
    /// the others resolve as text. Case folding is simple
    /// Unicode lower/uppercasing (PG folds per database
    /// collation, so exotic foldings may differ, as with ILIKE).
    Func(TextFunc, Box<Value>),
    /// `LEFT(text, count)` / `RIGHT(text, count)`: the first /
    /// last `count` characters (Unicode scalar values, as PG
    /// counts characters); a negative count drops that many
    /// characters from the opposite end, as in PG. The count
    /// is a numeric literal, column, or arithmetic expression
    /// and must be integer-valued — a fractional, NULL/missing/
    /// non-numeric, or out-of-i64-range count makes the result
    /// NULL (PG would round a fractional count through its
    /// integer argument cast and error out of range; the filter
    /// treats both as unknown rather than slice by a rounded
    /// value). A NULL text argument is NULL, as in PG.
    TextSlice {
        right: bool,
        text: Box<Value>,
        count: Box<Value>,
    },
    /// `SUBSTRING(text, start[, count])` (alias `SUBSTR`):
    /// characters from the 1-based `start`, at most `count` of
    /// them (to the end when omitted), as in PG. A `start`
    /// below 1 starts at the first character and a given
    /// `count` is reduced by the shortfall, as in PG
    /// (`SUBSTRING('Thomas', 0, 3)` is `'Th'`). A negative
    /// `count` is NULL (PG errors; the filter treats it as
    /// unknown, as with the other out-of-domain arguments).
    /// `start`/`count` follow the `LEFT`/`RIGHT` count rules:
    /// integer-valued numeric literal, column, or arithmetic
    /// expression, else NULL.
    Substring {
        text: Box<Value>,
        start: Box<Value>,
        count: Option<Box<Value>>,
    },
    /// `REPLACE(text, from, to)`: every non-overlapping
    /// occurrence of `from` replaced by `to`, as in PG; an
    /// empty `from` leaves the text unchanged (PG does not
    /// insert between characters). All three arguments are
    /// text values rendered the same way concatenation renders
    /// them; a NULL argument makes the result NULL, as in PG.
    Replace {
        text: Box<Value>,
        from: Box<Value>,
        to: Box<Value>,
    },
    /// `TRANSLATE(text, from, to)`: each character of `text`
    /// that appears in `from` is replaced by the character at
    /// the same position in `to`, as in PG; a character whose
    /// position is beyond the end of `to` is deleted, and for
    /// a character repeated in `from` only the first mapping
    /// counts. All three arguments are text values rendered
    /// the same way concatenation renders them; a NULL
    /// argument makes the result NULL, as in PG.
    Translate {
        text: Box<Value>,
        from: Box<Value>,
        to: Box<Value>,
    },
    /// `CHR(code)`: the character with the given code point
    /// (the Unicode code point for UTF-8 text, as `ASCII`
    /// reports), as in PG. `code` follows the `LEFT`/`RIGHT`
    /// count rules (integer-valued numeric literal, column, or
    /// arithmetic expression, else NULL). A code PG rejects —
    /// zero (the null character), negative, a surrogate, or
    /// past U+10FFFF — is NULL (PG errors; the filter treats
    /// it as unknown, as with the other out-of-domain
    /// arguments).
    Chr(Box<Value>),
    /// `SPLIT_PART(text, delimiter, n)`: the `n`-th field when
    /// `text` is split on `delimiter`, as in PG — 1-based from
    /// the left, negative counts from the right, and an
    /// out-of-range `n` yields the empty string. An empty
    /// delimiter makes the whole text the single field. `n`
    /// must be a non-zero integer-valued numeric literal,
    /// column, or arithmetic expression (the `LEFT`/`RIGHT`
    /// count rules); zero is NULL (PG errors; the filter
    /// treats it as unknown). A NULL text or delimiter is
    /// NULL, as in PG.
    SplitPart {
        text: Box<Value>,
        delimiter: Box<Value>,
        n: Box<Value>,
    },
    /// `POSITION(substring IN text)` / `STRPOS(text,
    /// substring)`: the 1-based character position of the
    /// first occurrence of `substring` in `text`, 0 when
    /// absent, as in PG — an empty substring is at position
    /// 1 (even in an empty text). Both arguments are text
    /// values rendered the same way concatenation renders
    /// them; a NULL argument makes the result NULL, as in
    /// PG. The result is an integer and resolves numerically,
    /// like `LENGTH`.
    Position {
        text: Box<Value>,
        substring: Box<Value>,
    },
    /// `REPEAT(text, count)`: `text` repeated `count` times,
    /// as in PG — a count of zero or less yields the empty
    /// string. `count` follows the `LEFT`/`RIGHT` count rules
    /// (integer-valued numeric literal, column, or arithmetic
    /// expression, else NULL). A result over 1 MiB is NULL
    /// (PG errors once the requested length exceeds its 1 GB
    /// limit; the filter caps far lower so a hostile count
    /// column cannot turn one row into a memory sink, and
    /// treats the overflow as unknown). A NULL text is NULL,
    /// as in PG.
    Repeat {
        text: Box<Value>,
        count: Box<Value>,
    },
    /// `LPAD(text, length[, fill])` / `RPAD(text, length[,
    /// fill])`: `text` padded with `fill` (default a space,
    /// repeated and cut to fit) on the left/right to exactly
    /// `length` characters, as in PG — a longer text is
    /// truncated on the right, a length of zero or less is
    /// the empty string, and an empty fill pads nothing.
    /// `length` follows the `LEFT`/`RIGHT` count rules. A
    /// result over 1 MiB is NULL (the `REPEAT` cap). A NULL
    /// argument is NULL, as in PG.
    Pad {
        right: bool,
        text: Box<Value>,
        length: Box<Value>,
        fill: Option<Box<Value>>,
    },
    /// `STARTS_WITH(text, prefix)` / `text ^@ prefix`: whether
    /// `text` begins with
    /// `prefix`, as in PG — an empty prefix always matches, a
    /// longer prefix never does. Both arguments are text values
    /// rendered the same way concatenation renders them; a NULL
    /// argument makes the result NULL, as in PG. The result is
    /// boolean: usable bare as a predicate, compared with
    /// `true`/`false`, and rendered `true`/`false` in
    /// concatenation, as PG renders a boolean.
    StartsWith {
        text: Box<Value>,
        prefix: Box<Value>,
    },
    /// `CONCAT(value, …)` (`separator: None`) and
    /// `CONCAT_WS(separator, value, …)`: arguments rendered as
    /// PG text the same way concatenation renders them — any
    /// type, so numeric/boolean/arithmetic arguments are
    /// allowed here unlike the text-only functions — with
    /// NULL arguments ignored rather than propagating, as in
    /// PG (the difference from `||`). `CONCAT` with no (or
    /// only NULL) arguments is the empty string, never NULL.
    /// For `CONCAT_WS` the separator joins only the non-NULL
    /// values (no separator is emitted for a skipped NULL),
    /// and a NULL separator makes the result NULL, as in PG.
    ConcatFunc {
        separator: Option<Box<Value>>,
        args: Vec<Value>,
    },
    /// `TRIM(text[, chars])` / `BTRIM(text[, chars])` /
    /// `LTRIM(text[, chars])` / `RTRIM(text[, chars])`: the
    /// longest run of characters appearing in `chars` (spaces
    /// only when omitted, as in PG — not all whitespace)
    /// removed from both ends / the left / the right. An
    /// empty `chars` removes nothing. Both arguments are text
    /// values rendered the same way concatenation renders
    /// them; a NULL argument makes the result NULL, as in PG.
    TrimFunc {
        side: TrimSide,
        text: Box<Value>,
        chars: Option<Box<Value>>,
    },
    /// `GREATEST(value, …)` / `LEAST(value, …)`: the largest /
    /// smallest argument, with NULL arguments ignored and NULL
    /// only when every argument is NULL, as in PG. Arguments
    /// are full values compared with the same rules as a
    /// comparison (exact-decimal when both sides parse as
    /// numbers, PG boolean and `NaN`/`Infinity` ordering, else
    /// text); PG instead resolves one common type for all
    /// arguments, so a mixed-type call that PG would reject
    /// (or coerce) here either compares by those rules or —
    /// when a pair is incomparable, such as an arithmetic
    /// result against non-numeric text — makes the whole
    /// result unknown rather than guessing.
    GreatestLeast {
        greatest: bool,
        args: Vec<Value>,
    },
    /// `OVERLAY(text PLACING replacement FROM start [FOR
    /// count])`: `replacement` substituted for the `count`
    /// characters of `text` starting at the 1-based `start`
    /// (default `count` is the length of `replacement`), as
    /// in PG — a `start` past the end appends `replacement`
    /// with no padding. A `start` below 1 or a negative
    /// `count` is NULL (PG errors with "negative substring
    /// length not allowed"; the filter treats it as unknown,
    /// as with the other out-of-domain arguments).
    /// `start`/`count` follow the `LEFT`/`RIGHT` count
    /// rules. A NULL argument makes the result NULL, as in
    /// PG.
    Overlay {
        text: Box<Value>,
        placing: Box<Value>,
        start: Box<Value>,
        count: Option<Box<Value>>,
    },
    /// `FORMAT(format_string, arg, …)`: printf-style, as in
    /// PG — `%s` renders the argument as text (NULL as the
    /// empty string), `%I` as a quoted identifier (NULL is
    /// unknown; PG errors), `%L` as a quoted literal (NULL
    /// as the unquoted string `NULL`), `%%` a literal `%`.
    /// A specifier may carry a position (`%2$s`), a `-`
    /// left-justify flag, and a numeric minimum width
    /// (space-padded, never truncated), as in PG. Mixing
    /// positional and sequential specifiers, an unsupported
    /// specifier or flag (including `*` width), a position
    /// or sequential use past the argument count, extra
    /// unused arguments, or a width/result over 1 MiB is
    /// unknown rather than PG's error or silent acceptance
    /// (the `REPEAT` cap rule). A NULL format string is
    /// NULL, as in PG. Arguments render the same way
    /// concatenation renders them.
    Format {
        format: Box<Value>,
        args: Vec<Value>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrimSide {
    Both,
    Left,
    Right,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextFunc {
    Lower,
    Upper,
    Length,
    /// PG `initcap`: first character of each word upper case,
    /// the rest lower case; a word is a sequence of
    /// alphanumeric characters separated by non-alphanumeric
    /// characters (so `o'brien` becomes `O'Brien` and
    /// `foo_bar` becomes `Foo_Bar`).
    Initcap,
    /// PG `reverse`: characters in reverse order.
    Reverse,
    /// PG `ascii`: code point of the first character (the
    /// Unicode code point for UTF-8 text), 0 for the empty
    /// string. The result is an integer and resolves
    /// numerically, like `LENGTH`.
    Ascii,
    /// PG `octet_length`: number of bytes in the text (UTF-8
    /// bytes here), unlike `LENGTH`'s character count. The
    /// result is an integer and resolves numerically, like
    /// `LENGTH`.
    OctetLength,
    /// PG `bit_length`: number of bits in the text, i.e.
    /// `octet_length` times eight. The result is an integer
    /// and resolves numerically, like `LENGTH`.
    BitLength,
    /// PG `md5`: MD5 hash of the text as 32 lower-case hex
    /// digits. Hand-rolled (no new dependency) so the
    /// lightweight budget is unchanged.
    Md5,
    /// PG `unistr`: evaluate Unicode escapes (`\XXXX`,
    /// `\+XXXXXX`, `\uXXXX`, `\UXXXXXXXX`, `\\` for a
    /// backslash) in the text. An escape PG rejects —
    /// malformed, zero, a lone surrogate, or past U+10FFFF —
    /// is NULL (PG errors; the filter treats it as unknown,
    /// as with the other out-of-domain arguments).
    Unistr,
    /// PG `quote_literal`: the text as a quoted SQL string
    /// literal — wrapped in single quotes, embedded single
    /// quotes doubled, and when the text contains a backslash
    /// the literal is `E'…'` with backslashes doubled too.
    QuoteLiteral,
    /// PG `quote_nullable`: like `quote_literal`, except a
    /// NULL argument yields the unquoted string `NULL`
    /// instead of NULL, so the result is never NULL. The
    /// NULL case is handled where the argument is resolved
    /// (`concat_text` / `value_is_null`); `apply` only sees
    /// non-NULL text and quotes it as `quote_literal` does.
    QuoteNullable,
    /// PG `quote_ident`: the text as a quoted SQL identifier,
    /// quoted only when necessary — not a plain lower-case
    /// identifier (`[a-z_][a-z0-9_]*`), or a keyword PostgreSQL
    /// would not accept bare as an identifier (reserved,
    /// column-name, or type/function-name category; the list
    /// below is PostgreSQL 16's, verified against a real
    /// 16.16 server). Embedded double quotes are doubled.
    QuoteIdent,
}

impl TextFunc {
    fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("lower") {
            Some(Self::Lower)
        } else if name.eq_ignore_ascii_case("upper") {
            Some(Self::Upper)
        } else if name.eq_ignore_ascii_case("length") || name.eq_ignore_ascii_case("char_length") {
            Some(Self::Length)
        } else if name.eq_ignore_ascii_case("initcap") {
            Some(Self::Initcap)
        } else if name.eq_ignore_ascii_case("reverse") {
            Some(Self::Reverse)
        } else if name.eq_ignore_ascii_case("ascii") {
            Some(Self::Ascii)
        } else if name.eq_ignore_ascii_case("octet_length") {
            Some(Self::OctetLength)
        } else if name.eq_ignore_ascii_case("bit_length") {
            Some(Self::BitLength)
        } else if name.eq_ignore_ascii_case("md5") {
            Some(Self::Md5)
        } else if name.eq_ignore_ascii_case("unistr") {
            Some(Self::Unistr)
        } else if name.eq_ignore_ascii_case("quote_literal") {
            Some(Self::QuoteLiteral)
        } else if name.eq_ignore_ascii_case("quote_nullable") {
            Some(Self::QuoteNullable)
        } else if name.eq_ignore_ascii_case("quote_ident") {
            Some(Self::QuoteIdent)
        } else {
            None
        }
    }

    fn apply(self, text: &str) -> Option<String> {
        Some(match self {
            Self::Lower => text.to_lowercase(),
            Self::Upper => text.to_uppercase(),
            Self::Length => text.chars().count().to_string(),
            Self::Initcap => {
                let mut out = String::with_capacity(text.len());
                let mut word_start = true;
                for ch in text.chars() {
                    if ch.is_alphanumeric() {
                        if word_start {
                            out.extend(ch.to_uppercase());
                        } else {
                            out.extend(ch.to_lowercase());
                        }
                        word_start = false;
                    } else {
                        out.push(ch);
                        word_start = true;
                    }
                }
                out
            }
            Self::Reverse => text.chars().rev().collect(),
            Self::Ascii => text.chars().next().map_or(0, |ch| ch as u32).to_string(),
            Self::OctetLength => text.len().to_string(),
            Self::BitLength => (text.len() * 8).to_string(),
            Self::Md5 => md5_hex(text.as_bytes()),
            Self::Unistr => return unistr(text),
            Self::QuoteLiteral | Self::QuoteNullable => quote_literal(text),
            Self::QuoteIdent => quote_ident(text),
        })
    }
}

/// PG `quote_literal(text)` (and the non-NULL case of
/// `quote_nullable`): wrapped in single quotes, embedded
/// single quotes doubled; a backslash anywhere makes it an
/// `E'…'` literal with backslashes doubled too.
fn quote_literal(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 4);
    if text.contains('\\') {
        out.push('E');
    }
    out.push('\'');
    for ch in text.chars() {
        if ch == '\'' || ch == '\\' {
            out.push(ch);
        }
        out.push(ch);
    }
    out.push('\'');
    out
}

/// Keywords PG `quote_ident` quotes even though they are
/// plain lower-case identifiers: every keyword whose
/// category is not unreserved (reserved, column-name, and
/// type/function-name), from PostgreSQL 16's
/// `pg_get_keywords()` verified against a real 16.16
/// server. A later PostgreSQL may add a keyword; quoting
/// is then one keyword behind, never wrong for the rest.
const QUOTE_IDENT_KEYWORDS: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "between",
    "bigint",
    "binary",
    "bit",
    "boolean",
    "both",
    "case",
    "cast",
    "char",
    "character",
    "check",
    "coalesce",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "dec",
    "decimal",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "exists",
    "extract",
    "false",
    "fetch",
    "float",
    "for",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "greatest",
    "group",
    "grouping",
    "having",
    "ilike",
    "in",
    "initially",
    "inner",
    "inout",
    "int",
    "integer",
    "intersect",
    "interval",
    "into",
    "is",
    "isnull",
    "join",
    "json_array",
    "json_arrayagg",
    "json_object",
    "json_objectagg",
    "lateral",
    "leading",
    "least",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "national",
    "natural",
    "nchar",
    "none",
    "normalize",
    "not",
    "notnull",
    "null",
    "nullif",
    "numeric",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "out",
    "outer",
    "overlaps",
    "overlay",
    "placing",
    "position",
    "precision",
    "primary",
    "real",
    "references",
    "returning",
    "right",
    "row",
    "select",
    "session_user",
    "setof",
    "similar",
    "smallint",
    "some",
    "substring",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "time",
    "timestamp",
    "to",
    "trailing",
    "treat",
    "trim",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "values",
    "varchar",
    "variadic",
    "verbose",
    "when",
    "where",
    "window",
    "with",
    "xmlattributes",
    "xmlconcat",
    "xmlelement",
    "xmlexists",
    "xmlforest",
    "xmlnamespaces",
    "xmlparse",
    "xmlpi",
    "xmlroot",
    "xmlserialize",
    "xmltable",
];

/// PG `quote_ident(text)`: double-quoted (embedded double
/// quotes doubled) only when necessary — the text is empty,
/// does not match `[a-z_][a-z0-9_]*`, or is a keyword in
/// [`QUOTE_IDENT_KEYWORDS`]. Anything else (upper case,
/// `$`, a leading digit, non-ASCII, spaces) forces quoting,
/// matching PG's ASCII-only safe-identifier check.
fn quote_ident(text: &str) -> String {
    let mut chars = text.chars();
    let plain = match chars.next() {
        Some(c) => {
            (c.is_ascii_lowercase() || c == '_')
                && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        }
        None => false,
    };
    if plain && !QUOTE_IDENT_KEYWORDS.contains(&text) {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// PG `unistr(text)`: `\XXXX` (4 hex digits), `\+XXXXXX`
/// (6), `\uXXXX` (4), and `\UXXXXXXXX` (8) escapes become
/// the named character, `\\` is a literal backslash, and
/// every other character is taken literally. A high-surrogate
/// escape immediately followed by a low-surrogate escape
/// combines into one character, as in PG. Anything else
/// after a backslash, a zero or out-of-range code point, or
/// a lone surrogate is `None` (PG errors; unknown here).
fn unistr(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    let mut high: Option<u32> = None;
    while i < bytes.len() {
        if bytes[i] != b'\\' {
            if high.is_some() {
                return None;
            }
            let ch = text[i..].chars().next()?;
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        let rest = &text[i + 1..];
        if let Some(stripped) = rest.strip_prefix('\\') {
            if high.is_some() {
                return None;
            }
            out.push('\\');
            i = text.len() - stripped.len();
            continue;
        }
        let (digits, width) = if let Some(r) = rest.strip_prefix('+') {
            (r, 6)
        } else if let Some(r) = rest.strip_prefix('u') {
            (r, 4)
        } else if let Some(r) = rest.strip_prefix('U') {
            (r, 8)
        } else {
            (rest, 4)
        };
        let hex = digits.get(..width)?;
        if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let code = u32::from_str_radix(hex, 16).ok()?;
        i = text.len() - digits.len() + width;
        if let Some(hi) = high.take() {
            if !(0xDC00..=0xDFFF).contains(&code) {
                return None;
            }
            let combined = 0x10000 + ((hi - 0xD800) << 10) + (code - 0xDC00);
            out.push(char::from_u32(combined)?);
        } else if (0xD800..=0xDBFF).contains(&code) {
            high = Some(code);
        } else if code == 0 || code > 0x10FFFF || (0xDC00..=0xDFFF).contains(&code) {
            return None;
        } else {
            out.push(char::from_u32(code)?);
        }
    }
    if high.is_some() {
        return None;
    }
    Some(out)
}

/// MD5 (RFC 1321) of `data` as 32 lower-case hex digits,
/// matching PG `md5(text)`. Hand-rolled to avoid a new
/// dependency for one filter function.
fn md5_hex(data: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    let (mut a0, mut b0, mut c0, mut d0): (u32, u32, u32, u32) =
        (0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476);
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, word) in m.iter_mut().enumerate() {
            *word = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let tmp = f.wrapping_add(a).wrapping_add(K[i]).wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(tmp.rotate_left(S[i]));
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = String::with_capacity(32);
    for word in [a0, b0, c0, d0] {
        for byte in word.to_le_bytes() {
            out.push_str(&format!("{byte:02x}"));
        }
    }
    out
}

impl Value {
    fn collect_columns<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Value::Col(c) => {
                if !out.contains(&c.as_str()) {
                    out.push(c);
                }
            }
            Value::Arith(a) => a.collect_columns(out),
            Value::Concat(a, b) => {
                a.collect_columns(out);
                b.collect_columns(out);
            }
            Value::Case {
                branches,
                otherwise,
            } => {
                for (cond, val) in branches {
                    for col in cond.columns() {
                        if !out.contains(&col) {
                            out.push(col);
                        }
                    }
                    val.collect_columns(out);
                }
                if let Some(val) = otherwise {
                    val.collect_columns(out);
                }
            }
            Value::Coalesce(args) => {
                for arg in args {
                    arg.collect_columns(out);
                }
            }
            Value::NullIf(a, b) => {
                a.collect_columns(out);
                b.collect_columns(out);
            }
            Value::Func(_, arg) => arg.collect_columns(out),
            Value::TextSlice { text, count, .. } => {
                text.collect_columns(out);
                count.collect_columns(out);
            }
            Value::Substring { text, start, count } => {
                text.collect_columns(out);
                start.collect_columns(out);
                if let Some(count) = count {
                    count.collect_columns(out);
                }
            }
            Value::Replace { text, from, to } | Value::Translate { text, from, to } => {
                text.collect_columns(out);
                from.collect_columns(out);
                to.collect_columns(out);
            }
            Value::Chr(code) => code.collect_columns(out),
            Value::SplitPart { text, delimiter, n } => {
                text.collect_columns(out);
                delimiter.collect_columns(out);
                n.collect_columns(out);
            }
            Value::Position { text, substring } => {
                text.collect_columns(out);
                substring.collect_columns(out);
            }
            Value::Repeat { text, count } => {
                text.collect_columns(out);
                count.collect_columns(out);
            }
            Value::Pad {
                text, length, fill, ..
            } => {
                text.collect_columns(out);
                length.collect_columns(out);
                if let Some(fill) = fill {
                    fill.collect_columns(out);
                }
            }
            Value::StartsWith { text, prefix } => {
                text.collect_columns(out);
                prefix.collect_columns(out);
            }
            Value::TrimFunc { text, chars, .. } => {
                text.collect_columns(out);
                if let Some(chars) = chars {
                    chars.collect_columns(out);
                }
            }
            Value::ConcatFunc { separator, args } => {
                if let Some(separator) = separator {
                    separator.collect_columns(out);
                }
                for arg in args {
                    arg.collect_columns(out);
                }
            }
            Value::GreatestLeast { args, .. } => {
                for arg in args {
                    arg.collect_columns(out);
                }
            }
            Value::Overlay {
                text,
                placing,
                start,
                count,
            } => {
                text.collect_columns(out);
                placing.collect_columns(out);
                start.collect_columns(out);
                if let Some(count) = count {
                    count.collect_columns(out);
                }
            }
            Value::Format { format, args } => {
                format.collect_columns(out);
                for arg in args {
                    arg.collect_columns(out);
                }
            }
            Value::Str(_) | Value::Num(_) | Value::Bool(_) | Value::Null => {}
        }
    }

    /// This value as PG text for concatenation; `None` is NULL.
    fn concat_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Str(s) | Value::Num(s) => Some(s.clone()),
            Value::Bool(b) => Some(b.to_string()),
            Value::Null => None,
            Value::Col(col) => match row.get(col) {
                Some(ColVal::Text(t)) => Some(t.clone()),
                _ => None,
            },
            Value::Arith(a) => a.eval(row)?.to_plain_string(),
            Value::Concat(a, b) => {
                let mut out = a.concat_text(row)?;
                out.push_str(&b.concat_text(row)?);
                Some(out)
            }
            Value::Case { .. }
            | Value::Coalesce(_)
            | Value::NullIf(..)
            | Value::GreatestLeast { .. } => self.selected(row)?.concat_text(row),
            // QUOTE_NULLABLE is the one text function whose
            // result is not NULL for a NULL argument: PG
            // yields the unquoted string `NULL`.
            Value::Func(TextFunc::QuoteNullable, arg) => match arg.concat_text(row) {
                Some(text) => Some(quote_literal(&text)),
                None => Some("NULL".to_string()),
            },
            Value::Func(func, arg) => func.apply(&arg.concat_text(row)?),
            Value::TextSlice { .. } | Value::Substring { .. } => self.slice_text(row),
            Value::Replace { .. } => self.replace_text(row),
            Value::Translate { .. } => self.translate_text(row),
            Value::Chr(_) => self.chr_text(row),
            Value::SplitPart { .. } => self.split_part_text(row),
            Value::Position { .. } => self.position_text(row),
            Value::Repeat { .. } => self.repeat_text(row),
            Value::Pad { .. } => self.pad_text(row),
            Value::StartsWith { .. } => self.starts_with_bool(row).map(|b| b.to_string()),
            Value::TrimFunc { .. } => self.trim_text(row),
            Value::ConcatFunc { .. } => self.concat_func_text(row),
            Value::Overlay { .. } => self.overlay_text(row),
            Value::Format { .. } => self.format_text(row),
        }
    }

    /// The value a `CASE`/`COALESCE`/`NULLIF` selects for this
    /// row; `None` when the expression itself is NULL (no CASE
    /// branch matched and no `ELSE`, every COALESCE argument
    /// NULL, or NULLIF's equality held), or when `self` is none
    /// of those. A selected value may still itself be NULL
    /// (`NULLIF(NULL, 1)` selects its first argument).
    fn selected<'a>(&'a self, row: &Row) -> Option<&'a Value> {
        match self {
            Value::Case {
                branches,
                otherwise,
            } => branches
                .iter()
                .find(|(cond, _)| cond.eval(row) == Some(true))
                .map(|(_, val)| val)
                .or(otherwise.as_deref()),
            Value::Coalesce(args) => args.iter().find(|arg| !value_is_null(row, arg)),
            Value::NullIf(a, b) => {
                if compare(row, a, Operator::Eq, b) == Some(true) {
                    None
                } else {
                    Some(a)
                }
            }
            Value::GreatestLeast { greatest, args } => {
                let mut best: Option<&Value> = None;
                for arg in args.iter().filter(|a| !value_is_null(row, a)) {
                    match best {
                        None => best = Some(arg),
                        Some(cur) => {
                            let op = if *greatest {
                                Operator::Gt
                            } else {
                                Operator::Lt
                            };
                            match compare(row, arg, op, cur) {
                                Some(true) => best = Some(arg),
                                Some(false) => {}
                                // Incomparable pair: unknown,
                                // not a guessed winner.
                                None => return None,
                            }
                        }
                    }
                }
                best
            }
            _ => None,
        }
    }

    /// The `LEFT`/`RIGHT`/`SUBSTRING` result for this row;
    /// `None` is NULL (NULL text, or a start/count that is not
    /// an in-range integer, or a negative substring count).
    fn slice_text(&self, row: &Row) -> Option<String> {
        let (text, keep) = match self {
            Value::TextSlice { right, text, count } => {
                let text = text.concat_text(row)?;
                let count = Self::int_arg(row, count)?;
                let len = text.chars().count() as i64;
                // PG: LEFT(s, n) keeps the first n (n < 0 drops
                // the last |n|); RIGHT mirrors it. Clamp into
                // [0, len].
                let keep = if *right {
                    if count >= 0 {
                        (len - count).max(0)..len
                    } else {
                        (-count).min(len)..len
                    }
                } else if count >= 0 {
                    0..count.min(len)
                } else {
                    0..(len + count).max(0)
                };
                (text, keep)
            }
            Value::Substring { text, start, count } => {
                let text = text.concat_text(row)?;
                let start = Self::int_arg(row, start)?;
                let len = text.chars().count() as i64;
                // PG positions are 1-based; a start below 1
                // begins at the first character and eats into
                // a given count. Saturating math keeps extreme
                // starts/counts (already i64-bounded) safe.
                let from = start.saturating_sub(1).clamp(0, len);
                let end = match count {
                    Some(count) => {
                        let count = Self::int_arg(row, count)?;
                        if count < 0 {
                            return None;
                        }
                        start.saturating_sub(1).saturating_add(count).clamp(0, len)
                    }
                    None => len,
                };
                (text, from..end.max(from))
            }
            _ => return None,
        };
        let chars: Vec<char> = text.chars().collect();
        Some(
            chars[keep.start as usize..keep.end as usize]
                .iter()
                .collect(),
        )
    }

    /// The `REPLACE` result for this row; `None` is NULL (any
    /// argument NULL). Rust's `str::replace` matches PG here:
    /// non-overlapping, left to right, and an empty pattern
    /// would insert everywhere — PG leaves the text unchanged
    /// for an empty `from`, so that case is short-circuited.
    fn replace_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Replace { text, from, to } => {
                let text = text.concat_text(row)?;
                let from = from.concat_text(row)?;
                let to = to.concat_text(row)?;
                if from.is_empty() {
                    Some(text)
                } else {
                    Some(text.replace(&from, &to))
                }
            }
            _ => None,
        }
    }

    /// The `TRANSLATE` result for this row; `None` is NULL
    /// (any argument NULL). Character-wise, as in PG: the
    /// first occurrence of a character in `from` decides its
    /// mapping, and a mapping position beyond `to` deletes
    /// the character.
    fn translate_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Translate { text, from, to } => {
                let text = text.concat_text(row)?;
                let from: Vec<char> = from.concat_text(row)?.chars().collect();
                let to: Vec<char> = to.concat_text(row)?.chars().collect();
                let mut out = String::with_capacity(text.len());
                for ch in text.chars() {
                    match from.iter().position(|&f| f == ch) {
                        Some(idx) => {
                            if let Some(&mapped) = to.get(idx) {
                                out.push(mapped);
                            }
                        }
                        None => out.push(ch),
                    }
                }
                Some(out)
            }
            _ => None,
        }
    }

    /// The `CHR` result for this row; `None` is NULL (a code
    /// that is not an in-range integer, or one PG rejects:
    /// zero, negative, a surrogate, or past U+10FFFF —
    /// `char::from_u32` already rejects the last two).
    fn chr_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Chr(code) => {
                let code = Self::int_arg(row, code)?;
                if code <= 0 {
                    return None;
                }
                char::from_u32(u32::try_from(code).ok()?).map(|ch| ch.to_string())
            }
            _ => None,
        }
    }

    /// An integer-valued numeric argument (`LEFT`/`RIGHT`/
    /// `SUBSTRING` counts, `SPLIT_PART`'s field number): a
    /// numeric literal, column, or arithmetic expression whose
    /// exact value is an in-range integer, else `None`.
    fn int_arg(row: &Row, val: &Value) -> Option<i64> {
        match val {
            Value::Num(n) => Decimal::parse(n)?,
            Value::Col(col) => match row.get(col) {
                Some(ColVal::Text(t)) => Decimal::parse(t)?,
                _ => return None,
            },
            Value::Arith(a) => a.eval(row)?,
            _ => return None,
        }
        .to_i64()
    }

    /// The `SPLIT_PART` result for this row; `None` is NULL
    /// (NULL text/delimiter, or an `n` that is zero or not an
    /// in-range integer). Rust's `str::split` matches PG's
    /// non-overlapping fields, including empty fields at the
    /// ends; an empty delimiter is the one divergence (Rust
    /// splits between characters, PG keeps the whole text as
    /// the single field), so it is short-circuited.
    fn split_part_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::SplitPart { text, delimiter, n } => {
                let text = text.concat_text(row)?;
                let delimiter = delimiter.concat_text(row)?;
                let n = Self::int_arg(row, n)?;
                if n == 0 {
                    return None;
                }
                let parts: Vec<&str> = if delimiter.is_empty() {
                    vec![text.as_str()]
                } else {
                    text.split(delimiter.as_str()).collect()
                };
                let len = parts.len() as i64;
                let idx = if n > 0 { n - 1 } else { len + n };
                if idx < 0 || idx >= len {
                    Some(String::new())
                } else {
                    Some(parts[idx as usize].to_string())
                }
            }
            _ => None,
        }
    }

    /// The `POSITION`/`STRPOS` result rendered as its integer
    /// text; `None` is NULL (NULL text or substring). PG
    /// counts characters, not bytes, so the byte index of the
    /// first match is converted to a character count; an
    /// empty substring matches at the start (position 1),
    /// which `str::find` already reports as byte 0.
    fn position_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Position { text, substring } => {
                let text = text.concat_text(row)?;
                let substring = substring.concat_text(row)?;
                let pos = match text.find(substring.as_str()) {
                    Some(byte_idx) => text[..byte_idx].chars().count() + 1,
                    None => 0,
                };
                Some(pos.to_string())
            }
            _ => None,
        }
    }

    /// The `REPEAT` result for this row; `None` is NULL (NULL
    /// text, a count that is not an in-range integer, or a
    /// result over the 1 MiB cap). A count of zero or less is
    /// the empty string, as in PG.
    fn repeat_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Repeat { text, count } => {
                let text = text.concat_text(row)?;
                let count = Self::int_arg(row, count)?;
                if count <= 0 || text.is_empty() {
                    return Some(String::new());
                }
                let total = text.len().checked_mul(count as usize)?;
                if total > 1024 * 1024 {
                    return None;
                }
                Some(text.repeat(count as usize))
            }
            _ => None,
        }
    }

    /// The `LPAD`/`RPAD` result for this row; `None` is NULL
    /// (NULL argument, a length that is not an in-range
    /// integer, or a result over the 1 MiB cap). Padding is
    /// counted in characters, as in PG.
    fn pad_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Pad {
                right,
                text,
                length,
                fill,
            } => {
                let text = text.concat_text(row)?;
                let length = Self::int_arg(row, length)?;
                let fill = match fill {
                    Some(fill) => fill.concat_text(row)?,
                    None => " ".to_string(),
                };
                if length <= 0 {
                    return Some(String::new());
                }
                let length = length as usize;
                if length > 1024 * 1024 {
                    return None;
                }
                let chars: Vec<char> = text.chars().collect();
                if chars.len() >= length {
                    return Some(chars[..length].iter().collect());
                }
                let need = length - chars.len();
                let fill_chars: Vec<char> = fill.chars().collect();
                if fill_chars.is_empty() {
                    return Some(text);
                }
                let padding: String = (0..need)
                    .map(|i| fill_chars[i % fill_chars.len()])
                    .collect();
                if *right {
                    Some(format!("{text}{padding}"))
                } else {
                    Some(format!("{padding}{text}"))
                }
            }
            _ => None,
        }
    }

    /// The `STARTS_WITH` result for this row; `None` is NULL
    /// (a NULL argument).
    fn starts_with_bool(&self, row: &Row) -> Option<bool> {
        match self {
            Value::StartsWith { text, prefix } => Some(
                text.concat_text(row)?
                    .starts_with(&prefix.concat_text(row)?),
            ),
            _ => None,
        }
    }

    /// The `OVERLAY` result for this row; `None` is NULL
    /// (NULL argument, a start/count that is not an in-range
    /// integer, a start below 1, or a negative count — PG
    /// errors on the last two, verified against a real
    /// 16.16 server, as is a start past the end appending
    /// the replacement with no padding).
    fn overlay_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::Overlay {
                text,
                placing,
                start,
                count,
            } => {
                let text = text.concat_text(row)?;
                let placing = placing.concat_text(row)?;
                let start = Self::int_arg(row, start)?;
                let count = match count {
                    Some(count) => Self::int_arg(row, count)?,
                    None => placing.chars().count() as i64,
                };
                if start < 1 || count < 0 {
                    return None;
                }
                let chars: Vec<char> = text.chars().collect();
                let len = chars.len() as i64;
                let prefix_end = (start - 1).min(len);
                let suffix_start = start
                    .saturating_sub(1)
                    .saturating_add(count)
                    .clamp(prefix_end, len);
                let mut out: String = chars[..prefix_end as usize].iter().collect();
                out.push_str(&placing);
                out.extend(&chars[suffix_start as usize..]);
                Some(out)
            }
            _ => None,
        }
    }

    /// The `TRIM`/`BTRIM`/`LTRIM`/`RTRIM` result for this
    /// row; `None` is NULL (a NULL argument).
    fn trim_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::TrimFunc { side, text, chars } => {
                let text = text.concat_text(row)?;
                let chars = match chars {
                    Some(chars) => chars.concat_text(row)?,
                    None => " ".to_string(),
                };
                let in_set = |ch: char| chars.contains(ch);
                Some(
                    match side {
                        TrimSide::Both => text.trim_matches(in_set),
                        TrimSide::Left => text.trim_start_matches(in_set),
                        TrimSide::Right => text.trim_end_matches(in_set),
                    }
                    .to_string(),
                )
            }
            _ => None,
        }
    }

    /// The `CONCAT`/`CONCAT_WS` result for this row; `None`
    /// is NULL (only a NULL `CONCAT_WS` separator). NULL
    /// arguments are skipped, as in PG.
    fn concat_func_text(&self, row: &Row) -> Option<String> {
        match self {
            Value::ConcatFunc { separator, args } => {
                let parts: Vec<String> =
                    args.iter().filter_map(|arg| arg.concat_text(row)).collect();
                match separator {
                    None => Some(parts.concat()),
                    Some(separator) => Some(parts.join(&separator.concat_text(row)?)),
                }
            }
            _ => None,
        }
    }

    /// The `FORMAT` result for this row; `None` is NULL (NULL
    /// format string, a `%I` over NULL, or a specifier PG
    /// would error on / this filter does not support — see
    /// the variant docs).
    fn format_text(&self, row: &Row) -> Option<String> {
        let Value::Format { format, args } = self else {
            return None;
        };
        let fmt = format.concat_text(row)?;
        let rendered: Vec<Option<String>> = args.iter().map(|arg| arg.concat_text(row)).collect();
        let chars: Vec<char> = fmt.chars().collect();
        let mut out = String::new();
        let mut i = 0;
        let mut next_seq = 0usize; // next sequential argument
        let mut used = vec![false; args.len()];
        let mut saw_positional = false;
        let mut saw_sequential = false;
        while i < chars.len() {
            if chars[i] != '%' {
                out.push(chars[i]);
                i += 1;
                continue;
            }
            i += 1;
            if i >= chars.len() {
                return None; // trailing lone '%': PG errors
            }
            if chars[i] == '%' {
                out.push('%');
                i += 1;
                continue;
            }
            // Optional position: digits followed by '$'.
            let mut position = None;
            let mut j = i;
            while j < chars.len() && chars[j].is_ascii_digit() {
                j += 1;
            }
            if j > i && j < chars.len() && chars[j] == '$' {
                position = Some(fmt[..].chars().skip(i).take(j - i).collect::<String>());
                i = j + 1;
            }
            let mut left_justify = false;
            if i < chars.len() && chars[i] == '-' {
                left_justify = true;
                i += 1;
            }
            let mut width = 0usize;
            while i < chars.len() && chars[i].is_ascii_digit() {
                width = width
                    .checked_mul(10)?
                    .checked_add(chars[i] as usize - '0' as usize)?;
                if width > 1_048_576 {
                    return None;
                }
                i += 1;
            }
            if i >= chars.len() {
                return None;
            }
            let kind = chars[i];
            i += 1;
            if !matches!(kind, 's' | 'I' | 'L') {
                return None;
            }
            let idx = match &position {
                Some(pos) => {
                    saw_positional = true;
                    let n: usize = pos.parse().ok()?;
                    if n == 0 || n > args.len() {
                        return None;
                    }
                    n - 1
                }
                None => {
                    saw_sequential = true;
                    if next_seq >= args.len() {
                        return None;
                    }
                    let n = next_seq;
                    next_seq += 1;
                    n
                }
            };
            if saw_positional && saw_sequential {
                return None;
            }
            used[idx] = true;
            let piece = match (kind, &rendered[idx]) {
                ('s', Some(text)) => text.clone(),
                ('s', None) => String::new(),
                ('I', Some(text)) => quote_ident(text),
                ('I', None) => return None,
                ('L', Some(text)) => quote_literal(text),
                ('L', None) => "NULL".to_string(),
                _ => unreachable!(),
            };
            let piece_len = piece.chars().count();
            if width > piece_len {
                let pad = " ".repeat(width - piece_len);
                if left_justify {
                    out.push_str(&piece);
                    out.push_str(&pad);
                } else {
                    out.push_str(&pad);
                    out.push_str(&piece);
                }
            } else {
                out.push_str(&piece);
            }
            if out.len() > 1_048_576 {
                return None;
            }
        }
        if used.iter().any(|u| !u) {
            return None; // unused arguments: unknown, not silent
        }
        Some(out)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Arith {
    Num(String),
    Col(String),
    Neg(Box<Arith>),
    /// `ABS(x)`: exact-decimal absolute value. A NULL/missing/
    /// non-numeric/non-finite operand is unknown, exactly as
    /// for the other arithmetic nodes.
    Abs(Box<Arith>),
    /// `CEIL(x)` / `CEILING(x)`: smallest integer >= x.
    Ceil(Box<Arith>),
    /// `FLOOR(x)`: largest integer <= x.
    Floor(Box<Arith>),
    /// `ROUND(x)` / `ROUND(x, scale)`: half away from zero at
    /// `scale` decimal places (negative scale rounds left of
    /// the point), as PG numeric. A non-integer or unknown
    /// scale is unknown.
    Round(Box<Arith>, Option<Box<Arith>>),
    /// `TRUNC(x)` / `TRUNC(x, scale)`: toward zero at `scale`
    /// decimal places, as PG numeric. A non-integer or unknown
    /// scale is unknown.
    Trunc(Box<Arith>, Option<Box<Arith>>),
    /// `MOD(x, y)`: remainder with the dividend's sign, as PG
    /// numeric. A zero divisor is unknown (PG errors; a filter
    /// predicate must not abort the stream).
    Mod(Box<Arith>, Box<Arith>),
    /// `DIV(x, y)`: integer quotient of x/y truncated toward
    /// zero, as PG numeric. A zero divisor is unknown (PG
    /// errors; a filter predicate must not abort the stream).
    Div(Box<Arith>, Box<Arith>),
    /// `GCD(x, y)` / `LCM(x, y)`: greatest common divisor /
    /// least common multiple, as PG numeric (always
    /// non-negative; GCD(0, 0)=0, LCM(0, y)=0, fractional
    /// operands scale exactly: GCD(10.5, 3.5)=3.5).
    Gcd(Box<Arith>, Box<Arith>),
    Lcm(Box<Arith>, Box<Arith>),
    /// `POWER(x, n)`: exact-decimal power for an integer
    /// exponent, as PG numeric (POWER(2, 10)=1024,
    /// POWER(2, -2)=0.25, POWER(0, 0)=1). A fractional
    /// exponent, zero to a negative power, or a negative
    /// power whose reciprocal does not terminate in decimal
    /// (POWER(3, -1)) is unknown rather than approximate —
    /// PG numeric rounds those, a filter predicate must not
    /// silently compare against a rounded value.
    Power(Box<Arith>, Box<Arith>),
    /// `SIGN(x)`: -1, 0, or 1 by the operand's sign, as PG
    /// numeric (SIGN(0)=0, tiny magnitudes keep their sign).
    Sign(Box<Arith>),
    /// `FACTORIAL(n)`: exact n! for a non-negative integer,
    /// as PG numeric (FACTORIAL(0)=1, FACTORIAL(5)=120). A
    /// negative or fractional operand is unknown (PG errors
    /// on negative; its bigint argument would round a
    /// fraction, a filter must not silently do so).
    Factorial(Box<Arith>),
    /// `SQRT(x)`: exact square root when it terminates in
    /// decimal (`SQRT(6.25)=2.5`), as PG numeric for perfect
    /// squares. A negative operand or an irrational root
    /// (`SQRT(2)`) is unknown rather than PG numeric's
    /// rounded result — the same exact-or-unknown rule as
    /// `POWER` with a fractional exponent.
    Sqrt(Box<Arith>),
    /// `CBRT(x)`: exact cube root when it terminates in
    /// decimal (`CBRT(15.625)=2.5`, `CBRT(-8)=-2`), as PG
    /// numeric for perfect cubes. An irrational root
    /// (`CBRT(2)`) is unknown rather than PG numeric's
    /// rounded result — the same exact-or-unknown rule as
    /// `SQRT`. Unlike `SQRT`, a negative operand is fine.
    Cbrt(Box<Arith>),
    Add(Box<Arith>, Box<Arith>),
    Sub(Box<Arith>, Box<Arith>),
    Mul(Box<Arith>, Box<Arith>),
    /// `a / b`: exact PG numeric division when the quotient
    /// terminates in decimal (`5 / 2 = 2.5`, `1 / 8 = 0.125`);
    /// a non-terminating quotient (`1 / 3`) or a zero divisor
    /// is unknown, never PG numeric's rounded quotient or
    /// error. Integer truncation is `DIV(a, b)`, as in PG.
    DivExact(Box<Arith>, Box<Arith>),
    /// `a % b`: PG numeric remainder, the same semantics
    /// `MOD` builds (dividend's sign, zero divisor unknown).
    ModOp(Box<Arith>, Box<Arith>),
}

impl Arith {
    fn eval(&self, row: &Row) -> Option<Decimal> {
        match self {
            Arith::Num(n) => Decimal::parse(n),
            Arith::Col(col) => match row.get(col) {
                Some(ColVal::Text(t)) => match PgNumber::parse(t) {
                    Some(PgNumber::Finite(d)) => Some(d),
                    _ => None,
                },
                _ => None,
            },
            Arith::Neg(a) => a.eval(row).map(|d| d.neg()),
            Arith::Abs(a) => a.eval(row).map(|d| d.abs()),
            Arith::Ceil(a) => a.eval(row).and_then(|d| d.ceil()),
            Arith::Floor(a) => a.eval(row).and_then(|d| d.floor()),
            Arith::Round(a, scale) => {
                let scale = match scale {
                    Some(sc) => sc.eval(row)?.to_i64()?,
                    None => 0,
                };
                a.eval(row)?.round(scale)
            }
            Arith::Trunc(a, scale) => {
                let scale = match scale {
                    Some(sc) => sc.eval(row)?.to_i64()?,
                    None => 0,
                };
                a.eval(row)?.trunc(scale)
            }
            Arith::Mod(a, b) => a.eval(row)?.rem(&b.eval(row)?),
            Arith::Div(a, b) => a.eval(row)?.div_int(&b.eval(row)?),
            Arith::Gcd(a, b) => a.eval(row)?.gcd_lcm(&b.eval(row)?, false),
            Arith::Lcm(a, b) => a.eval(row)?.gcd_lcm(&b.eval(row)?, true),
            Arith::Power(a, b) => a.eval(row)?.power(&b.eval(row)?),
            Arith::Sign(a) => a.eval(row).map(|d| d.signum()),
            Arith::Factorial(a) => a.eval(row)?.factorial(),
            Arith::Sqrt(a) => a.eval(row)?.sqrt(),
            Arith::Cbrt(a) => a.eval(row)?.cbrt(),
            Arith::Add(a, b) => a.eval(row)?.add(&b.eval(row)?),
            Arith::Sub(a, b) => a.eval(row)?.add(&b.eval(row)?.neg()),
            Arith::Mul(a, b) => a.eval(row)?.mul(&b.eval(row)?),
            Arith::DivExact(a, b) => a.eval(row)?.div_exact(&b.eval(row)?),
            Arith::ModOp(a, b) => a.eval(row)?.rem(&b.eval(row)?),
        }
    }

    fn collect_columns<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Arith::Num(_) => {}
            Arith::Col(c) => {
                if !out.contains(&c.as_str()) {
                    out.push(c);
                }
            }
            Arith::Neg(a)
            | Arith::Abs(a)
            | Arith::Ceil(a)
            | Arith::Floor(a)
            | Arith::Sign(a)
            | Arith::Factorial(a)
            | Arith::Sqrt(a)
            | Arith::Cbrt(a) => a.collect_columns(out),
            Arith::Add(a, b)
            | Arith::Sub(a, b)
            | Arith::Mul(a, b)
            | Arith::Mod(a, b)
            | Arith::Div(a, b)
            | Arith::Gcd(a, b)
            | Arith::Lcm(a, b)
            | Arith::Power(a, b)
            | Arith::DivExact(a, b)
            | Arith::ModOp(a, b) => {
                a.collect_columns(out);
                b.collect_columns(out);
            }
            Arith::Round(a, scale) | Arith::Trunc(a, scale) => {
                a.collect_columns(out);
                if let Some(sc) = scale {
                    sc.collect_columns(out);
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operator {
    Eq,
    Neq,
    Gt,
    Lt,
    Ge,
    Le,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FilterExpr {
    Compare {
        /// Left-hand side: usually a column, but any value works
        /// (`qty * price > 100`, `100 < total`).
        lhs: Value,
        op: Operator,
        val: Value,
    },
    IsNull(String),
    IsNotNull(String),
    /// `col IS [NOT] DISTINCT FROM value`: null-safe (in)equality —
    /// never unknown. Two NULLs are not distinct, NULL vs a value
    /// is distinct, otherwise it is exactly `=`/`!=` (including
    /// exact-decimal and boolean comparison). `negated` is the
    /// `IS NOT DISTINCT FROM` form.
    Distinct {
        lhs: Value,
        val: Value,
        negated: bool,
    },
    /// `col IS [NOT] TRUE/FALSE`: like PG, never propagates NULL —
    /// `NULL IS TRUE` is false, `NULL IS NOT TRUE` is true.
    IsBool {
        col: String,
        value: bool,
        negated: bool,
    },
    /// Unary `NOT`: Kleene negation — `NOT NULL` stays NULL, so
    /// `NOT (col = 1)` still does not match a NULL/missing column
    /// (unlike `col != 1` intuition from two-valued logic, which is
    /// also NULL there; `col IS NOT TRUE`-style forms are the way to
    /// match NULLs explicitly).
    /// `value [NOT] LIKE/ILIKE 'pattern' [ESCAPE 'c']`: PG pattern
    /// semantics (`%` any run, `_` one character, default escape
    /// `\`, `ESCAPE ''` disables escaping). The left-hand side is
    /// any text value (a column, a concatenation, a CASE/COALESCE/
    /// NULLIF result, a string literal), rendered as PG text the
    /// same way concatenation renders it; a NULL result is
    /// unknown, as with comparisons. ILIKE folds case with simple
    /// Unicode lowercasing (PG folds per database collation, so
    /// exotic foldings may differ).
    Like {
        lhs: Value,
        pattern: String,
        escape: Option<char>,
        case_insensitive: bool,
        negated: bool,
    },
    /// Bare boolean column predicate (`active`, `NOT active`):
    /// the cell's PG boolean text (`t`/`f`) decides; a NULL,
    /// missing, or non-boolean cell is unknown, so neither the
    /// predicate nor its negation matches (unlike `IS TRUE`,
    /// which is never unknown). A non-boolean column would be a
    /// type error in PG; here it simply never matches.
    BoolCol(String),
    Not(Box<FilterExpr>),
    And(Box<FilterExpr>, Box<FilterExpr>),
    Or(Box<FilterExpr>, Box<FilterExpr>),
}

impl FilterExpr {
    /// Three-valued evaluation against a row: `Some(true)` / `Some(false)` when
    /// the outcome is known, `None` when it is NULL / unknown.
    ///
    /// | condition                                  | outcome      |
    /// |--------------------------------------------|--------------|
    /// | comparison with a NULL / missing operand   | `None`       |
    /// | `col = NULL` / `col != NULL`               | `None`       |
    /// | `col IS NULL` / `col IS NOT NULL`          | `Some(bool)` |
    /// | `AND` with a NULL operand                  | `None` unless the other operand is `false` |
    /// | `OR` with a NULL operand                   | `None` unless the other operand is `true`  |
    pub(crate) fn eval(&self, row: &Row) -> Option<bool> {
        match self {
            FilterExpr::Compare { lhs, op, val } => compare(row, lhs, *op, val),
            FilterExpr::IsNull(col) => Some(is_null_value(row, col)),
            FilterExpr::IsNotNull(col) => Some(!is_null_value(row, col)),
            FilterExpr::Distinct { lhs, val, negated } => {
                let distinct = match (value_is_null(row, lhs), value_is_null(row, val)) {
                    (true, true) => false,
                    (true, false) | (false, true) => true,
                    // Both non-NULL: plain equality decides, and it
                    // is always known here.
                    (false, false) => compare(row, lhs, Operator::Eq, val) != Some(true),
                };
                Some(distinct != *negated)
            }
            FilterExpr::IsBool {
                col,
                value,
                negated,
            } => {
                // A NULL/missing/non-boolean cell is neither TRUE nor
                // FALSE, so only the negated form holds (PG semantics
                // for NULL; a non-boolean column would be a type error
                // in PG, here it simply never IS TRUE/FALSE).
                let cell = match row.get(col) {
                    Some(ColVal::Text(s)) => parse_pg_bool(s),
                    _ => None,
                };
                Some((cell == Some(*value)) != *negated)
            }
            FilterExpr::Like {
                lhs,
                pattern,
                escape,
                case_insensitive,
                negated,
            } => {
                let text = lhs.concat_text(row)?;
                Some(like_match(&text, pattern, *escape, *case_insensitive) != *negated)
            }
            FilterExpr::BoolCol(col) => match row.get(col) {
                Some(ColVal::Text(s)) => parse_pg_bool(s),
                _ => None,
            },
            FilterExpr::Not(inner) => inner.eval(row).map(|v| !v),
            FilterExpr::And(a, b) => match (a.eval(row), b.eval(row)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            FilterExpr::Or(a, b) => match (a.eval(row), b.eval(row)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
        }
    }

    /// Convenience for the session gate: `None` (NULL) counts as `false`, so a
    /// row is only forwarded when the filter is known to be true.
    pub(crate) fn evaluate(&self, row: &Row) -> bool {
        self.eval(row) == Some(true)
    }

    /// Every column name this expression references, in first-seen order.
    pub(crate) fn columns(&self) -> Vec<&str> {
        fn collect<'a>(expr: &'a FilterExpr, out: &mut Vec<&'a str>) {
            match expr {
                FilterExpr::Compare { lhs, val, .. } | FilterExpr::Distinct { lhs, val, .. } => {
                    for value in [lhs, val] {
                        value.collect_columns(out);
                    }
                }
                FilterExpr::Like { lhs, .. } => lhs.collect_columns(out),
                FilterExpr::IsNull(col)
                | FilterExpr::IsNotNull(col)
                | FilterExpr::BoolCol(col)
                | FilterExpr::IsBool { col, .. } => {
                    if !out.contains(&col.as_str()) {
                        out.push(col);
                    }
                }
                FilterExpr::Not(inner) => collect(inner, out),
                FilterExpr::And(a, b) | FilterExpr::Or(a, b) => {
                    collect(a, out);
                    collect(b, out);
                }
            }
        }
        let mut out = Vec::new();
        collect(self, &mut out);
        out
    }
}

/// PG `LIKE` pattern match over Unicode scalar values: `%` matches
/// any run (including empty), `_` exactly one character, and the
/// escape character makes the next pattern character literal (a
/// trailing escape matches nothing, as PG raises an error there —
/// the parser rejects it before this runs). Iterative two-pointer
/// scan with `%` backtracking: no recursion, no exponential blowup
/// on adversarial patterns like `%a%a%a…b`.
fn like_match(text: &str, pattern: &str, escape: Option<char>, ci: bool) -> bool {
    // Tokenize the pattern once: literal / any-one / any-run.
    #[derive(Clone, Copy, PartialEq)]
    enum Pat {
        Lit(char),
        One,
        Run,
    }
    let fold = |c: char| -> Vec<char> {
        if ci {
            c.to_lowercase().collect()
        } else {
            vec![c]
        }
    };
    let mut pats: Vec<Pat> = Vec::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            match chars.next() {
                Some(lit) => pats.extend(fold(lit).into_iter().map(Pat::Lit)),
                None => return false,
            }
        } else if c == '%' {
            pats.push(Pat::Run);
        } else if c == '_' {
            pats.push(Pat::One);
        } else {
            pats.extend(fold(c).into_iter().map(Pat::Lit));
        }
    }
    let text: Vec<char> = text.chars().flat_map(fold).collect();
    let (mut t, mut p) = (0usize, 0usize);
    let (mut star, mut star_t) = (None::<usize>, 0usize);
    while t < text.len() {
        match pats.get(p) {
            Some(Pat::One) => {
                t += 1;
                p += 1;
            }
            Some(Pat::Lit(c)) if *c == text[t] => {
                t += 1;
                p += 1;
            }
            Some(Pat::Run) => {
                star = Some(p);
                star_t = t;
                p += 1;
            }
            _ => match star {
                Some(sp) => {
                    p = sp + 1;
                    star_t += 1;
                    t = star_t;
                }
                None => return false,
            },
        }
    }
    while matches!(pats.get(p), Some(Pat::Run)) {
        p += 1;
    }
    p == pats.len()
}

fn is_null_value(row: &Row, col: &str) -> bool {
    matches!(row.get(col), None | Some(ColVal::Null | ColVal::Unchanged))
}

/// Whether a value is NULL in SQL terms: a NULL literal, a
/// NULL/missing/Unchanged column, or an arithmetic expression
/// over a NULL/missing/non-numeric operand.
fn value_is_null(row: &Row, val: &Value) -> bool {
    match val {
        Value::Null => true,
        Value::Col(col) => is_null_value(row, col),
        Value::Arith(a) => a.eval(row).is_none(),
        Value::Concat(a, b) => value_is_null(row, a) || value_is_null(row, b),
        Value::Case { .. }
        | Value::Coalesce(_)
        | Value::NullIf(..)
        | Value::GreatestLeast { .. } => match val.selected(row) {
            Some(selected) => value_is_null(row, selected),
            None => true,
        },
        // QUOTE_NULLABLE never yields NULL (a NULL argument
        // becomes the string `NULL`).
        Value::Func(TextFunc::QuoteNullable, _) => false,
        // NULL when the argument renders as NULL text, or
        // the function itself is unknown for it (UNISTR with
        // an escape PG rejects).
        Value::Func(func, arg) => match arg.concat_text(row) {
            Some(text) => func.apply(&text).is_none(),
            None => true,
        },
        Value::TextSlice { .. } | Value::Substring { .. } => val.slice_text(row).is_none(),
        Value::Replace { .. } => val.replace_text(row).is_none(),
        Value::Translate { .. } => val.translate_text(row).is_none(),
        Value::Chr(_) => val.chr_text(row).is_none(),
        Value::SplitPart { .. } => val.split_part_text(row).is_none(),
        Value::Position { .. } => val.position_text(row).is_none(),
        Value::Repeat { .. } => val.repeat_text(row).is_none(),
        Value::Pad { .. } => val.pad_text(row).is_none(),
        Value::StartsWith { .. } => val.starts_with_bool(row).is_none(),
        Value::TrimFunc { .. } => val.trim_text(row).is_none(),
        Value::ConcatFunc { .. } => val.concat_func_text(row).is_none(),
        Value::Overlay { .. } => val.overlay_text(row).is_none(),
        Value::Format { .. } => val.format_text(row).is_none(),
        Value::Str(_) | Value::Num(_) | Value::Bool(_) => false,
    }
}

/// One side of a comparison, resolved against the row. A numeric
/// literal stays text so the string fallback below keeps working
/// (`name > 5` compares text, as it always has); only arithmetic
/// results carry a `Decimal`, since arithmetic implies numeric
/// intent.
enum Side<'a> {
    Null,
    Bool(bool),
    Arith(Decimal),
    Text(std::borrow::Cow<'a, str>),
}

fn resolve<'a>(row: &'a Row, val: &'a Value) -> Side<'a> {
    match val {
        Value::Null => Side::Null,
        Value::Bool(b) => Side::Bool(*b),
        Value::Str(s) | Value::Num(s) => Side::Text(s.into()),
        Value::Col(col) => match row.get(col) {
            Some(ColVal::Text(s)) => Side::Text(s.into()),
            _ => Side::Null,
        },
        Value::Concat(..) => match val.concat_text(row) {
            Some(t) => Side::Text(t.into()),
            None => Side::Null,
        },
        Value::Arith(a) => match a.eval(row) {
            Some(d) => Side::Arith(d),
            None => Side::Null,
        },
        Value::Case { .. }
        | Value::Coalesce(_)
        | Value::NullIf(..)
        | Value::GreatestLeast { .. } => match val.selected(row) {
            Some(selected) => resolve(row, selected),
            None => Side::Null,
        },
        // LENGTH, ASCII, OCTET_LENGTH, BIT_LENGTH, and POSITION/STRPOS
        // are numeric in
        // PG: resolve as arithmetic so a non-numeric other
        // side is unknown, not a text compare.
        Value::Func(
            TextFunc::Length | TextFunc::Ascii | TextFunc::OctetLength | TextFunc::BitLength,
            _,
        )
        | Value::Position { .. } => match val.concat_text(row) {
            Some(t) => match Decimal::parse(&t) {
                Some(d) => Side::Arith(d),
                None => Side::Null,
            },
            None => Side::Null,
        },
        Value::StartsWith { .. } => match val.starts_with_bool(row) {
            Some(b) => Side::Bool(b),
            None => Side::Null,
        },
        Value::Func(..)
        | Value::TextSlice { .. }
        | Value::Substring { .. }
        | Value::Replace { .. }
        | Value::Translate { .. }
        | Value::Chr(_)
        | Value::SplitPart { .. }
        | Value::Repeat { .. }
        | Value::Pad { .. }
        | Value::TrimFunc { .. }
        | Value::ConcatFunc { .. }
        | Value::Overlay { .. }
        | Value::Format { .. } => match val.concat_text(row) {
            Some(t) => Side::Text(t.into()),
            None => Side::Null,
        },
    }
}

fn compare(row: &Row, lhs: &Value, op: Operator, val: &Value) -> Option<bool> {
    let (lhs, rhs) = (resolve(row, lhs), resolve(row, val));
    match (lhs, rhs) {
        (Side::Null, _) | (_, Side::Null) => None,
        (Side::Bool(a), Side::Bool(b)) => Some(apply(op, a.cmp(&b))),
        // PG renders booleans as `t`/`f` in text output (pgoutput
        // and COPY alike); a non-boolean other side simply does
        // not match an equality, and ordering follows PG
        // (`false < true`). Against an arithmetic result a boolean
        // literal is a type error in PG; here it is unknown.
        (Side::Bool(b), Side::Text(t)) => Some(match parse_pg_bool(&t) {
            Some(cell) => apply(op, b.cmp(&cell)),
            None => op == Operator::Neq,
        }),
        (Side::Text(t), Side::Bool(b)) => Some(match parse_pg_bool(&t) {
            Some(cell) => apply(op, cell.cmp(&b)),
            None => op == Operator::Neq,
        }),
        (Side::Bool(_), Side::Arith(_)) | (Side::Arith(_), Side::Bool(_)) => None,
        // Arithmetic implies numeric intent: a non-numeric other
        // side is unknown rather than a string comparison. A
        // non-finite cell keeps PG ordering against the finite
        // result.
        (Side::Arith(d), Side::Text(t)) => {
            let rhs = PgNumber::parse(&t)?;
            Some(apply(op, PgNumber::Finite(d).cmp(&rhs)))
        }
        (Side::Text(t), Side::Arith(d)) => {
            let lhs = PgNumber::parse(&t)?;
            Some(apply(op, lhs.cmp(&PgNumber::Finite(d))))
        }
        (Side::Arith(a), Side::Arith(b)) => Some(apply(op, a.cmp(&b))),
        // Both sides are PG text output or literals: exact-decimal
        // comparison when both parse as numbers (boolean `t`/`f`
        // cells order the same either way), else string.
        (Side::Text(a), Side::Text(b)) => Some(match (PgNumber::parse(&a), PgNumber::parse(&b)) {
            (Some(x), Some(y)) => apply(op, x.cmp(&y)),
            _ => apply_str(op, &a, &b),
        }),
    }
}

/// An exact base-10 number: sign, significant digits with no leading or
/// trailing zeros, and the power of ten the last digit sits at. Parsed
/// from PG text output (plain or exponent form) and filter literals, so
/// `9007199254740993 > 9007199254740992` and `19.990 = 19.99` both hold —
/// neither survives an `f64` round-trip.
#[derive(Debug, PartialEq, Eq)]
struct Decimal {
    sign: i8, // -1, 0 (zero; digits empty), or 1
    digits: String,
    exp: i64,
}

impl Decimal {
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let (sign, rest) = match text.strip_prefix('-') {
            Some(r) => (-1, r),
            None => (1, text.strip_prefix('+').unwrap_or(text)),
        };
        let (mantissa, exp_part) = match rest.split_once(['e', 'E']) {
            Some((m, e)) => (m, e.parse::<i64>().ok()?),
            None => (rest, 0),
        };
        let (int, frac) = match mantissa.split_once('.') {
            Some((i, f)) => (i, f),
            None => (mantissa, ""),
        };
        if int.is_empty() && frac.is_empty() {
            return None;
        }
        if !int.bytes().all(|b| b.is_ascii_digit()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut digits: String = format!("{int}{frac}").trim_start_matches('0').to_string();
        if digits.is_empty() {
            return Some(Self {
                sign: 0,
                digits,
                exp: 0,
            });
        }
        let mut exp = exp_part.checked_sub(frac.len() as i64)?;
        while digits.ends_with('0') {
            digits.pop();
            exp = exp.checked_add(1)?;
        }
        Some(Self { sign, digits, exp })
    }
}

impl Decimal {
    /// Cap on digit-string length through arithmetic, so a hostile
    /// cell/literal (megabytes of digits, huge exponents) cannot
    /// make alignment or multiplication unbounded; past the cap
    /// the expression is unknown rather than approximate.
    const MAX_DIGITS: usize = 10_000;

    fn normalized(sign: i8, digits: String, mut exp: i64) -> Option<Self> {
        let mut digits = digits.trim_start_matches('0').to_string();
        if digits.is_empty() || sign == 0 {
            return Some(Self {
                sign: 0,
                digits: String::new(),
                exp: 0,
            });
        }
        while digits.ends_with('0') {
            digits.pop();
            exp = exp.checked_add(1)?;
        }
        if digits.len() > Self::MAX_DIGITS {
            return None;
        }
        Some(Self { sign, digits, exp })
    }

    fn neg(self) -> Self {
        Self {
            sign: -self.sign,
            ..self
        }
    }

    fn abs(self) -> Self {
        Self {
            sign: self.sign.abs(),
            ..self
        }
    }

    /// -1, 0, or 1 (PG numeric SIGN); exact at any magnitude,
    /// so SIGN(1e-999)=1 where an f64 detour would underflow.
    fn signum(self) -> Self {
        Self::normalized(self.sign, "1".to_string(), 0).expect("unit is valid")
    }

    /// Exact factorial for a non-negative integer (PG
    /// numeric FACTORIAL): FACTORIAL(0)=1, FACTORIAL(20)
    /// keeps every digit past f64 integer precision. A
    /// negative or fractional operand is `None` (unknown):
    /// PG errors on negative, and its bigint argument would
    /// round a fraction — a filter must not silently compare
    /// against a rounded operand. Multiplication by each
    /// small factor on a little-endian digit vector; past
    /// MAX_DIGITS raw digits the expression is unknown
    /// rather than a CPU/memory sink, which also bounds the
    /// loop for a huge operand (the cap is hit within a few
    /// thousand factors however large n is).
    fn factorial(&self) -> Option<Self> {
        let n = self.to_i64()?;
        if n < 0 {
            return None;
        }
        let mut digits: Vec<u8> = vec![1];
        for factor in 2..=n {
            let mut carry: u64 = 0;
            for d in digits.iter_mut() {
                let v = *d as u64 * factor as u64 + carry;
                *d = (v % 10) as u8;
                carry = v / 10;
            }
            while carry > 0 {
                digits.push((carry % 10) as u8);
                carry /= 10;
            }
            if digits.len() > Self::MAX_DIGITS {
                return None;
            }
        }
        let text: String = digits.iter().rev().map(|d| char::from(b'0' + d)).collect();
        Self::normalized(1, text, 0)
    }

    /// Exact square root when it terminates in decimal (PG
    /// numeric SQRT for perfect squares): SQRT(6.25)=2.5,
    /// SQRT(1e100)=1e50. A negative operand or an irrational
    /// root (SQRT(2), SQRT(2.5)) is `None` (unknown): PG
    /// numeric rounds those, a filter predicate must not
    /// silently compare against a rounded value — the same
    /// rule as POWER with a fractional exponent.
    ///
    /// The value is `digits * 10^exp` with no trailing zeros
    /// in `digits`; making `exp` even (appending one zero to
    /// `digits` when it is odd) reduces the question to
    /// whether that integer is a perfect square, answered by
    /// schoolbook digit-pair extraction on little-endian
    /// digit vectors. An operand past 2000 digits is unknown
    /// rather than a per-event CPU sink (the extraction is
    /// quadratic in the digit count); the exponent itself is
    /// unbounded, so SQRT(4e-1000)=2e-500 stays exact.
    fn sqrt(&self) -> Option<Self> {
        if self.sign < 0 {
            return None;
        }
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        if self.digits.len() > 2000 {
            return None;
        }
        let mut digits = self.digits.clone();
        let mut exp = self.exp;
        if exp % 2 != 0 {
            digits.push('0');
            exp -= 1;
        }
        // Little-endian digit vectors, trimmed of leading
        // (most-significant) zeros; empty means zero.
        fn trim(v: &mut Vec<u8>) {
            while v.last() == Some(&0) {
                v.pop();
            }
        }
        fn cmp(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
            use std::cmp::Ordering;
            if a.len() != b.len() {
                return a.len().cmp(&b.len());
            }
            for i in (0..a.len()).rev() {
                if a[i] != b[i] {
                    return a[i].cmp(&b[i]);
                }
            }
            Ordering::Equal
        }
        fn sub_assign(a: &mut Vec<u8>, b: &[u8]) {
            let mut borrow = 0i16;
            for (i, x) in a.iter_mut().enumerate() {
                let v = *x as i16 - borrow - *b.get(i).unwrap_or(&0) as i16;
                if v < 0 {
                    *x = (v + 10) as u8;
                    borrow = 1;
                } else {
                    *x = v as u8;
                    borrow = 0;
                }
            }
            trim(a);
        }
        // (20*root + d) * d, the trial subtrahend for the
        // next root digit d.
        fn trial(root: &[u8], d: u8) -> Vec<u8> {
            let mut t: Vec<u8> = vec![0];
            let mut carry = 0u16;
            for &r in root {
                let v = r as u16 * 2 + carry;
                t.push((v % 10) as u8);
                carry = v / 10;
            }
            if carry > 0 {
                t.push(carry as u8);
            }
            t[0] += d;
            let mut carry = 0u16;
            for x in t.iter_mut() {
                let v = *x as u16 * d as u16 + carry;
                *x = (v % 10) as u8;
                carry = v / 10;
            }
            while carry > 0 {
                t.push((carry % 10) as u8);
                carry /= 10;
            }
            trim(&mut t);
            t
        }
        let bytes = digits.as_bytes();
        let mut rem: Vec<u8> = Vec::new();
        let mut root: Vec<u8> = Vec::new();
        let mut i = if bytes.len() % 2 == 1 { 1 } else { 2 };
        let group = |rem: &mut Vec<u8>, upto: usize, from: usize| {
            // rem = rem * 100 + the next digit pair.
            rem.insert(0, 0);
            rem.insert(0, 0);
            let pair: u8 = bytes[from..upto]
                .iter()
                .fold(0u8, |acc, b| acc * 10 + (b - b'0'));
            let mut carry = pair as u16;
            let mut j = 0;
            while carry > 0 {
                if j == rem.len() {
                    rem.push(0);
                }
                let v = rem[j] as u16 + carry;
                rem[j] = (v % 10) as u8;
                carry = v / 10;
                j += 1;
            }
            trim(rem);
        };
        group(&mut rem, i, 0);
        loop {
            let mut d = 9u8;
            while d > 0 && cmp(&trial(&root, d), &rem) == std::cmp::Ordering::Greater {
                d -= 1;
            }
            if d > 0 {
                let t = trial(&root, d);
                sub_assign(&mut rem, &t);
            }
            // root = root * 10 + d
            root.insert(0, d);
            trim(&mut root);
            if i >= bytes.len() {
                break;
            }
            group(&mut rem, i + 2, i);
            i += 2;
        }
        if !rem.is_empty() {
            return None; // not a perfect square: irrational
        }
        let text: String = root.iter().rev().map(|d| char::from(b'0' + d)).collect();
        Self::normalized(1, text, exp / 2)
    }

    /// Exact cube root when it terminates in decimal (PG
    /// numeric CBRT for perfect cubes): CBRT(15.625)=2.5,
    /// CBRT(-8)=-2, CBRT(1e99)=1e33. An irrational root
    /// (CBRT(2), CBRT(2.5)) is `None` (unknown): PG numeric
    /// rounds those, a filter predicate must not silently
    /// compare against a rounded value — the same rule as
    /// SQRT. A negative operand keeps its sign, as in PG.
    ///
    /// Making `exp` a multiple of three (appending zeros to
    /// `digits`) reduces the question to whether that integer
    /// is a perfect cube, answered by schoolbook digit-triple
    /// extraction on little-endian digit vectors. An operand
    /// past 600 digits is unknown rather than a per-event CPU
    /// sink (each extraction step squares the root so far);
    /// the exponent itself is unbounded, so CBRT(8e-999)=
    /// 2e-333 stays exact.
    fn cbrt(&self) -> Option<Self> {
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        if self.digits.len() > 600 {
            return None;
        }
        let mut digits = self.digits.clone();
        let mut exp = self.exp;
        while exp % 3 != 0 {
            digits.push('0');
            exp -= 1;
        }
        // Little-endian digit vectors, trimmed of leading
        // (most-significant) zeros; empty means zero.
        fn trim(v: &mut Vec<u8>) {
            while v.last() == Some(&0) {
                v.pop();
            }
        }
        fn cmp(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
            use std::cmp::Ordering;
            if a.len() != b.len() {
                return a.len().cmp(&b.len());
            }
            for i in (0..a.len()).rev() {
                if a[i] != b[i] {
                    return a[i].cmp(&b[i]);
                }
            }
            Ordering::Equal
        }
        fn sub_assign(a: &mut Vec<u8>, b: &[u8]) {
            let mut borrow = 0i16;
            for (i, x) in a.iter_mut().enumerate() {
                let v = *x as i16 - borrow - *b.get(i).unwrap_or(&0) as i16;
                if v < 0 {
                    *x = (v + 10) as u8;
                    borrow = 1;
                } else {
                    *x = v as u8;
                    borrow = 0;
                }
            }
            trim(a);
        }
        fn mul_small(a: &[u8], m: u32) -> Vec<u8> {
            let mut t = Vec::with_capacity(a.len() + 2);
            let mut carry = 0u32;
            for &x in a {
                let v = x as u32 * m + carry;
                t.push((v % 10) as u8);
                carry = v / 10;
            }
            while carry > 0 {
                t.push((carry % 10) as u8);
                carry /= 10;
            }
            trim(&mut t);
            t
        }
        fn add_assign(a: &mut Vec<u8>, b: &[u8]) {
            if a.len() < b.len() {
                a.resize(b.len(), 0);
            }
            let mut carry = 0u16;
            for (i, x) in a.iter_mut().enumerate() {
                let v = *x as u16 + *b.get(i).unwrap_or(&0) as u16 + carry;
                *x = (v % 10) as u8;
                carry = v / 10;
            }
            if carry > 0 {
                a.push(carry as u8);
            }
            trim(a);
        }
        // (300*root^2 + 30*root*d + d^2) * d, the trial
        // subtrahend for the next root digit d: the growth of
        // (10*root + d)^3 over (10*root)^3.
        fn trial(root: &[u8], d: u8) -> Vec<u8> {
            let d = d as u32;
            // root^2 by schoolbook multiplication.
            let mut sq = vec![0u8; root.len() * 2 + 1];
            for (i, &x) in root.iter().enumerate() {
                let mut carry = 0u32;
                for (j, &y) in root.iter().enumerate() {
                    let v = sq[i + j] as u32 + x as u32 * y as u32 + carry;
                    sq[i + j] = (v % 10) as u8;
                    carry = v / 10;
                }
                let mut k = i + root.len();
                while carry > 0 {
                    let v = sq[k] as u32 + carry;
                    sq[k] = (v % 10) as u8;
                    carry = v / 10;
                    k += 1;
                }
            }
            trim(&mut sq);
            let mut t = mul_small(&sq, 300 * d);
            add_assign(&mut t, &mul_small(root, 30 * d * d));
            add_assign(&mut t, &mul_small(&[1], d * d * d));
            t
        }
        let bytes = digits.as_bytes();
        let mut rem: Vec<u8> = Vec::new();
        let mut root: Vec<u8> = Vec::new();
        let mut i = match bytes.len() % 3 {
            0 => 3,
            r => r,
        };
        let group = |rem: &mut Vec<u8>, upto: usize, from: usize| {
            // rem = rem * 1000 + the next digit triple.
            rem.insert(0, 0);
            rem.insert(0, 0);
            rem.insert(0, 0);
            let triple: u16 = bytes[from..upto]
                .iter()
                .fold(0u16, |acc, b| acc * 10 + (b - b'0') as u16);
            let mut carry = triple;
            let mut j = 0;
            while carry > 0 {
                if j == rem.len() {
                    rem.push(0);
                }
                let v = rem[j] as u16 + carry;
                rem[j] = (v % 10) as u8;
                carry = v / 10;
                j += 1;
            }
            trim(rem);
        };
        group(&mut rem, i, 0);
        loop {
            let mut d = 9u8;
            while d > 0 && cmp(&trial(&root, d), &rem) == std::cmp::Ordering::Greater {
                d -= 1;
            }
            if d > 0 {
                let t = trial(&root, d);
                sub_assign(&mut rem, &t);
            }
            // root = root * 10 + d
            root.insert(0, d);
            trim(&mut root);
            if i >= bytes.len() {
                break;
            }
            group(&mut rem, i + 3, i);
            i += 3;
        }
        if !rem.is_empty() {
            return None; // not a perfect cube: irrational
        }
        let text: String = root.iter().rev().map(|d| char::from(b'0' + d)).collect();
        Self::normalized(self.sign, text, exp / 3)
    }

    /// Truncation toward zero to an integer. Digits carry no
    /// trailing zeros, so `exp < 0` means a nonzero fraction.
    fn trunc_int(&self) -> Option<Self> {
        if self.sign == 0 || self.exp >= 0 {
            return Self::normalized(self.sign, self.digits.clone(), self.exp);
        }
        let keep = self.digits.len() as i64 + self.exp;
        if keep <= 0 {
            return Self::normalized(0, String::new(), 0);
        }
        Self::normalized(self.sign, self.digits[..keep as usize].to_string(), 0)
    }

    fn ceil(&self) -> Option<Self> {
        let t = self.trunc_int()?;
        if self.sign > 0 && self.exp < 0 {
            t.add(&Self::parse("1")?)
        } else {
            Some(t)
        }
    }

    fn floor(&self) -> Option<Self> {
        let t = self.trunc_int()?;
        if self.sign < 0 && self.exp < 0 {
            t.add(&Self::parse("-1")?)
        } else {
            Some(t)
        }
    }

    /// Integer value as i64, `None` when fractional or out of
    /// range (used for the ROUND scale).
    fn to_i64(&self) -> Option<i64> {
        if self.sign == 0 {
            return Some(0);
        }
        if self.exp < 0 || self.digits.len() as i64 + self.exp > 18 {
            return None;
        }
        let mut text = self.digits.clone();
        text.extend(std::iter::repeat_n('0', self.exp as usize));
        text.parse::<i64>().ok().map(|v| v * self.sign as i64)
    }

    /// Round half away from zero to `scale` decimal places
    /// (PG numeric semantics: ROUND(2.5)=3, ROUND(-2.5)=-3,
    /// ROUND(123.45, -1)=120). Exact: the first dropped digit
    /// decides, a tie (5 followed by nothing or zeros — digits
    /// carry no trailing zeros, so 5 alone or 5 followed by
    /// more digits) rounds away from zero.
    fn round(&self, scale: i64) -> Option<Self> {
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        // Digits kept when expressing the result in units of
        // 10^-scale; keep >= len means nothing is dropped.
        let keep = (self.digits.len() as i64)
            .checked_add(self.exp)?
            .checked_add(scale)?;
        if keep >= self.digits.len() as i64 {
            return Self::normalized(self.sign, self.digits.clone(), self.exp);
        }
        if keep < 0 {
            // Below a tenth of the rounding unit: rounds to 0.
            return Self::normalized(0, String::new(), 0);
        }
        let keep = keep as usize;
        let first_dropped = self.digits.as_bytes()[keep];
        if first_dropped < b'5' {
            if keep == 0 {
                return Self::normalized(0, String::new(), 0);
            }
            return Self::normalized(
                self.sign,
                self.digits[..keep].to_string(),
                scale.checked_neg()?,
            );
        }
        // Round away from zero: increment the kept digits as
        // an integer (empty kept part becomes 1).
        let mut kept: Vec<u8> = self.digits.as_bytes()[..keep].to_vec();
        let mut i = kept.len();
        loop {
            if i == 0 {
                kept.insert(0, b'1');
                break;
            }
            i -= 1;
            if kept[i] == b'9' {
                kept[i] = b'0';
            } else {
                kept[i] += 1;
                break;
            }
        }
        Self::normalized(
            self.sign,
            String::from_utf8(kept).ok()?,
            scale.checked_neg()?,
        )
    }

    /// Truncate toward zero to `scale` decimal places (PG
    /// numeric semantics: TRUNC(2.9)=2, TRUNC(-2.9)=-2,
    /// TRUNC(123.45, -1)=120). Exact: digits past the kept
    /// position are dropped, never rounded.
    fn trunc(&self, scale: i64) -> Option<Self> {
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        let keep = (self.digits.len() as i64)
            .checked_add(self.exp)?
            .checked_add(scale)?;
        if keep >= self.digits.len() as i64 {
            return Self::normalized(self.sign, self.digits.clone(), self.exp);
        }
        if keep <= 0 {
            return Self::normalized(0, String::new(), 0);
        }
        Self::normalized(
            self.sign,
            self.digits[..keep as usize].to_string(),
            scale.checked_neg()?,
        )
    }

    /// Remainder with the dividend's sign (PG numeric
    /// semantics: MOD(-10, 3)=-1, MOD(10, -3)=1,
    /// MOD(10.5, 3)=1.5). Exact long division on the aligned
    /// digit strings; a zero divisor is `None` (unknown).
    /// Aligned length is capped well below MAX_DIGITS because
    /// long division is quadratic in it — past the cap the
    /// expression is unknown rather than a CPU sink.
    fn rem(&self, other: &Self) -> Option<Self> {
        if other.sign == 0 {
            return None;
        }
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        let exp = self.exp.min(other.exp);
        let align = |d: &Self| -> Option<String> {
            let pad = usize::try_from(d.exp.checked_sub(exp)?).ok()?;
            if d.digits.len().checked_add(pad)? > 4096 {
                return None;
            }
            Some(format!("{}{}", d.digits, "0".repeat(pad)))
        };
        let (a, b) = (align(self)?, align(other)?);
        let mut cur = String::new();
        for digit in a.bytes() {
            cur.push(char::from(digit));
            let trimmed = cur.trim_start_matches('0');
            cur = if trimmed.is_empty() {
                "0".to_string()
            } else {
                trimmed.to_string()
            };
            while cmp_magnitude(&cur, &b) != std::cmp::Ordering::Less {
                cur = sub_magnitude(&cur, &b);
                let trimmed = cur.trim_start_matches('0');
                cur = if trimmed.is_empty() {
                    "0".to_string()
                } else {
                    trimmed.to_string()
                };
            }
        }
        Self::normalized(self.sign, cur, exp)
    }

    /// Integer quotient truncated toward zero (PG numeric
    /// DIV: DIV(10, 3)=3, DIV(-10, 3)=-3, DIV(10.5, 3)=3).
    /// Same aligned long division as `rem`, counting the
    /// subtractions per digit; a zero divisor is `None`
    /// (unknown) and the aligned length cap matches `rem`.
    fn div_int(&self, other: &Self) -> Option<Self> {
        if other.sign == 0 {
            return None;
        }
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        let exp = self.exp.min(other.exp);
        let align = |d: &Self| -> Option<String> {
            let pad = usize::try_from(d.exp.checked_sub(exp)?).ok()?;
            if d.digits.len().checked_add(pad)? > 4096 {
                return None;
            }
            Some(format!("{}{}", d.digits, "0".repeat(pad)))
        };
        let (a, b) = (align(self)?, align(other)?);
        let mut cur = String::new();
        let mut quotient = String::new();
        for digit in a.bytes() {
            cur.push(char::from(digit));
            let trimmed = cur.trim_start_matches('0');
            cur = if trimmed.is_empty() {
                "0".to_string()
            } else {
                trimmed.to_string()
            };
            let mut count = 0u8;
            while cmp_magnitude(&cur, &b) != std::cmp::Ordering::Less {
                cur = sub_magnitude(&cur, &b);
                let trimmed = cur.trim_start_matches('0');
                cur = if trimmed.is_empty() {
                    "0".to_string()
                } else {
                    trimmed.to_string()
                };
                count += 1;
            }
            quotient.push(char::from(b'0' + count));
        }
        Self::normalized(self.sign * other.sign, quotient, 0)
    }

    /// GCD (`lcm` false) or LCM (`lcm` true), as PG numeric:
    /// operands align to a common exponent and Euclid runs on
    /// the aligned integer digit strings, so fractional inputs
    /// stay exact (GCD(10.5, 3.5)=3.5, LCM(10.5, 3.5)=10.5).
    /// The result is non-negative; GCD(0, 0)=0 and LCM with a
    /// zero operand is 0. Aligned length cap matches `rem`.
    fn gcd_lcm(&self, other: &Self, lcm: bool) -> Option<Self> {
        if self.sign == 0 || other.sign == 0 {
            if lcm || (self.sign == 0 && other.sign == 0) {
                return Self::normalized(0, String::new(), 0);
            }
            let nonzero = if self.sign == 0 { other } else { self };
            return Self::normalized(1, nonzero.digits.clone(), nonzero.exp);
        }
        let exp = self.exp.min(other.exp);
        let align = |d: &Self| -> Option<String> {
            let pad = usize::try_from(d.exp.checked_sub(exp)?).ok()?;
            if d.digits.len().checked_add(pad)? > 4096 {
                return None;
            }
            Some(format!("{}{}", d.digits, "0".repeat(pad)))
        };
        let (a, b) = (align(self)?, align(other)?);
        let (mut x, mut y) = (a.clone(), b.clone());
        while !y.trim_start_matches('0').is_empty() {
            let r = rem_magnitude(&x, &y);
            x = y;
            y = r;
        }
        if !lcm {
            return Self::normalized(1, x, exp);
        }
        // LCM = (a / gcd) * b on the aligned integers; the
        // division is exact, so div_int's truncation is exact.
        let q = Self::normalized(1, a, 0)?.div_int(&Self::normalized(1, x, 0)?)?;
        let product = q.mul(&Self::normalized(1, b, 0)?)?;
        Self::normalized(1, product.digits, exp)
    }

    /// Exact power for an integer exponent (PG numeric
    /// POWER with an integer exponent): exponentiation by
    /// squaring over `mul`, so POWER(9007199254740993, 2)
    /// keeps every digit. A fractional exponent is `None`
    /// (unknown): PG numeric computes it approximately via
    /// exp/ln, and an approximate value must not decide a
    /// filter. A negative exponent is the exact reciprocal
    /// when it terminates in decimal (POWER(2, -2)=0.25,
    /// POWER(0.5, -1)=2) and `None` when it does not
    /// (POWER(3, -1)); zero to a negative power is `None`
    /// (PG errors). POWER(x, 0)=1 including POWER(0, 0)=1,
    /// as in PG. Result digit growth is capped like the
    /// other arithmetic: past MAX_DIGITS the expression is
    /// unknown rather than a CPU/memory sink, except a
    /// power-of-ten base, which only scales the exponent.
    fn power(&self, exponent: &Self) -> Option<Self> {
        let n = exponent.to_i64()?;
        if n == 0 {
            return Self::parse("1");
        }
        if self.sign == 0 {
            return if n > 0 {
                Self::normalized(0, String::new(), 0)
            } else {
                None
            };
        }
        let mag = n.unsigned_abs();
        if self.digits == "1" {
            // (±10^exp)^n: sign by parity, exponent scales.
            let sign = if self.sign < 0 && mag % 2 == 1 { -1 } else { 1 };
            return Self::normalized(sign, "1".to_string(), self.exp.checked_mul(n)?);
        }
        // Result digits grow ~mag * digits; refuse past the
        // cap before doing any multiplication.
        if (self.digits.len() as u64).checked_mul(mag)? > Self::MAX_DIGITS as u64 {
            return None;
        }
        let mut result = Self::parse("1")?;
        let mut base = Self::normalized(self.sign, self.digits.clone(), self.exp)?;
        let mut e = mag;
        while e > 0 {
            if e % 2 == 1 {
                result = result.mul(&base)?;
            }
            e /= 2;
            if e > 0 {
                base = base.mul(&base)?;
            }
        }
        if n > 0 {
            return Some(result);
        }
        // Reciprocal of result = sign * (1/digits) * 10^-exp,
        // by long division of 1 by the digit string; only a
        // terminating quotient is exact. Digit cap matches
        // `rem`'s aligned-length cap.
        let divisor = &result.digits;
        let mut remainder = "1".to_string();
        let mut quotient = String::new();
        loop {
            if quotient.len() > 4096 {
                return None;
            }
            remainder.push('0');
            let mut digit = 0u8;
            while cmp_magnitude(&remainder, divisor) != std::cmp::Ordering::Less {
                remainder = sub_magnitude(&remainder, divisor);
                let trimmed = remainder.trim_start_matches('0');
                remainder = if trimmed.is_empty() {
                    "0".to_string()
                } else {
                    trimmed.to_string()
                };
                digit += 1;
            }
            quotient.push(char::from(b'0' + digit));
            if remainder == "0" {
                break;
            }
        }
        let exp = (-(quotient.len() as i64)).checked_sub(result.exp)?;
        Self::normalized(result.sign, quotient, exp)
    }

    /// Exact quotient when it terminates in decimal, else
    /// `None` (unknown): reduce the digit-string fraction by
    /// its GCD, then the reduced denominator must be of the
    /// form 2^a * 5^b — any other prime factor means the
    /// decimal expansion repeats (`1 / 3`, `1 / 6`), and PG
    /// numeric's rounded quotient must not decide a filter.
    /// The terminating quotient is numerator * 2^(k-a) *
    /// 5^(k-b) with k = max(a, b), scaled by 10^-k and the
    /// operand exponents. Operand digit length and k are
    /// capped like `rem`'s aligned length, past which the
    /// expression is unknown rather than a CPU sink; a zero
    /// divisor is `None` (PG errors).
    fn div_exact(&self, other: &Self) -> Option<Self> {
        if other.sign == 0 {
            return None;
        }
        if self.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        if self.digits.len() > 4096 || other.digits.len() > 4096 {
            return None;
        }
        let (mut x, mut y) = (self.digits.clone(), other.digits.clone());
        while !y.trim_start_matches('0').is_empty() {
            let r = rem_magnitude(&x, &y);
            x = y;
            y = r;
        }
        let gcd = Self::normalized(1, x, 0)?;
        let numerator = Self::normalized(1, self.digits.clone(), 0)?.div_int(&gcd)?;
        let mut denominator = Self::normalized(1, other.digits.clone(), 0)?
            .div_int(&gcd)?
            .digits;
        let mut counts = [0i64; 2];
        for (i, prime) in [2u32, 5].into_iter().enumerate() {
            loop {
                let (quotient, remainder) = div_small_magnitude(&denominator, prime);
                if remainder != 0 {
                    break;
                }
                denominator = quotient;
                counts[i] += 1;
                if counts[i] > 4096 {
                    return None;
                }
            }
        }
        if denominator != "1" {
            return None;
        }
        let k = counts[0].max(counts[1]);
        let mut digits: Vec<u8> = numerator.digits.bytes().map(|c| c - b'0').rev().collect();
        for (prime, times) in [(2u32, k - counts[0]), (5, k - counts[1])] {
            for _ in 0..times {
                let mut carry = 0u32;
                for d in digits.iter_mut() {
                    let v = *d as u32 * prime + carry;
                    *d = (v % 10) as u8;
                    carry = v / 10;
                }
                while carry > 0 {
                    digits.push((carry % 10) as u8);
                    carry /= 10;
                }
                if digits.len() > Self::MAX_DIGITS {
                    return None;
                }
            }
        }
        let text: String = digits.iter().rev().map(|d| char::from(b'0' + d)).collect();
        let exp = self.exp.checked_sub(other.exp)?.checked_sub(k)?;
        Self::normalized(self.sign * other.sign, text, exp)
    }

    /// Plain (non-exponent) rendering for concatenation, in the
    /// normalized form arithmetic already uses (trailing zeros
    /// stripped, so `(1.50 + 0) || ''` is `1.5`, where PG numeric
    /// would keep the scale). `None` past the digit cap, so a
    /// huge exponent cannot force an unbounded string.
    fn to_plain_string(&self) -> Option<String> {
        if self.sign == 0 {
            return Some("0".to_string());
        }
        let digits = self.digits.len() as i64;
        let total = digits.checked_add(self.exp.abs())?;
        if total > Self::MAX_DIGITS as i64 {
            return None;
        }
        let mut out = String::new();
        if self.sign < 0 {
            out.push('-');
        }
        if self.exp >= 0 {
            out.push_str(&self.digits);
            out.extend(std::iter::repeat_n('0', self.exp as usize));
        } else if digits + self.exp > 0 {
            let point = (digits + self.exp) as usize;
            out.push_str(&self.digits[..point]);
            out.push('.');
            out.push_str(&self.digits[point..]);
        } else {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-(digits + self.exp)) as usize));
            out.push_str(&self.digits);
        }
        Some(out)
    }

    fn add(&self, other: &Self) -> Option<Self> {
        if self.sign == 0 {
            return Self::normalized(other.sign, other.digits.clone(), other.exp);
        }
        if other.sign == 0 {
            return Self::normalized(self.sign, self.digits.clone(), self.exp);
        }
        // Align exponents by padding the coarser side with zeros.
        let exp = self.exp.min(other.exp);
        let scale = |d: &Self| -> Option<String> {
            let pad = usize::try_from(d.exp.checked_sub(exp)?).ok()?;
            if d.digits.len().checked_add(pad)? > Self::MAX_DIGITS {
                return None;
            }
            Some(format!("{}{}", d.digits, "0".repeat(pad)))
        };
        let (a, b) = (scale(self)?, scale(other)?);
        let (sign, digits) = if self.sign == other.sign {
            (self.sign, add_magnitude(&a, &b))
        } else {
            match cmp_magnitude(&a, &b) {
                std::cmp::Ordering::Equal => return Self::normalized(0, String::new(), 0),
                std::cmp::Ordering::Greater => (self.sign, sub_magnitude(&a, &b)),
                std::cmp::Ordering::Less => (other.sign, sub_magnitude(&b, &a)),
            }
        };
        Self::normalized(sign, digits, exp)
    }

    fn mul(&self, other: &Self) -> Option<Self> {
        if self.sign == 0 || other.sign == 0 {
            return Self::normalized(0, String::new(), 0);
        }
        if self.digits.len().checked_add(other.digits.len())? > Self::MAX_DIGITS {
            return None;
        }
        let a: Vec<u32> = self.digits.bytes().map(|c| u32::from(c - b'0')).collect();
        let b: Vec<u32> = other.digits.bytes().map(|c| u32::from(c - b'0')).collect();
        let mut out = vec![0u32; a.len() + b.len()];
        for (i, x) in a.iter().enumerate() {
            for (j, y) in b.iter().enumerate() {
                out[i + j + 1] += x * y;
            }
        }
        for i in (1..out.len()).rev() {
            out[i - 1] += out[i] / 10;
            out[i] %= 10;
        }
        let digits: String = out.iter().map(|d| char::from(b'0' + *d as u8)).collect();
        Self::normalized(
            self.sign * other.sign,
            digits,
            self.exp.checked_add(other.exp)?,
        )
    }
}

/// Divide a magnitude digit string by a small integer,
/// returning (quotient digit string, remainder).
fn div_small_magnitude(a: &str, d: u32) -> (String, u32) {
    let mut quotient = String::new();
    let mut remainder = 0u32;
    for digit in a.bytes() {
        let cur = remainder * 10 + u32::from(digit - b'0');
        let q = cur / d;
        remainder = cur % d;
        if !quotient.is_empty() || q > 0 {
            quotient.push(char::from(b'0' + q as u8));
        }
    }
    if quotient.is_empty() {
        quotient.push('0');
    }
    (quotient, remainder)
}

/// Remainder of two magnitude digit strings (`b` nonzero),
/// by the same long division as `Decimal::rem`.
fn rem_magnitude(a: &str, b: &str) -> String {
    let mut cur = String::new();
    for digit in a.bytes() {
        cur.push(char::from(digit));
        let trimmed = cur.trim_start_matches('0');
        cur = if trimmed.is_empty() {
            "0".to_string()
        } else {
            trimmed.to_string()
        };
        while cmp_magnitude(&cur, b) != std::cmp::Ordering::Less {
            cur = sub_magnitude(&cur, b);
            let trimmed = cur.trim_start_matches('0');
            cur = if trimmed.is_empty() {
                "0".to_string()
            } else {
                trimmed.to_string()
            };
        }
    }
    cur
}

/// Compare two digit strings as magnitudes (no sign, no point).
fn cmp_magnitude(a: &str, b: &str) -> std::cmp::Ordering {
    let (a, b) = (a.trim_start_matches('0'), b.trim_start_matches('0'));
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

fn add_magnitude(a: &str, b: &str) -> String {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut out = Vec::with_capacity(a.len().max(b.len()) + 1);
    let (mut i, mut j, mut carry) = (a.len(), b.len(), 0u8);
    while i > 0 || j > 0 || carry > 0 {
        let da = if i > 0 {
            i -= 1;
            a[i] - b'0'
        } else {
            0
        };
        let db = if j > 0 {
            j -= 1;
            b[j] - b'0'
        } else {
            0
        };
        let sum = da + db + carry;
        out.push(b'0' + sum % 10);
        carry = sum / 10;
    }
    out.reverse();
    String::from_utf8(out).expect("digit bytes")
}

/// `a - b` for magnitudes with `a >= b`.
fn sub_magnitude(a: &str, b: &str) -> String {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut out = Vec::with_capacity(a.len());
    let (mut i, mut j, mut borrow) = (a.len(), b.len(), 0i16);
    while i > 0 {
        i -= 1;
        let db = if j > 0 {
            j -= 1;
            i16::from(b[j] - b'0')
        } else {
            0
        };
        let mut d = i16::from(a[i] - b'0') - db - borrow;
        if d < 0 {
            d += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out.push(b'0' + d as u8);
    }
    out.reverse();
    String::from_utf8(out).expect("digit bytes")
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match self.sign.cmp(&other.sign) {
            Ordering::Equal => {}
            ord => return ord,
        }
        if self.sign == 0 {
            return Ordering::Equal;
        }
        // Position of the decimal point relative to the digit string:
        // the larger magnitude has the larger point position.
        let point = |d: &Self| d.digits.len() as i64 + d.exp;
        let magnitude = point(self).cmp(&point(other)).then_with(|| {
            let len = self.digits.len().max(other.digits.len());
            let pad = |d: &Self| format!("{:0<len$}", d.digits);
            pad(self).cmp(&pad(other))
        });
        if self.sign < 0 {
            magnitude.reverse()
        } else {
            magnitude
        }
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// A PostgreSQL numeric value including the float/numeric special
/// values, ordered the way PostgreSQL orders them — which is not IEEE:
/// `NaN` is greater than every non-NaN value and equal to itself, so
/// `x = 'NaN'` can match and sorting is total. Variant order is the
/// sort order: `-Infinity` < finite < `Infinity` < `NaN`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PgNumber {
    NegInfinity,
    Finite(Decimal),
    Infinity,
    NaN,
}

impl PgNumber {
    fn parse(text: &str) -> Option<Self> {
        // PG text output spells these `NaN` / `Infinity` /
        // `-Infinity`; its input parser also accepts `inf` forms
        // case-insensitively, and a filter literal may use either.
        match text.trim().to_ascii_lowercase().as_str() {
            "nan" => Some(Self::NaN),
            "infinity" | "+infinity" | "inf" | "+inf" => Some(Self::Infinity),
            "-infinity" | "-inf" => Some(Self::NegInfinity),
            _ => Decimal::parse(text).map(Self::Finite),
        }
    }
}

fn apply(op: Operator, ord: std::cmp::Ordering) -> bool {
    use std::cmp::Ordering;
    match op {
        Operator::Eq => ord == Ordering::Equal,
        Operator::Neq => ord != Ordering::Equal,
        Operator::Gt => ord == Ordering::Greater,
        Operator::Lt => ord == Ordering::Less,
        Operator::Ge => ord != Ordering::Less,
        Operator::Le => ord != Ordering::Greater,
    }
}

fn apply_str(op: Operator, a: &str, b: &str) -> bool {
    apply(op, a.cmp(b))
}

fn parse_pg_bool(text: &str) -> Option<bool> {
    match text {
        "t" | "true" => Some(true),
        "f" | "false" => Some(false),
        _ => None,
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Tokenizer
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Number(String),
    Eq,
    Neq,
    Gt,
    Lt,
    Ge,
    Le,
    And,
    Or,
    Not,
    Is,
    In,
    Like,
    Ilike,
    Escape,
    Between,
    Symmetric,
    Asymmetric,
    Distinct,
    From,
    Unknown,
    IsNull,
    NotNull,
    Comma,
    Null,
    Bool(bool),
    LParen,
    RParen,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Caret,
    Concat,
    StartsWithOp,
    Case,
    When,
    Then,
    Else,
    End,
}

struct Lexer<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            chars: input.chars().peekable(),
        }
    }

    fn skip_ws(&mut self) {
        while self.chars.peek().is_some_and(|c| c.is_ascii_whitespace()) {
            self.chars.next();
        }
    }

    fn next_token(&mut self) -> Result<Option<Token>> {
        self.skip_ws();
        match self.chars.peek() {
            None => Ok(None),
            Some('(') => {
                self.chars.next();
                Ok(Some(Token::LParen))
            }
            Some(')') => {
                self.chars.next();
                Ok(Some(Token::RParen))
            }
            Some(',') => {
                self.chars.next();
                Ok(Some(Token::Comma))
            }
            Some('\'') => Ok(Some(self.lex_string()?)),
            Some('=') => {
                self.chars.next();
                Ok(Some(Token::Eq))
            }
            Some('!') => {
                self.chars.next();
                match self.chars.peek() {
                    Some('=') => {
                        self.chars.next();
                        Ok(Some(Token::Neq))
                    }
                    _ => bail!("expected '=' after '!'"),
                }
            }
            Some('<') => {
                self.chars.next();
                match self.chars.peek() {
                    Some('=') => {
                        self.chars.next();
                        Ok(Some(Token::Le))
                    }
                    Some('>') => {
                        self.chars.next();
                        Ok(Some(Token::Neq))
                    }
                    _ => Ok(Some(Token::Lt)),
                }
            }
            Some('>') => {
                self.chars.next();
                match self.chars.peek() {
                    Some('=') => {
                        self.chars.next();
                        Ok(Some(Token::Ge))
                    }
                    _ => Ok(Some(Token::Gt)),
                }
            }
            // `+`/`-`/`*` are arithmetic operators (and unary
            // signs); the parser folds a sign into a following
            // numeric literal, so `col > -5` and `col > b + 1`
            // both work without adjacency rules.
            Some('+') => {
                self.chars.next();
                Ok(Some(Token::Plus))
            }
            Some('-') => {
                self.chars.next();
                Ok(Some(Token::Minus))
            }
            Some('*') => {
                self.chars.next();
                Ok(Some(Token::Star))
            }
            Some('/') => {
                self.chars.next();
                Ok(Some(Token::Slash))
            }
            Some('%') => {
                self.chars.next();
                Ok(Some(Token::Percent))
            }
            Some('|') => {
                self.chars.next();
                match self.chars.peek() {
                    Some('|') => {
                        self.chars.next();
                        Ok(Some(Token::Concat))
                    }
                    _ => bail!("expected '||' for string concatenation"),
                }
            }
            // `^@` is starts-with; a bare `^` is PG's
            // exponentiation operator.
            Some('^') => {
                self.chars.next();
                match self.chars.peek() {
                    Some('@') => {
                        self.chars.next();
                        Ok(Some(Token::StartsWithOp))
                    }
                    _ => Ok(Some(Token::Caret)),
                }
            }
            Some('.') => {
                if self
                    .chars
                    .clone()
                    .nth(1)
                    .is_some_and(|c| c.is_ascii_digit())
                {
                    Ok(Some(Token::Number(self.lex_number()?)))
                } else {
                    bail!("unexpected '.' in filter expression")
                }
            }
            Some(c) if c.is_ascii_digit() => Ok(Some(Token::Number(self.lex_number()?))),
            Some(c) if c.is_alphanumeric() || *c == '_' => Ok(Some(self.lex_word()?)),
            Some(c) => bail!("unexpected character '{c}' in filter expression"),
        }
    }

    fn lex_string(&mut self) -> Result<Token> {
        self.chars.next();
        let mut s = String::new();
        loop {
            match self.chars.next() {
                Some('\'') => {
                    if self.chars.peek() == Some(&'\'') {
                        self.chars.next();
                        s.push('\'');
                    } else {
                        return Ok(Token::Str(s));
                    }
                }
                Some(c) => s.push(c),
                None => bail!("unterminated string literal"),
            }
        }
    }

    /// Consume a run of digits into `s`. PostgreSQL 16+ allows
    /// underscores between digits in numeric literals (`1_000`,
    /// `1.618_034`, `1e1_0`) for readability; they are stripped so
    /// exact-decimal comparison sees the plain value. An underscore
    /// anywhere else (leading, trailing, doubled, next to `.`/`e`/
    /// a sign) is a parse error, matching PostgreSQL.
    fn lex_digits(&mut self, s: &mut String) -> Result<()> {
        while let Some(c) = self.chars.peek() {
            if c.is_ascii_digit() {
                s.push(self.chars.next().unwrap());
            } else if *c == '_' {
                let prev_digit = s.chars().last().is_some_and(|p| p.is_ascii_digit());
                let mut lookahead = self.chars.clone();
                lookahead.next();
                let next_digit = lookahead.next().is_some_and(|n| n.is_ascii_digit());
                if !prev_digit || !next_digit {
                    bail!("invalid number literal: '_' must be between digits");
                }
                self.chars.next();
            } else {
                break;
            }
        }
        Ok(())
    }

    /// PostgreSQL 16+ non-decimal integer literals (`0xFFFF`,
    /// `0o755`, `0b1001`), converted to exact decimal text so the
    /// usual comparison path applies at any magnitude. Underscores
    /// may precede each digit (`0o_1_755`, `0xFFFF_FFFF`) but never
    /// trail or double, matching PostgreSQL's grammar.
    fn lex_radix_number(&mut self, sign: &str, radix: u32) -> Result<String> {
        self.chars.next(); // '0'
        self.chars.next(); // radix prefix
                           // Little-endian base-10 digits, multiplied by `radix` per
                           // input digit; capped so a hostile literal cannot make the
                           // quadratic conversion unbounded.
        let mut dec: Vec<u8> = vec![0];
        let mut digits = 0usize;
        loop {
            if matches!(self.chars.peek(), Some('_')) {
                self.chars.next();
                if !self.chars.peek().is_some_and(|c| c.is_digit(radix)) {
                    bail!("invalid number literal: '_' must be between digits");
                }
            }
            let Some(d) = self.chars.peek().and_then(|c| c.to_digit(radix)) else {
                break;
            };
            self.chars.next();
            digits += 1;
            if digits > 4096 {
                bail!("invalid number literal: too many digits");
            }
            let mut carry = d;
            for slot in &mut dec {
                let total = u32::from(*slot) * radix + carry;
                *slot = (total % 10) as u8;
                carry = total / 10;
            }
            while carry > 0 {
                dec.push((carry % 10) as u8);
                carry /= 10;
            }
        }
        if digits == 0 {
            bail!("invalid number literal: radix prefix with no digits");
        }
        if matches!(self.chars.peek(), Some(c) if c.is_alphanumeric() || *c == '_' || *c == '.') {
            bail!("invalid number literal: bad digit for radix {radix}");
        }
        let text: String = dec.iter().rev().map(|d| char::from(b'0' + d)).collect();
        Ok(format!("{sign}{text}"))
    }

    fn lex_number(&mut self) -> Result<String> {
        let mut s = String::new();
        if matches!(self.chars.peek(), Some('+' | '-')) {
            s.push(self.chars.next().unwrap());
        }
        // Non-decimal integer literal: `0` immediately followed by
        // a radix prefix. (`0.5`/`0e3` stay decimal below.)
        let mut lookahead = self.chars.clone();
        if lookahead.next() == Some('0') {
            let radix = match lookahead.next() {
                Some('x' | 'X') => Some(16),
                Some('o' | 'O') => Some(8),
                Some('b' | 'B') => Some(2),
                _ => None,
            };
            if let Some(radix) = radix {
                return self.lex_radix_number(&s, radix);
            }
        }
        self.lex_digits(&mut s)?;
        if matches!(self.chars.peek(), Some('.')) {
            s.push(self.chars.next().unwrap());
            self.lex_digits(&mut s)?;
        }
        // Exponent form (`1e308`, `1.5e-3`): SQL numeric literals and
        // PG float text both use it; without this the `e…` lexed as a
        // trailing identifier and the filter failed to parse.
        if matches!(self.chars.peek(), Some('e' | 'E')) {
            s.push(self.chars.next().unwrap());
            if matches!(self.chars.peek(), Some('+' | '-')) {
                s.push(self.chars.next().unwrap());
            }
            self.lex_digits(&mut s)?;
        }
        // Keep the literal text (exact decimal comparison); only
        // validate that it is a number at all.
        Decimal::parse(&s).with_context(|| format!("invalid number literal '{s}'"))?;
        Ok(s)
    }

    fn lex_word(&mut self) -> Result<Token> {
        let mut s = String::new();
        while let Some(c) = self.chars.peek() {
            if c.is_alphanumeric() || *c == '_' {
                s.push(self.chars.next().unwrap());
            } else {
                break;
            }
        }
        Ok(match s.to_uppercase().as_str() {
            "AND" => Token::And,
            "OR" => Token::Or,
            "NOT" => Token::Not,
            "IS" => Token::Is,
            "IN" => Token::In,
            "LIKE" => Token::Like,
            "ILIKE" => Token::Ilike,
            "ESCAPE" => Token::Escape,
            "BETWEEN" => Token::Between,
            // PG reserved keywords; only valid directly after
            // BETWEEN, so they cannot be bare column names in
            // PG either.
            "SYMMETRIC" => Token::Symmetric,
            "ASYMMETRIC" => Token::Asymmetric,
            "DISTINCT" => Token::Distinct,
            "FROM" => Token::From,
            "UNKNOWN" => Token::Unknown,
            // PG postfix null tests; both are reserved
            // keywords there, so they cannot be bare column
            // names in PG either.
            "ISNULL" => Token::IsNull,
            "NOTNULL" => Token::NotNull,
            "NULL" => Token::Null,
            "CASE" => Token::Case,
            "WHEN" => Token::When,
            "THEN" => Token::Then,
            "ELSE" => Token::Else,
            "END" => Token::End,
            "TRUE" => Token::Bool(true),
            "FALSE" => Token::Bool(false),
            _ => Token::Ident(s),
        })
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Parser
// ─────────────────────────────────────────────────────────────────────────────

type BinaryOp = fn(FilterExpr, FilterExpr) -> FilterExpr;

fn binary_precedence(tok: &Token) -> Option<(u8, BinaryOp)> {
    match tok {
        Token::Or => Some((1, |a, b| FilterExpr::Or(Box::new(a), Box::new(b)))),
        Token::And => Some((2, |a, b| FilterExpr::And(Box::new(a), Box::new(b)))),
        _ => None,
    }
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn parse(&mut self) -> Result<FilterExpr> {
        if self.tokens.is_empty() {
            bail!("empty filter expression");
        }
        let expr = self.parse_binary(1)?;
        if let Some(tok) = self.peek() {
            bail!(
                "unexpected trailing {} after filter expression",
                token_desc(Some(tok))
            );
        }
        Ok(expr)
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn parse_binary(&mut self, min_prec: u8) -> Result<FilterExpr> {
        let mut lhs = self.parse_primary()?;
        while let Some((prec, combine)) = self.peek().and_then(binary_precedence) {
            if prec < min_prec {
                break;
            }
            self.pos += 1;
            let rhs = self.parse_binary(prec + 1)?;
            lhs = combine(lhs, rhs);
        }
        Ok(lhs)
    }

    fn parse_primary(&mut self) -> Result<FilterExpr> {
        match self.peek() {
            Some(Token::Not) => {
                self.pos += 1;
                Ok(FilterExpr::Not(Box::new(self.parse_primary()?)))
            }
            Some(Token::LParen) => {
                // Ambiguous: `(active AND …)` is a parenthesized
                // boolean expression, `(qty + 1) * price > 100` a
                // parenthesized arithmetic left-hand side. Try the
                // boolean reading first; if it fails, or a
                // comparison continuation follows the ')', rewind
                // and read a value-led comparison instead.
                let start = self.pos;
                self.pos += 1;
                let boolean = self.parse_binary(1).and_then(|inner| match self.next() {
                    Some(Token::RParen) => Ok(inner),
                    _ => bail!("expected ')' to close parenthesized expression"),
                });
                let continuation = matches!(
                    self.peek(),
                    Some(
                        Token::Eq
                            | Token::Neq
                            | Token::Gt
                            | Token::Lt
                            | Token::Ge
                            | Token::Le
                            | Token::Plus
                            | Token::Minus
                            | Token::Star
                            | Token::Slash
                            | Token::Percent
                            | Token::Caret
                            | Token::Concat
                            | Token::StartsWithOp
                            | Token::Is
                            | Token::IsNull
                            | Token::NotNull
                            | Token::In
                            | Token::Between
                            | Token::Like
                            | Token::Ilike
                            | Token::Not
                    )
                );
                match boolean {
                    Ok(inner) if !continuation => Ok(inner),
                    boolean => {
                        self.pos = start;
                        match self.parse_value_comparison() {
                            Ok(expr) => Ok(expr),
                            Err(_) => boolean,
                        }
                    }
                }
            }
            Some(Token::Ident(_)) => self.parse_comparison(),
            // A literal- or sign-led left-hand side: `100 < total`,
            // `'active' = status`, `-qty < 0`.
            Some(
                Token::Number(_)
                | Token::Str(_)
                | Token::Bool(_)
                | Token::Null
                | Token::Plus
                | Token::Minus
                | Token::Case,
            ) => self.parse_value_comparison(),
            tok => bail!(
                "expected a column comparison or '(' at the start of an expression, found {}",
                token_desc(tok)
            ),
        }
    }

    fn parse_comparison(&mut self) -> Result<FilterExpr> {
        // `qty * price > 100`: a column followed by an arithmetic
        // operator starts a value-led comparison, not a plain
        // column comparison.
        if matches!(
            self.tokens.get(self.pos + 1),
            Some(
                Token::Plus
                    | Token::Minus
                    | Token::Star
                    | Token::Slash
                    | Token::Percent
                    | Token::Caret
                    | Token::Concat
                    | Token::StartsWithOp
            )
        ) {
            return self.parse_value_comparison();
        }
        // `COALESCE(nickname, name) = 'Ada'`: a function-led
        // left-hand side. Without the '(' these stay plain column
        // names, so a column called `coalesce` keeps working.
        if let (Some(Token::Ident(name)), Some(Token::LParen)) =
            (self.tokens.get(self.pos), self.tokens.get(self.pos + 1))
        {
            if name.eq_ignore_ascii_case("coalesce")
                || name.eq_ignore_ascii_case("nullif")
                || is_num_func(name)
                || is_slice_func(name)
                || name.eq_ignore_ascii_case("replace")
                || name.eq_ignore_ascii_case("translate")
                || name.eq_ignore_ascii_case("chr")
                || name.eq_ignore_ascii_case("split_part")
                || name.eq_ignore_ascii_case("position")
                || name.eq_ignore_ascii_case("strpos")
                || name.eq_ignore_ascii_case("repeat")
                || name.eq_ignore_ascii_case("lpad")
                || name.eq_ignore_ascii_case("rpad")
                || name.eq_ignore_ascii_case("starts_with")
                || name.eq_ignore_ascii_case("concat")
                || name.eq_ignore_ascii_case("concat_ws")
                || name.eq_ignore_ascii_case("trim")
                || name.eq_ignore_ascii_case("btrim")
                || name.eq_ignore_ascii_case("ltrim")
                || name.eq_ignore_ascii_case("rtrim")
                || name.eq_ignore_ascii_case("overlay")
                || name.eq_ignore_ascii_case("format")
                || name.eq_ignore_ascii_case("greatest")
                || name.eq_ignore_ascii_case("least")
                || TextFunc::from_name(name).is_some()
            {
                return self.parse_value_comparison();
            }
        }
        let col = match self.next() {
            Some(Token::Ident(c)) => c,
            _ => bail!("expected a column name"),
        };
        match self.peek() {
            // PG postfix forms: `col ISNULL` is `col IS NULL`,
            // `col NOTNULL` is `col IS NOT NULL`.
            Some(Token::IsNull) => {
                self.pos += 1;
                Ok(FilterExpr::IsNull(col))
            }
            Some(Token::NotNull) => {
                self.pos += 1;
                Ok(FilterExpr::IsNotNull(col))
            }
            Some(Token::Is) => {
                self.pos += 1;
                let negated = matches!(self.peek(), Some(Token::Not));
                if negated {
                    self.pos += 1;
                }
                match self.next() {
                    Some(Token::Null) => Ok(if negated {
                        FilterExpr::IsNotNull(col)
                    } else {
                        FilterExpr::IsNull(col)
                    }),
                    Some(Token::Bool(value)) => Ok(FilterExpr::IsBool {
                        col,
                        value,
                        negated,
                    }),
                    // PG boolean test: `IS UNKNOWN` holds exactly
                    // when the cell is neither TRUE nor FALSE
                    // (NULL/missing/non-boolean here), and never
                    // yields unknown itself. Desugaring to the
                    // IS TRUE/FALSE pair keeps one semantics.
                    Some(Token::Unknown) => {
                        let known = FilterExpr::Or(
                            Box::new(FilterExpr::IsBool {
                                col: col.clone(),
                                value: true,
                                negated: false,
                            }),
                            Box::new(FilterExpr::IsBool {
                                col,
                                value: false,
                                negated: false,
                            }),
                        );
                        Ok(if negated {
                            known
                        } else {
                            FilterExpr::Not(Box::new(known))
                        })
                    }
                    Some(Token::Distinct) => {
                        match self.next() {
                            Some(Token::From) => {}
                            other => bail!(
                                "expected FROM after IS{} DISTINCT, found {}",
                                if negated { " NOT" } else { "" },
                                token_desc(other.as_ref())
                            ),
                        }
                        let val = self.parse_literal()?;
                        Ok(FilterExpr::Distinct {
                            lhs: Value::Col(col),
                            val,
                            negated,
                        })
                    }
                    other => bail!(
                        "expected NULL, TRUE, FALSE, UNKNOWN, or DISTINCT FROM after IS{}, found {}",
                        if negated { " NOT" } else { "" },
                        token_desc(other.as_ref())
                    ),
                }
            }
            Some(Token::In) => {
                self.pos += 1;
                self.parse_in_list(Value::Col(col), false)
            }
            Some(Token::Between) => {
                self.pos += 1;
                self.parse_between(Value::Col(col), false)
            }
            Some(Token::Like) => {
                self.pos += 1;
                self.parse_like(Value::Col(col), false, false)
            }
            Some(Token::Ilike) => {
                self.pos += 1;
                self.parse_like(Value::Col(col), true, false)
            }
            Some(Token::Not) => {
                self.pos += 1;
                match self.next() {
                    Some(Token::In) => self.parse_in_list(Value::Col(col), true),
                    Some(Token::Between) => self.parse_between(Value::Col(col), true),
                    Some(Token::Like) => self.parse_like(Value::Col(col), false, true),
                    Some(Token::Ilike) => self.parse_like(Value::Col(col), true, true),
                    other => bail!(
                        "expected IN, BETWEEN, LIKE, or ILIKE after NOT following column '{col}', found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            Some(
                tok @ (Token::Eq | Token::Neq | Token::Gt | Token::Lt | Token::Ge | Token::Le),
            ) => {
                let op = match tok {
                    Token::Eq => Operator::Eq,
                    Token::Neq => Operator::Neq,
                    Token::Gt => Operator::Gt,
                    Token::Lt => Operator::Lt,
                    Token::Ge => Operator::Ge,
                    Token::Le => Operator::Le,
                    _ => unreachable!(),
                };
                self.pos += 1;
                let val = self.parse_literal()?;
                Ok(FilterExpr::Compare {
                    lhs: Value::Col(col),
                    op,
                    val,
                })
            }
            // Bare boolean column predicate: `active`,
            // `active AND …`, `(active)`. Anything else after the
            // column is still a parse error.
            None | Some(Token::And | Token::Or | Token::RParen | Token::Then) => {
                Ok(FilterExpr::BoolCol(col))
            }
            _ => bail!(
                "expected a comparison operator, IS, [NOT] IN, [NOT] BETWEEN, or [NOT] LIKE/ILIKE after column '{col}', found {}",
                token_desc(self.peek())
            ),
        }
    }

    /// A value-led comparison: the left-hand side is a literal
    /// or an arithmetic expression (`qty * price > 100`,
    /// `100 < total`, `(a + b) IS NULL`). Supports the comparison
    /// operators, `IS [NOT] NULL` (desugared to null-safe
    /// distinct-from, which is exactly its semantics),
    /// `IS [NOT] DISTINCT FROM`, and `[NOT] IN` / `[NOT] BETWEEN`.
    /// `LIKE`/`ILIKE` accept a text left-hand side (concatenation,
    /// CASE/COALESCE/NULLIF, string literal, parenthesized column);
    /// on an arithmetic/numeric/boolean/NULL left-hand side they
    /// are type errors in PG and parse errors here. The boolean
    /// tests stay column-only.
    fn parse_value_comparison(&mut self) -> Result<FilterExpr> {
        let lhs = self.parse_literal()?;
        match self.peek() {
            // PG postfix forms, desugared like `IS [NOT] NULL`.
            Some(Token::IsNull) => {
                self.pos += 1;
                Ok(FilterExpr::Distinct {
                    lhs,
                    val: Value::Null,
                    negated: true,
                })
            }
            Some(Token::NotNull) => {
                self.pos += 1;
                Ok(FilterExpr::Distinct {
                    lhs,
                    val: Value::Null,
                    negated: false,
                })
            }
            Some(
                tok @ (Token::Eq | Token::Neq | Token::Gt | Token::Lt | Token::Ge | Token::Le),
            ) => {
                let op = match tok {
                    Token::Eq => Operator::Eq,
                    Token::Neq => Operator::Neq,
                    Token::Gt => Operator::Gt,
                    Token::Lt => Operator::Lt,
                    Token::Ge => Operator::Ge,
                    Token::Le => Operator::Le,
                    _ => unreachable!(),
                };
                self.pos += 1;
                let val = self.parse_literal()?;
                Ok(FilterExpr::Compare { lhs, op, val })
            }
            Some(Token::Is) => {
                self.pos += 1;
                let negated = matches!(self.peek(), Some(Token::Not));
                if negated {
                    self.pos += 1;
                }
                match self.next() {
                    // `x IS NULL` is `x IS NOT DISTINCT FROM NULL`;
                    // `x IS NOT NULL` is `x IS DISTINCT FROM NULL`.
                    Some(Token::Null) => Ok(FilterExpr::Distinct {
                        lhs,
                        val: Value::Null,
                        negated: !negated,
                    }),
                    Some(Token::Distinct) => {
                        match self.next() {
                            Some(Token::From) => {}
                            other => bail!(
                                "expected FROM after IS{} DISTINCT, found {}",
                                if negated { " NOT" } else { "" },
                                token_desc(other.as_ref())
                            ),
                        }
                        let val = self.parse_literal()?;
                        Ok(FilterExpr::Distinct { lhs, val, negated })
                    }
                    other => bail!(
                        "expected NULL or DISTINCT FROM after IS{} following a value expression, found {}",
                        if negated { " NOT" } else { "" },
                        token_desc(other.as_ref())
                    ),
                }
            }
            Some(Token::In) => {
                self.pos += 1;
                self.parse_in_list(lhs, false)
            }
            Some(Token::Between) => {
                self.pos += 1;
                self.parse_between(lhs, false)
            }
            Some(Token::Like) => {
                self.pos += 1;
                self.parse_like(lhs, false, false)
            }
            Some(Token::Ilike) => {
                self.pos += 1;
                self.parse_like(lhs, true, false)
            }
            Some(Token::Not) => {
                self.pos += 1;
                match self.next() {
                    Some(Token::In) => self.parse_in_list(lhs, true),
                    Some(Token::Between) => self.parse_between(lhs, true),
                    Some(Token::Like) => self.parse_like(lhs, false, true),
                    Some(Token::Ilike) => self.parse_like(lhs, true, true),
                    other => bail!(
                        "expected IN, BETWEEN, LIKE, or ILIKE after NOT following a value expression, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            // A bare CASE/COALESCE/NULLIF as a boolean predicate
            // (`CASE WHEN active THEN true ELSE false END`,
            // `COALESCE(active, false)`): `= true` keeps the
            // three-valued semantics — a NULL result is unknown,
            // never a match.
            None | Some(Token::And | Token::Or | Token::RParen | Token::Then)
                if matches!(
                    lhs,
                    Value::Case { .. }
                        | Value::Coalesce(_)
                        | Value::NullIf(..)
                        | Value::GreatestLeast { .. }
                        | Value::StartsWith { .. }
                ) =>
            {
                Ok(FilterExpr::Compare {
                    lhs,
                    op: Operator::Eq,
                    val: Value::Bool(true),
                })
            }
            _ => bail!(
                "expected a comparison operator, IS, [NOT] IN, [NOT] BETWEEN, or [NOT] LIKE/ILIKE after the value expression, found {}",
                token_desc(self.peek())
            ),
        }
    }

    /// `col [NOT] IN (value, …)`: desugared to an `OR` of equalities
    /// (negated for `NOT IN`). Kleene `OR` gives SQL's exact IN
    /// semantics for free: a match is true even with NULL in the list,
    /// no match with a NULL element (or NULL cell) is unknown, and
    /// `NOT IN` over a list containing NULL therefore never matches.
    fn parse_in_list(&mut self, lhs: Value, negated: bool) -> Result<FilterExpr> {
        match self.next() {
            Some(Token::LParen) => {}
            other => bail!(
                "expected '(' after {}IN, found {}",
                if negated { "NOT " } else { "" },
                token_desc(other.as_ref())
            ),
        }
        let mut expr: Option<FilterExpr> = None;
        loop {
            // parse_literal rejects ')' and ',', so an empty list and
            // a trailing comma are parse errors, as in SQL.
            let val = self.parse_literal()?;
            let eq = FilterExpr::Compare {
                lhs: lhs.clone(),
                op: Operator::Eq,
                val,
            };
            expr = Some(match expr {
                None => eq,
                Some(prev) => FilterExpr::Or(Box::new(prev), Box::new(eq)),
            });
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in IN list, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        let expr = expr.expect("IN list has at least one literal");
        Ok(if negated {
            FilterExpr::Not(Box::new(expr))
        } else {
            expr
        })
    }

    /// `col [NOT] BETWEEN [SYMMETRIC | ASYMMETRIC] low AND high`:
    /// desugared to `col >= low AND col <= high` (negated for
    /// `NOT BETWEEN`), so Kleene logic gives SQL's exact
    /// semantics: a NULL cell or a NULL bound that does not
    /// already decide the outcome is unknown, and `NOT BETWEEN`
    /// over a NULL cell still does not match. `SYMMETRIC` swaps
    /// the bounds into order first — PG defines it as
    /// `col >= LEAST(low, high) AND col <= GREATEST(low, high)`,
    /// so it desugars to exactly that (a NULL bound is therefore
    /// ignored by LEAST/GREATEST unless both are NULL, unlike
    /// the plain form); `ASYMMETRIC` is the plain form spelled
    /// out. The inner `AND` is consumed here, so a following
    /// `AND`/`OR` at expression level binds as usual. Bounds are
    /// literals or column references.
    fn parse_between(&mut self, lhs: Value, negated: bool) -> Result<FilterExpr> {
        let symmetric = match self.peek() {
            Some(Token::Symmetric) => {
                self.pos += 1;
                true
            }
            Some(Token::Asymmetric) => {
                self.pos += 1;
                false
            }
            _ => false,
        };
        let low = self.parse_literal()?;
        match self.next() {
            Some(Token::And) => {}
            other => bail!(
                "expected AND between the bounds of {}BETWEEN, found {}",
                if negated { "NOT " } else { "" },
                token_desc(other.as_ref())
            ),
        }
        let high = self.parse_literal()?;
        let (low, high) = if symmetric {
            (
                Value::GreatestLeast {
                    greatest: false,
                    args: vec![low.clone(), high.clone()],
                },
                Value::GreatestLeast {
                    greatest: true,
                    args: vec![low, high],
                },
            )
        } else {
            (low, high)
        };
        let expr = FilterExpr::And(
            Box::new(FilterExpr::Compare {
                lhs: lhs.clone(),
                op: Operator::Ge,
                val: low,
            }),
            Box::new(FilterExpr::Compare {
                lhs,
                op: Operator::Le,
                val: high,
            }),
        );
        Ok(if negated {
            FilterExpr::Not(Box::new(expr))
        } else {
            expr
        })
    }

    /// `value [NOT] LIKE/ILIKE 'pattern' [ESCAPE 'c']`. The pattern
    /// must be a string literal (a NULL pattern would be unknown for
    /// every row — write `IS NULL` for that intent). Default escape
    /// is `\` as in PG; `ESCAPE ''` disables escaping; a pattern
    /// ending in the escape character is a parse error here rather
    /// than PG's runtime error, since the pattern is a literal.
    fn parse_like(
        &mut self,
        lhs: Value,
        case_insensitive: bool,
        negated: bool,
    ) -> Result<FilterExpr> {
        // PG: LIKE needs text on the left. Arithmetic/numeric/
        // boolean/NULL literals are type errors there; reject at
        // parse time rather than rendering them as text. A
        // CASE/COALESCE/NULLIF result renders like concatenation
        // does, whatever branch is selected.
        if matches!(
            lhs,
            Value::Arith(_)
                | Value::Num(_)
                | Value::Bool(_)
                | Value::Null
                | Value::Func(
                    TextFunc::Length
                        | TextFunc::Ascii
                        | TextFunc::OctetLength
                        | TextFunc::BitLength,
                    _
                )
                | Value::Position { .. }
                | Value::StartsWith { .. }
        ) {
            bail!("LIKE/ILIKE needs a text value on its left-hand side");
        }
        let pattern = match self.next() {
            Some(Token::Str(s)) => s,
            other => bail!(
                "expected a string pattern after {}LIKE, found {}",
                if case_insensitive { "I" } else { "" },
                token_desc(other.as_ref())
            ),
        };
        let mut escape = Some('\\');
        if matches!(self.peek(), Some(Token::Escape)) {
            self.pos += 1;
            match self.next() {
                Some(Token::Str(s)) => {
                    let mut it = s.chars();
                    escape = match (it.next(), it.next()) {
                        (None, _) => None,
                        (Some(c), None) => Some(c),
                        _ => bail!("ESCAPE must be a single character or empty"),
                    };
                }
                other => bail!(
                    "expected a string after ESCAPE, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        if let Some(esc) = escape {
            let mut chars = pattern.chars();
            while let Some(c) = chars.next() {
                if c == esc && chars.next().is_none() {
                    bail!("LIKE pattern must not end with the escape character");
                }
            }
        }
        Ok(FilterExpr::Like {
            lhs,
            pattern,
            escape,
            case_insensitive,
            negated,
        })
    }

    /// A right-hand-side value: a literal, a column reference, or
    /// an arithmetic expression over numeric literals/columns
    /// (`qty * price + 1`). `*` binds tighter than `+`/`-`, unary
    /// signs fold into numeric literals (`col > -5`,
    /// `IN (-1, 2)`, `BETWEEN -5 AND -1` keep working), and
    /// parentheses group. A lone literal/column stays a plain
    /// `Value`, so existing semantics (string/boolean comparison)
    /// are untouched; arithmetic over a string/boolean/NULL
    /// literal is a parse error, as it is a type error in PG.
    fn parse_literal(&mut self) -> Result<Value> {
        // `||` binds looser than `+`/`-`/`*` (PG precedence), so
        // `'n=' || qty + 1` concatenates the sum.
        let mut acc = self.parse_concat_operand()?;
        while matches!(self.peek(), Some(Token::Concat)) {
            self.pos += 1;
            let rhs = self.parse_concat_operand()?;
            acc = Value::Concat(Box::new(acc), Box::new(rhs));
        }
        Ok(acc)
    }

    /// One `||` operand, optionally a starts-with test:
    /// `value ^@ prefix` is PG's operator form of
    /// `STARTS_WITH(value, prefix)` and desugars to the same
    /// node. `^@` binds looser than `+`/`-`/`*` and tighter
    /// than `||` (PG's "any other operator" precedence,
    /// verified against a real 16.16 server: `'abc' ^@ 'a'
    /// || 'b'` is `'trueb'`), so it is handled here, between
    /// the arithmetic and concatenation levels. Both operands
    /// must be text values: a numeric/boolean/arithmetic
    /// operand is a parse error, as `integer ^@ text` is an
    /// operator-does-not-exist error in PG; a NULL operand
    /// yields NULL, as in PG.
    fn parse_concat_operand(&mut self) -> Result<Value> {
        let lhs = self.parse_arith_expr()?;
        if !matches!(self.peek(), Some(Token::StartsWithOp)) {
            return Ok(lhs);
        }
        self.pos += 1;
        let rhs = self.parse_arith_expr()?;
        let non_text = |v: &Value| {
            matches!(
                v,
                Value::Num(_)
                    | Value::Bool(_)
                    | Value::Arith(_)
                    | Value::Func(
                        TextFunc::Length
                            | TextFunc::Ascii
                            | TextFunc::OctetLength
                            | TextFunc::BitLength,
                        _
                    )
                    | Value::Position { .. }
                    | Value::StartsWith { .. }
            )
        };
        if non_text(&lhs) || non_text(&rhs) {
            bail!("^@ needs text operands, as STARTS_WITH does");
        }
        Ok(Value::StartsWith {
            text: Box::new(lhs),
            prefix: Box::new(rhs),
        })
    }

    fn parse_arith_expr(&mut self) -> Result<Value> {
        let first = self.parse_arith_term()?;
        let mut acc = first;
        loop {
            let op = match self.peek() {
                Some(Token::Plus) => ArithOp::Add,
                Some(Token::Minus) => ArithOp::Sub,
                _ => break,
            };
            self.pos += 1;
            let rhs = self.parse_arith_term()?;
            acc = combine_arith(acc, op, rhs)?;
        }
        Ok(acc)
    }

    fn parse_arith_term(&mut self) -> Result<Value> {
        let mut acc = self.parse_arith_power()?;
        loop {
            let op = match self.peek() {
                Some(Token::Star) => ArithOp::Mul,
                Some(Token::Slash) => ArithOp::Div,
                Some(Token::Percent) => ArithOp::Mod,
                _ => break,
            };
            self.pos += 1;
            let rhs = self.parse_arith_power()?;
            acc = combine_arith(acc, op, rhs)?;
        }
        Ok(acc)
    }

    /// `base ^ exponent`: PG's exponentiation operator,
    /// desugared to the same node as `POWER(base, exponent)`
    /// (exact for an integer exponent; a fractional exponent,
    /// zero to a negative power, or a non-terminating
    /// reciprocal is unknown, as with `POWER`). `^` binds
    /// tighter than `*`/`/`/`%` and is left-associative, as
    /// in PG (`2 ^ 3 ^ 2` is `(2 ^ 3) ^ 2` = 64); a unary
    /// sign binds tighter still (`-2 ^ 2` is `(-2) ^ 2` = 4),
    /// because each operand is a factor.
    fn parse_arith_power(&mut self) -> Result<Value> {
        let mut acc = self.parse_arith_factor()?;
        while matches!(self.peek(), Some(Token::Caret)) {
            self.pos += 1;
            let rhs = self.parse_arith_factor()?;
            acc = combine_arith(acc, ArithOp::Pow, rhs)?;
        }
        Ok(acc)
    }

    fn parse_arith_factor(&mut self) -> Result<Value> {
        match self.peek() {
            Some(Token::Plus) => {
                self.pos += 1;
                self.parse_arith_factor()
            }
            Some(Token::Minus) => {
                self.pos += 1;
                match self.parse_arith_factor()? {
                    Value::Num(n) => Ok(Value::Num(match n.strip_prefix('-') {
                        Some(rest) => rest.to_string(),
                        None => format!("-{n}"),
                    })),
                    other => Ok(Value::Arith(Box::new(Arith::Neg(Box::new(arith_operand(
                        other,
                    )?))))),
                }
            }
            Some(Token::LParen) => {
                self.pos += 1;
                let inner = self.parse_literal()?;
                match self.next() {
                    Some(Token::RParen) => Ok(inner),
                    other => bail!(
                        "expected ')' to close parenthesized arithmetic expression, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            Some(Token::Case) => self.parse_case(),
            _ => {
                let tok = self.next();
                match tok {
                    Some(Token::Str(s)) => Ok(Value::Str(s)),
                    Some(Token::Number(n)) => Ok(Value::Num(n)),
                    Some(Token::Null) => Ok(Value::Null),
                    Some(Token::Bool(b)) => Ok(Value::Bool(b)),
                    // A bare identifier is a column reference, as
                    // in SQL: `updated_at > created_at`,
                    // `amount BETWEEN low AND high`,
                    // `a IS DISTINCT FROM b`. Reserved words stay
                    // reserved (they never lex as Ident).
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("coalesce")
                            || c.eq_ignore_ascii_case("nullif"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_coalesce_nullif(&c)
                    }
                    Some(Token::Ident(c))
                        if is_slice_func(&c) && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_slice_func(&c)
                    }
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("replace")
                            || c.eq_ignore_ascii_case("translate"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_replace_func(&c)
                    }
                    Some(Token::Ident(c))
                        if c.eq_ignore_ascii_case("chr")
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_chr_func()
                    }
                    Some(Token::Ident(c))
                        if c.eq_ignore_ascii_case("split_part")
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_split_part_func()
                    }
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("position")
                            || c.eq_ignore_ascii_case("strpos"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_position_func(&c)
                    }
                    Some(Token::Ident(c))
                        if c.eq_ignore_ascii_case("repeat")
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_repeat_func()
                    }
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("lpad")
                            || c.eq_ignore_ascii_case("rpad"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_pad_func(&c)
                    }
                    Some(Token::Ident(c))
                        if c.eq_ignore_ascii_case("starts_with")
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_starts_with_func()
                    }
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("concat")
                            || c.eq_ignore_ascii_case("concat_ws"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_concat_func(&c)
                    }
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("greatest")
                            || c.eq_ignore_ascii_case("least"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_greatest_least_func(&c)
                    }
                    Some(Token::Ident(c))
                        if c.eq_ignore_ascii_case("overlay")
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_overlay_func()
                    }
                    Some(Token::Ident(c))
                        if c.eq_ignore_ascii_case("format")
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_format_func()
                    }
                    Some(Token::Ident(c))
                        if (c.eq_ignore_ascii_case("trim")
                            || c.eq_ignore_ascii_case("btrim")
                            || c.eq_ignore_ascii_case("ltrim")
                            || c.eq_ignore_ascii_case("rtrim"))
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_trim_func(&c)
                    }
                    Some(Token::Ident(c))
                        if TextFunc::from_name(&c).is_some()
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_text_func(&c)
                    }
                    Some(Token::Ident(c))
                        if is_num_func(&c)
                            && matches!(self.peek(), Some(Token::LParen)) =>
                    {
                        self.parse_num_func(&c)
                    }
                    Some(Token::Ident(c)) => Ok(Value::Col(c)),
                    other => bail!(
                        "expected a string, number, boolean, NULL, or column name after the comparison operator, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
        }
    }
}

impl Parser {
    /// `CASE WHEN cond THEN value [WHEN …] [ELSE value] END`
    /// (searched) or `CASE operand WHEN value THEN value … END`
    /// (simple, desugared to `operand = value` branches — which
    /// also gives PG's NULL semantics for free: a NULL operand
    /// matches no `WHEN`, not even `WHEN NULL`). Branch values
    /// are full values (literals, columns, arithmetic,
    /// concatenations, nested CASE). `CASE`/`WHEN`/`THEN`/`ELSE`/
    /// `END` are reserved words, like the other keywords.
    fn parse_case(&mut self) -> Result<Value> {
        self.pos += 1; // CASE
        let operand = if matches!(self.peek(), Some(Token::When)) {
            None
        } else {
            Some(self.parse_literal()?)
        };
        let mut branches = Vec::new();
        while matches!(self.peek(), Some(Token::When)) {
            self.pos += 1;
            let cond = match &operand {
                Some(operand) => FilterExpr::Compare {
                    lhs: operand.clone(),
                    op: Operator::Eq,
                    val: self.parse_literal()?,
                },
                None => self.parse_binary(1)?,
            };
            match self.next() {
                Some(Token::Then) => {}
                other => bail!(
                    "expected THEN after WHEN in CASE expression, found {}",
                    token_desc(other.as_ref())
                ),
            }
            let val = self.parse_literal()?;
            branches.push((cond, val));
        }
        if branches.is_empty() {
            bail!("CASE expression needs at least one WHEN");
        }
        let otherwise = if matches!(self.peek(), Some(Token::Else)) {
            self.pos += 1;
            Some(Box::new(self.parse_literal()?))
        } else {
            None
        };
        match self.next() {
            Some(Token::End) => Ok(Value::Case {
                branches,
                otherwise,
            }),
            other => bail!(
                "expected END to close CASE expression, found {}",
                token_desc(other.as_ref())
            ),
        }
    }

    /// `COALESCE(value, …)` (at least one argument) or
    /// `NULLIF(value, value)` (exactly two, as in PG). Arguments
    /// are full values. The '(' is the current token.
    fn parse_coalesce_nullif(&mut self, name: &str) -> Result<Value> {
        let coalesce = name.eq_ignore_ascii_case("coalesce");
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in {} arguments, found {}",
                    if coalesce { "COALESCE" } else { "NULLIF" },
                    token_desc(other.as_ref())
                ),
            }
        }
        if coalesce {
            Ok(Value::Coalesce(args))
        } else if args.len() == 2 {
            let mut it = args.into_iter();
            Ok(Value::NullIf(
                Box::new(it.next().unwrap()),
                Box::new(it.next().unwrap()),
            ))
        } else {
            bail!("NULLIF takes exactly two arguments, got {}", args.len())
        }
    }

    /// `TRIM(text[, chars])` / `BTRIM(text[, chars])` /
    /// `LTRIM(text[, chars])` / `RTRIM(text[, chars])`: one
    /// text argument and an optional text character set (the
    /// same boundary as the one-argument text functions).
    /// The '(' is the current token.
    fn parse_trim_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        let side = match upper.as_str() {
            "LTRIM" => TrimSide::Left,
            "RTRIM" => TrimSide::Right,
            _ => TrimSide::Both,
        };
        self.pos += 1; // '('
        let text = self.parse_literal()?;
        let mut chars = None;
        match self.next() {
            Some(Token::RParen) => {}
            Some(Token::Comma) => {
                chars = Some(self.parse_literal()?);
                match self.next() {
                    Some(Token::RParen) => {}
                    other => bail!(
                        "expected ')' after the {upper} chars argument, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            other => bail!(
                "expected ',' or ')' after the {upper} text argument, found {}",
                token_desc(other.as_ref())
            ),
        }
        if matches!(text, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
            bail!("{upper} needs a text first argument");
        }
        if let Some(chars) = &chars {
            if matches!(chars, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
                bail!("{upper} needs a text chars argument");
            }
        }
        Ok(Value::TrimFunc {
            side,
            text: Box::new(text),
            chars: chars.map(Box::new),
        })
    }

    /// `LOWER(value)` / `UPPER(value)` /
    /// `LENGTH(value)`: exactly one text argument (a column, a
    /// string literal, a concatenation, a CASE/COALESCE/NULLIF,
    /// a nested call, or NULL). A numeric/boolean literal or an
    /// arithmetic argument is a type error in PG and a parse
    /// error here, as with a LIKE left-hand side. The '(' is the
    /// current token.
    fn parse_text_func(&mut self, name: &str) -> Result<Value> {
        let func = TextFunc::from_name(name).expect("checked by caller");
        self.pos += 1; // '('
        let arg = self.parse_literal()?;
        match self.next() {
            Some(Token::RParen) => {}
            other => bail!(
                "expected ')' after the single {} argument, found {}",
                name.to_ascii_uppercase(),
                token_desc(other.as_ref())
            ),
        }
        if matches!(arg, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
            bail!("{} needs a text argument", name.to_ascii_uppercase());
        }
        Ok(Value::Func(func, Box::new(arg)))
    }

    /// `LEFT(text, count)` / `RIGHT(text, count)` /
    /// `SUBSTRING(text, start[, count])` (alias `SUBSTR`): a
    /// text first argument (same boundary as the one-argument
    /// text functions) and required numeric count/start (a
    /// numeric literal, column, or arithmetic expression). A
    /// string/boolean/NULL/concatenation/CASE/COALESCE/NULLIF/
    /// function count or start is a parse error, the same
    /// boundary arithmetic itself has. The '(' is the current
    /// token.
    fn parse_slice_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        let substring = upper == "SUBSTRING" || upper == "SUBSTR";
        self.pos += 1; // '('
        let text = self.parse_literal()?;
        match self.next() {
            Some(Token::Comma) => {}
            other => bail!(
                "expected ',' after the {upper} text argument, found {}",
                token_desc(other.as_ref())
            ),
        }
        let first_num = self.parse_literal()?;
        let mut count = None;
        match self.next() {
            Some(Token::RParen) => {}
            Some(Token::Comma) if substring => {
                count = Some(self.parse_literal()?);
                match self.next() {
                    Some(Token::RParen) => {}
                    other => bail!(
                        "expected ')' after the {upper} count argument, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            other => bail!(
                "expected ')' after the {upper} {} argument, found {}",
                if substring { "start" } else { "count" },
                token_desc(other.as_ref())
            ),
        }
        if matches!(text, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
            bail!("{upper} needs a text first argument");
        }
        if !matches!(first_num, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
            bail!(
                "{upper} {} needs a numeric argument",
                if substring { "start" } else { "count" }
            );
        }
        if let Some(count) = &count {
            if !matches!(count, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
                bail!("{upper} count needs a numeric argument");
            }
        }
        if substring {
            Ok(Value::Substring {
                text: Box::new(text),
                start: Box::new(first_num),
                count: count.map(Box::new),
            })
        } else {
            Ok(Value::TextSlice {
                right: upper == "RIGHT",
                text: Box::new(text),
                count: Box::new(first_num),
            })
        }
    }

    /// `REPLACE(text, from, to)` / `TRANSLATE(text, from,
    /// to)`: three text arguments (same boundary as the
    /// one-argument text functions). A numeric/boolean literal
    /// or an arithmetic argument is a parse error, as in PG it
    /// is a type error. The '(' is the current token.
    fn parse_replace_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in {upper} arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        if args.len() != 3 {
            bail!("{upper} takes exactly three arguments, got {}", args.len());
        }
        if args
            .iter()
            .any(|a| matches!(a, Value::Num(_) | Value::Bool(_) | Value::Arith(_)))
        {
            bail!("{upper} needs text arguments");
        }
        let mut it = args.into_iter();
        let text = Box::new(it.next().unwrap());
        let from = Box::new(it.next().unwrap());
        let to = Box::new(it.next().unwrap());
        if upper == "TRANSLATE" {
            Ok(Value::Translate { text, from, to })
        } else {
            Ok(Value::Replace { text, from, to })
        }
    }

    /// `CHR(code)`: one numeric argument (the `LEFT`/`RIGHT`
    /// count boundary: a numeric literal, column, or
    /// arithmetic expression; a string/boolean/NULL/
    /// concatenation/CASE/COALESCE/NULLIF/function code is a
    /// parse error). The '(' is the current token.
    fn parse_chr_func(&mut self) -> Result<Value> {
        self.pos += 1; // '('
        let code = self.parse_literal()?;
        match self.next() {
            Some(Token::RParen) => {}
            other => bail!(
                "expected ')' after the single CHR argument, found {}",
                token_desc(other.as_ref())
            ),
        }
        if !matches!(code, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
            bail!("CHR needs a numeric argument");
        }
        Ok(Value::Chr(Box::new(code)))
    }

    /// `SPLIT_PART(text, delimiter, n)`: two text arguments
    /// (same boundary as `REPLACE`) and a required numeric
    /// field number (the `LEFT`/`RIGHT` count boundary: a
    /// numeric literal, column, or arithmetic expression; a
    /// string/boolean/NULL/concatenation/CASE/COALESCE/NULLIF/
    /// function field number is a parse error). The '(' is the
    /// current token.
    fn parse_split_part_func(&mut self) -> Result<Value> {
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in SPLIT_PART arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        if args.len() != 3 {
            bail!(
                "SPLIT_PART takes exactly three arguments, got {}",
                args.len()
            );
        }
        let mut it = args.into_iter();
        let text = it.next().unwrap();
        let delimiter = it.next().unwrap();
        let n = it.next().unwrap();
        if [&text, &delimiter]
            .iter()
            .any(|a| matches!(a, Value::Num(_) | Value::Bool(_) | Value::Arith(_)))
        {
            bail!("SPLIT_PART needs text first and delimiter arguments");
        }
        if !matches!(n, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
            bail!("SPLIT_PART field number needs a numeric argument");
        }
        Ok(Value::SplitPart {
            text: Box::new(text),
            delimiter: Box::new(delimiter),
            n: Box::new(n),
        })
    }

    /// `REPEAT(text, count)`: a text first argument (same
    /// boundary as `REPLACE`) and a required numeric count
    /// (the `LEFT`/`RIGHT` count boundary). The '(' is the
    /// current token.
    fn parse_repeat_func(&mut self) -> Result<Value> {
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in REPEAT arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        if args.len() != 2 {
            bail!("REPEAT takes exactly two arguments, got {}", args.len());
        }
        let mut it = args.into_iter();
        let text = it.next().unwrap();
        let count = it.next().unwrap();
        if matches!(text, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
            bail!("REPEAT needs a text first argument");
        }
        if !matches!(count, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
            bail!("REPEAT count needs a numeric argument");
        }
        Ok(Value::Repeat {
            text: Box::new(text),
            count: Box::new(count),
        })
    }

    /// `LPAD(text, length[, fill])` / `RPAD(text, length[,
    /// fill])`: a text first argument and optional text fill
    /// (same boundary as `REPLACE`) and a required numeric
    /// length (the `LEFT`/`RIGHT` count boundary). The '('
    /// is the current token.
    fn parse_pad_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in {upper} arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        if args.len() != 2 && args.len() != 3 {
            bail!("{upper} takes two or three arguments, got {}", args.len());
        }
        let mut it = args.into_iter();
        let text = it.next().unwrap();
        let length = it.next().unwrap();
        let fill = it.next();
        if matches!(text, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
            bail!("{upper} needs a text first argument");
        }
        if !matches!(length, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
            bail!("{upper} length needs a numeric argument");
        }
        if let Some(fill) = &fill {
            if matches!(fill, Value::Num(_) | Value::Bool(_) | Value::Arith(_)) {
                bail!("{upper} fill needs a text argument");
            }
        }
        Ok(Value::Pad {
            right: upper == "RPAD",
            text: Box::new(text),
            length: Box::new(length),
            fill: fill.map(Box::new),
        })
    }

    /// `STARTS_WITH(text, prefix)`: two text arguments (same
    /// boundary as `REPLACE`). The '(' is the current token.
    fn parse_starts_with_func(&mut self) -> Result<Value> {
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in STARTS_WITH arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        if args.len() != 2 {
            bail!(
                "STARTS_WITH takes exactly two arguments, got {}",
                args.len()
            );
        }
        if args
            .iter()
            .any(|a| matches!(a, Value::Num(_) | Value::Bool(_) | Value::Arith(_)))
        {
            bail!("STARTS_WITH needs text arguments");
        }
        let mut it = args.into_iter();
        Ok(Value::StartsWith {
            text: Box::new(it.next().unwrap()),
            prefix: Box::new(it.next().unwrap()),
        })
    }

    /// `CONCAT(value, …)` / `CONCAT_WS(separator, value, …)`:
    /// any-type arguments (full values, as PG renders every
    /// argument as text), so no text-argument boundary here.
    /// PG allows `CONCAT()` (the empty string) and a bare
    /// `CONCAT_WS(separator)`; `CONCAT_WS` needs at least the
    /// separator. The '(' is the current token.
    fn parse_concat_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        self.pos += 1; // '('
        let mut args = Vec::new();
        if matches!(self.peek(), Some(Token::RParen)) {
            self.pos += 1;
        } else {
            loop {
                args.push(self.parse_literal()?);
                match self.next() {
                    Some(Token::Comma) => continue,
                    Some(Token::RParen) => break,
                    other => bail!(
                        "expected ',' or ')' in {upper} arguments, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
        }
        if upper == "CONCAT_WS" {
            if args.is_empty() {
                bail!("CONCAT_WS needs at least a separator argument");
            }
            let separator = args.remove(0);
            Ok(Value::ConcatFunc {
                separator: Some(Box::new(separator)),
                args,
            })
        } else {
            Ok(Value::ConcatFunc {
                separator: None,
                args,
            })
        }
    }

    /// `FORMAT(format_string, arg, …)`: a format-string value
    /// plus zero or more full-value arguments, as in PG (at
    /// least the format string is required). The '(' is the
    /// current token.
    fn parse_format_func(&mut self) -> Result<Value> {
        self.pos += 1; // '('
        let format = self.parse_literal()?;
        let mut args = Vec::new();
        loop {
            match self.next() {
                Some(Token::Comma) => args.push(self.parse_literal()?),
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in FORMAT arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        Ok(Value::Format {
            format: Box::new(format),
            args,
        })
    }

    /// `GREATEST(value, …)` / `LEAST(value, …)`: at least one
    /// full-value argument, as in PG. The '(' is the current
    /// token.
    fn parse_greatest_least_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        self.pos += 1; // '('
        let mut args = Vec::new();
        loop {
            args.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => bail!(
                    "expected ',' or ')' in {upper} arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
        }
        Ok(Value::GreatestLeast {
            greatest: upper == "GREATEST",
            args,
        })
    }

    /// `OVERLAY(text PLACING replacement FROM start [FOR
    /// count])`: two text arguments (same boundary as
    /// `REPLACE`) and numeric start/count (the `LEFT`/`RIGHT`
    /// count boundary). `PLACING` and `FOR` lex as plain
    /// identifiers, so they are matched here by name; a
    /// column literally named `placing`/`for` still works
    /// everywhere else. The '(' is the current token.
    fn parse_overlay_func(&mut self) -> Result<Value> {
        self.pos += 1; // '('
        let text = self.parse_literal()?;
        match self.next() {
            Some(Token::Ident(kw)) if kw.eq_ignore_ascii_case("placing") => {}
            other => bail!(
                "expected PLACING in OVERLAY(text PLACING replacement FROM start), found {}",
                token_desc(other.as_ref())
            ),
        }
        let placing = self.parse_literal()?;
        match self.next() {
            Some(Token::From) => {}
            other => bail!(
                "expected FROM in OVERLAY(text PLACING replacement FROM start), found {}",
                token_desc(other.as_ref())
            ),
        }
        let start = self.parse_literal()?;
        let mut count = None;
        match self.next() {
            Some(Token::RParen) => {}
            Some(Token::Ident(kw)) if kw.eq_ignore_ascii_case("for") => {
                count = Some(self.parse_literal()?);
                match self.next() {
                    Some(Token::RParen) => {}
                    other => bail!(
                        "expected ')' after the OVERLAY count, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            other => bail!(
                "expected FOR or ')' after the OVERLAY start, found {}",
                token_desc(other.as_ref())
            ),
        }
        if [&text, &placing]
            .iter()
            .any(|a| matches!(a, Value::Num(_) | Value::Bool(_) | Value::Arith(_)))
        {
            bail!("OVERLAY needs text and replacement arguments");
        }
        if !matches!(start, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
            bail!("OVERLAY start needs a numeric argument");
        }
        if let Some(count) = &count {
            if !matches!(count, Value::Num(_) | Value::Col(_) | Value::Arith(_)) {
                bail!("OVERLAY count needs a numeric argument");
            }
        }
        Ok(Value::Overlay {
            text: Box::new(text),
            placing: Box::new(placing),
            start: Box::new(start),
            count: count.map(Box::new),
        })
    }

    /// `POSITION(substring IN text)` (the SQL keyword form;
    /// PG rejects the comma form) and `STRPOS(text,
    /// substring)`: two text arguments (same boundary as
    /// `REPLACE`). The '(' is the current token.
    fn parse_position_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        self.pos += 1; // '('
        let first = self.parse_literal()?;
        let (text, substring) = if upper == "POSITION" {
            match self.next() {
                Some(Token::In) => {}
                other => bail!(
                    "expected IN in POSITION(substring IN text), found {}",
                    token_desc(other.as_ref())
                ),
            }
            let text = self.parse_literal()?;
            (text, first)
        } else {
            match self.next() {
                Some(Token::Comma) => {}
                other => bail!(
                    "expected ',' in STRPOS arguments, found {}",
                    token_desc(other.as_ref())
                ),
            }
            let substring = self.parse_literal()?;
            (first, substring)
        };
        match self.next() {
            Some(Token::RParen) => {}
            other => bail!(
                "expected ')' after {upper} arguments, found {}",
                token_desc(other.as_ref())
            ),
        }
        if [&text, &substring]
            .iter()
            .any(|a| matches!(a, Value::Num(_) | Value::Bool(_) | Value::Arith(_)))
        {
            bail!("{upper} needs text arguments");
        }
        Ok(Value::Position {
            text: Box::new(text),
            substring: Box::new(substring),
        })
    }

    /// `ABS(value)` / `CEIL(value)` / `CEILING(value)` /
    /// `FLOOR(value)` / `ROUND(value[, scale])` /
    /// `TRUNC(value[, scale])` / `MOD(value, divisor)` /
    /// `SIGN(value)` / `POWER(value, exponent)` /
    /// `FACTORIAL(value)` / `SQRT(value)` / `CBRT(value)`: one numeric
    /// argument (ROUND/TRUNC take an optional numeric scale, MOD a
    /// required numeric divisor) (a numeric
    /// literal, a column, or an arithmetic expression over
    /// those, including a nested numeric call). The result is
    /// an arithmetic value, so it composes with `+`/`-`/`*`,
    /// concatenation, `IN`, and `IS NULL` like any other
    /// arithmetic result. A string/boolean/NULL literal or a
    /// text/CASE/COALESCE/NULLIF argument is a parse error, the
    /// same boundary arithmetic itself has. The '(' is the
    /// current token.
    fn parse_num_func(&mut self, name: &str) -> Result<Value> {
        let upper = name.to_ascii_uppercase();
        self.pos += 1; // '('
        let arg = self.parse_literal()?;
        let mut scale = None;
        match self.next() {
            Some(Token::RParen) => {}
            Some(Token::Comma)
                if matches!(
                    upper.as_str(),
                    "ROUND" | "TRUNC" | "MOD" | "DIV" | "GCD" | "LCM" | "POWER"
                ) =>
            {
                scale = Some(self.parse_literal()?);
                match self.next() {
                    Some(Token::RParen) => {}
                    other => bail!(
                        "expected ')' after the {upper} second argument, found {}",
                        token_desc(other.as_ref())
                    ),
                }
            }
            other => bail!(
                "expected ')' after the single {upper} argument, found {}",
                token_desc(other.as_ref())
            ),
        }
        match arg {
            Value::Num(_) | Value::Col(_) | Value::Arith(_) => {
                let inner = Box::new(arith_operand(arg)?);
                let node = match upper.as_str() {
                    "ABS" => Arith::Abs(inner),
                    "SIGN" => Arith::Sign(inner),
                    "FACTORIAL" => Arith::Factorial(inner),
                    "SQRT" => Arith::Sqrt(inner),
                    "CBRT" => Arith::Cbrt(inner),
                    "CEIL" | "CEILING" => Arith::Ceil(inner),
                    "ROUND" | "TRUNC" | "MOD" | "DIV" | "GCD" | "LCM" | "POWER" => {
                        let second = match scale {
                            Some(v @ (Value::Num(_) | Value::Col(_) | Value::Arith(_))) => {
                                Some(Box::new(arith_operand(v)?))
                            }
                            Some(_) => {
                                bail!("{upper} second argument needs a numeric argument")
                            }
                            None => None,
                        };
                        match (upper.as_str(), second) {
                            ("ROUND", scale) => Arith::Round(inner, scale),
                            ("TRUNC", scale) => Arith::Trunc(inner, scale),
                            ("MOD", Some(divisor)) => Arith::Mod(inner, divisor),
                            ("DIV", Some(divisor)) => Arith::Div(inner, divisor),
                            ("GCD", Some(divisor)) => Arith::Gcd(inner, divisor),
                            ("LCM", Some(divisor)) => Arith::Lcm(inner, divisor),
                            (_, Some(divisor)) => Arith::Power(inner, divisor),
                            _ => bail!("{upper} takes exactly two arguments"),
                        }
                    }
                    _ => Arith::Floor(inner),
                };
                Ok(Value::Arith(Box::new(node)))
            }
            _ => bail!("{upper} needs a numeric argument"),
        }
    }
}

#[derive(Clone, Copy)]
enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
}

fn is_slice_func(name: &str) -> bool {
    name.eq_ignore_ascii_case("left")
        || name.eq_ignore_ascii_case("right")
        || name.eq_ignore_ascii_case("substring")
        || name.eq_ignore_ascii_case("substr")
}

fn is_num_func(name: &str) -> bool {
    name.eq_ignore_ascii_case("abs")
        || name.eq_ignore_ascii_case("ceil")
        || name.eq_ignore_ascii_case("ceiling")
        || name.eq_ignore_ascii_case("floor")
        || name.eq_ignore_ascii_case("round")
        || name.eq_ignore_ascii_case("trunc")
        || name.eq_ignore_ascii_case("mod")
        || name.eq_ignore_ascii_case("sign")
        || name.eq_ignore_ascii_case("div")
        || name.eq_ignore_ascii_case("gcd")
        || name.eq_ignore_ascii_case("lcm")
        || name.eq_ignore_ascii_case("power")
        || name.eq_ignore_ascii_case("factorial")
        || name.eq_ignore_ascii_case("sqrt")
        || name.eq_ignore_ascii_case("cbrt")
}

/// Lift a plain value into an arithmetic operand; string, boolean,
/// and NULL literals cannot participate (a type error in PG, a
/// parse error here — write `IS NULL` for NULL intent).
fn arith_operand(val: Value) -> Result<Arith> {
    match val {
        Value::Num(n) => Ok(Arith::Num(n)),
        Value::Col(c) => Ok(Arith::Col(c)),
        Value::Arith(a) => Ok(*a),
        Value::Str(_) => bail!("arithmetic over a string literal is not supported"),
        Value::Bool(_) => bail!("arithmetic over a boolean literal is not supported"),
        Value::Null => bail!("arithmetic over NULL is not supported; use IS NULL"),
        Value::Concat(..) => {
            bail!("arithmetic over a string concatenation is not supported")
        }
        Value::Case { .. } => {
            bail!("arithmetic over a CASE expression is not supported")
        }
        Value::Coalesce(_) => {
            bail!("arithmetic over a COALESCE expression is not supported")
        }
        Value::NullIf(..) => {
            bail!("arithmetic over a NULLIF expression is not supported")
        }
        Value::Func(..)
        | Value::TextSlice { .. }
        | Value::Substring { .. }
        | Value::Replace { .. }
        | Value::Translate { .. }
        | Value::Chr(_)
        | Value::SplitPart { .. }
        | Value::Position { .. }
        | Value::Repeat { .. }
        | Value::Pad { .. }
        | Value::StartsWith { .. }
        | Value::TrimFunc { .. }
        | Value::ConcatFunc { .. }
        | Value::GreatestLeast { .. }
        | Value::Overlay { .. }
        | Value::Format { .. } => {
            bail!("arithmetic over a function call is not supported")
        }
    }
}

fn combine_arith(lhs: Value, op: ArithOp, rhs: Value) -> Result<Value> {
    let (lhs, rhs) = (arith_operand(lhs)?, arith_operand(rhs)?);
    let node = match op {
        ArithOp::Add => Arith::Add(Box::new(lhs), Box::new(rhs)),
        ArithOp::Sub => Arith::Sub(Box::new(lhs), Box::new(rhs)),
        ArithOp::Mul => Arith::Mul(Box::new(lhs), Box::new(rhs)),
        ArithOp::Div => Arith::DivExact(Box::new(lhs), Box::new(rhs)),
        ArithOp::Mod => Arith::ModOp(Box::new(lhs), Box::new(rhs)),
        ArithOp::Pow => Arith::Power(Box::new(lhs), Box::new(rhs)),
    };
    Ok(Value::Arith(Box::new(node)))
}

fn token_desc(tok: Option<&Token>) -> String {
    match tok {
        None => "end of expression".to_string(),
        Some(Token::Ident(s)) => format!("identifier '{s}'"),
        Some(Token::Str(_)) => "a string literal".to_string(),
        Some(Token::Number(n)) => format!("number '{n}'"),
        Some(Token::LParen) => "'('".to_string(),
        Some(Token::RParen) => "')'".to_string(),
        Some(Token::Is) => "'IS'".to_string(),
        Some(Token::In) => "'IN'".to_string(),
        Some(Token::Like) => "'LIKE'".to_string(),
        Some(Token::Ilike) => "'ILIKE'".to_string(),
        Some(Token::Escape) => "'ESCAPE'".to_string(),
        Some(Token::Between) => "'BETWEEN'".to_string(),
        Some(Token::Symmetric) => "'SYMMETRIC'".to_string(),
        Some(Token::Asymmetric) => "'ASYMMETRIC'".to_string(),
        Some(Token::Distinct) => "'DISTINCT'".to_string(),
        Some(Token::From) => "'FROM'".to_string(),
        Some(Token::Unknown) => "'UNKNOWN'".to_string(),
        Some(Token::IsNull) => "'ISNULL'".to_string(),
        Some(Token::NotNull) => "'NOTNULL'".to_string(),
        Some(Token::Comma) => "','".to_string(),
        Some(Token::Not) => "'NOT'".to_string(),
        Some(Token::Null) => "'NULL'".to_string(),
        Some(Token::Bool(b)) => format!("'{b}'"),
        Some(Token::And) => "'AND'".to_string(),
        Some(Token::Or) => "'OR'".to_string(),
        Some(Token::Eq) => "'='".to_string(),
        Some(Token::Neq) => "'!=' or '<>'".to_string(),
        Some(Token::Gt) => "'>'".to_string(),
        Some(Token::Lt) => "'<'".to_string(),
        Some(Token::Ge) => "'>='".to_string(),
        Some(Token::Le) => "'<='".to_string(),
        Some(Token::Plus) => "'+'".to_string(),
        Some(Token::Minus) => "'-'".to_string(),
        Some(Token::Star) => "'*'".to_string(),
        Some(Token::Slash) => "'/'".to_string(),
        Some(Token::Percent) => "'%'".to_string(),
        Some(Token::Caret) => "'^'".to_string(),
        Some(Token::Concat) => "'||'".to_string(),
        Some(Token::StartsWithOp) => "'^@'".to_string(),
        Some(Token::Case) => "'CASE'".to_string(),
        Some(Token::When) => "'WHEN'".to_string(),
        Some(Token::Then) => "'THEN'".to_string(),
        Some(Token::Else) => "'ELSE'".to_string(),
        Some(Token::End) => "'END'".to_string(),
    }
}

pub(crate) fn parse_filter_expr(input: &str) -> Result<FilterExpr> {
    let mut tokens = Vec::new();
    let mut lexer = Lexer::new(input);
    while let Some(tok) = lexer.next_token()? {
        tokens.push(tok);
    }
    Parser { tokens, pos: 0 }.parse()
}

// ─────────────────────────────────────────────────────────────────────────────
// RowFilter — the set of filters applied to each decoded WAL event
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub(crate) struct RowFilter {
    filters: Vec<(TableKey, FilterExpr)>,
}

impl RowFilter {
    pub(crate) fn new() -> Self {
        Self {
            filters: Vec::new(),
        }
    }

    /// Assemble the row filters from config then CLI sources. Config rules are
    /// parsed first and CLI rules second; every rule that applies to a row must
    /// hold for the row to be forwarded (AND semantics), so rule order does not
    /// change the outcome — the ordering is still fixed and deterministic.
    pub(crate) fn from_sources(config_filters: &[String], cli_filters: &[String]) -> Result<Self> {
        let mut rf = RowFilter::new();
        for arg in config_filters.iter().chain(cli_filters) {
            let (table_key, expr) = parse_where_arg(arg)?;
            rf.add(table_key, expr);
        }
        Ok(rf)
    }

    pub(crate) fn add(&mut self, table_key: TableKey, expr: FilterExpr) {
        self.filters.push((table_key, expr));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    /// `(table key, referenced columns)` per rule, for cross-checking
    /// against the column transforms at startup.
    pub(crate) fn referenced_columns(&self) -> Vec<(&TableKey, Vec<&str>)> {
        self.filters
            .iter()
            .map(|(key, expr)| (key, expr.columns()))
            .collect()
    }

    pub(crate) fn should_forward(&self, event: &WalEvent) -> bool {
        if self.filters.is_empty() {
            return true;
        }
        let (schema, table, row_option) = match event {
            WalEvent::Insert {
                schema, table, new, ..
            } => (schema, table, Some(new)),
            WalEvent::Update {
                schema, table, new, ..
            } => (schema, table, Some(new)),
            WalEvent::Delete {
                schema, table, old, ..
            } => (schema, table, Some(old)),
            _ => return true,
        };
        let row = match row_option {
            Some(r) => r,
            None => return true,
        };
        for (key, expr) in &self.filters {
            let applies = match key {
                Some((s, t)) => s == schema && t == table,
                None => true,
            };
            if !applies {
                continue;
            }
            if !expr.evaluate(row) {
                return false;
            }
        }
        true
    }
}

pub(crate) fn parse_where_arg(arg: &str) -> Result<(TableKey, FilterExpr)> {
    let (table_key, expr_str) = split_table_prefix(arg)?;
    let expr_str = expr_str.trim();
    if expr_str.is_empty() {
        bail!("empty filter expression");
    }
    let expr = parse_filter_expr(expr_str)?;
    Ok((table_key, expr))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmp(col: &str, op: Operator, val: Value) -> FilterExpr {
        FilterExpr::Compare {
            lhs: Value::Col(col.to_string()),
            op,
            val,
        }
    }

    fn row_cv(pairs: &[(&str, ColVal)]) -> Row {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn text_row(pairs: &[(&str, &str)]) -> Row {
        row_cv(
            &pairs
                .iter()
                .map(|(k, v)| (*k, ColVal::Text(v.to_string())))
                .collect::<Vec<_>>(),
        )
    }

    // ── Precedence / AST shape ───────────────────────────────────────────────

    #[test]
    fn and_binds_tighter_than_or() {
        let expr = parse_filter_expr("a = 1 OR b = 2 AND c = 3").unwrap();
        assert_eq!(
            expr,
            FilterExpr::Or(
                Box::new(cmp("a", Operator::Eq, Value::Num("1".to_string()))),
                Box::new(FilterExpr::And(
                    Box::new(cmp("b", Operator::Eq, Value::Num("2".to_string()))),
                    Box::new(cmp("c", Operator::Eq, Value::Num("3".to_string()))),
                )),
            )
        );
    }

    #[test]
    fn parentheses_override_precedence() {
        let expr = parse_filter_expr("(a = 1 OR b = 2) AND c = 3").unwrap();
        assert_eq!(
            expr,
            FilterExpr::And(
                Box::new(FilterExpr::Or(
                    Box::new(cmp("a", Operator::Eq, Value::Num("1".to_string()))),
                    Box::new(cmp("b", Operator::Eq, Value::Num("2".to_string()))),
                )),
                Box::new(cmp("c", Operator::Eq, Value::Num("3".to_string()))),
            )
        );
    }

    #[test]
    fn and_is_left_associative() {
        let expr = parse_filter_expr("a = 1 AND b = 2 AND c = 3").unwrap();
        assert_eq!(
            expr,
            FilterExpr::And(
                Box::new(FilterExpr::And(
                    Box::new(cmp("a", Operator::Eq, Value::Num("1".to_string()))),
                    Box::new(cmp("b", Operator::Eq, Value::Num("2".to_string()))),
                )),
                Box::new(cmp("c", Operator::Eq, Value::Num("3".to_string()))),
            )
        );
    }

    #[test]
    fn is_null_and_is_not_null_ast() {
        let expr = parse_filter_expr("deleted_at IS NULL AND status IS NOT NULL").unwrap();
        assert_eq!(
            expr,
            FilterExpr::And(
                Box::new(FilterExpr::IsNull("deleted_at".to_string())),
                Box::new(FilterExpr::IsNotNull("status".to_string())),
            )
        );
    }

    // ── Numeric vs string comparison ─────────────────────────────────────────

    #[test]
    fn numeric_literal_matches_decimal_text() {
        let expr = parse_filter_expr("amount = 100").unwrap();
        assert!(expr.evaluate(&text_row(&[("amount", "100.0")])));
        assert!(!expr.evaluate(&text_row(&[("amount", "100.5")])));
    }

    #[test]
    fn string_literal_that_is_numeric_compares_numerically() {
        let expr = parse_filter_expr("amount = '100'").unwrap();
        assert!(expr.evaluate(&text_row(&[("amount", "100.0")])));
    }

    #[test]
    fn numeric_comparison_is_exact_beyond_f64() {
        // 2^53+1 and 2^53 are the same f64; a bigint id filter must
        // still tell them apart, in both literal forms.
        let expr = parse_filter_expr("id = 9007199254740993").unwrap();
        assert!(expr.evaluate(&text_row(&[("id", "9007199254740993")])));
        assert!(!expr.evaluate(&text_row(&[("id", "9007199254740992")])));
        let expr = parse_filter_expr("id > '9007199254740992'").unwrap();
        assert!(expr.evaluate(&text_row(&[("id", "9007199254740993")])));
        // Trailing zeros, signed zero, exponent-form cell text (float8
        // output), and negatives order by value, not by text.
        let expr = parse_filter_expr("amount = 19.99").unwrap();
        assert!(expr.evaluate(&text_row(&[("amount", "19.990")])));
        let expr = parse_filter_expr("x = 0").unwrap();
        assert!(expr.evaluate(&text_row(&[("x", "-0")])));
        let expr = parse_filter_expr("x = 100").unwrap();
        assert!(expr.evaluate(&text_row(&[("x", "1e+2")])));
        let expr = parse_filter_expr("x < -2").unwrap();
        assert!(expr.evaluate(&text_row(&[("x", "-10")])));
        assert!(!expr.evaluate(&text_row(&[("x", "-1.5")])));
    }

    #[test]
    fn float_special_values_use_pg_ordering() {
        // PG ordering is total and not IEEE: NaN > Infinity > finite >
        // -Infinity, and NaN = NaN. Text comparison got all of these
        // wrong (`Infinity` < `9` lexically, `NaN != NaN` never true
        // as a match for `=`).
        let gt = parse_filter_expr("x > 1e308").unwrap();
        assert!(gt.evaluate(&text_row(&[("x", "Infinity")])));
        assert!(gt.evaluate(&text_row(&[("x", "NaN")])));
        assert!(!gt.evaluate(&text_row(&[("x", "-Infinity")])));
        let eq_nan = parse_filter_expr("x = 'NaN'").unwrap();
        assert!(eq_nan.evaluate(&text_row(&[("x", "NaN")])));
        assert!(!eq_nan.evaluate(&text_row(&[("x", "Infinity")])));
        let neq_nan = parse_filter_expr("x != 'NaN'").unwrap();
        assert!(!neq_nan.evaluate(&text_row(&[("x", "NaN")])));
        assert!(neq_nan.evaluate(&text_row(&[("x", "1.5")])));
        // Special on the literal side only, finite cell: still numeric.
        let lt_inf = parse_filter_expr("x < 'Infinity'").unwrap();
        assert!(lt_inf.evaluate(&text_row(&[("x", "1e308")])));
        assert!(!lt_inf.evaluate(&text_row(&[("x", "NaN")])));
        let gt_neg_inf = parse_filter_expr("x > '-Infinity'").unwrap();
        assert!(gt_neg_inf.evaluate(&text_row(&[("x", "-1e308")])));
        assert!(!gt_neg_inf.evaluate(&text_row(&[("x", "-Infinity")])));
        // NULL stays unknown even against a special value.
        assert_eq!(eq_nan.eval(&text_row(&[])), None);
        // Exponent literals parse (and stay exact): 1.5e-3 = 0.0015.
        let exp = parse_filter_expr("x = 1.5e-3").unwrap();
        assert!(exp.evaluate(&text_row(&[("x", "0.0015")])));
        assert!(parse_filter_expr("x = 1e").is_err());
    }

    #[test]
    fn non_numeric_falls_back_to_string() {
        let expr = parse_filter_expr("status = 'active'").unwrap();
        assert!(expr.evaluate(&text_row(&[("status", "active")])));
        assert!(!expr.evaluate(&text_row(&[("status", "inactive")])));
    }

    #[test]
    fn boolean_literal_matches_pg_boolean_text() {
        // PG text output renders booleans `t`/`f`, never `true`/`false`:
        // the SQL spelling must still match, case-insensitively.
        let expr = parse_filter_expr("active = true").unwrap();
        assert!(expr.evaluate(&text_row(&[("active", "t")])));
        assert!(!expr.evaluate(&text_row(&[("active", "f")])));
        let expr = parse_filter_expr("active = FALSE").unwrap();
        assert!(expr.evaluate(&text_row(&[("active", "f")])));
        assert!(!expr.evaluate(&text_row(&[("active", "t")])));
        // Ordering follows PG (`false < true`); a non-boolean cell is
        // unequal, never an ordering match; NULL stays unknown.
        let expr = parse_filter_expr("active > false").unwrap();
        assert!(expr.evaluate(&text_row(&[("active", "t")])));
        assert!(!expr.evaluate(&text_row(&[("active", "yes")])));
        let expr = parse_filter_expr("active != true").unwrap();
        assert!(expr.evaluate(&text_row(&[("active", "f")])));
        assert_eq!(expr.eval(&text_row(&[])), None);
    }

    #[test]
    fn numeric_ordering() {
        let gt = parse_filter_expr("amount > 100").unwrap();
        assert!(gt.evaluate(&text_row(&[("amount", "150")])));
        assert!(!gt.evaluate(&text_row(&[("amount", "50")])));
        assert!(!gt.evaluate(&text_row(&[("amount", "100.0")])));

        let ge = parse_filter_expr("amount >= 100").unwrap();
        assert!(ge.evaluate(&text_row(&[("amount", "100.0")])));
    }

    #[test]
    fn string_ordering_falls_back_lexically() {
        let expr = parse_filter_expr("name > 'b'").unwrap();
        assert!(expr.evaluate(&text_row(&[("name", "c")])));
        assert!(!expr.evaluate(&text_row(&[("name", "a")])));
    }

    #[test]
    fn neq_is_numeric_when_both_parse() {
        let expr = parse_filter_expr("amount != 100").unwrap();
        assert!(!expr.evaluate(&text_row(&[("amount", "100.0")])));
        assert!(expr.evaluate(&text_row(&[("amount", "101")])));
    }

    // ── Three-valued NULL semantics ──────────────────────────────────────────

    #[test]
    fn comparison_with_null_or_missing_column_is_unknown() {
        let expr = parse_filter_expr("status = 'active'").unwrap();
        assert_eq!(expr.eval(&row_cv(&[("status", ColVal::Null)])), None);
        assert_eq!(expr.eval(&text_row(&[])), None);
        assert_eq!(expr.eval(&row_cv(&[("status", ColVal::Unchanged)])), None);
        assert!(!expr.evaluate(&row_cv(&[("status", ColVal::Null)])));
    }

    #[test]
    fn null_literal_comparison_is_never_true() {
        let eq = parse_filter_expr("col = NULL").unwrap();
        let neq = parse_filter_expr("col != NULL").unwrap();
        for r in [
            text_row(&[]),
            text_row(&[("col", "x")]),
            row_cv(&[("col", ColVal::Null)]),
        ] {
            assert_eq!(eq.eval(&r), None, "col = NULL must be unknown for {r:?}");
            assert_eq!(neq.eval(&r), None, "col != NULL must be unknown for {r:?}");
            assert!(!eq.evaluate(&r));
            assert!(!neq.evaluate(&r));
        }
    }

    #[test]
    fn is_null_matches_null_and_missing() {
        let expr = parse_filter_expr("deleted_at IS NULL").unwrap();
        assert!(expr.evaluate(&text_row(&[])));
        assert!(expr.evaluate(&row_cv(&[("deleted_at", ColVal::Null)])));
        assert!(expr.evaluate(&row_cv(&[("deleted_at", ColVal::Unchanged)])));
        assert!(!expr.evaluate(&text_row(&[("deleted_at", "2026-01-01")])));
    }

    #[test]
    fn is_true_false_never_propagate_null() {
        // PG: NULL IS TRUE = false, NULL IS NOT TRUE = true — the
        // whole point of IS TRUE over `= true` is NULL handling.
        let is_true = parse_filter_expr("active IS TRUE").unwrap();
        let is_not_true = parse_filter_expr("active IS NOT TRUE").unwrap();
        let is_false = parse_filter_expr("active IS FALSE").unwrap();
        let is_not_false = parse_filter_expr("active IS NOT FALSE").unwrap();
        for (row, t, f) in [
            (text_row(&[("active", "t")]), true, false),
            (text_row(&[("active", "f")]), false, true),
            (row_cv(&[("active", ColVal::Null)]), false, false),
            (text_row(&[]), false, false),
            (text_row(&[("active", "yes")]), false, false),
        ] {
            assert_eq!(is_true.eval(&row), Some(t), "IS TRUE for {row:?}");
            assert_eq!(is_not_true.eval(&row), Some(!t), "IS NOT TRUE for {row:?}");
            assert_eq!(is_false.eval(&row), Some(f), "IS FALSE for {row:?}");
            assert_eq!(
                is_not_false.eval(&row),
                Some(!f),
                "IS NOT FALSE for {row:?}"
            );
        }
        assert!(parse_filter_expr("active IS NOT").is_err());
        assert!(parse_filter_expr("active IS 1").is_err());
    }

    #[test]
    fn is_unknown_is_pg_boolean_test() {
        // PG: `x IS UNKNOWN` is true iff x is NULL (for a boolean
        // x), `IS NOT UNKNOWN` iff x is true or false; neither
        // form ever yields unknown itself.
        let unknown = parse_filter_expr("active IS UNKNOWN").unwrap();
        let known = parse_filter_expr("active IS NOT UNKNOWN").unwrap();
        for (row, u) in [
            (text_row(&[("active", "t")]), false),
            (text_row(&[("active", "f")]), false),
            (row_cv(&[("active", ColVal::Null)]), true),
            (row_cv(&[("active", ColVal::Unchanged)]), true),
            (text_row(&[]), true),
            // Non-boolean cell: a type error in PG; here it is
            // neither TRUE nor FALSE, so it counts as unknown.
            (text_row(&[("active", "yes")]), true),
        ] {
            assert_eq!(unknown.eval(&row), Some(u), "IS UNKNOWN for {row:?}");
            assert_eq!(known.eval(&row), Some(!u), "IS NOT UNKNOWN for {row:?}");
        }
        // Composes and reports its column once despite desugaring.
        let expr = parse_filter_expr("active IS UNKNOWN AND b = 2").unwrap();
        assert_eq!(expr.columns(), vec!["active", "b"]);
        assert_eq!(
            expr.eval(&text_row(&[("b", "2")])),
            Some(true),
            "NULL active IS UNKNOWN, AND binds after it"
        );
        assert!(parse_filter_expr("active IS UNKNOWN = true").is_err());
        assert!(parse_filter_expr("active UNKNOWN").is_err());
        assert!(
            parse_filter_expr("unknown = 1").is_err(),
            "UNKNOWN is reserved"
        );
    }

    #[test]
    fn column_to_column_comparison() {
        // SQL: the right-hand side may be another column of the
        // same row, with the same three-valued semantics.
        let gt = parse_filter_expr("updated_at > created_at").unwrap();
        let row = text_row(&[
            ("updated_at", "2026-01-02 00:00:00"),
            ("created_at", "2026-01-01 00:00:00"),
        ]);
        assert_eq!(gt.eval(&row), Some(true));
        assert_eq!(
            gt.eval(&text_row(&[
                ("updated_at", "2026-01-01 00:00:00"),
                ("created_at", "2026-01-01 00:00:00"),
            ])),
            Some(false)
        );
        // Numeric cells compare exactly, not lexically or via f64.
        let eq = parse_filter_expr("a = b").unwrap();
        assert!(eq.evaluate(&text_row(&[("a", "19.990"), ("b", "19.99")])));
        assert!(!eq.evaluate(&text_row(&[
            ("a", "9007199254740993"),
            ("b", "9007199254740992"),
        ])));
        // Boolean cells: PG text `t`/`f` orders as false < true.
        let lt = parse_filter_expr("a < b").unwrap();
        assert!(lt.evaluate(&text_row(&[("a", "f"), ("b", "t")])));
        // NULL/missing/Unchanged on either side is unknown.
        assert_eq!(
            eq.eval(&row_cv(&[
                ("a", ColVal::Text("1".into())),
                ("b", ColVal::Null)
            ])),
            None
        );
        assert_eq!(eq.eval(&text_row(&[("a", "1")])), None);
        assert_eq!(
            eq.eval(&row_cv(&[
                ("a", ColVal::Text("1".into())),
                ("b", ColVal::Unchanged)
            ])),
            None
        );
        // DISTINCT FROM another column is null-safe both ways.
        let distinct = parse_filter_expr("a IS DISTINCT FROM b").unwrap();
        assert_eq!(distinct.eval(&text_row(&[])), Some(false));
        assert_eq!(distinct.eval(&text_row(&[("a", "1")])), Some(true));
        assert_eq!(
            distinct.eval(&text_row(&[("a", "1"), ("b", "1.0")])),
            Some(false)
        );
        // BETWEEN bounds and IN elements may be columns too.
        let between = parse_filter_expr("x BETWEEN low AND high").unwrap();
        assert!(between.evaluate(&text_row(&[("x", "5"), ("low", "1"), ("high", "9")])));
        assert_eq!(
            between.eval(&text_row(&[("x", "5"), ("low", "1")])),
            None,
            "missing bound is unknown, not false"
        );
        let in_list = parse_filter_expr("x IN (y, 'z')").unwrap();
        assert!(in_list.evaluate(&text_row(&[("x", "q"), ("y", "q")])));
        assert_eq!(
            in_list.eval(&text_row(&[("x", "q")])),
            None,
            "no match plus a NULL element is unknown"
        );
        // Both columns are reported for startup validation.
        assert_eq!(gt.columns(), vec!["updated_at", "created_at"]);
        assert_eq!(between.columns(), vec!["x", "low", "high"]);
        // Reserved words stay reserved on the right-hand side.
        assert!(parse_filter_expr("a = unknown").is_err());
        assert!(parse_filter_expr("a = distinct").is_err());
    }

    #[test]
    fn arithmetic_expressions_are_exact_decimal() {
        // qty * price, with * binding tighter than +.
        let expr = parse_filter_expr("total >= qty * price + 1").unwrap();
        let row = text_row(&[("total", "61"), ("qty", "3"), ("price", "20")]);
        assert!(expr.evaluate(&row));
        assert!(!expr.evaluate(&text_row(
            &[("total", "60"), ("qty", "3"), ("price", "20"),]
        )));
        // Parentheses override precedence; unary minus on a column.
        let expr = parse_filter_expr("a = (b + 1) * 2").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "8"), ("b", "3")])));
        let expr = parse_filter_expr("a > -b").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "0"), ("b", "5")])));
        // Exact decimal: 0.1 + 0.2 = 0.3, and bigint products
        // beyond f64 keep their last digit.
        let expr = parse_filter_expr("a = 0.1 + 0.2").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "0.3")])));
        let expr = parse_filter_expr("a = 9007199254740993 * 2").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "18014398509481986")])));
        assert!(!expr.evaluate(&text_row(&[("a", "18014398509481984")])));
        // Subtraction across zero and exponent operands.
        let expr = parse_filter_expr("a = b - 10").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "-7"), ("b", "3")])));
        let expr = parse_filter_expr("a > 1e3 + 1").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "1002")])));
        // NULL/missing/non-numeric/non-finite operand is unknown;
        // DISTINCT FROM treats it as NULL.
        let expr = parse_filter_expr("a > b + 1").unwrap();
        assert_eq!(expr.eval(&text_row(&[("a", "5")])), None);
        assert_eq!(expr.eval(&text_row(&[("a", "5"), ("b", "abc")])), None);
        assert_eq!(expr.eval(&text_row(&[("a", "5"), ("b", "Infinity")])), None);
        let distinct = parse_filter_expr("a IS DISTINCT FROM b + 1").unwrap();
        assert_eq!(distinct.eval(&text_row(&[("a", "5")])), Some(true));
        assert_eq!(distinct.eval(&text_row(&[])), Some(false));
        // BETWEEN/IN bounds may be arithmetic too.
        let between = parse_filter_expr("x BETWEEN lo + 1 AND hi - 1").unwrap();
        assert!(between.evaluate(&text_row(&[("x", "5"), ("lo", "1"), ("hi", "9")])));
        // Signed literals keep working everywhere.
        assert!(parse_filter_expr("a IN (-1, +2)")
            .unwrap()
            .evaluate(&text_row(&[("a", "-1")])));
        assert!(parse_filter_expr("a BETWEEN -5 AND -1")
            .unwrap()
            .evaluate(&text_row(&[("a", "-3")])));
        // Operand columns are reported for startup validation.
        let expr = parse_filter_expr("total > qty * price").unwrap();
        assert_eq!(expr.columns(), vec!["total", "qty", "price"]);
        // Type errors and unsupported operators fail loudly.
        assert!(parse_filter_expr("a > 'x' + 1").is_err());
        assert!(parse_filter_expr("a > true + 1").is_err());
        assert!(parse_filter_expr("a > NULL + 1").is_err());
        assert!(parse_filter_expr("a > b +").is_err());
        assert!(parse_filter_expr("a > (b + 1").is_err());
    }

    #[test]
    fn left_hand_side_value_expressions() {
        // Arithmetic on the left, exact decimal as on the right.
        let expr = parse_filter_expr("qty * price > 100").unwrap();
        assert!(expr.evaluate(&text_row(&[("qty", "3"), ("price", "40")])));
        assert!(!expr.evaluate(&text_row(&[("qty", "2"), ("price", "40")])));
        assert_eq!(expr.columns(), vec!["qty", "price"]);
        let expr = parse_filter_expr("0.1 + 0.2 = a").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "0.3")])));
        // Parenthesized arithmetic, then more arithmetic.
        let expr = parse_filter_expr("(qty + 1) * price >= 80").unwrap();
        assert!(expr.evaluate(&text_row(&[("qty", "1"), ("price", "40")])));
        // Literal-led comparisons mirror the column-led forms.
        assert!(parse_filter_expr("100 < total")
            .unwrap()
            .evaluate(&text_row(&[("total", "101")])));
        assert!(parse_filter_expr("'active' = status")
            .unwrap()
            .evaluate(&text_row(&[("status", "active")])));
        assert!(parse_filter_expr("true = active")
            .unwrap()
            .evaluate(&text_row(&[("active", "t")])));
        assert!(parse_filter_expr("-qty < 0")
            .unwrap()
            .evaluate(&text_row(&[("qty", "5")])));
        // IN / BETWEEN / DISTINCT FROM take an arithmetic lhs.
        assert!(parse_filter_expr("a + b IN (3, 4)")
            .unwrap()
            .evaluate(&text_row(&[("a", "1"), ("b", "2")])));
        assert!(parse_filter_expr("a + b BETWEEN 3 AND 5")
            .unwrap()
            .evaluate(&text_row(&[("a", "1"), ("b", "2")])));
        assert!(parse_filter_expr("a + b IS DISTINCT FROM 4")
            .unwrap()
            .evaluate(&text_row(&[("a", "1"), ("b", "2")])));
        // NULL operand: comparison unknown, IS NULL holds,
        // IS NOT NULL does not, DISTINCT FROM is null-safe.
        let row = row_cv(&[("a", ColVal::Null), ("b", ColVal::Text("2".to_string()))]);
        assert_eq!(parse_filter_expr("a + b > 1").unwrap().eval(&row), None);
        assert_eq!(
            parse_filter_expr("(a + b) IS NULL").unwrap().eval(&row),
            Some(true)
        );
        assert_eq!(
            parse_filter_expr("(a + b) IS NOT NULL").unwrap().eval(&row),
            Some(false)
        );
        assert_eq!(
            parse_filter_expr("a + b IS NOT DISTINCT FROM NULL")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        // Boolean parentheses still read as boolean expressions,
        // including a parenthesized bare boolean column.
        assert!(parse_filter_expr("(active) AND qty > 1")
            .unwrap()
            .evaluate(&text_row(&[("active", "t"), ("qty", "2")])));
        assert!(parse_filter_expr("NOT (qty * price > 100)")
            .unwrap()
            .evaluate(&text_row(&[("qty", "1"), ("price", "40")])));
        // Errors stay loud: dangling operator, LIKE/boolean-test
        // on a value lhs, comparison of comparisons.
        assert!(parse_filter_expr("qty * > 100").is_err());
        assert!(parse_filter_expr("(a + b) LIKE 'x%'").is_err());
        assert!(parse_filter_expr("(a + b) IS TRUE").is_err());
        assert!(parse_filter_expr("a > b > c").is_err());
        assert!(parse_filter_expr("100").is_err());
    }

    #[test]
    fn is_not_null_requires_a_value() {
        let expr = parse_filter_expr("status IS NOT NULL").unwrap();
        assert!(expr.evaluate(&text_row(&[("status", "active")])));
        assert!(!expr.evaluate(&text_row(&[])));
        assert!(!expr.evaluate(&row_cv(&[("status", ColVal::Null)])));
    }

    #[test]
    fn not_negates_with_kleene_null_semantics() {
        // PG: NOT true = false, NOT false = true, NOT NULL = NULL —
        // so NOT (col = 1) must not start matching NULL/missing rows.
        let expr = parse_filter_expr("NOT (status = 'archived')").unwrap();
        assert_eq!(expr.eval(&text_row(&[("status", "archived")])), Some(false));
        assert_eq!(expr.eval(&text_row(&[("status", "active")])), Some(true));
        assert_eq!(expr.eval(&text_row(&[])), None);
        assert_eq!(
            expr.eval(&row_cv(&[("status", ColVal::Null)])),
            None,
            "NOT NULL stays unknown"
        );
        // Without parentheses NOT binds to the comparison, tighter
        // than AND (SQL precedence): (NOT a = 1) AND b = 2.
        let expr = parse_filter_expr("NOT a = 1 AND b = 2").unwrap();
        assert_eq!(expr.eval(&text_row(&[("a", "2"), ("b", "2")])), Some(true));
        assert_eq!(expr.eval(&text_row(&[("a", "1"), ("b", "2")])), Some(false));
        assert_eq!(
            expr.eval(&text_row(&[("a", "2"), ("b", "3")])),
            Some(false),
            "NOT must not swallow the AND"
        );
        // Double negation and NOT over IS NULL.
        let expr = parse_filter_expr("NOT NOT deleted_at IS NULL").unwrap();
        assert_eq!(expr.eval(&text_row(&[])), Some(true));
        assert_eq!(
            expr.eval(&text_row(&[("deleted_at", "2026-01-01")])),
            Some(false)
        );
        assert_eq!(
            parse_filter_expr("NOT a = 1").unwrap().columns(),
            vec!["a"],
            "referenced columns see through NOT"
        );
        assert!(parse_filter_expr("NOT").is_err());
        assert!(parse_filter_expr("a = 1 AND NOT").is_err());
    }

    #[test]
    fn in_list_uses_sql_kleene_semantics() {
        let expr = parse_filter_expr("status IN ('active', 'pending')").unwrap();
        assert_eq!(expr.eval(&text_row(&[("status", "active")])), Some(true));
        assert_eq!(expr.eval(&text_row(&[("status", "done")])), Some(false));
        assert_eq!(expr.eval(&text_row(&[])), None, "NULL cell is unknown");
        // Numeric elements keep exact-decimal comparison.
        let expr = parse_filter_expr("id IN (9007199254740993, 7)").unwrap();
        assert_eq!(
            expr.eval(&text_row(&[("id", "9007199254740992")])),
            Some(false),
            "bigint neighbour must not match through f64 rounding"
        );
        assert_eq!(expr.eval(&text_row(&[("id", "7")])), Some(true));
        // NULL in the list: a match is still true, no match is
        // unknown — and NOT IN over such a list never matches (SQL).
        let expr = parse_filter_expr("status IN ('active', NULL)").unwrap();
        assert_eq!(expr.eval(&text_row(&[("status", "active")])), Some(true));
        assert_eq!(expr.eval(&text_row(&[("status", "done")])), None);
        let expr = parse_filter_expr("status NOT IN ('active', NULL)").unwrap();
        assert_eq!(expr.eval(&text_row(&[("status", "done")])), None);
        assert_eq!(expr.eval(&text_row(&[("status", "active")])), Some(false));
        let expr = parse_filter_expr("status NOT IN ('active', 'pending')").unwrap();
        assert_eq!(expr.eval(&text_row(&[("status", "done")])), Some(true));
        assert_eq!(
            parse_filter_expr("status IN ('a') AND amount > 1")
                .unwrap()
                .columns(),
            vec!["status", "amount"]
        );
        for bad in [
            "status IN ()",
            "status IN ('a',)",
            "status IN 'a'",
            "status IN ('a'",
            "status NOT ('a')",
            // A bare identifier in the list is a column reference
            // now, not an error: `status IN (active)`.
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn signed_and_leading_dot_number_literals() {
        // All valid SQL numeric literal forms; exact-decimal
        // comparison must see through the spelling.
        for (expr, cell, want) in [
            ("amount > .5", "0.6", true),
            ("amount > .5", "0.5", false),
            ("amount = +5", "5", true),
            ("amount = +.5", "0.50", true),
            ("amount = -.5", "-0.5", true),
            ("amount < -0.5", "-.6", true),
            ("amount = 5.", "5", true),
            ("amount IN (.5, +7)", "7", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .eval(&text_row(&[("amount", cell)])),
                Some(want),
                "{expr} against {cell}"
            );
        }
        for bad in [
            "amount > .",
            "amount > +",
            "amount > -",
            "amount > +.",
            "amount > +.e3",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn underscore_digit_grouping_in_number_literals() {
        // PostgreSQL 16+ readability underscores between digits;
        // exact-decimal comparison must see through the grouping.
        for (expr, cell, want) in [
            ("amount = 1_000", "1000", true),
            ("amount = 1_000_000", "999999", false),
            ("amount > 1_000.5", "1000.6", true),
            ("amount = 1.618_034", "1.618034", true),
            ("amount = 1e1_0", "10000000000", true),
            ("amount = -1_000", "-1000", true),
            ("amount IN (1_000, 2_000)", "2000", true),
            // bigint neighbour still distinguished exactly
            ("amount = 9_007_199_254_740_993", "9007199254740992", false),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .eval(&text_row(&[("amount", cell)])),
                Some(want),
                "{expr} against {cell}"
            );
        }
        for bad in [
            "amount = 1__000",
            "amount = 1_",
            "amount = 1_.5",
            "amount = 1._5",
            "amount = 1_e3",
            "amount = 1e_3",
            "amount = 1e+_3",
            // `_1000` is a column reference now (as in PG, where it
            // is a valid identifier), not a malformed number.
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn non_decimal_integer_literals() {
        // PostgreSQL 16+ radix literals, converted exactly; the
        // underscore may also sit right after the prefix (`0o_1_755`
        // is PostgreSQL's own documented example).
        for (expr, cell, want) in [
            ("amount = 0xFFFF", "65535", true),
            ("amount = 0Xff_ff", "65535", true),
            ("amount = 0o_1_755", "1005", true),
            ("amount = 0b1001", "9", true),
            ("amount = -0x10", "-16", true),
            ("amount IN (0x10, 0o20, 0b10000)", "16", true),
            // beyond f64 integer precision, still exact
            ("amount = 0x20000000000001", "9007199254740993", true),
            ("amount = 0x20000000000001", "9007199254740992", false),
            ("amount = 0x0", "0", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .eval(&text_row(&[("amount", cell)])),
                Some(want),
                "{expr} against {cell}"
            );
        }
        for bad in [
            "amount = 0x",
            "amount = 0x_",
            "amount = 0x__1",
            "amount = 0x1_",
            "amount = 0x1g",
            "amount = 0b102",
            "amount = 0o8",
            "amount = 0x1.5",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn is_distinct_from_is_null_safe() {
        // SQL: IS [NOT] DISTINCT FROM never yields unknown — two
        // NULLs are not distinct, NULL vs a value is distinct.
        let cases: &[(&str, Option<&str>, bool)] = &[
            ("status IS DISTINCT FROM 'active'", Some("active"), false),
            ("status IS DISTINCT FROM 'active'", Some("pending"), true),
            ("status IS DISTINCT FROM 'active'", None, true),
            ("status IS NOT DISTINCT FROM 'active'", Some("active"), true),
            (
                "status IS NOT DISTINCT FROM 'active'",
                Some("pending"),
                false,
            ),
            ("status IS NOT DISTINCT FROM 'active'", None, false),
            ("status IS DISTINCT FROM NULL", None, false),
            ("status IS DISTINCT FROM NULL", Some("active"), true),
            ("status IS NOT DISTINCT FROM NULL", None, true),
            ("status IS NOT DISTINCT FROM NULL", Some("active"), false),
            // exact-decimal and boolean equality underneath
            (
                "amount IS NOT DISTINCT FROM 9007199254740993",
                Some("9007199254740993"),
                true,
            ),
            (
                "amount IS DISTINCT FROM 9007199254740993",
                Some("9007199254740992"),
                true,
            ),
            ("active IS NOT DISTINCT FROM true", Some("t"), true),
            ("active IS DISTINCT FROM true", Some("f"), true),
        ];
        for (expr, cell, want) in cases {
            let row = match cell {
                Some(v) => text_row(&[("status", v), ("amount", v), ("active", v)]),
                None => text_row(&[]),
            };
            assert_eq!(
                parse_filter_expr(expr).unwrap().eval(&row),
                Some(*want),
                "{expr} against {cell:?}"
            );
        }
        // columns() sees through it; AND/OR binding still works.
        let expr = parse_filter_expr("a IS DISTINCT FROM 1 AND b = 2").unwrap();
        assert_eq!(expr.columns(), vec!["a", "b"]);
        for bad in [
            "status IS DISTINCT 'active'",
            "status IS DISTINCT FROM",
            "status IS NOT DISTINCT 'active'",
            "status DISTINCT FROM 'active'",
            // `IS DISTINCT FROM other_col` is a column reference
            // now, not an error.
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn bare_boolean_column_predicate() {
        // SQL: a bare boolean column is a predicate; NULL is
        // unknown, so neither `active` nor `NOT active` matches.
        let cases: &[(&str, Option<&str>, Option<bool>)] = &[
            ("active", Some("t"), Some(true)),
            ("active", Some("f"), Some(false)),
            ("active", Some("true"), Some(true)),
            ("active", None, None),
            ("NOT active", Some("t"), Some(false)),
            ("NOT active", Some("f"), Some(true)),
            ("NOT active", None, None),
            // non-boolean cell: unknown, never matches either way
            ("active", Some("yes"), None),
            ("NOT active", Some("yes"), None),
            // binds with AND/OR and parentheses
            ("active AND amount > 10", Some("t"), Some(true)),
            ("(active)", Some("f"), Some(false)),
        ];
        for (expr, cell, want) in cases {
            let row = match cell {
                Some(v) => text_row(&[("active", v), ("amount", "20")]),
                None => text_row(&[("amount", "20")]),
            };
            assert_eq!(
                parse_filter_expr(expr).unwrap().eval(&row),
                *want,
                "{expr} against {cell:?}"
            );
        }
        let expr = parse_filter_expr("active AND amount > 10").unwrap();
        assert_eq!(expr.columns(), vec!["active", "amount"]);
        for bad in ["active 'x'", "active 1", "active active", "active, amount"] {
            assert!(parse_filter_expr(bad).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn and_propagates_null_unless_false() {
        let expr = parse_filter_expr("a = 1 AND b = 2").unwrap();
        assert_eq!(expr.eval(&text_row(&[("a", "1"), ("b", "3")])), Some(false));
        assert_eq!(
            expr.eval(&text_row(&[("a", "1")])),
            None,
            "unknown AND true is unknown"
        );
        assert_eq!(
            expr.eval(&text_row(&[("a", "2")])),
            Some(false),
            "false AND unknown is false"
        );
    }

    #[test]
    fn or_propagates_null_unless_true() {
        let expr = parse_filter_expr("a = 1 OR b = 2").unwrap();
        assert_eq!(expr.eval(&text_row(&[("a", "1")])), Some(true));
        assert_eq!(
            expr.eval(&text_row(&[("a", "2")])),
            None,
            "false OR unknown is unknown"
        );
        assert_eq!(expr.eval(&text_row(&[("a", "2"), ("b", "3")])), Some(false));
    }

    #[test]
    fn precedence_behavior_or_and() {
        let expr = parse_filter_expr("a = 1 OR b = 2 AND c = 3").unwrap();
        assert!(expr.evaluate(&text_row(&[("a", "1"), ("b", "9"), ("c", "9")])));
        assert!(expr.evaluate(&text_row(&[("a", "9"), ("b", "2"), ("c", "3")])));
        assert!(!expr.evaluate(&text_row(&[("a", "9"), ("b", "2"), ("c", "4")])));
    }

    // ── Parser errors ────────────────────────────────────────────────────────

    #[test]
    fn like_ilike_pg_pattern_semantics() {
        let m = |expr: &str, name: &str| {
            parse_filter_expr(expr)
                .unwrap()
                .eval(&text_row(&[("name", name)]))
        };
        // % any run, _ exactly one character (Unicode scalar).
        assert_eq!(m("name LIKE 'a%'", "abc"), Some(true));
        assert_eq!(m("name LIKE 'a%'", "a"), Some(true));
        assert_eq!(m("name LIKE 'a_c'", "abc"), Some(true));
        assert_eq!(m("name LIKE 'a_c'", "ac"), Some(false));
        assert_eq!(m("name LIKE '_'", "é"), Some(true));
        assert_eq!(m("name LIKE '%b%b%'", "abb"), Some(true));
        assert_eq!(m("name LIKE '%b%b%'", "ab"), Some(false));
        // Case: LIKE sensitive, ILIKE folds.
        assert_eq!(m("name LIKE 'A%'", "abc"), Some(false));
        assert_eq!(m("name ILIKE 'A%'", "abc"), Some(true));
        assert_eq!(m("name NOT ILIKE 'a%'", "xyz"), Some(true));
        assert_eq!(m("name NOT LIKE 'a%'", "abc"), Some(false));
        // Default escape \\ makes %/_ literal; ESCAPE '' disables;
        // custom escape character.
        assert_eq!(m(r"name LIKE 'a\%b'", "a%b"), Some(true));
        assert_eq!(m(r"name LIKE 'a\%b'", "axb"), Some(false));
        assert_eq!(m(r"name LIKE 'a\b' ESCAPE ''", r"a\b"), Some(true));
        assert_eq!(m("name LIKE 'a!%b' ESCAPE '!'", "a%b"), Some(true));
        // NULL/missing cell is unknown, NOT LIKE included.
        let expr = parse_filter_expr("name NOT LIKE 'a%'").unwrap();
        assert_eq!(expr.eval(&text_row(&[])), None);
        assert_eq!(expr.eval(&row_cv(&[("name", ColVal::Null)])), None);
        assert_eq!(expr.columns(), vec!["name"]);
        // Errors: non-string pattern, multi-char ESCAPE, dangling
        // escape, bare LIKE keyword misuse.
        for bad in [
            "name LIKE 5",
            "name LIKE NULL",
            "name LIKE 'a' ESCAPE 'ab'",
            r"name LIKE 'a\'",
            "name NOT ESCAPE 'a'",
            "name LIKE",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn like_accepts_text_value_left_hand_side() {
        let row = text_row(&[("first", "Ada"), ("last", "Lovelace"), ("nick", "ada")]);
        let m = |expr: &str| parse_filter_expr(expr).unwrap().eval(&row);
        // Concatenation, COALESCE/CASE/NULLIF, string literal, and
        // parenthesized column left-hand sides, NOT/ILIKE/ESCAPE.
        assert_eq!(m("first || ' ' || last LIKE 'Ada %'"), Some(true));
        assert_eq!(m("first || ' ' || last NOT LIKE 'Ada %'"), Some(false));
        assert_eq!(m("first || last ILIKE 'adalovelace'"), Some(true));
        assert_eq!(m("COALESCE(nick, first) LIKE 'a%'"), Some(true));
        assert_eq!(m("COALESCE(missing, first) LIKE 'A%'"), Some(true));
        assert_eq!(
            m("CASE WHEN first = 'Ada' THEN last ELSE first END LIKE 'Love%'"),
            Some(true)
        );
        assert_eq!(m("NULLIF(first, 'Bob') LIKE 'A_a'"), Some(true));
        assert_eq!(m("'abc' LIKE 'a%'"), Some(true));
        assert_eq!(m("(first) LIKE 'A%'"), Some(true));
        assert_eq!(m(r"first || '%' LIKE 'Ada\%'"), Some(true));
        // A NULL left-hand side is unknown, NOT LIKE included.
        assert_eq!(m("missing || last LIKE 'A%'"), None);
        assert_eq!(m("COALESCE(missing, alsomissing) NOT LIKE 'A%'"), None);
        assert_eq!(m("NULLIF(first, 'Ada') LIKE 'A%'"), None);
        let expr = parse_filter_expr("first || ' ' || last LIKE 'Ada %'").unwrap();
        assert_eq!(expr.columns(), vec!["first", "last"]);
        // Arithmetic/numeric/boolean/NULL left-hand sides stay
        // parse errors (type errors in PG).
        for bad in [
            "(qty + 1) LIKE 'x%'",
            "qty + 1 LIKE 'x%'",
            "5 LIKE 'x%'",
            "true LIKE 't%'",
            "NULL LIKE 'x%'",
            "first || last LIKE 5",
            "first || last NOT ESCAPE 'a'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn between_uses_sql_kleene_semantics() {
        let m = |expr: &str, amount: &str| {
            parse_filter_expr(expr)
                .unwrap()
                .eval(&text_row(&[("amount", amount)]))
        };
        // Inclusive bounds, exact-decimal comparison.
        assert_eq!(m("amount BETWEEN 10 AND 20", "10"), Some(true));
        assert_eq!(m("amount BETWEEN 10 AND 20", "20"), Some(true));
        assert_eq!(m("amount BETWEEN 10 AND 20", "9.99"), Some(false));
        assert_eq!(m("amount BETWEEN 10 AND 20", "20.01"), Some(false));
        assert_eq!(
            m(
                "amount BETWEEN 9007199254740993 AND 9007199254740995",
                "9007199254740992"
            ),
            Some(false)
        );
        // String bounds compare as text; NOT BETWEEN negates.
        assert_eq!(m("amount BETWEEN 'b' AND 'd'", "c"), Some(true));
        assert_eq!(m("amount NOT BETWEEN 10 AND 20", "15"), Some(false));
        assert_eq!(m("amount NOT BETWEEN 10 AND 20", "25"), Some(true));
        // The inner AND is consumed by BETWEEN: a following AND/OR
        // still binds at expression level.
        let expr = parse_filter_expr("amount BETWEEN 10 AND 20 AND amount != 15").unwrap();
        assert_eq!(expr.eval(&text_row(&[("amount", "15")])), Some(false));
        assert_eq!(expr.eval(&text_row(&[("amount", "16")])), Some(true));
        assert_eq!(expr.columns(), vec!["amount"]);
        // NULL cell / NULL bound: unknown unless already decided,
        // NOT BETWEEN included (SQL three-valued logic).
        let expr = parse_filter_expr("amount NOT BETWEEN 10 AND 20").unwrap();
        assert_eq!(expr.eval(&text_row(&[])), None);
        assert_eq!(expr.eval(&row_cv(&[("amount", ColVal::Null)])), None);
        assert_eq!(m("amount BETWEEN NULL AND 20", "15"), None);
        assert_eq!(m("amount BETWEEN NULL AND 20", "25"), Some(false));
        // Errors: missing AND/bound. A bare identifier bound is
        // a column reference now.
        for bad in [
            "amount BETWEEN 10",
            "amount BETWEEN 10 OR 20",
            "amount BETWEEN AND 20",
            "amount BETWEEN 10 AND",
            "amount BETWEEN SYMMETRIC 10 OR 20",
            "amount BETWEEN SYMMETRIC SYMMETRIC 10 AND 20",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn empty_expression_is_an_error() {
        assert!(parse_filter_expr("").is_err());
        assert!(parse_filter_expr("   ").is_err());
    }

    #[test]
    fn trailing_tokens_are_rejected() {
        assert!(parse_filter_expr("a = 1 )").is_err());
        assert!(parse_filter_expr("a = 1 AND").is_err());
        assert!(parse_filter_expr("a = 1 b = 2").is_err());
    }

    #[test]
    fn unclosed_parenthesis_is_an_error() {
        assert!(parse_filter_expr("(a = 1").is_err());
    }

    #[test]
    fn missing_value_or_operator_is_an_error() {
        assert!(parse_filter_expr("a =").is_err());
        assert!(parse_filter_expr("a 1").is_err());
        // A bare column is a boolean predicate now, not an error.
        assert!(parse_filter_expr("a").is_ok());
        assert!(parse_filter_expr("a IS").is_err());
    }

    #[test]
    fn unknown_character_is_an_error() {
        assert!(parse_filter_expr("a @ 1").is_err());
        assert!(parse_filter_expr("a = 'unterminated").is_err());
    }

    // ── parse_where_arg / table prefix ───────────────────────────────────────

    #[test]
    fn where_arg_without_prefix_is_global() {
        let (key, expr) = parse_where_arg("amount > 100").unwrap();
        assert_eq!(key, None);
        assert_eq!(
            expr,
            cmp("amount", Operator::Gt, Value::Num("100".to_string()))
        );
    }

    #[test]
    fn string_concatenation_is_pg_text() {
        // Both sides, chained, with a literal separator.
        let expr = parse_filter_expr("first || ' ' || last = 'Ada Lovelace'").unwrap();
        assert!(expr.evaluate(&text_row(&[("first", "Ada"), ("last", "Lovelace")])));
        assert!(!expr.evaluate(&text_row(&[("first", "Ada"), ("last", "Byron")])));
        assert_eq!(expr.columns(), vec!["first", "last"]);
        assert!(parse_filter_expr("code = prefix || '-' || num")
            .unwrap()
            .evaluate(&text_row(&[
                ("code", "AB-7"),
                ("prefix", "AB"),
                ("num", "7")
            ])));
        // `||` binds looser than arithmetic: the sum is
        // concatenated, in normalized decimal form.
        assert!(parse_filter_expr("'n=' || qty + 1 = 'n=3'")
            .unwrap()
            .evaluate(&text_row(&[("qty", "2")])));
        assert!(parse_filter_expr("(0.1 + 0.2) || '' = '0.3'")
            .unwrap()
            .evaluate(&text_row(&[])));
        assert!(parse_filter_expr("qty * price || '' = '120'")
            .unwrap()
            .evaluate(&text_row(&[("qty", "3"), ("price", "40")])));
        // Numeric literals keep their written form; boolean
        // literals render as PG text; a boolean cell is its
        // `t`/`f` text.
        assert!(parse_filter_expr("1.50 || '' = '1.50'")
            .unwrap()
            .evaluate(&text_row(&[])));
        assert!(parse_filter_expr("true || '!' = 'true!'")
            .unwrap()
            .evaluate(&text_row(&[])));
        assert!(parse_filter_expr("active || '' = 't'")
            .unwrap()
            .evaluate(&text_row(&[("active", "t")])));
        // IN elements and DISTINCT FROM take concatenations.
        assert!(parse_filter_expr("a || b IN ('xy', 'zz')")
            .unwrap()
            .evaluate(&text_row(&[("a", "x"), ("b", "y")])));
        assert!(parse_filter_expr("a || b IS DISTINCT FROM 'xy'")
            .unwrap()
            .evaluate(&text_row(&[("a", "x"), ("b", "z")])));
        // A NULL/missing operand makes the whole concatenation
        // NULL: comparison unknown, IS NULL holds, DISTINCT FROM
        // is null-safe — never a partial string.
        let row = row_cv(&[("a", ColVal::Null), ("b", ColVal::Text("y".to_string()))]);
        assert_eq!(parse_filter_expr("a || b = 'y'").unwrap().eval(&row), None);
        assert_eq!(
            parse_filter_expr("(a || b) IS NULL").unwrap().eval(&row),
            Some(true)
        );
        assert_eq!(
            parse_filter_expr("a || b IS NOT DISTINCT FROM NULL")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        assert_eq!(
            parse_filter_expr("missing || 'x' = 'x'")
                .unwrap()
                .eval(&row),
            None
        );
        // Parenthesized concatenation as a comparison lhs.
        assert!(parse_filter_expr("(a || b) = 'xy' AND c > 1")
            .unwrap()
            .evaluate(&text_row(&[("a", "x"), ("b", "y"), ("c", "2")])));
        // Errors stay loud: single `|`, dangling `||`, arithmetic
        // over a concatenation.
        for bad in ["a | b = 'x'", "a || = 'x'", "(a || b) + 1 = 2", "a ||"] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn case_expressions_follow_pg_semantics() {
        // Searched CASE on either side; first true WHEN wins.
        let expr = parse_filter_expr(
            "CASE WHEN amount > 100 THEN 'big' WHEN amount > 10 THEN 'mid' ELSE 'small' END = 'big'",
        )
        .unwrap();
        assert!(expr.evaluate(&text_row(&[("amount", "150")])));
        assert!(!expr.evaluate(&text_row(&[("amount", "50")])));
        assert_eq!(expr.columns(), vec!["amount"]);
        assert!(
            parse_filter_expr("'mid' = CASE WHEN amount > 100 THEN 'big' ELSE 'mid' END")
                .unwrap()
                .evaluate(&text_row(&[("amount", "5")]))
        );
        // Simple CASE desugars to equality branches.
        let expr = parse_filter_expr("CASE status WHEN 'a' THEN 1 WHEN 'b' THEN 2 ELSE 0 END = 2")
            .unwrap();
        assert!(expr.evaluate(&text_row(&[("status", "b")])));
        assert!(!expr.evaluate(&text_row(&[("status", "z")])));
        // Unknown WHEN is skipped, not fatal; no ELSE + no match
        // is NULL (comparison unknown, IS NULL holds).
        let row = row_cv(&[("amount", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("CASE WHEN amount > 100 THEN 'big' END = 'big'")
                .unwrap()
                .eval(&row),
            None
        );
        assert_eq!(
            parse_filter_expr("(CASE WHEN amount > 100 THEN 'big' END) IS NULL")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        assert!(
            parse_filter_expr("CASE WHEN amount > 100 THEN 'big' ELSE 'small' END = 'small'")
                .unwrap()
                .evaluate(&text_row(&[]))
        );
        // A NULL simple-CASE operand matches no WHEN, not even
        // WHEN NULL (PG equality semantics).
        assert_eq!(
            parse_filter_expr("CASE amount WHEN NULL THEN 'x' ELSE 'y' END = 'y'")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        // Branch values are full values: arithmetic, columns,
        // concatenation, nested CASE; CASE in IN / DISTINCT FROM /
        // concatenation; bare boolean CASE predicate.
        assert!(
            parse_filter_expr("CASE WHEN qty > 0 THEN qty * price ELSE 0 END > 100")
                .unwrap()
                .evaluate(&text_row(&[("qty", "3"), ("price", "40")]))
        );
        assert!(parse_filter_expr(
            "code IN (CASE WHEN vip = 't' THEN 'gold' ELSE 'std' END, 'trial')"
        )
        .unwrap()
        .evaluate(&text_row(&[("code", "std"), ("vip", "f")])));
        assert!(
            parse_filter_expr("(CASE WHEN a = 1 THEN 'x' END) || '!' = 'x!'")
                .unwrap()
                .evaluate(&text_row(&[("a", "1")]))
        );
        assert!(parse_filter_expr(
            "CASE WHEN a = 1 THEN CASE WHEN b = 2 THEN 'both' ELSE 'a' END ELSE 'none' END = 'both'"
        )
        .unwrap()
        .evaluate(&text_row(&[("a", "1"), ("b", "2")])));
        assert!(
            parse_filter_expr("CASE WHEN active THEN true ELSE false END AND amount > 1")
                .unwrap()
                .evaluate(&text_row(&[("active", "t"), ("amount", "2")]))
        );
        assert_eq!(
            parse_filter_expr("CASE WHEN active THEN true END")
                .unwrap()
                .eval(&text_row(&[])),
            None
        );
        // Errors stay loud.
        for bad in [
            "CASE WHEN a = 1 THEN 'x' = 'x'",
            "CASE ELSE 'x' END = 'x'",
            "CASE WHEN a = 1 'x' END = 'x'",
            "CASE a WHEN 1 THEN 'x' ELSE END = 'x'",
            "(CASE WHEN a = 1 THEN 2 END) + 1 = 3",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn coalesce_and_nullif_follow_pg_semantics() {
        // COALESCE picks the first non-NULL argument on either
        // side; missing columns count as NULL.
        let expr = parse_filter_expr("COALESCE(nickname, name, 'anon') = 'Ada'").unwrap();
        assert!(expr.evaluate(&text_row(&[("name", "Ada")])));
        assert!(!expr.evaluate(&text_row(&[("nickname", "ada"), ("name", "Ada")])));
        assert_eq!(expr.columns(), vec!["nickname", "name"]);
        assert!(parse_filter_expr("'anon' = coalesce(nickname, 'anon')")
            .unwrap()
            .evaluate(&text_row(&[])));
        // All-NULL COALESCE is NULL: comparison unknown, IS NULL
        // holds; a NULL arithmetic argument falls through.
        let row = row_cv(&[("a", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("COALESCE(a, NULL) = 1")
                .unwrap()
                .eval(&row),
            None
        );
        assert_eq!(
            parse_filter_expr("COALESCE(a, NULL) IS NULL")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        assert!(parse_filter_expr("COALESCE(qty * price, 0) = 0")
            .unwrap()
            .evaluate(&text_row(&[("qty", "x"), ("price", "2")])));
        // NULLIF: equal is NULL, unequal keeps the first value,
        // a NULL second argument keeps it too, NULL first stays
        // NULL. Equality is the comparison equality (exact
        // decimal: 1.0 = 1).
        assert_eq!(
            parse_filter_expr("NULLIF(status, 'draft') IS NULL")
                .unwrap()
                .eval(&text_row(&[("status", "draft")])),
            Some(true)
        );
        assert!(parse_filter_expr("NULLIF(status, 'draft') = 'live'")
            .unwrap()
            .evaluate(&text_row(&[("status", "live")])));
        assert!(parse_filter_expr("NULLIF(status, NULL) = 'live'")
            .unwrap()
            .evaluate(&text_row(&[("status", "live")])));
        assert_eq!(
            parse_filter_expr("NULLIF(amount, 1) IS NULL")
                .unwrap()
                .eval(&text_row(&[("amount", "1.0")])),
            Some(true)
        );
        assert_eq!(
            parse_filter_expr("NULLIF(a, 1) = 1").unwrap().eval(&row),
            None
        );
        // Nested / IN / concatenation / bare boolean predicate;
        // a column literally named coalesce still works bare.
        assert!(
            parse_filter_expr("code IN (COALESCE(tier, 'std'), NULLIF(code, 'x'))")
                .unwrap()
                .evaluate(&text_row(&[("code", "std")]))
        );
        assert!(parse_filter_expr("COALESCE(nickname, 'a') || '!' = 'a!'")
            .unwrap()
            .evaluate(&text_row(&[])));
        assert!(parse_filter_expr("COALESCE(active, true) AND amount > 1")
            .unwrap()
            .evaluate(&text_row(&[("amount", "2")])));
        assert!(parse_filter_expr("coalesce = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("coalesce", "x")])));
        // Errors stay loud.
        for bad in [
            "COALESCE() = 1",
            "COALESCE(a,) = 1",
            "NULLIF(a) = 1",
            "NULLIF(a, b, c) = 1",
            "COALESCE(a, 1) + 1 = 2",
            "a = NULLIF(b, 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn where_arg_with_schema_qualified_prefix() {
        let (key, expr) = parse_where_arg("public.orders:status = 'active'").unwrap();
        assert_eq!(key, Some(("public".to_string(), "orders".to_string())));
        assert_eq!(
            expr,
            cmp("status", Operator::Eq, Value::Str("active".to_string()))
        );
    }

    #[test]
    fn where_arg_empty_expression_is_an_error() {
        assert!(parse_where_arg("public.orders:  ").is_err());
    }

    // ── RowFilter::from_sources ──────────────────────────────────────────────

    fn insert_event(schema: &str, table: &str, pairs: &[(&str, &str)]) -> WalEvent {
        WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: schema.to_string(),
            table: table.to_string(),
            schema_version: None,
            snapshot: false,
            new: text_row(pairs),
        }
    }

    #[test]
    fn from_sources_parses_config_then_cli() {
        let rf = RowFilter::from_sources(
            &["status = 'active'".to_string()],
            &["public.orders:amount > 100".to_string()],
        )
        .unwrap();
        assert_eq!(rf.filters.len(), 2);

        let orders_ok = insert_event(
            "public",
            "orders",
            &[("status", "active"), ("amount", "150")],
        );
        let orders_low = insert_event(
            "public",
            "orders",
            &[("status", "active"), ("amount", "50")],
        );
        let other_ok = insert_event("public", "users", &[("status", "active")]);
        let other_bad = insert_event("public", "users", &[("status", "inactive")]);
        assert!(rf.should_forward(&orders_ok));
        assert!(
            !rf.should_forward(&orders_low),
            "specific rule must gate its table"
        );
        assert!(
            rf.should_forward(&other_ok),
            "specific rule must not leak onto other tables"
        );
        assert!(
            !rf.should_forward(&other_bad),
            "global rule must apply to every table"
        );
    }

    #[test]
    fn from_sources_error_propagates() {
        assert!(RowFilter::from_sources(&["public.orders:".to_string()], &[]).is_err());
        assert!(RowFilter::from_sources(&[], &["a = 1 AND".to_string()]).is_err());
    }

    #[test]
    fn text_functions_follow_pg_semantics() {
        // LOWER/UPPER/TRIM on either side; TRIM removes spaces
        // only (PG default), not other whitespace.
        let expr = parse_filter_expr("LOWER(email) = 'ada@example.com'").unwrap();
        assert!(expr.evaluate(&text_row(&[("email", "Ada@Example.COM")])));
        assert_eq!(expr.columns(), vec!["email"]);
        assert!(parse_filter_expr("'ADA' = upper(name)")
            .unwrap()
            .evaluate(&text_row(&[("name", "Ada")])));
        assert!(parse_filter_expr("TRIM(code) = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("code", "  x  ")])));
        assert!(!parse_filter_expr("TRIM(code) = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("code", "\tx\t")])));
        assert!(parse_filter_expr("BTRIM(code) = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("code", " x ")])));
        // LENGTH counts characters, not bytes, and compares
        // numerically (a non-numeric other side is unknown).
        assert!(parse_filter_expr("LENGTH(name) = 3")
            .unwrap()
            .evaluate(&text_row(&[("name", "緋璃・")])));
        assert!(parse_filter_expr("CHAR_LENGTH(name) > 2")
            .unwrap()
            .evaluate(&text_row(&[("name", "Ada")])));
        assert_eq!(
            parse_filter_expr("LENGTH(name) > 'abc'")
                .unwrap()
                .eval(&text_row(&[("name", "Ada")])),
            None
        );
        // Arguments are full text values: concatenation, nested
        // calls, COALESCE; results compose with concatenation,
        // IN, DISTINCT FROM, and LIKE.
        assert!(
            parse_filter_expr("LOWER(first || ' ' || last) = 'ada lovelace'")
                .unwrap()
                .evaluate(&text_row(&[("first", "Ada"), ("last", "Lovelace")]))
        );
        assert!(parse_filter_expr("LENGTH(TRIM(code)) = 1")
            .unwrap()
            .evaluate(&text_row(&[("code", " x ")])));
        assert!(parse_filter_expr("LOWER(COALESCE(nick, name)) = 'ada'")
            .unwrap()
            .evaluate(&text_row(&[("name", "ADA")])));
        assert!(parse_filter_expr("UPPER(name) || '!' = 'ADA!'")
            .unwrap()
            .evaluate(&text_row(&[("name", "Ada")])));
        assert!(parse_filter_expr("code IN (LOWER(tier), 'std')")
            .unwrap()
            .evaluate(&text_row(&[("code", "gold"), ("tier", "GOLD")])));
        assert!(parse_filter_expr("LOWER(name) LIKE 'a%'")
            .unwrap()
            .evaluate(&text_row(&[("name", "Ada")])));
        // NULL in, NULL out: comparison and LIKE unknown, IS NULL
        // holds, DISTINCT FROM stays null-safe.
        let row = row_cv(&[("email", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("LOWER(email) = 'a@b.c'")
                .unwrap()
                .eval(&row),
            None
        );
        assert_eq!(
            parse_filter_expr("LENGTH(email) IS NULL")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        assert_eq!(
            parse_filter_expr("LOWER(missing) NOT LIKE 'a%'")
                .unwrap()
                .eval(&text_row(&[])),
            None
        );
        assert_eq!(
            parse_filter_expr("LOWER(email) IS DISTINCT FROM 'a@b.c'")
                .unwrap()
                .eval(&row),
            Some(true)
        );
        assert_eq!(
            parse_filter_expr("LOWER(NULL) IS NULL")
                .unwrap()
                .eval(&text_row(&[])),
            Some(true)
        );
        // A column literally named lower still works bare.
        assert!(parse_filter_expr("lower = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("lower", "x")])));
        // Errors stay loud: wrong arity, numeric/boolean/
        // arithmetic arguments, LENGTH as a LIKE left-hand side,
        // arithmetic over a call.
        for bad in [
            "LOWER() = 'x'",
            "LOWER(a, b) = 'x'",
            "LOWER(5) = 'x'",
            "UPPER(true) = 'TRUE'",
            "LENGTH(qty + 1) = 2",
            "LENGTH(name) LIKE '3'",
            "LENGTH(name) + 1 = 4",
            "LOWER(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn abs_follows_pg_semantics() {
        // Either side, exact decimal (no f64 rounding of a
        // bigint neighbour), nested and over arithmetic.
        let expr = parse_filter_expr("ABS(delta) > 100").unwrap();
        assert!(expr.evaluate(&text_row(&[("delta", "-150.25")])));
        assert!(!expr.evaluate(&text_row(&[("delta", "-50")])));
        assert_eq!(expr.columns(), vec!["delta"]);
        assert!(parse_filter_expr("100 < ABS(delta)")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-150")])));
        assert!(parse_filter_expr("ABS(delta) = 9007199254740993")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-9007199254740993")])));
        assert!(parse_filter_expr("ABS(qty - price) = 3")
            .unwrap()
            .evaluate(&text_row(&[("qty", "2"), ("price", "5")])));
        assert!(parse_filter_expr("ABS(ABS(delta)) = 7")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-7")])));
        assert!(parse_filter_expr("ABS(-5) = 5")
            .unwrap()
            .evaluate(&text_row(&[])));
        // The result is arithmetic: it composes with operators,
        // concatenation, IN, and BETWEEN.
        assert!(parse_filter_expr("ABS(delta) + 1 = 8")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-7")])));
        assert!(parse_filter_expr("'d=' || ABS(delta) = 'd=7.5'")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-7.50")])));
        assert!(parse_filter_expr("ABS(delta) IN (7, 8)")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-8")])));
        assert!(parse_filter_expr("ABS(delta) BETWEEN 5 AND 10")
            .unwrap()
            .evaluate(&text_row(&[("delta", "-7")])));
        // NULL/missing/non-numeric/non-finite operand is
        // unknown, as for arithmetic; IS NULL tests for it and
        // DISTINCT FROM stays null-safe.
        for row in [
            row_cv(&[("delta", ColVal::Null)]),
            text_row(&[]),
            text_row(&[("delta", "abc")]),
            text_row(&[("delta", "-Infinity")]),
        ] {
            assert_eq!(
                parse_filter_expr("ABS(delta) > 1").unwrap().eval(&row),
                None
            );
            assert_eq!(
                parse_filter_expr("ABS(delta) IS NULL").unwrap().eval(&row),
                Some(true)
            );
        }
        assert_eq!(
            parse_filter_expr("ABS(delta) IS DISTINCT FROM 7")
                .unwrap()
                .eval(&row_cv(&[("delta", ColVal::Null)])),
            Some(true)
        );
        // A column literally named abs still works bare.
        assert!(parse_filter_expr("abs = 5")
            .unwrap()
            .evaluate(&text_row(&[("abs", "5")])));
        // Errors stay loud: wrong arity, non-numeric argument
        // shapes, ABS as a LIKE left-hand side.
        for bad in [
            "ABS() = 1",
            "ABS(a, b) = 1",
            "ABS('x') = 1",
            "ABS(true) = 1",
            "ABS(NULL) IS NULL",
            "ABS(name || 'x') = 1",
            "ABS(COALESCE(delta, 0)) = 1",
            "ABS(LOWER(name)) = 1",
            "ABS(delta) LIKE '7'",
            "ABS(delta = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn ceil_floor_follow_pg_semantics() {
        // PG direction: CEIL toward +inf, FLOOR toward -inf,
        // exact decimal (bigint neighbour not f64-rounded).
        for (expr, val, want) in [
            ("CEIL(x) = 2", "1.1", true),
            ("CEIL(x) = 1", "1.0", true),
            ("CEIL(x) = -1", "-1.5", true),
            ("CEIL(x) = 0", "-0.001", true),
            ("CEILING(x) = 1", "0.001", true),
            ("FLOOR(x) = 1", "1.9", true),
            ("FLOOR(x) = -2", "-1.5", true),
            ("FLOOR(x) = -1", "-0.001", true),
            ("FLOOR(x) = 0", "0.999", true),
            ("CEIL(x) = 9007199254740993", "9007199254740992.5", true),
            ("FLOOR(x) = -9007199254740993", "-9007199254740992.5", true),
            ("CEIL(x) = 100000000000000000000", "1e20", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Either side, arithmetic/nested arguments, composition.
        assert!(parse_filter_expr("2 = CEIL(x)")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.1")])));
        assert!(parse_filter_expr("FLOOR(qty * price) = 7")
            .unwrap()
            .evaluate(&text_row(&[("qty", "3"), ("price", "2.5")])));
        assert!(parse_filter_expr("CEIL(ABS(x)) = 2")
            .unwrap()
            .evaluate(&text_row(&[("x", "-1.1")])));
        assert!(parse_filter_expr("FLOOR(x) + 1 = 2")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.9")])));
        assert!(parse_filter_expr("'n=' || CEIL(x) = 'n=2'")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.1")])));
        assert!(parse_filter_expr("CEIL(x) IN (2, 3)")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.1")])));
        assert_eq!(
            parse_filter_expr("CEIL(x) > 1").unwrap().columns(),
            vec!["x"]
        );
        // NULL/missing/non-numeric/non-finite operand is unknown.
        for row in [
            row_cv(&[("x", ColVal::Null)]),
            text_row(&[]),
            text_row(&[("x", "abc")]),
            text_row(&[("x", "Infinity")]),
        ] {
            assert_eq!(parse_filter_expr("FLOOR(x) > 1").unwrap().eval(&row), None);
            assert_eq!(
                parse_filter_expr("CEIL(x) IS NULL").unwrap().eval(&row),
                Some(true)
            );
        }
        // Columns literally named ceil/floor still work bare.
        assert!(parse_filter_expr("ceil = 5")
            .unwrap()
            .evaluate(&text_row(&[("ceil", "5")])));
        assert!(parse_filter_expr("floor = 5")
            .unwrap()
            .evaluate(&text_row(&[("floor", "5")])));
        for bad in [
            "CEIL() = 1",
            "FLOOR(a, b) = 1",
            "CEIL('x') = 1",
            "FLOOR(true) = 1",
            "CEIL(NULL) IS NULL",
            "FLOOR(name || 'x') = 1",
            "CEIL(COALESCE(x, 0)) = 1",
            "FLOOR(LOWER(name)) = 1",
            "CEIL(x) LIKE '2'",
            "CEILING(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn round_follows_pg_semantics() {
        // PG numeric: half away from zero, scale may be
        // negative, exact decimal (no f64 tie surprises).
        for (expr, val, want) in [
            ("ROUND(x) = 3", "2.5", true),
            ("ROUND(x) = -3", "-2.5", true),
            ("ROUND(x) = 2", "2.4", true),
            ("ROUND(x) = 0", "0.49", true),
            ("ROUND(x) = 1", "0.5", true),
            ("ROUND(x) = -1", "-0.5", true),
            ("ROUND(x, 2) = 1.24", "1.235", true),
            ("ROUND(x, 2) = 1.23", "1.234", true),
            ("ROUND(x, -1) = 120", "123.45", true),
            ("ROUND(x, -1) = 130", "125", true),
            ("ROUND(x, -2) = 0", "49", true),
            ("ROUND(x, 10) = 1.5", "1.5", true),
            ("ROUND(x) = 1000", "999.5", true),
            ("ROUND(x) = 9007199254740993", "9007199254740992.5", true),
            ("ROUND(x, 0) = 3", "2.5", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Scale from a column / arithmetic; composition.
        assert!(parse_filter_expr("ROUND(x, s) = 1.24")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.235"), ("s", "2")])));
        assert!(parse_filter_expr("ROUND(x, 1 + 1) = 1.24")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.235")])));
        assert!(parse_filter_expr("ROUND(x) + 1 = 4")
            .unwrap()
            .evaluate(&text_row(&[("x", "2.5")])));
        assert!(parse_filter_expr("ROUND(ABS(x), 1) = 2.6")
            .unwrap()
            .evaluate(&text_row(&[("x", "-2.55")])));
        assert_eq!(
            parse_filter_expr("ROUND(x, s) > 1").unwrap().columns(),
            vec!["x", "s"]
        );
        // NULL/missing/non-numeric operand or scale, and a
        // fractional scale, are unknown.
        for (expr, row) in [
            ("ROUND(x) > 1", row_cv(&[("x", ColVal::Null)])),
            ("ROUND(x) > 1", text_row(&[("x", "abc")])),
            ("ROUND(x, s) > 1", text_row(&[("x", "1.5")])),
            ("ROUND(x, 1.5) > 1", text_row(&[("x", "1.5")])),
            ("ROUND(x, s) > 1", text_row(&[("x", "1.5"), ("s", "2.5")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Column literally named round still works bare.
        assert!(parse_filter_expr("round = 5")
            .unwrap()
            .evaluate(&text_row(&[("round", "5")])));
        for bad in [
            "ROUND() = 1",
            "ROUND(a, b, c) = 1",
            "ROUND('x') = 1",
            "ROUND(x, 'a') = 1",
            "ROUND(true) = 1",
            "ROUND(NULL) IS NULL",
            "ROUND(name || 'x') = 1",
            "ROUND(COALESCE(x, 0)) = 1",
            "ROUND(x) LIKE '2'",
            "ROUND(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn trunc_follows_pg_semantics() {
        // PG numeric: toward zero at scale, scale may be
        // negative, exact decimal (never rounds up).
        for (expr, val, want) in [
            ("TRUNC(x) = 2", "2.9", true),
            ("TRUNC(x) = -2", "-2.9", true),
            ("TRUNC(x) = 0", "0.99", true),
            ("TRUNC(x) = 0", "-0.99", true),
            ("TRUNC(x, 2) = 1.23", "1.239", true),
            ("TRUNC(x, 2) = -1.23", "-1.239", true),
            ("TRUNC(x, -1) = 120", "129.9", true),
            ("TRUNC(x, -1) = -120", "-129.9", true),
            ("TRUNC(x, -2) = 0", "99", true),
            ("TRUNC(x, 10) = 1.5", "1.5", true),
            ("TRUNC(x) = 9007199254740993", "9007199254740993.9", true),
            ("TRUNC(x, 0) = 2", "2.9", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Scale from a column / arithmetic; composition.
        assert!(parse_filter_expr("TRUNC(x, s) = 1.23")
            .unwrap()
            .evaluate(&text_row(&[("x", "1.239"), ("s", "2")])));
        assert!(parse_filter_expr("TRUNC(x) + 1 = 3")
            .unwrap()
            .evaluate(&text_row(&[("x", "2.9")])));
        assert!(parse_filter_expr("TRUNC(ROUND(x), 1) = 3")
            .unwrap()
            .evaluate(&text_row(&[("x", "2.55")])));
        assert_eq!(
            parse_filter_expr("TRUNC(x, s) > 1").unwrap().columns(),
            vec!["x", "s"]
        );
        // NULL/missing/non-numeric operand or scale, and a
        // fractional scale, are unknown.
        for (expr, row) in [
            ("TRUNC(x) > 1", row_cv(&[("x", ColVal::Null)])),
            ("TRUNC(x) > 1", text_row(&[("x", "abc")])),
            ("TRUNC(x, s) > 1", text_row(&[("x", "1.5")])),
            ("TRUNC(x, 1.5) > 1", text_row(&[("x", "1.5")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Column literally named trunc still works bare.
        assert!(parse_filter_expr("trunc = 5")
            .unwrap()
            .evaluate(&text_row(&[("trunc", "5")])));
        for bad in [
            "TRUNC() = 1",
            "TRUNC(a, b, c) = 1",
            "TRUNC('x') = 1",
            "TRUNC(x, 'a') = 1",
            "TRUNC(true) = 1",
            "TRUNC(NULL) IS NULL",
            "TRUNC(name || 'x') = 1",
            "TRUNC(COALESCE(x, 0)) = 1",
            "TRUNC(x) LIKE '2'",
            "TRUNC(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn division_and_modulo_operators_follow_pg_numeric_semantics() {
        // PG numeric division: exact when the quotient
        // terminates in decimal; `%` is MOD (dividend's sign).
        for (expr, val, want) in [
            ("x / 2 = 2.5", "5", true),
            ("x / 2 = -2.5", "-5", true),
            ("x / -2 = -2.5", "5", true),
            ("x / 8 = 0.125", "1", true),
            ("x / 6 = 0.5", "3", true),
            ("x / 40 = 0.025", "1", true),
            ("x / 0.2 = 2.5", "0.5", true),
            ("x / 3 = 3002399751580331", "9007199254740993", true),
            ("x / 7 = 0", "0", true),
            ("x % 3 = 1", "10", true),
            ("x % 3 = -1", "-10", true),
            ("x % -3 = 1", "10", true),
            ("x % 3 = 1.5", "10.5", true),
            // `*`/`/`/`%` bind tighter than `+`/`-` and are
            // left-associative, as in PG.
            ("x / 2 + 1 = 3.5", "5", true),
            ("x + 6 / 2 = 8", "5", true),
            ("x / 2 / 5 = 1", "10", true),
            ("x % 4 % 3 = 2", "14", true),
            ("2 * x / 4 = 2.5", "5", true),
            ("(x + 1) / 2 = 3", "5", true),
            ("x / y = 2.5", "5", false),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val), ("y", "3")])),
                want,
                "{expr} with x={val}"
            );
        }
        assert!(parse_filter_expr("x / y = 2.5")
            .unwrap()
            .evaluate(&text_row(&[("x", "5"), ("y", "2")])));
        assert_eq!(
            parse_filter_expr("x / y > 1").unwrap().columns(),
            vec!["x", "y"]
        );
        // A non-terminating quotient, a zero divisor, and a
        // NULL/missing/non-numeric operand are unknown, never
        // PG numeric's rounded quotient or error.
        for (expr, row) in [
            ("x / 3 > 0", text_row(&[("x", "1")])),
            ("x / 6 > 0", text_row(&[("x", "1")])),
            ("x / 0 > 0", text_row(&[("x", "1")])),
            ("x % 0 > 0", text_row(&[("x", "1")])),
            ("x / 2 > 0", row_cv(&[("x", ColVal::Null)])),
            ("x / y > 0", text_row(&[("x", "1")])),
            ("x / 2 > 0", text_row(&[("x", "abc")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        assert!(parse_filter_expr("(x / 3) IS NULL")
            .unwrap()
            .evaluate(&text_row(&[("x", "1")])));
        for bad in [
            "x / = 1",
            "x % = 1",
            "x / 'a' = 1",
            "'a' / 2 = 1",
            "x / NULL IS NULL",
            "x // 2 = 1",
            "/ x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn power_operator_follows_pg_semantics() {
        // PG `^` is POWER: exact for an integer exponent,
        // tighter than `*`/`/`/`%`, left-associative, and a
        // unary sign binds tighter still.
        for (expr, val, want) in [
            ("x ^ 10 = 1024", "2", true),
            ("x ^ 3 = -8", "-2", true),
            ("x ^ 2 = 2.25", "1.5", true),
            ("x ^ 0 = 1", "0", true),
            ("x ^ -2 = 0.25", "2", true),
            ("x ^ -3 = -0.125", "-2", true),
            ("2 ^ x = 32", "5", true),
            ("x ^ y = 80", "3", false),
            // Precedence: `^` over `*`/`+`, left-associative,
            // unary sign tightest (PG: -2 ^ 2 = 4).
            ("2 * x ^ 2 = 18", "3", true),
            ("x ^ 2 * 2 = 18", "3", true),
            ("x ^ 2 + 1 = 10", "3", true),
            ("2 ^ 3 ^ 2 = 64", "0", true),
            ("-x ^ 2 = 4", "2", true),
            ("-(x ^ 2) = -4", "2", true),
            ("2 ^ -x = 0.25", "2", true),
            ("(x + 1) ^ 2 = 16", "3", true),
            ("x ^ (1 + 1) = 9", "3", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val), ("y", "4")])),
                want,
                "{expr} with x={val}"
            );
        }
        assert!(parse_filter_expr("x ^ y = 81")
            .unwrap()
            .evaluate(&text_row(&[("x", "3"), ("y", "4")])));
        assert_eq!(
            parse_filter_expr("x ^ y > 1").unwrap().columns(),
            vec!["x", "y"]
        );
        // A fractional exponent, zero to a negative power, a
        // non-terminating reciprocal, and a NULL/missing/
        // non-numeric operand are unknown, as with POWER.
        for (expr, row) in [
            ("x ^ 0.5 > 1", text_row(&[("x", "9")])),
            ("x ^ -1 > 1", text_row(&[("x", "0")])),
            ("x ^ -1 > 0", text_row(&[("x", "3")])),
            ("x ^ 2 > 1", row_cv(&[("x", ColVal::Null)])),
            ("x ^ y > 1", text_row(&[("x", "2")])),
            ("x ^ 2 > 1", text_row(&[("x", "abc")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        for bad in [
            "x ^ = 1",
            "x ^ 'a' = 1",
            "'a' ^ 2 = 1",
            "x ^ NULL IS NULL",
            "x ^^ 2 = 1",
            "^ x = 1",
            "x ^ true = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn mod_follows_pg_semantics() {
        // PG numeric: remainder takes the dividend's sign,
        // fractional operands stay exact.
        for (expr, val, want) in [
            ("MOD(x, 3) = 1", "10", true),
            ("MOD(x, 3) = -1", "-10", true),
            ("MOD(x, -3) = 1", "10", true),
            ("MOD(x, -3) = -1", "-10", true),
            ("MOD(x, 3) = 1.5", "10.5", true),
            ("MOD(x, 0.2) = 0.1", "0.5", true),
            ("MOD(x, 10) = 5", "5", true),
            ("MOD(x, 5) = 0", "10", true),
            ("MOD(x, 7) = 5", "9007199254740993", true),
            ("MOD(x, 3) = 0", "0", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Divisor from a column / arithmetic; composition.
        assert!(parse_filter_expr("MOD(x, d) = 1")
            .unwrap()
            .evaluate(&text_row(&[("x", "10"), ("d", "3")])));
        assert!(parse_filter_expr("MOD(x, 3) + 1 = 2")
            .unwrap()
            .evaluate(&text_row(&[("x", "10")])));
        assert!(parse_filter_expr("ABS(MOD(x, 3)) = 1")
            .unwrap()
            .evaluate(&text_row(&[("x", "-10")])));
        assert_eq!(
            parse_filter_expr("MOD(x, d) > 1").unwrap().columns(),
            vec!["x", "d"]
        );
        // NULL/missing/non-numeric operand or divisor, and a
        // zero divisor, are unknown (never abort the stream).
        for (expr, row) in [
            ("MOD(x, 3) > 1", row_cv(&[("x", ColVal::Null)])),
            ("MOD(x, 3) > 1", text_row(&[("x", "abc")])),
            ("MOD(x, d) > 1", text_row(&[("x", "10")])),
            ("MOD(x, 0) > 1", text_row(&[("x", "10")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Column literally named mod still works bare.
        assert!(parse_filter_expr("mod = 5")
            .unwrap()
            .evaluate(&text_row(&[("mod", "5")])));
        for bad in [
            "MOD() = 1",
            "MOD(x) = 1",
            "MOD(a, b, c) = 1",
            "MOD('x', 3) = 1",
            "MOD(x, 'a') = 1",
            "MOD(true, 3) = 1",
            "MOD(NULL, 3) IS NULL",
            "MOD(name || 'x', 3) = 1",
            "MOD(COALESCE(x, 0), 3) = 1",
            "MOD(x, 3) LIKE '1'",
            "MOD(x, 3 = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn div_follows_pg_semantics() {
        // PG numeric: integer quotient truncated toward zero.
        for (expr, val, want) in [
            ("DIV(x, 3) = 3", "10", true),
            ("DIV(x, 3) = -3", "-10", true),
            ("DIV(x, -3) = -3", "10", true),
            ("DIV(x, -3) = 3", "-10", true),
            ("DIV(x, 3) = 3", "10.5", true),
            ("DIV(x, 0.2) = 2", "0.5", true),
            ("DIV(x, 10) = 0", "5", true),
            ("DIV(x, 5) = 2", "10", true),
            ("DIV(x, 7) = 1286742750677284", "9007199254740993", true),
            ("DIV(x, 3) = 0", "0", true),
            ("DIV(x, 3) = 0", "-2", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Divisor from a column / arithmetic; composition.
        assert!(parse_filter_expr("DIV(x, d) = 3")
            .unwrap()
            .evaluate(&text_row(&[("x", "10"), ("d", "3")])));
        assert!(parse_filter_expr("DIV(x, 3) + 1 = 4")
            .unwrap()
            .evaluate(&text_row(&[("x", "10")])));
        assert!(parse_filter_expr("MOD(x, 3) + DIV(x, 3) * 3 = 10")
            .unwrap()
            .evaluate(&text_row(&[("x", "10")])));
        assert_eq!(
            parse_filter_expr("DIV(x, d) > 1").unwrap().columns(),
            vec!["x", "d"]
        );
        // NULL/missing/non-numeric operand or divisor, and a
        // zero divisor, are unknown (never abort the stream).
        for (expr, row) in [
            ("DIV(x, 3) > 1", row_cv(&[("x", ColVal::Null)])),
            ("DIV(x, 3) > 1", text_row(&[("x", "abc")])),
            ("DIV(x, d) > 1", text_row(&[("x", "10")])),
            ("DIV(x, 0) > 1", text_row(&[("x", "10")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Column literally named div still works bare.
        assert!(parse_filter_expr("div = 5")
            .unwrap()
            .evaluate(&text_row(&[("div", "5")])));
        for bad in [
            "DIV() = 1",
            "DIV(x) = 1",
            "DIV(a, b, c) = 1",
            "DIV('x', 3) = 1",
            "DIV(x, 'a') = 1",
            "DIV(true, 3) = 1",
            "DIV(NULL, 3) IS NULL",
            "DIV(name || 'x', 3) = 1",
            "DIV(COALESCE(x, 0), 3) = 1",
            "DIV(x, 3) LIKE '1'",
            "DIV(x, 3 = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn gcd_lcm_follow_pg_semantics() {
        // PG numeric (verified against PG 16): non-negative,
        // GCD(0, 0)=0, LCM(0, y)=0, fractional operands exact.
        for (expr, val, want) in [
            ("GCD(x, 462) = 21", "1071", true),
            ("GCD(x, 18) = 6", "-12", true),
            ("GCD(x, -5) = 5", "0", true),
            ("GCD(x, 0) = 0", "0", true),
            ("GCD(x, 3.5) = 3.5", "10.5", true),
            ("GCD(x, 18) = 6", "12.0", true),
            ("GCD(x, 6) = 2", "1000000000000000000000000000000", true),
            ("LCM(x, 6) = 12", "4", true),
            ("LCM(x, 6) = 12", "-4", true),
            ("LCM(x, 5) = 0", "0", true),
            ("LCM(x, 3.5) = 10.5", "10.5", true),
            ("LCM(x, 2) = 18014398509481986", "9007199254740993", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Second operand from a column; composition; columns().
        assert!(parse_filter_expr("GCD(x, d) = 6")
            .unwrap()
            .evaluate(&text_row(&[("x", "12"), ("d", "18")])));
        assert!(parse_filter_expr("LCM(x, 6) + GCD(x, 6) = 14")
            .unwrap()
            .evaluate(&text_row(&[("x", "4")])));
        assert_eq!(
            parse_filter_expr("LCM(x, d) > 1").unwrap().columns(),
            vec!["x", "d"]
        );
        // NULL/missing/non-numeric operand is unknown.
        for (expr, row) in [
            ("GCD(x, 3) > 1", row_cv(&[("x", ColVal::Null)])),
            ("LCM(x, 3) > 1", text_row(&[("x", "abc")])),
            ("GCD(x, d) > 1", text_row(&[("x", "10")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Columns literally named gcd/lcm still work bare.
        assert!(parse_filter_expr("gcd = 5")
            .unwrap()
            .evaluate(&text_row(&[("gcd", "5")])));
        assert!(parse_filter_expr("lcm = 5")
            .unwrap()
            .evaluate(&text_row(&[("lcm", "5")])));
        for bad in [
            "GCD() = 1",
            "GCD(x) = 1",
            "LCM(a, b, c) = 1",
            "GCD('x', 3) = 1",
            "LCM(x, 'a') = 1",
            "GCD(true, 3) = 1",
            "LCM(NULL, 3) IS NULL",
            "GCD(name || 'x', 3) = 1",
            "LCM(COALESCE(x, 0), 3) = 1",
            "GCD(x, 3) LIKE '1'",
            "LCM(x, 3 = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn sign_follows_pg_semantics() {
        for (expr, val, want) in [
            ("SIGN(x) = 1", "42.5", true),
            ("SIGN(x) = -1", "-42.5", true),
            ("SIGN(x) = 0", "0", true),
            ("SIGN(x) = 0", "-0.00", true),
            ("SIGN(x) = 1", "1e-999", true),
            ("SIGN(x) = -1", "-1e-999", true),
            ("SIGN(x) = 1", "9007199254740993", true),
            ("SIGN(x) = -1", "42.5", false),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        assert!(parse_filter_expr("SIGN(x - y) = -1")
            .unwrap()
            .evaluate(&text_row(&[("x", "1"), ("y", "2")])));
        assert!(parse_filter_expr("SIGN(x) + 1 = 0")
            .unwrap()
            .evaluate(&text_row(&[("x", "-5")])));
        assert!(parse_filter_expr("ABS(SIGN(x)) = 1")
            .unwrap()
            .evaluate(&text_row(&[("x", "-5")])));
        assert_eq!(
            parse_filter_expr("SIGN(x) > 0").unwrap().columns(),
            vec!["x"]
        );
        for (expr, row) in [
            ("SIGN(x) > 0", row_cv(&[("x", ColVal::Null)])),
            ("SIGN(x) > 0", text_row(&[("x", "abc")])),
            ("SIGN(x) > 0", text_row(&[("y", "1")])),
            ("SIGN(x) > 0", text_row(&[("x", "NaN")])),
            ("SIGN(x) > 0", text_row(&[("x", "Infinity")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        assert!(parse_filter_expr("sign = 5")
            .unwrap()
            .evaluate(&text_row(&[("sign", "5")])));
        for bad in [
            "SIGN() = 1",
            "SIGN(x, y) = 1",
            "SIGN('x') = 1",
            "SIGN(true) = 1",
            "SIGN(NULL) IS NULL",
            "SIGN(name || 'x') = 1",
            "SIGN(COALESCE(x, 0)) = 1",
            "SIGN(x) LIKE '1'",
            "SIGN(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn power_follows_pg_semantics() {
        // PG numeric integer-exponent POWER, exact-decimal:
        // POWER(0, 0)=1, negative exponent is the exact
        // reciprocal when it terminates. Fractional
        // exponents and non-terminating reciprocals are
        // unknown rather than PG's rounded approximation.
        for (expr, val, want) in [
            ("POWER(x, 10) = 1024", "2", true),
            ("POWER(x, 3) = -8", "-2", true),
            ("POWER(x, 2) = 2.25", "1.5", true),
            ("POWER(x, 0) = 1", "0", true),
            ("POWER(x, 0) = 1", "42.5", true),
            ("POWER(x, 5) = 0", "0", true),
            ("POWER(x, -2) = 0.25", "2", true),
            ("POWER(x, -1) = 2", "0.5", true),
            ("POWER(x, -1) = 0.4", "2.5", true),
            ("POWER(x, -3) = -0.125", "-2", true),
            ("POWER(x, -2) = 0.04", "5", true),
            (
                "POWER(x, 2) = 81129638414606699710187514626049",
                "9007199254740993",
                true,
            ),
            ("POWER(x, 100) > 1e99", "10", true),
            ("POWER(x, -100) = 1e-100", "10", true),
            ("POWER(x, 3) = -1000", "-10", true),
            ("POWER(x, 2) = 1024", "32", true),
            ("POWER(x, 10) = 1023", "2", false),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Exponent from a column / arithmetic; composition;
        // columns().
        assert!(parse_filter_expr("POWER(x, n) = 81")
            .unwrap()
            .evaluate(&text_row(&[("x", "3"), ("n", "4")])));
        assert!(parse_filter_expr("POWER(x, 1 + 1) + 1 = 10")
            .unwrap()
            .evaluate(&text_row(&[("x", "3")])));
        assert!(parse_filter_expr("ABS(POWER(x, 3)) = 8")
            .unwrap()
            .evaluate(&text_row(&[("x", "-2")])));
        assert_eq!(
            parse_filter_expr("POWER(x, n) > 1").unwrap().columns(),
            vec!["x", "n"]
        );
        // Unknown: fractional exponent, zero to a negative
        // power, non-terminating reciprocal, digit-cap
        // overflow, NULL/missing/non-numeric operands.
        for (expr, row) in [
            ("POWER(x, 0.5) > 1", text_row(&[("x", "9")])),
            ("POWER(x, -1) > 1", text_row(&[("x", "0")])),
            ("POWER(x, -1) > 0", text_row(&[("x", "3")])),
            ("POWER(x, 100000) > 1", text_row(&[("x", "99")])),
            ("POWER(x, 2) > 1", row_cv(&[("x", ColVal::Null)])),
            ("POWER(x, 2) > 1", text_row(&[("x", "abc")])),
            ("POWER(x, n) > 1", text_row(&[("x", "2")])),
            ("POWER(x, 2) > 1", text_row(&[("x", "NaN")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // A column literally named power still works bare.
        assert!(parse_filter_expr("power = 5")
            .unwrap()
            .evaluate(&text_row(&[("power", "5")])));
        for bad in [
            "POWER() = 1",
            "POWER(x) = 1",
            "POWER(a, b, c) = 1",
            "POWER('x', 2) = 1",
            "POWER(x, 'a') = 1",
            "POWER(true, 2) = 1",
            "POWER(NULL, 2) IS NULL",
            "POWER(name || 'x', 2) = 1",
            "POWER(COALESCE(x, 0), 2) = 1",
            "POWER(x, 2) LIKE '1'",
            "POWER(x, 2 = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn factorial_follows_pg_semantics() {
        // PG numeric FACTORIAL, exact-decimal: 0!=1, results
        // past f64 integer precision keep every digit.
        // Negative/fractional operands are unknown rather
        // than PG's error / bigint-argument rounding.
        for (expr, val, want) in [
            ("FACTORIAL(x) = 1", "0", true),
            ("FACTORIAL(x) = 1", "1", true),
            ("FACTORIAL(x) = 120", "5", true),
            ("FACTORIAL(x) = 3628800", "10", true),
            ("FACTORIAL(x) = 2432902008176640000", "20", true),
            ("FACTORIAL(x) = 15511210043330985984000000", "25", true),
            ("FACTORIAL(x) = 121", "5", false),
            ("FACTORIAL(x) > 1e99", "70", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Arithmetic argument; composition; columns().
        assert!(parse_filter_expr("FACTORIAL(x + 1) = 24")
            .unwrap()
            .evaluate(&text_row(&[("x", "3")])));
        assert!(parse_filter_expr("FACTORIAL(x) + 1 = 121")
            .unwrap()
            .evaluate(&text_row(&[("x", "5")])));
        assert_eq!(
            parse_filter_expr("FACTORIAL(x) > 1").unwrap().columns(),
            vec!["x"]
        );
        // Unknown: negative, fractional, digit-cap overflow,
        // NULL/missing/non-numeric/non-finite operand.
        for (expr, row) in [
            ("FACTORIAL(x) > 1", text_row(&[("x", "-1")])),
            ("FACTORIAL(x) > 1", text_row(&[("x", "5.5")])),
            ("FACTORIAL(x) > 1", text_row(&[("x", "100000")])),
            ("FACTORIAL(x) > 1", row_cv(&[("x", ColVal::Null)])),
            ("FACTORIAL(x) > 1", text_row(&[("x", "abc")])),
            ("FACTORIAL(x) > 1", text_row(&[])),
            ("FACTORIAL(x) > 1", text_row(&[("x", "NaN")])),
            ("FACTORIAL(x) > 1", text_row(&[("x", "Infinity")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // A column literally named factorial still works bare.
        assert!(parse_filter_expr("factorial = 5")
            .unwrap()
            .evaluate(&text_row(&[("factorial", "5")])));
        for bad in [
            "FACTORIAL() = 1",
            "FACTORIAL(a, b) = 1",
            "FACTORIAL('x') = 1",
            "FACTORIAL(true) = 1",
            "FACTORIAL(NULL) IS NULL",
            "FACTORIAL(name || 'x') = 1",
            "FACTORIAL(COALESCE(x, 0)) = 1",
            "FACTORIAL(x) LIKE '1'",
            "FACTORIAL(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn sqrt_follows_pg_semantics() {
        // PG numeric SQRT, exact-or-unknown: perfect squares
        // (including fractional and huge/tiny exponents) are
        // exact; an irrational root or a negative operand is
        // unknown rather than PG numeric's rounded result or
        // error, as with POWER's fractional exponent.
        for (expr, val, want) in [
            ("SQRT(x) = 0", "0", true),
            ("SQRT(x) = 1", "1", true),
            ("SQRT(x) = 12", "144", true),
            ("SQRT(x) = 2.5", "6.25", true),
            ("SQRT(x) = 0.5", "0.25", true),
            ("SQRT(x) = 0.05", "0.0025", true),
            ("SQRT(x) = 10", "100", true),
            ("SQRT(x) = 123456789", "15241578750190521", true),
            ("SQRT(x) = 1e50", "1e100", true),
            ("SQRT(x) = 2e-500", "4e-1000", true),
            ("SQRT(x) = 3", "9.00", true),
            ("SQRT(x) = 13", "144", false),
            ("SQRT(x) > 1.4", "2", false), // irrational: unknown
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Composition and columns().
        assert!(parse_filter_expr("SQRT(x + 7) = 3")
            .unwrap()
            .evaluate(&text_row(&[("x", "2")])));
        assert!(parse_filter_expr("SQRT(x) + 1 = 4")
            .unwrap()
            .evaluate(&text_row(&[("x", "9")])));
        assert!(parse_filter_expr("(SQRT(x)) IS NULL")
            .unwrap()
            .evaluate(&text_row(&[("x", "2")])));
        assert_eq!(
            parse_filter_expr("SQRT(x) > 1").unwrap().columns(),
            vec!["x"]
        );
        // Unknown: irrational, negative, past the digit cap,
        // NULL/missing/non-numeric/non-finite operand.
        let huge_square = format!("1{}1", "0".repeat(2001));
        for (expr, row) in [
            ("SQRT(x) > 1", text_row(&[("x", "2")])),
            ("SQRT(x) > 1", text_row(&[("x", "2.5")])),
            ("SQRT(x) > 1", text_row(&[("x", "-4")])),
            ("SQRT(x) > 1", text_row(&[("x", &huge_square)])),
            ("SQRT(x) > 1", row_cv(&[("x", ColVal::Null)])),
            ("SQRT(x) > 1", text_row(&[("x", "abc")])),
            ("SQRT(x) > 1", text_row(&[])),
            ("SQRT(x) > 1", text_row(&[("x", "NaN")])),
            ("SQRT(x) > 1", text_row(&[("x", "Infinity")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // A column literally named sqrt still works bare.
        assert!(parse_filter_expr("sqrt = 5")
            .unwrap()
            .evaluate(&text_row(&[("sqrt", "5")])));
        for bad in [
            "SQRT() = 1",
            "SQRT(a, b) = 1",
            "SQRT('x') = 1",
            "SQRT(true) = 1",
            "SQRT(NULL) IS NULL",
            "SQRT(name || 'x') = 1",
            "SQRT(COALESCE(x, 0)) = 1",
            "SQRT(x) LIKE '1'",
            "SQRT(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn cbrt_follows_pg_semantics() {
        // PG numeric CBRT, exact-or-unknown: perfect cubes
        // (including negative, fractional, and huge/tiny
        // exponents) are exact; an irrational root is unknown
        // rather than PG numeric's rounded result, as with
        // SQRT. Unlike SQRT, a negative operand is fine.
        for (expr, val, want) in [
            ("CBRT(x) = 0", "0", true),
            ("CBRT(x) = 1", "1", true),
            ("CBRT(x) = -1", "-1", true),
            ("CBRT(x) = 2", "8", true),
            ("CBRT(x) = -2", "-8", true),
            ("CBRT(x) = 2.5", "15.625", true),
            ("CBRT(x) = -2.5", "-15.625", true),
            ("CBRT(x) = 0.5", "0.125", true),
            ("CBRT(x) = 0.05", "0.000125", true),
            ("CBRT(x) = 10", "1000", true),
            ("CBRT(x) = 123456789", "1881676371789154860897069", true),
            ("CBRT(x) = 1e33", "1e99", true),
            ("CBRT(x) = 2e-333", "8e-999", true),
            ("CBRT(x) = 3", "27.000", true),
            ("CBRT(x) = 3", "28", false),
            ("CBRT(x) > 1.2", "2", false), // irrational: unknown
        ] {
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("x", val)])),
                want,
                "{expr} with x={val}"
            );
        }
        // Composition and columns().
        assert!(parse_filter_expr("CBRT(x + 19) = 3")
            .unwrap()
            .evaluate(&text_row(&[("x", "8")])));
        assert!(parse_filter_expr("CBRT(x) + 1 = 3")
            .unwrap()
            .evaluate(&text_row(&[("x", "8")])));
        assert!(parse_filter_expr("(CBRT(x)) IS NULL")
            .unwrap()
            .evaluate(&text_row(&[("x", "2")])));
        assert_eq!(
            parse_filter_expr("CBRT(x) > 1").unwrap().columns(),
            vec!["x"]
        );
        // Unknown: irrational, past the digit cap,
        // NULL/missing/non-numeric/non-finite operand.
        let huge_cube = format!("1{}1", "0".repeat(601));
        for (expr, row) in [
            ("CBRT(x) > 1", text_row(&[("x", "2")])),
            ("CBRT(x) > 1", text_row(&[("x", "2.5")])),
            ("CBRT(x) > 1", text_row(&[("x", "-2")])),
            ("CBRT(x) > 1", text_row(&[("x", &huge_cube)])),
            ("CBRT(x) > 1", row_cv(&[("x", ColVal::Null)])),
            ("CBRT(x) > 1", text_row(&[("x", "abc")])),
            ("CBRT(x) > 1", text_row(&[])),
            ("CBRT(x) > 1", text_row(&[("x", "NaN")])),
            ("CBRT(x) > 1", text_row(&[("x", "Infinity")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // A column literally named cbrt still works bare.
        assert!(parse_filter_expr("cbrt = 5")
            .unwrap()
            .evaluate(&text_row(&[("cbrt", "5")])));
        for bad in [
            "CBRT() = 1",
            "CBRT(a, b) = 1",
            "CBRT('x') = 1",
            "CBRT(true) = 1",
            "CBRT(NULL) IS NULL",
            "CBRT(name || 'x') = 1",
            "CBRT(COALESCE(x, 0)) = 1",
            "CBRT(x) LIKE '1'",
            "CBRT(x = 1",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn left_right_follow_pg_semantics() {
        // PG LEFT/RIGHT: character counts, negative count drops
        // from the opposite end, over-long count keeps all.
        for (expr, want) in [
            ("LEFT(name, 3) = 'Ada'", true),
            ("LEFT(name, 0) = ''", true),
            ("LEFT(name, 99) = 'Ada Lovelace'", true),
            ("LEFT(name, -9) = 'Ada'", true),
            ("LEFT(name, -99) = ''", true),
            ("RIGHT(name, 8) = 'Lovelace'", true),
            ("RIGHT(name, 0) = ''", true),
            ("RIGHT(name, 99) = 'Ada Lovelace'", true),
            ("RIGHT(name, -4) = 'Lovelace'", true),
            ("RIGHT(name, -99) = ''", true),
            ("LEFT(name, 3) = 'ada'", false),
            // Unicode characters, not bytes.
            ("LEFT(name, 2) = '緋璃'", true),
            ("RIGHT(name, 1) = '星'", true),
        ] {
            let val = if expr.contains('緋') || expr.contains('星') {
                "緋璃・彗星"
            } else {
                "Ada Lovelace"
            };
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("name", val)])),
                want,
                "{expr}"
            );
        }
        // Column/arithmetic count, composition, LIKE, columns().
        let row = text_row(&[("name", "Ada Lovelace"), ("n", "3")]);
        assert!(parse_filter_expr("LEFT(name, n) = 'Ada'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("LEFT(name, n + 1) = 'Ada '")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("LOWER(LEFT(name, 3)) = 'ada'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("LEFT(name, 3) || '!' = 'Ada!'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("LEFT(name, 3) LIKE 'A%'")
            .unwrap()
            .evaluate(&row));
        assert_eq!(
            parse_filter_expr("LEFT(name, n) = 'Ada'")
                .unwrap()
                .columns(),
            vec!["name", "n"]
        );
        // Unknown: NULL/missing text, fractional/NULL/missing/
        // non-numeric/out-of-range count.
        for (expr, row) in [
            ("LEFT(name, 3) = 'Ada'", row_cv(&[("name", ColVal::Null)])),
            ("LEFT(name, 3) = 'Ada'", text_row(&[])),
            ("LEFT(name, 2.5) = 'Ad'", text_row(&[("name", "Ada")])),
            (
                "LEFT(name, n) = 'Ada'",
                text_row(&[("name", "Ada"), ("n", "x")]),
            ),
            (
                "LEFT(name, n) = 'Ada'",
                text_row(&[("name", "Ada"), ("n", "1e30")]),
            ),
            ("LEFT(name, n) = 'Ada'", text_row(&[("name", "Ada")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Columns literally named left/right still work bare.
        assert!(parse_filter_expr("left = 5")
            .unwrap()
            .evaluate(&text_row(&[("left", "5")])));
        for bad in [
            "LEFT(name) = 'A'",
            "LEFT(name, 1, 2) = 'A'",
            "LEFT(5, 1) = '5'",
            "LEFT(true, 1) = 't'",
            "LEFT(name + 1, 1) = 'A'",
            "LEFT(name, 'x') = 'A'",
            "LEFT(name, true) = 'A'",
            "LEFT(name, NULL) IS NULL",
            "LEFT(name, COALESCE(n, 1)) = 'A'",
            "LEFT(name, LENGTH(name)) = 'A'",
            "RIGHT(name, 1) + 1 = 2",
            "LEFT(name, 1 = 'A'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn substring_follows_pg_semantics() {
        // PG SUBSTRING/SUBSTR: 1-based start, optional count,
        // start below 1 eats into the count.
        for (expr, want) in [
            ("SUBSTRING(name, 5) = 'Lovelace'", true),
            ("SUBSTRING(name, 1, 3) = 'Ada'", true),
            ("SUBSTR(name, 5, 4) = 'Love'", true),
            ("SUBSTRING(name, 0, 3) = 'Ad'", true),
            ("SUBSTRING(name, -2, 4) = 'A'", true),
            ("SUBSTRING(name, -2) = 'Ada Lovelace'", true),
            ("SUBSTRING(name, 0) = 'Ada Lovelace'", true),
            ("SUBSTRING(name, 99) = ''", true),
            ("SUBSTRING(name, 99, 3) = ''", true),
            ("SUBSTRING(name, 5, 99) = 'Lovelace'", true),
            ("SUBSTRING(name, 5, 0) = ''", true),
            ("SUBSTRING(name, 5, 4) = 'love'", false),
            // Unicode characters, not bytes.
            ("SUBSTRING(name, 2, 2) = '璃・'", true),
        ] {
            let val = if expr.contains('璃') {
                "緋璃・彗星"
            } else {
                "Ada Lovelace"
            };
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("name", val)])),
                want,
                "{expr}"
            );
        }
        // Column/arithmetic start and count, composition,
        // LIKE, columns().
        let row = text_row(&[("name", "Ada Lovelace"), ("n", "5"), ("m", "4")]);
        assert!(parse_filter_expr("SUBSTRING(name, n, m) = 'Love'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("SUBSTRING(name, n + 1) = 'ovelace'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("LOWER(SUBSTRING(name, 1, 3)) = 'ada'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("SUBSTRING(name, 1, 3) || '!' = 'Ada!'")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("SUBSTRING(name, 5) LIKE 'L%'")
            .unwrap()
            .evaluate(&row));
        assert_eq!(
            parse_filter_expr("SUBSTRING(name, n, m) = 'Love'")
                .unwrap()
                .columns(),
            vec!["name", "n", "m"]
        );
        // Unknown: NULL/missing text, negative count (PG
        // errors), fractional/NULL/missing/non-numeric/
        // out-of-range start or count.
        for (expr, row) in [
            (
                "SUBSTRING(name, 1) = 'A'",
                row_cv(&[("name", ColVal::Null)]),
            ),
            ("SUBSTRING(name, 1) = 'A'", text_row(&[])),
            ("SUBSTRING(name, 1, -1) = ''", text_row(&[("name", "Ada")])),
            ("SUBSTRING(name, 1.5) = 'A'", text_row(&[("name", "Ada")])),
            (
                "SUBSTRING(name, 1, 2.5) = 'Ad'",
                text_row(&[("name", "Ada")]),
            ),
            (
                "SUBSTRING(name, n) = 'A'",
                text_row(&[("name", "Ada"), ("n", "x")]),
            ),
            (
                "SUBSTRING(name, 1, n) = 'A'",
                text_row(&[("name", "Ada"), ("n", "1e30")]),
            ),
            ("SUBSTRING(name, n) = 'A'", text_row(&[("name", "Ada")])),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), None, "{expr}");
        }
        // Columns literally named substring/substr still work bare.
        assert!(parse_filter_expr("substring = 5")
            .unwrap()
            .evaluate(&text_row(&[("substring", "5")])));
        for bad in [
            "SUBSTRING(name) = 'A'",
            "SUBSTRING(name, 1, 2, 3) = 'A'",
            "SUBSTRING(5, 1) = '5'",
            "SUBSTRING(true, 1) = 't'",
            "SUBSTRING(name + 1, 1) = 'A'",
            "SUBSTRING(name, 'x') = 'A'",
            "SUBSTRING(name, 1, 'x') = 'A'",
            "SUBSTRING(name, true) = 'A'",
            "SUBSTRING(name, NULL) IS NULL",
            "SUBSTRING(name, 1, NULL) IS NULL",
            "SUBSTRING(name, COALESCE(n, 1)) = 'A'",
            "SUBSTRING(name, LENGTH(name)) = 'A'",
            "SUBSTRING(name, 1) + 1 = 2",
            "SUBSTRING(name, 1 = 'A'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn replace_follows_pg_semantics() {
        for (expr, want) in [
            ("REPLACE(name, 'Ada', 'Grace') = 'Grace Lovelace'", true),
            ("REPLACE(name, 'a', 'A') = 'AdA LovelAce'", true),
            // Non-overlapping, left to right: 'aaa' -> 'ba'.
            ("REPLACE(name, 'aa', 'b') = 'ba'", true),
            // Empty from leaves the text unchanged, as in PG.
            ("REPLACE(name, '', 'x') = 'Ada Lovelace'", true),
            ("REPLACE(name, 'xyz', 'q') = 'Ada Lovelace'", true),
            ("REPLACE(name, ' ', '') = 'AdaLovelace'", true),
            ("REPLACE(name, 'Ada', 'Ada Ada') = 'Ada Ada Lovelace'", true),
        ] {
            let val = if expr.contains("'ba'") {
                "aaa"
            } else {
                "Ada Lovelace"
            };
            assert_eq!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("name", val)])),
                want,
                "{expr}"
            );
        }
        // Column/concatenation/nested arguments, composition,
        // LIKE, columns().
        let row = text_row(&[("name", "Ada Lovelace"), ("f", "Ada"), ("t", "Grace")]);
        assert!(parse_filter_expr("REPLACE(name, f, t) = 'Grace Lovelace'")
            .unwrap()
            .evaluate(&row));
        assert!(
            parse_filter_expr("LOWER(REPLACE(name, ' ', '-')) = 'ada-lovelace'")
                .unwrap()
                .evaluate(&row)
        );
        assert!(
            parse_filter_expr("REPLACE(name, 'Ada', 'A' || 'da') = name")
                .unwrap()
                .evaluate(&row)
        );
        assert!(parse_filter_expr("REPLACE(name, ' ', '_') LIKE 'Ada_%'")
            .unwrap()
            .evaluate(&row));
        assert_eq!(
            parse_filter_expr("REPLACE(name, f, t) = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "f", "t"]
        );
        // Unknown: NULL/missing in any argument.
        for (expr, row) in [
            (
                "REPLACE(name, 'a', 'b') = 'x'",
                row_cv(&[("name", ColVal::Null)]),
            ),
            ("REPLACE(name, f, 'b') = 'x'", text_row(&[("name", "Ada")])),
            (
                "REPLACE(name, 'a', NULL) IS NULL",
                text_row(&[("name", "Ada")]),
            ),
        ] {
            // IS NULL on a NULL result is true, not unknown.
            let want = if expr.contains("IS NULL") {
                Some(true)
            } else {
                None
            };
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        // A column literally named replace still works bare.
        assert!(parse_filter_expr("replace = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("replace", "x")])));
        for bad in [
            "REPLACE(name, 'a') = 'x'",
            "REPLACE(name, 'a', 'b', 'c') = 'x'",
            "REPLACE(5, 'a', 'b') = 'x'",
            "REPLACE(name, 5, 'b') = 'x'",
            "REPLACE(name, 'a', true) = 'x'",
            "REPLACE(name + 1, 'a', 'b') = 'x'",
            "REPLACE(name, 'a', 'b') + 1 = 2",
            "REPLACE(name, 'a', 'b' = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn translate_follows_pg_semantics() {
        // PG docs example: translate('12345', '143', 'ax')
        // is 'a2x5' (3 maps past the end of `to`, deleted).
        let row = text_row(&[("name", "Ada Lovelace"), ("f", "aeiou"), ("t", "AEIOU")]);
        for (expr, want) in [
            ("TRANSLATE('12345', '143', 'ax') = 'a2x5'", true),
            ("TRANSLATE(name, 'a', 'A') = 'AdA LovelAce'", true),
            // Shorter `to` deletes the unmapped characters.
            ("TRANSLATE(name, 'aeiou', 'AE') = 'AdA LvElAcE'", true),
            // Empty `to` deletes every `from` character; empty
            // `from` leaves the text unchanged.
            ("TRANSLATE(name, 'aeiou', '') = 'Ad Lvlc'", true),
            ("TRANSLATE(name, '', 'x') = 'Ada Lovelace'", true),
            ("TRANSLATE(name, 'xyz', 'q') = 'Ada Lovelace'", true),
            // A character repeated in `from`: first mapping wins.
            ("TRANSLATE(name, 'aa', 'xy') = 'Adx Lovelxce'", true),
            // Longer `to` than `from`: extra characters unused.
            ("TRANSLATE(name, 'a', 'XYZ') = 'AdX LovelXce'", true),
            // Character-wise, not byte-wise.
            ("TRANSLATE('héllo', 'é', 'e') = 'hello'", true),
            ("TRANSLATE(name, f, t) = 'AdA LOvElAcE'", true),
            ("LOWER(TRANSLATE(name, ' ', '-')) = 'ada-lovelace'", true),
            ("TRANSLATE(name, ' ', '_') LIKE 'Ada_%'", true),
            ("TRANSLATE(name, 'a', 'A') || '!' = 'AdA LovelAce!'", true),
            ("COALESCE(TRANSLATE(NULL, 'a', 'b'), 'x') = 'x'", true),
        ] {
            assert_eq!(
                parse_filter_expr(expr).unwrap().evaluate(&row),
                want,
                "{expr}"
            );
        }
        assert_eq!(
            parse_filter_expr("TRANSLATE(name, f, t) = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "f", "t"]
        );
        // Unknown: NULL/missing in any argument.
        for (expr, row) in [
            (
                "TRANSLATE(name, 'a', 'b') = 'x'",
                row_cv(&[("name", ColVal::Null)]),
            ),
            (
                "TRANSLATE(name, f, 'b') = 'x'",
                text_row(&[("name", "Ada")]),
            ),
            (
                "TRANSLATE(name, 'a', NULL) IS NULL",
                text_row(&[("name", "Ada")]),
            ),
        ] {
            let want = if expr.contains("IS NULL") {
                Some(true)
            } else {
                None
            };
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        // A column literally named translate still works bare.
        assert!(parse_filter_expr("translate = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("translate", "x")])));
        for bad in [
            "TRANSLATE(name, 'a') = 'x'",
            "TRANSLATE(name, 'a', 'b', 'c') = 'x'",
            "TRANSLATE(5, 'a', 'b') = 'x'",
            "TRANSLATE(name, 5, 'b') = 'x'",
            "TRANSLATE(name, 'a', true) = 'x'",
            "TRANSLATE(name + 1, 'a', 'b') = 'x'",
            "TRANSLATE(name, 'a', 'b') + 1 = 2",
            "TRANSLATE(name, 'a', 'b' = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn chr_follows_pg_semantics() {
        // PG: chr(65) is 'A'; for UTF-8 text the code is the
        // Unicode code point, the inverse of ASCII. Codes PG
        // rejects (0, negative, surrogate, past U+10FFFF) are
        // errors there, unknown here.
        let row = text_row(&[("name", "Ada"), ("code", "66")]);
        for (expr, want) in [
            ("CHR(65) = 'A'", Some(true)),
            ("CHR(97) = 'a'", Some(true)),
            ("CHR(code) = 'B'", Some(true)),
            ("CHR(64 + 1) = 'A'", Some(true)),
            ("CHR(code + 1) = 'C'", Some(true)),
            // Multi-byte and astral code points.
            ("CHR(233) = 'é'", Some(true)),
            ("CHR(128512) = '😀'", Some(true)),
            ("CHR(1114111) IS NOT NULL", Some(true)),
            // Inverse of ASCII, and composition.
            ("ASCII(CHR(65)) = 65", Some(true)),
            ("CHR(65) || name = 'AAda'", Some(true)),
            ("CHR(65) LIKE 'A'", Some(true)),
            ("LOWER(CHR(65)) = 'a'", Some(true)),
            ("COALESCE(CHR(0), 'x') = 'x'", Some(true)),
            // Out-of-domain / non-integer / missing: unknown.
            ("CHR(0) = 'A'", None),
            ("CHR(0) IS NULL", Some(true)),
            ("CHR(-1) = 'A'", None),
            ("CHR(55296) = 'A'", None),
            ("CHR(1114112) = 'A'", None),
            ("CHR(65.5) = 'A'", None),
            ("CHR(missing) = 'A'", None),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("CHR(code) = 'B'").unwrap().columns(),
            vec!["code"]
        );
        // NULL code column is unknown, IS NULL holds.
        let null_row = row_cv(&[("code", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("CHR(code) = 'A'")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert_eq!(
            parse_filter_expr("CHR(code) IS NULL")
                .unwrap()
                .eval(&null_row),
            Some(true)
        );
        // A column literally named chr still works bare.
        assert!(parse_filter_expr("chr = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("chr", "x")])));
        for bad in [
            "CHR() = 'A'",
            "CHR(65, 66) = 'A'",
            "CHR('A') = 'A'",
            "CHR(true) = 'A'",
            "CHR(NULL) = 'A'",
            "CHR(name || 'x') = 'A'",
            "CHR(65) + 1 = 2",
            "CHR(65 = 'A'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn split_part_follows_pg_semantics() {
        // Verified against PostgreSQL 16.16: 1-based from the
        // left, negative from the right, out of range is the
        // empty string, an empty delimiter keeps the whole
        // text as the single field, zero is an error there
        // (unknown here).
        let row = text_row(&[("name", "a,b,c"), ("n", "2")]);
        for (expr, want) in [
            ("SPLIT_PART(name, ',', 1) = 'a'", Some(true)),
            ("SPLIT_PART(name, ',', 2) = 'b'", Some(true)),
            ("SPLIT_PART(name, ',', -1) = 'c'", Some(true)),
            ("SPLIT_PART(name, ',', -3) = 'a'", Some(true)),
            ("SPLIT_PART(name, ',', 4) = ''", Some(true)),
            ("SPLIT_PART(name, ',', -4) = ''", Some(true)),
            ("SPLIT_PART(name, '', 1) = 'a,b,c'", Some(true)),
            ("SPLIT_PART(name, '', -1) = 'a,b,c'", Some(true)),
            ("SPLIT_PART(name, '', 2) = ''", Some(true)),
            ("SPLIT_PART(name, ',', 0) = 'a'", None),
            ("SPLIT_PART(name, ',', 0) IS NULL", Some(true)),
            // Field number from a column / arithmetic.
            ("SPLIT_PART(name, ',', n) = 'b'", Some(true)),
            ("SPLIT_PART(name, ',', n + 1) = 'c'", Some(true)),
            ("SPLIT_PART(name, ',', -n) = 'b'", Some(true)),
            // Fractional / non-numeric / missing field number
            // is unknown, never rounded.
            ("SPLIT_PART(name, ',', 1.5) = 'a'", None),
            ("SPLIT_PART(name, ',', missing) = 'a'", None),
            // Composition and LIKE.
            ("LOWER(SPLIT_PART(name, ',', 2)) = 'b'", Some(true)),
            ("SPLIT_PART(name, ',', 2) LIKE 'b%'", Some(true)),
            (
                "SPLIT_PART(REPLACE(name, ',', ';'), ';', 3) = 'c'",
                Some(true),
            ),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        // Empty fields and non-overlapping delimiters, as PG.
        for (val, expr) in [
            ("a,,c", "SPLIT_PART(name, ',', 2) = ''"),
            (",a", "SPLIT_PART(name, ',', 1) = ''"),
            ("a,", "SPLIT_PART(name, ',', 2) = ''"),
            ("aaa", "SPLIT_PART(name, 'aa', 1) = ''"),
            ("aaa", "SPLIT_PART(name, 'aa', 2) = 'a'"),
            ("aaa", "SPLIT_PART(name, 'aa', -1) = 'a'"),
        ] {
            assert!(
                parse_filter_expr(expr)
                    .unwrap()
                    .evaluate(&text_row(&[("name", val)])),
                "{expr} on {val:?}"
            );
        }
        assert_eq!(
            parse_filter_expr("SPLIT_PART(name, d, n) = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "d", "n"]
        );
        // Unknown: NULL/missing text or delimiter.
        for (expr, row) in [
            (
                "SPLIT_PART(name, ',', 1) = 'a'",
                row_cv(&[("name", ColVal::Null)]),
            ),
            ("SPLIT_PART(name, d, 1) = 'a'", text_row(&[("name", "a,b")])),
            (
                "SPLIT_PART(name, NULL, 1) IS NULL",
                text_row(&[("name", "a,b")]),
            ),
        ] {
            let want = if expr.contains("IS NULL") {
                Some(true)
            } else {
                None
            };
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        // A column literally named split_part still works bare.
        assert!(parse_filter_expr("split_part = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("split_part", "x")])));
        for bad in [
            "SPLIT_PART(name, ',') = 'a'",
            "SPLIT_PART(name, ',', 1, 2) = 'a'",
            "SPLIT_PART(5, ',', 1) = '5'",
            "SPLIT_PART(name, 5, 1) = 'a'",
            "SPLIT_PART(name, ',', 'x') = 'a'",
            "SPLIT_PART(name, ',', true) = 'a'",
            "SPLIT_PART(name, ',', NULL) IS NULL",
            "SPLIT_PART(name, ',', COALESCE(n, 1)) = 'a'",
            "SPLIT_PART(name, ',', LENGTH(name)) = 'a'",
            "SPLIT_PART(name + 1, ',', 1) = 'a'",
            "SPLIT_PART(name, ',', 1) + 1 = 2",
            "SPLIT_PART(name, ',', 1 = 'a'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn position_strpos_follow_pg_semantics() {
        // Verified against PostgreSQL 16: 1-based character
        // position of the first occurrence, 0 when absent, an
        // empty substring at position 1 even in an empty
        // text, NULL in NULL out; the comma form of POSITION
        // is a syntax error there and a parse error here.
        let row = text_row(&[("name", "aébc"), ("sub", "bc")]);
        for (expr, want) in [
            ("POSITION('b' IN name) = 3", Some(true)),
            ("POSITION('aé' IN name) = 1", Some(true)),
            ("POSITION('x' IN name) = 0", Some(true)),
            ("POSITION('' IN name) = 1", Some(true)),
            ("POSITION('' IN '') = 1", Some(true)),
            ("POSITION('b' IN '') = 0", Some(true)),
            ("STRPOS(name, 'bc') = 3", Some(true)),
            ("STRPOS(name, sub) = 3", Some(true)),
            ("POSITION(sub IN name) > 2", Some(true)),
            // Numeric resolution, like LENGTH: a non-numeric
            // other side is unknown, not a text comparison.
            ("POSITION('b' IN name) > 'abc'", None),
            ("POSITION('b' IN name) IN (1, 3)", Some(true)),
            // Composition: nested text functions and concat.
            ("POSITION(LOWER('B') IN name) = 3", Some(true)),
            ("POSITION('b' IN name || 'b') = 3", Some(true)),
            ("STRPOS(REPLACE(name, 'é', 'e'), 'b') = 3", Some(true)),
            ("POSITION('b' IN missing) = 1", None),
            ("POSITION(NULL IN name) IS NULL", Some(true)),
            ("STRPOS(name, NULL) IS NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("POSITION(sub IN name) = 1")
                .unwrap()
                .columns(),
            vec!["name", "sub"]
        );
        // NULL text is unknown, IS NULL sees it.
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("POSITION('b' IN name) = 1")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("STRPOS(name, 'b') IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // Columns literally named position/strpos still work bare.
        assert!(parse_filter_expr("position = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("position", "x")])));
        assert!(parse_filter_expr("strpos = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("strpos", "x")])));
        for bad in [
            "POSITION('b', name) = 3",
            "POSITION('b' name) = 3",
            "POSITION('b' IN) = 3",
            "POSITION(IN name) = 3",
            "STRPOS(name) = 3",
            "STRPOS(name, 'b', 'c') = 3",
            "STRPOS(5, 'b') = 1",
            "POSITION(5 IN name) = 1",
            "POSITION('b' IN name + 1) = 3",
            "POSITION('b' IN name) + 1 = 4",
            "POSITION('b' IN name) LIKE '3'",
            "LEFT(name, POSITION('b' IN name)) = 'a'",
            "POSITION('b' IN name = 3",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn initcap_follows_pg_semantics() {
        // PG: first character of each word upper case, the
        // rest lower case; words are alphanumeric sequences
        // separated by non-alphanumeric characters.
        let row = text_row(&[("name", "hi THOMAS"), ("code", "foo_bar-baz")]);
        for (expr, want) in [
            ("INITCAP(name) = 'Hi Thomas'", Some(true)),
            ("INITCAP('hi THOMAS') = 'Hi Thomas'", Some(true)),
            ("INITCAP(code) = 'Foo_Bar-Baz'", Some(true)),
            ("INITCAP('o''brien') = 'O''Brien'", Some(true)),
            ("INITCAP('123ABC def') = '123abc Def'", Some(true)),
            ("INITCAP('  a  B ') = '  A  B '", Some(true)),
            ("INITCAP('') = ''", Some(true)),
            // Composition: nested functions, concat, LIKE.
            ("INITCAP(LOWER(name)) = 'Hi Thomas'", Some(true)),
            ("INITCAP(name || ' x') = 'Hi Thomas X'", Some(true)),
            ("INITCAP(name) LIKE 'Hi%'", Some(true)),
            ("INITCAP(missing) = 'x'", None),
            ("INITCAP(NULL) IS NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("INITCAP(name) = 'x'").unwrap().columns(),
            vec!["name"]
        );
        // NULL text is unknown, IS NULL sees it.
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("INITCAP(name) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("INITCAP(name) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // A column literally named initcap still works bare.
        assert!(parse_filter_expr("initcap = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("initcap", "x")])));
        for bad in [
            "INITCAP() = 'x'",
            "INITCAP(name, 'x') = 'x'",
            "INITCAP(5) = 'x'",
            "INITCAP(true) = 'x'",
            "INITCAP(name + 1) = 'x'",
            "INITCAP(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn reverse_follows_pg_semantics() {
        // PG: characters in reverse order (by character,
        // not byte); NULL in, NULL out.
        let row = text_row(&[("name", "abcde"), ("code", "aé日")]);
        for (expr, want) in [
            ("REVERSE(name) = 'edcba'", Some(true)),
            ("REVERSE('abcde') = 'edcba'", Some(true)),
            // Multi-byte characters reverse as whole
            // characters, not bytes.
            ("REVERSE(code) = '日éa'", Some(true)),
            ("REVERSE('') = ''", Some(true)),
            ("REVERSE('a') = 'a'", Some(true)),
            ("REVERSE('ab cd') = 'dc ba'", Some(true)),
            // Composition: nested functions, concat, LIKE,
            // double reverse is the identity.
            ("REVERSE(REVERSE(name)) = 'abcde'", Some(true)),
            ("REVERSE(UPPER(name)) = 'EDCBA'", Some(true)),
            ("REVERSE(name || 'x') = 'xedcba'", Some(true)),
            ("REVERSE(name) LIKE 'ed%'", Some(true)),
            ("REVERSE(missing) = 'x'", None),
            ("REVERSE(NULL) IS NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("REVERSE(name) = 'x'").unwrap().columns(),
            vec!["name"]
        );
        // NULL text is unknown, IS NULL sees it.
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("REVERSE(name) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("REVERSE(name) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // A column literally named reverse still works bare.
        assert!(parse_filter_expr("reverse = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("reverse", "x")])));
        for bad in [
            "REVERSE() = 'x'",
            "REVERSE(name, 'x') = 'x'",
            "REVERSE(5) = 'x'",
            "REVERSE(true) = 'x'",
            "REVERSE(name + 1) = 'x'",
            "REVERSE(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn ascii_follows_pg_semantics() {
        // PG: code point of the first character (Unicode
        // code point for UTF-8), 0 for the empty string;
        // NULL in, NULL out. Numeric like LENGTH.
        let row = text_row(&[("name", "abcde"), ("code", "é日")]);
        for (expr, want) in [
            ("ASCII(name) = 97", Some(true)),
            ("ASCII('x') = 120", Some(true)),
            ("ASCII('A') = 65", Some(true)),
            ("ASCII('0') = 48", Some(true)),
            ("ASCII(' ') = 32", Some(true)),
            // Only the first character counts.
            ("ASCII('abc') = 97", Some(true)),
            // Multi-byte first character: its code point.
            ("ASCII(code) = 233", Some(true)),
            ("ASCII('日') = 26085", Some(true)),
            ("ASCII('') = 0", Some(true)),
            // Numeric comparison, either side, ranges.
            ("ASCII(name) > 90", Some(true)),
            ("90 < ASCII(name)", Some(true)),
            ("ASCII(name) BETWEEN 97 AND 122", Some(true)),
            ("ASCII(name) IN (97, 98)", Some(true)),
            // Composition: nested functions and concat.
            ("ASCII(UPPER(name)) = 65", Some(true)),
            ("ASCII('x' || name) = 120", Some(true)),
            ("ASCII(REVERSE(name)) = 101", Some(true)),
            ("COALESCE(ASCII(missing), 0) = 0", Some(true)),
            ("ASCII(missing) = 97", None),
            ("ASCII(NULL) IS NULL", Some(true)),
            // Numeric result against non-numeric text is
            // unknown, not a text compare (as LENGTH).
            ("ASCII(name) = 'a'", None),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("ASCII(name) = 97").unwrap().columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("ASCII(name) = 97")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("ASCII(name) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // A column literally named ascii still works bare.
        assert!(parse_filter_expr("ascii = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("ascii", "x")])));
        for bad in [
            "ASCII() = 97",
            "ASCII(name, 'x') = 97",
            "ASCII(5) = 53",
            "ASCII(true) = 116",
            "ASCII(name + 1) = 97",
            "ASCII(name) LIKE '9%'",
            "ASCII(name) + 1 = 98",
            "ASCII(name = 97",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn octet_length_follows_pg_semantics() {
        // PG: number of bytes in the text, not characters;
        // NULL in, NULL out. Numeric like LENGTH.
        let row = text_row(&[("name", "abcde"), ("code", "é日")]);
        for (expr, want) in [
            ("OCTET_LENGTH(name) = 5", Some(true)),
            ("OCTET_LENGTH('x') = 1", Some(true)),
            ("OCTET_LENGTH('') = 0", Some(true)),
            // Multi-byte characters count their UTF-8 bytes:
            // é is 2 bytes, 日 is 3, where LENGTH counts 2.
            ("OCTET_LENGTH(code) = 5", Some(true)),
            ("OCTET_LENGTH('é') = 2", Some(true)),
            ("OCTET_LENGTH('日') = 3", Some(true)),
            ("LENGTH(code) = 2", Some(true)),
            // Numeric comparison, either side, ranges.
            ("OCTET_LENGTH(name) > 4", Some(true)),
            ("4 < OCTET_LENGTH(name)", Some(true)),
            ("OCTET_LENGTH(name) BETWEEN 5 AND 10", Some(true)),
            ("OCTET_LENGTH(name) IN (5, 6)", Some(true)),
            // Composition: nested functions and concat.
            ("OCTET_LENGTH(UPPER(name)) = 5", Some(true)),
            ("OCTET_LENGTH('x' || name) = 6", Some(true)),
            ("OCTET_LENGTH(REVERSE(code)) = 5", Some(true)),
            ("COALESCE(OCTET_LENGTH(missing), 0) = 0", Some(true)),
            ("OCTET_LENGTH(missing) = 5", None),
            ("OCTET_LENGTH(NULL) IS NULL", Some(true)),
            // Numeric result against non-numeric text is
            // unknown, not a text compare (as LENGTH).
            ("OCTET_LENGTH(name) = 'a'", None),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("OCTET_LENGTH(name) = 5")
                .unwrap()
                .columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("OCTET_LENGTH(name) = 5")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("OCTET_LENGTH(name) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // A column literally named octet_length still works bare.
        assert!(parse_filter_expr("octet_length = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("octet_length", "x")])));
        for bad in [
            "OCTET_LENGTH() = 5",
            "OCTET_LENGTH(name, 'x') = 5",
            "OCTET_LENGTH(5) = 1",
            "OCTET_LENGTH(true) = 4",
            "OCTET_LENGTH(name + 1) = 5",
            "OCTET_LENGTH(name) LIKE '5%'",
            "OCTET_LENGTH(name) + 1 = 6",
            "OCTET_LENGTH(name = 5",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn bit_length_follows_pg_semantics() {
        // PG: number of bits in the text (octet_length * 8);
        // NULL in, NULL out. Numeric like LENGTH.
        let row = text_row(&[("name", "abcde"), ("code", "é日")]);
        for (expr, want) in [
            ("BIT_LENGTH(name) = 40", Some(true)),
            ("BIT_LENGTH('x') = 8", Some(true)),
            ("BIT_LENGTH('') = 0", Some(true)),
            // Multi-byte characters count their UTF-8 bits:
            // é is 2 bytes, 日 is 3, so 5 bytes = 40 bits,
            // where LENGTH counts 2 characters.
            ("BIT_LENGTH(code) = 40", Some(true)),
            ("BIT_LENGTH('é') = 16", Some(true)),
            ("BIT_LENGTH('日') = 24", Some(true)),
            // Numeric comparison, either side, ranges.
            ("BIT_LENGTH(name) > 39", Some(true)),
            ("39 < BIT_LENGTH(name)", Some(true)),
            ("BIT_LENGTH(name) BETWEEN 40 AND 80", Some(true)),
            ("BIT_LENGTH(name) IN (40, 48)", Some(true)),
            // Composition: nested functions and concat.
            ("BIT_LENGTH(UPPER(name)) = 40", Some(true)),
            ("BIT_LENGTH('x' || name) = 48", Some(true)),
            ("BIT_LENGTH(REVERSE(code)) = 40", Some(true)),
            ("COALESCE(BIT_LENGTH(missing), 0) = 0", Some(true)),
            ("BIT_LENGTH(missing) = 40", None),
            ("BIT_LENGTH(NULL) IS NULL", Some(true)),
            // Numeric result against non-numeric text is
            // unknown, not a text compare (as LENGTH).
            ("BIT_LENGTH(name) = 'a'", None),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("BIT_LENGTH(name) = 40")
                .unwrap()
                .columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("BIT_LENGTH(name) = 40")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("BIT_LENGTH(name) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // A column literally named bit_length still works bare.
        assert!(parse_filter_expr("bit_length = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("bit_length", "x")])));
        for bad in [
            "BIT_LENGTH() = 40",
            "BIT_LENGTH(name, 'x') = 40",
            "BIT_LENGTH(5) = 8",
            "BIT_LENGTH(true) = 32",
            "BIT_LENGTH(name + 1) = 40",
            "BIT_LENGTH(name) LIKE '4%'",
            "BIT_LENGTH(name) + 1 = 41",
            "BIT_LENGTH(name = 40",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn md5_follows_pg_semantics() {
        // PG: MD5 hash as 32 lower-case hex digits; NULL in,
        // NULL out. Vectors are the RFC 1321 / well-known
        // values, including padding boundaries (55/56/64
        // bytes) and a multi-block input (100 bytes).
        let row = text_row(&[("name", "abc"), ("code", "é日")]);
        let a100 = "a".repeat(100);
        let x55 = "x".repeat(55);
        let x56 = "x".repeat(56);
        let x64 = "x".repeat(64);
        for (expr, want) in [
            (
                "MD5(name) = '900150983cd24fb0d6963f7d28e17f72'".to_string(),
                Some(true),
            ),
            (
                "MD5('') = 'd41d8cd98f00b204e9800998ecf8427e'".to_string(),
                Some(true),
            ),
            (
                "MD5('The quick brown fox jumps over the lazy dog') \
                 = '9e107d9d372bb6826bd81d3542a419d6'"
                    .to_string(),
                Some(true),
            ),
            // Multi-byte text hashes its UTF-8 bytes.
            (
                "MD5(code) = '376f9b4caf919adc5758c5ae3549a812'".to_string(),
                Some(true),
            ),
            (
                format!("MD5('{a100}') = '36a92cc94a9e0fa21f625f8bfb007adf'"),
                Some(true),
            ),
            (
                format!("MD5('{x55}') = '04364420e25c512fd958a70738aa8f72'"),
                Some(true),
            ),
            (
                format!("MD5('{x56}') = '668a72d5ba17f08e62dabcafad6db14b'"),
                Some(true),
            ),
            (
                format!("MD5('{x64}') = 'c1bb4f81d892b2d57947682aeb252456'"),
                Some(true),
            ),
            // Text result: LIKE and composition work.
            ("MD5(name) LIKE '9001%'".to_string(), Some(true)),
            (
                "UPPER(MD5(name)) = '900150983CD24FB0D6963F7D28E17F72'".to_string(),
                Some(true),
            ),
            ("LENGTH(MD5(name)) = 32".to_string(), Some(true)),
            ("COALESCE(MD5(missing), 'x') = 'x'".to_string(), Some(true)),
            ("MD5(missing) = 'x'".to_string(), None),
            ("MD5(NULL) IS NULL".to_string(), Some(true)),
        ] {
            assert_eq!(parse_filter_expr(&expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("MD5(name) = 'x'").unwrap().columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("MD5(name) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        // A column literally named md5 still works bare.
        assert!(parse_filter_expr("md5 = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("md5", "x")])));
        for bad in [
            "MD5() = 'x'",
            "MD5(name, 'x') = 'x'",
            "MD5(5) = 'x'",
            "MD5(true) = 'x'",
            "MD5(name + 1) = 'x'",
            "MD5(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn quote_nullable_follows_pg_semantics() {
        // PG: like quote_literal, except NULL becomes the
        // unquoted string `NULL` and the result is never
        // NULL (verified against real PG 16.16).
        let row = text_row(&[("name", "O'Reilly"), ("path", r"a\b")]);
        for (expr, want) in [
            ("QUOTE_NULLABLE(name) = '''O''''Reilly'''", Some(true)),
            ("LENGTH(QUOTE_NULLABLE(path)) = 7", Some(true)),
            ("QUOTE_NULLABLE(path) LIKE 'E%'", Some(true)),
            ("QUOTE_NULLABLE('') = ''''''", Some(true)),
            ("QUOTE_NULLABLE(NULL) = 'NULL'", Some(true)),
            ("LENGTH(QUOTE_NULLABLE(NULL)) = 4", Some(true)),
            ("QUOTE_NULLABLE(missing) = 'NULL'", Some(true)),
            ("QUOTE_NULLABLE(NULL) IS NULL", Some(false)),
            ("QUOTE_NULLABLE(NULL) IS NOT NULL", Some(true)),
            ("QUOTE_NULLABLE(missing) IS NOT NULL", Some(true)),
            // Never NULL, so COALESCE keeps it and a
            // concatenation does not go unknown.
            ("COALESCE(QUOTE_NULLABLE(NULL), 'x') = 'NULL'", Some(true)),
            ("QUOTE_NULLABLE(NULL) || '!' = 'NULL!'", Some(true)),
            ("UPPER(QUOTE_NULLABLE(NULL)) = 'NULL'", Some(true)),
            ("QUOTE_NULLABLE(NULL) IS DISTINCT FROM NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("QUOTE_NULLABLE(name) = 'x'")
                .unwrap()
                .columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("QUOTE_NULLABLE(name) = 'NULL'")
                .unwrap()
                .eval(&null_row),
            Some(true)
        );
        // A column literally named quote_nullable still works bare.
        assert!(parse_filter_expr("quote_nullable = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("quote_nullable", "x")])));
        for bad in [
            "QUOTE_NULLABLE() = 'x'",
            "QUOTE_NULLABLE(name, 'x') = 'x'",
            "QUOTE_NULLABLE(5) = 'x'",
            "QUOTE_NULLABLE(true) = 'x'",
            "QUOTE_NULLABLE(name + 1) = 'x'",
            "QUOTE_NULLABLE(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn overlay_follows_pg_semantics() {
        // PG: OVERLAY(text PLACING replacement FROM start
        // [FOR count]) substitutes replacement for count
        // characters at the 1-based start (default count is
        // the replacement length); a start past the end
        // appends with no padding; a start below 1 or a
        // negative count errors in PG (verified against a
        // real 16.16 server) and is unknown here. NULL in,
        // NULL out.
        let row = text_row(&[("name", "Thomas"), ("pos", "2"), ("n", "3")]);
        for (expr, want) in [
            (
                "OVERLAY('Txxxxas' PLACING 'hom' FROM 2 FOR 4) = 'Thomas'",
                Some(true),
            ),
            ("OVERLAY(name PLACING 'hom' FROM 2) = 'Thomas'", Some(true)),
            ("OVERLAY(name PLACING 'XX' FROM 7) = 'ThomasXX'", Some(true)),
            (
                "OVERLAY(name PLACING 'XX' FROM 10) = 'ThomasXX'",
                Some(true),
            ),
            (
                "OVERLAY(name PLACING 'XX' FROM 3 FOR 0) = 'ThXXomas'",
                Some(true),
            ),
            ("OVERLAY(name PLACING '' FROM 3 FOR 2) = 'Thas'", Some(true)),
            ("OVERLAY('' PLACING 'XX' FROM 1) = 'XX'", Some(true)),
            (
                "OVERLAY(name PLACING 'XX' FROM 2 FOR 99) = 'TXX'",
                Some(true),
            ),
            ("OVERLAY(name PLACING 'XX' FROM 1 FOR 6) = 'XX'", Some(true)),
            // Column/arithmetic start and count, composition.
            (
                "OVERLAY(name PLACING 'hom' FROM pos FOR n) = 'Thomas'",
                Some(true),
            ),
            (
                "OVERLAY(name PLACING 'hom' FROM 1 + 1 FOR 3 * 1) = 'Thomas'",
                Some(true),
            ),
            (
                "UPPER(OVERLAY(name PLACING 'x' FROM 1 FOR 1)) = 'XHOMAS'",
                Some(true),
            ),
            ("OVERLAY(name PLACING 'XX' FROM 2) LIKE 'TXX%'", Some(true)),
            (
                "OVERLAY(name PLACING 'XX' FROM 2) || '!' = 'TXXmas!'",
                Some(true),
            ),
            // Start below 1 / negative count: PG errors,
            // unknown here (not clamped like SUBSTRING).
            ("OVERLAY(name PLACING 'XX' FROM 0) = 'x'", None),
            ("OVERLAY(name PLACING 'XX' FROM -2) = 'x'", None),
            ("OVERLAY(name PLACING 'XX' FROM 0 FOR 3) = 'x'", None),
            ("OVERLAY(name PLACING 'XX' FROM 2 FOR -1) = 'x'", None),
            ("OVERLAY(name PLACING 'XX' FROM 2.5) = 'x'", None),
            ("OVERLAY(missing PLACING 'XX' FROM 1) = 'x'", None),
            ("OVERLAY(name PLACING missing FROM 1) = 'x'", None),
            ("OVERLAY(name PLACING 'XX' FROM missing) = 'x'", None),
            ("OVERLAY(NULL PLACING 'XX' FROM 1) IS NULL", Some(true)),
            ("OVERLAY(name PLACING NULL FROM 1) IS NULL", Some(true)),
            (
                "COALESCE(OVERLAY(missing PLACING 'XX' FROM 1), 'x') = 'x'",
                Some(true),
            ),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("OVERLAY(name PLACING 'XX' FROM pos FOR n) = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "pos", "n"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("OVERLAY(name PLACING 'XX' FROM 1) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        // A column literally named overlay still works bare.
        assert!(parse_filter_expr("overlay = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("overlay", "x")])));
        for bad in [
            "OVERLAY(name, 'XX', 2) = 'x'",
            "OVERLAY(name PLACING 'XX') = 'x'",
            "OVERLAY(name PLACING 'XX' FROM) = 'x'",
            "OVERLAY(name PLACING 'XX' FROM 2 FOR) = 'x'",
            "OVERLAY(5 PLACING 'XX' FROM 1) = 'x'",
            "OVERLAY(name PLACING true FROM 1) = 'x'",
            "OVERLAY(name PLACING 'XX' FROM 'x') = 'x'",
            "OVERLAY(name PLACING 'XX' FROM 1 FOR 'x') = 'x'",
            "OVERLAY(name PLACING 'XX' FROM 1 = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn format_follows_pg_semantics() {
        // PG: FORMAT(fmt, args...) is printf-style: %s text
        // (NULL as empty), %I quoted identifier (NULL
        // errors), %L quoted literal (NULL as unquoted
        // NULL), %% a literal %. Positions (%2$s), '-'
        // left-justify, and numeric minimum width are
        // supported; unsupported specifiers/flags, mixing
        // positional with sequential, too few or unused
        // arguments are unknown here rather than PG's error
        // or silent acceptance. NULL format string is NULL.
        let row = text_row(&[("name", "Ada"), ("tbl", "Foo Bar")]);
        for (expr, want) in [
            ("FORMAT('Hello %s', name) = 'Hello Ada'", Some(true)),
            (
                "FORMAT('%s %s', name, 'Lovelace') = 'Ada Lovelace'",
                Some(true),
            ),
            ("FORMAT('100%%') = '100%'", Some(true)),
            ("FORMAT('%I', tbl) = '\"Foo Bar\"'", Some(true)),
            ("FORMAT('%I', 'ada') = 'ada'", Some(true)),
            ("FORMAT('%L', name) = '''Ada'''", Some(true)),
            ("FORMAT('%s', NULL) = ''", Some(true)),
            ("FORMAT('%L', NULL) = 'NULL'", Some(true)),
            ("FORMAT('%I', NULL) = 'x'", None),
            ("FORMAT(NULL, name) = 'x'", None),
            ("FORMAT('%2$s %1$s', 'one', 'two') = 'two one'", Some(true)),
            ("FORMAT('%1$s %1$s', name) = 'Ada Ada'", Some(true)),
            ("FORMAT('[%5s]', name) = '[  Ada]'", Some(true)),
            ("FORMAT('[%-5s]', name) = '[Ada  ]'", Some(true)),
            ("FORMAT('[%2s]', name) = '[Ada]'", Some(true)),
            ("FORMAT('%s', 42) = '42'", Some(true)),
            ("FORMAT('%s', true) = 'true'", Some(true)),
            ("FORMAT('%s', missing) = ''", Some(true)),
            ("UPPER(FORMAT('%s!', name)) = 'ADA!'", Some(true)),
            ("FORMAT('%s', name) || '!' = 'Ada!'", Some(true)),
            ("COALESCE(FORMAT('%I', NULL), 'x') = 'x'", Some(true)),
            // Unsupported / erroneous shapes: unknown.
            ("FORMAT('%d', 42) = 'x'", None),
            ("FORMAT('%*s', 5, name) = 'x'", None),
            ("FORMAT('%s %s', name) = 'x'", None),
            ("FORMAT('%s', name, 'extra') = 'x'", None),
            ("FORMAT('no spec', name) = 'x'", None),
            ("FORMAT('%2$s %s', 'a', 'b') = 'x'", None),
            ("FORMAT('%0$s', name) = 'x'", None),
            ("FORMAT('%3$s', 'a', 'b') = 'x'", None),
            ("FORMAT('trailing %') = 'x'", None),
            ("FORMAT('%', name) = 'x'", None),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("FORMAT('%s %I', name, tbl) = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "tbl"]
        );
        // A column literally named format still works bare.
        assert!(parse_filter_expr("format = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("format", "x")])));
        for bad in [
            "FORMAT() = 'x'",
            "FORMAT('%s', name = 'x'",
            "FORMAT('%s' name) = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn quote_ident_follows_pg_semantics() {
        // PG: quoted only when necessary — not a plain
        // lower-case identifier, or a keyword that cannot be
        // a bare identifier (verified against real PG 16.16:
        // foo/_x/a1 bare; "Foo"/"select"/"user"/
        // "current_timestamp"/"authorization"/"collation"/
        // "tablesample"/"foo$bar"/"123abc"/""/"a""b"/
        // "foo bar"/non-ASCII quoted).
        let row = text_row(&[("name", "Foo Bar"), ("plain", "foo")]);
        for (expr, want) in [
            ("QUOTE_IDENT(name) = '\"Foo Bar\"'", Some(true)),
            ("QUOTE_IDENT(plain) = 'foo'", Some(true)),
            ("QUOTE_IDENT('_x') = '_x'", Some(true)),
            ("QUOTE_IDENT('a1') = 'a1'", Some(true)),
            ("QUOTE_IDENT('select') = '\"select\"'", Some(true)),
            ("QUOTE_IDENT('user') = '\"user\"'", Some(true)),
            (
                "QUOTE_IDENT('current_timestamp') = '\"current_timestamp\"'",
                Some(true),
            ),
            (
                "QUOTE_IDENT('authorization') = '\"authorization\"'",
                Some(true),
            ),
            ("QUOTE_IDENT('collation') = '\"collation\"'", Some(true)),
            ("QUOTE_IDENT('tablesample') = '\"tablesample\"'", Some(true)),
            // Unreserved keywords stay bare.
            ("QUOTE_IDENT('abort') = 'abort'", Some(true)),
            ("QUOTE_IDENT('name') = 'name'", Some(true)),
            ("QUOTE_IDENT('Foo') = '\"Foo\"'", Some(true)),
            ("QUOTE_IDENT('foo$bar') = '\"foo$bar\"'", Some(true)),
            ("QUOTE_IDENT('123abc') = '\"123abc\"'", Some(true)),
            ("QUOTE_IDENT('') = '\"\"'", Some(true)),
            ("LENGTH(QUOTE_IDENT('a\"b')) = 6", Some(true)),
            ("QUOTE_IDENT('foo bar') = '\"foo bar\"'", Some(true)),
            ("LENGTH(QUOTE_IDENT('café')) = 6", Some(true)),
            ("UPPER(QUOTE_IDENT(plain)) = 'FOO'", Some(true)),
            ("QUOTE_IDENT(missing) = 'x'", None),
            ("QUOTE_IDENT(NULL) IS NULL", Some(true)),
            ("COALESCE(QUOTE_IDENT(missing), 'x') = 'x'", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("QUOTE_IDENT(name) = 'x'")
                .unwrap()
                .columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("QUOTE_IDENT(name) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        // A column literally named quote_ident still works bare.
        assert!(parse_filter_expr("quote_ident = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("quote_ident", "x")])));
        for bad in [
            "QUOTE_IDENT() = 'x'",
            "QUOTE_IDENT(name, 'x') = 'x'",
            "QUOTE_IDENT(5) = 'x'",
            "QUOTE_IDENT(true) = 'x'",
            "QUOTE_IDENT(name + 1) = 'x'",
            "QUOTE_IDENT(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn quote_literal_follows_pg_semantics() {
        // PG: wrap in single quotes, double embedded single
        // quotes; a backslash makes it an E'…' literal with
        // backslashes doubled. NULL in, NULL out.
        let row = text_row(&[("name", "O'Reilly"), ("path", r"a\b")]);
        for (expr, want) in [
            ("QUOTE_LITERAL(name) = '''O''''Reilly'''", Some(true)),
            // E'a\\b' is 7 characters; plain quoting would be 5.
            ("LENGTH(QUOTE_LITERAL(path)) = 7", Some(true)),
            ("QUOTE_LITERAL(path) LIKE 'E%'", Some(true)),
            ("QUOTE_LITERAL('plain') = '''plain'''", Some(true)),
            ("QUOTE_LITERAL('') = ''''''", Some(true)),
            ("LENGTH(QUOTE_LITERAL(name)) = 11", Some(true)),
            ("QUOTE_LITERAL(name) LIKE '''O%'", Some(true)),
            ("UPPER(QUOTE_LITERAL('ab')) = '''AB'''", Some(true)),
            ("QUOTE_LITERAL(missing) = 'x'", None),
            ("QUOTE_LITERAL(NULL) IS NULL", Some(true)),
            ("COALESCE(QUOTE_LITERAL(missing), 'x') = 'x'", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("QUOTE_LITERAL(name) = 'x'")
                .unwrap()
                .columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("QUOTE_LITERAL(name) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        // A column literally named quote_literal still works bare.
        assert!(parse_filter_expr("quote_literal = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("quote_literal", "x")])));
        for bad in [
            "QUOTE_LITERAL() = 'x'",
            "QUOTE_LITERAL(name, 'x') = 'x'",
            "QUOTE_LITERAL(5) = 'x'",
            "QUOTE_LITERAL(true) = 'x'",
            "QUOTE_LITERAL(name + 1) = 'x'",
            "QUOTE_LITERAL(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn unistr_follows_pg_semantics() {
        // PG: \XXXX / \+XXXXXX / \uXXXX / \UXXXXXXXX escapes
        // become the named character, \\ is a literal
        // backslash, other characters are literal; a surrogate
        // pair of escapes combines. An escape PG rejects
        // (malformed, zero, lone surrogate, past U+10FFFF) is
        // unknown here rather than PG's error. NULL in, NULL out.
        let row = text_row(&[("name", r"d\0061t\0061"), ("code", r"\0441\043B\043E\043D")]);
        for (expr, want) in [
            (r"UNISTR(name) = 'data'", Some(true)),
            (r"UNISTR(code) = 'слон'", Some(true)),
            (r"UNISTR('d\+000061t\u0061') = 'data'", Some(true)),
            (r"UNISTR('d\U00000061t\0061') = 'data'", Some(true)),
            (r"UNISTR('a\\b') = 'a\b'", Some(true)),
            (r"UNISTR('plain') = 'plain'", Some(true)),
            (r"UNISTR('') = ''", Some(true)),
            // Surrogate pair combines into one character.
            (r"UNISTR('\D83D\DE00') = '😀'", Some(true)),
            (r"LENGTH(UNISTR('\D83D\DE00')) = 1", Some(true)),
            // Text result: LIKE and composition work.
            (r"UNISTR(name) LIKE 'da%'", Some(true)),
            (r"UPPER(UNISTR(name)) = 'DATA'", Some(true)),
            (r"COALESCE(UNISTR(missing), 'x') = 'x'", Some(true)),
            (r"UNISTR(missing) = 'x'", None),
            ("UNISTR(NULL) IS NULL", Some(true)),
            // Escapes PG rejects are unknown, not literal text.
            (r"UNISTR('\0000') IS NULL", Some(true)),
            (r"UNISTR('\+110000') IS NULL", Some(true)),
            (r"UNISTR('\D83D') IS NULL", Some(true)),
            (r"UNISTR('\DE00') IS NULL", Some(true)),
            (r"UNISTR('\D83Dx') IS NULL", Some(true)),
            (r"UNISTR('\xyz') IS NULL", Some(true)),
            (r"UNISTR('abc\') IS NULL", Some(true)),
            (r"UNISTR('\061') IS NULL", Some(true)),
            (r"COALESCE(UNISTR('\xyz'), 'x') = 'x'", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("UNISTR(name) = 'x'").unwrap().columns(),
            vec!["name"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("UNISTR(name) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        // A column literally named unistr still works bare.
        assert!(parse_filter_expr("unistr = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("unistr", "x")])));
        for bad in [
            "UNISTR() = 'x'",
            "UNISTR(name, 'x') = 'x'",
            "UNISTR(5) = 'x'",
            "UNISTR(true) = 'x'",
            "UNISTR(name + 1) = 'x'",
            "UNISTR(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn trim_family_follows_pg_semantics() {
        // PG: trim/btrim remove the longest run of chars-set
        // characters from both ends, ltrim/rtrim from one end;
        // the default set is spaces only. NULL in, NULL out.
        let row = text_row(&[("name", "  Ada  "), ("pad", "xy")]);
        for (expr, want) in [
            ("TRIM(name) = 'Ada'", Some(true)),
            ("BTRIM(name) = 'Ada'", Some(true)),
            ("LTRIM(name) = 'Ada  '", Some(true)),
            ("RTRIM(name) = '  Ada'", Some(true)),
            // PG doc examples.
            ("TRIM('xyxtrimyyx', 'xyz') = 'trim'", Some(true)),
            ("LTRIM('zzzytest', 'xyz') = 'test'", Some(true)),
            ("RTRIM('testxxzx', 'xyz') = 'test'", Some(true)),
            // A set, not a prefix: any listed char, any order;
            // interior characters stay; empty set removes none.
            ("TRIM('ababa', 'ab') = ''", Some(true)),
            ("TRIM('aXbXa', 'a') = 'XbX'", Some(true)),
            ("TRIM(name, '') = '  Ada  '", Some(true)),
            // Spaces only by default: a tab is not trimmed.
            ("TRIM('\tAda\t') = '\tAda\t'", Some(true)),
            // Chars from a column / concat / nested function.
            ("TRIM('xyxAda', pad) = 'Ada'", Some(true)),
            ("LTRIM('xyAda', 'x' || 'y') = 'Ada'", Some(true)),
            ("TRIM(UPPER(name)) = 'ADA'", Some(true)),
            ("LOWER(TRIM(name)) = 'ada'", Some(true)),
            ("TRIM(name) LIKE 'A%'", Some(true)),
            ("COALESCE(TRIM(missing), 'x') = 'x'", Some(true)),
            ("TRIM(missing) = 'Ada'", None),
            ("TRIM(name, missing) = 'Ada'", None),
            ("TRIM(NULL) IS NULL", Some(true)),
            ("LTRIM(name, NULL) IS NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("TRIM(name, pad) = 'Ada'")
                .unwrap()
                .columns(),
            vec!["name", "pad"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("LTRIM(name) = 'Ada'")
                .unwrap()
                .eval(&null_row),
            None
        );
        // Columns literally named ltrim/rtrim still work bare.
        assert!(parse_filter_expr("ltrim = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("ltrim", "x")])));
        for bad in [
            "TRIM() = 'x'",
            "TRIM(name, 'x', 'y') = 'x'",
            "LTRIM(5) = 'x'",
            "RTRIM(name, 5) = 'x'",
            "TRIM(true) = 'x'",
            "TRIM(name + 1) = 'x'",
            "TRIM(name) + 1 = 2",
            "LTRIM(name = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn repeat_follows_pg_semantics() {
        // PG: text repeated count times; zero or negative
        // count is the empty string; NULL in, NULL out. A
        // result over the 1 MiB cap is unknown here (PG
        // errors past its own length limit).
        let row = text_row(&[("name", "Pg"), ("n", "3")]);
        for (expr, want) in [
            ("REPEAT(name, 4) = 'PgPgPgPg'", Some(true)),
            ("REPEAT(name, 1) = 'Pg'", Some(true)),
            ("REPEAT(name, 0) = ''", Some(true)),
            ("REPEAT(name, -2) = ''", Some(true)),
            ("REPEAT('', 5) = ''", Some(true)),
            // Count from a column / arithmetic.
            ("REPEAT(name, n) = 'PgPgPg'", Some(true)),
            ("REPEAT(name, n + 1) = 'PgPgPgPg'", Some(true)),
            ("REPEAT(name, -n) = ''", Some(true)),
            // Fractional / missing count is unknown, never
            // rounded; over-cap result is unknown.
            ("REPEAT(name, 1.5) = 'Pg'", None),
            ("REPEAT(name, missing) = 'Pg'", None),
            ("REPEAT(name, 600000) = 'Pg'", None),
            ("REPEAT(name, 600000) IS NULL", Some(true)),
            // Composition: nested functions, concat, LIKE.
            ("REPEAT(LOWER(name), 2) = 'pgpg'", Some(true)),
            ("REPEAT(name || '-', 2) = 'Pg-Pg-'", Some(true)),
            ("REPEAT(name, 2) LIKE 'Pg%'", Some(true)),
            ("REPEAT(missing, 2) = 'x'", None),
            ("REPEAT(NULL, 2) IS NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("REPEAT(name, n) = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "n"]
        );
        // NULL text is unknown, IS NULL sees it.
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("REPEAT(name, 2) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("REPEAT(name, 2) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // A column literally named repeat still works bare.
        assert!(parse_filter_expr("repeat = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("repeat", "x")])));
        for bad in [
            "REPEAT(name) = 'x'",
            "REPEAT(name, 2, 3) = 'x'",
            "REPEAT(5, 2) = '55'",
            "REPEAT(name, 'x') = 'x'",
            "REPEAT(name, true) = 'x'",
            "REPEAT(name, NULL) IS NULL",
            "REPEAT(name, COALESCE(n, 1)) = 'x'",
            "REPEAT(name + 1, 2) = 'x'",
            "REPEAT(name, 2) + 1 = 2",
            "REPEAT(name, 2 = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn lpad_rpad_follow_pg_semantics() {
        // PG: pad with fill (default space, repeated and cut
        // to fit) to exactly length characters; a longer text
        // is truncated on the right; length <= 0 is the empty
        // string; an empty fill pads nothing; NULL in, NULL
        // out. Over the 1 MiB cap is unknown here.
        let row = text_row(&[("name", "Pg"), ("n", "5")]);
        for (expr, want) in [
            ("LPAD(name, 5) = '   Pg'", Some(true)),
            ("RPAD(name, 5) = 'Pg   '", Some(true)),
            ("LPAD(name, 5, 'xy') = 'xyxPg'", Some(true)),
            ("RPAD(name, 5, 'xy') = 'Pgxyx'", Some(true)),
            ("LPAD(name, 2) = 'Pg'", Some(true)),
            ("LPAD(name, 1) = 'P'", Some(true)),
            ("RPAD(name, 1) = 'P'", Some(true)),
            ("LPAD(name, 0) = ''", Some(true)),
            ("RPAD(name, -3) = ''", Some(true)),
            ("LPAD(name, 5, '') = 'Pg'", Some(true)),
            ("LPAD('', 3, 'ab') = 'aba'", Some(true)),
            // Length from a column / arithmetic.
            ("LPAD(name, n, '0') = '000Pg'", Some(true)),
            ("RPAD(name, n - 1, '.') = 'Pg..'", Some(true)),
            // Fractional / missing length is unknown, never
            // rounded; over-cap length is unknown.
            ("LPAD(name, 2.5) = 'Pg'", None),
            ("LPAD(name, missing) = 'Pg'", None),
            ("LPAD(name, 2000000) = 'Pg'", None),
            ("LPAD(name, 2000000) IS NULL", Some(true)),
            // Composition: nested functions, concat, LIKE.
            ("LPAD(LOWER(name), 4, '*') = '**pg'", Some(true)),
            ("RPAD(name || '-', 5, '.') = 'Pg-..'", Some(true)),
            ("LPAD(name, 4, '0') LIKE '00%'", Some(true)),
            ("LPAD(missing, 4) = 'x'", None),
            ("LPAD(NULL, 4) IS NULL", Some(true)),
            ("LPAD(name, 4, NULL) IS NULL", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("LPAD(name, n, '0') = 'x'")
                .unwrap()
                .columns(),
            vec!["name", "n"]
        );
        // NULL text is unknown, IS NULL sees it.
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("RPAD(name, 4) = 'x'")
                .unwrap()
                .eval(&null_row),
            None
        );
        assert!(parse_filter_expr("RPAD(name, 4) IS NULL")
            .unwrap()
            .evaluate(&null_row));
        // Columns literally named lpad/rpad still work bare.
        assert!(parse_filter_expr("lpad = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("lpad", "x")])));
        assert!(parse_filter_expr("rpad = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("rpad", "x")])));
        for bad in [
            "LPAD(name) = 'x'",
            "LPAD(name, 4, '0', 'x') = 'x'",
            "LPAD(5, 4) = 'x'",
            "LPAD(name, 'x') = 'x'",
            "LPAD(name, true) = 'x'",
            "LPAD(name, NULL) IS NULL",
            "LPAD(name, COALESCE(n, 1)) = 'x'",
            "LPAD(name, 4, 5) = 'x'",
            "LPAD(name + 1, 4) = 'x'",
            "RPAD(name, 4) + 1 = 2",
            "RPAD(name, 4 = 'x'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn starts_with_follows_pg_semantics() {
        // PG: boolean result, empty prefix always true, longer
        // prefix false, NULL in NULL out; usable bare.
        let row = text_row(&[("name", "Postgres"), ("pre", "Post")]);
        for (expr, want) in [
            ("STARTS_WITH(name, 'Post')", Some(true)),
            ("STARTS_WITH(name, 'post')", Some(false)),
            ("STARTS_WITH(name, '')", Some(true)),
            ("STARTS_WITH('', '')", Some(true)),
            ("STARTS_WITH(name, 'Postgres!')", Some(false)),
            ("STARTS_WITH(name, pre)", Some(true)),
            ("STARTS_WITH(LOWER(name), 'post')", Some(true)),
            ("STARTS_WITH(name, 'Po' || 'st')", Some(true)),
            ("NOT STARTS_WITH(name, 'x')", Some(true)),
            ("STARTS_WITH(name, 'Post') = true", Some(true)),
            ("STARTS_WITH(name, 'x') = false", Some(true)),
            ("STARTS_WITH(name, 'x') != true", Some(true)),
            (
                "STARTS_WITH(name, 'Post') AND name = 'Postgres'",
                Some(true),
            ),
            ("(STARTS_WITH(name, 'Post'))", Some(true)),
            ("STARTS_WITH(missing, 'P')", None),
            ("STARTS_WITH(name, NULL)", None),
            ("STARTS_WITH(NULL, 'P') IS NULL", Some(true)),
            ("STARTS_WITH(name, 'Post') IS NULL", Some(false)),
            // Boolean renders true/false in concatenation.
            ("STARTS_WITH(name, 'Post') || '!' = 'true!'", Some(true)),
            ("COALESCE(STARTS_WITH(missing, 'P'), true)", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("STARTS_WITH(name, pre)")
                .unwrap()
                .columns(),
            vec!["name", "pre"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("STARTS_WITH(name, 'P')")
                .unwrap()
                .eval(&null_row),
            None
        );
        // Column literally named starts_with still works bare.
        assert!(parse_filter_expr("starts_with = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("starts_with", "x")])));
        for bad in [
            "STARTS_WITH(name)",
            "STARTS_WITH(name, 'P', 'x')",
            "STARTS_WITH(5, 'P')",
            "STARTS_WITH(name, true)",
            "STARTS_WITH(name + 1, 'P')",
            "STARTS_WITH(name, 'P') LIKE 't%'",
            "STARTS_WITH(name, 'P') + 1 = 2",
            "STARTS_WITH(name, 'P'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn starts_with_operator_follows_pg_semantics() {
        // PG `text ^@ prefix` is the operator form of
        // STARTS_WITH (verified against a real 16.16 server):
        // empty prefix true, longer prefix false, NULL in NULL
        // out, non-text operands an operator-does-not-exist
        // error. `^@` binds tighter than `||`, so
        // `'abc' ^@ 'a' || 'b'` is `'trueb'` there.
        let row = text_row(&[
            ("name", "Postgres"),
            ("pre", "Post"),
            ("first", "Ada"),
            ("last", "Lovelace"),
        ]);
        for (expr, want) in [
            ("name ^@ 'Post'", Some(true)),
            ("name ^@ 'post'", Some(false)),
            ("name ^@ ''", Some(true)),
            ("'' ^@ ''", Some(true)),
            ("name ^@ 'Postgres!'", Some(false)),
            ("name ^@ pre", Some(true)),
            ("LOWER(name) ^@ 'post'", Some(true)),
            ("name ^@ ('Po' || 'st')", Some(true)),
            ("(first || last) ^@ 'Ada'", Some(true)),
            ("NOT name ^@ 'x'", Some(true)),
            ("name ^@ 'Post' = true", Some(true)),
            ("name ^@ 'x' = false", Some(true)),
            ("name ^@ 'Post' AND name = 'Postgres'", Some(true)),
            ("(name) ^@ 'Post'", Some(true)),
            ("(name ^@ 'Post')", Some(true)),
            ("missing ^@ 'P'", None),
            ("name ^@ NULL", None),
            ("NULL ^@ 'P' IS NULL", Some(true)),
            ("name ^@ 'Post' IS NULL", Some(false)),
            // Tighter than ||: boolean renders true/false.
            ("name ^@ 'Post' || '!' = 'true!'", Some(true)),
            // The right || operand is the ^@ test, as in PG:
            // 'Ada' || true, not ('Ada' || last) ^@ 'Ada'.
            ("first || last ^@ 'Love' = 'Adatrue'", Some(true)),
            ("COALESCE(missing ^@ 'P', true)", Some(true)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("name ^@ pre").unwrap().columns(),
            vec!["name", "pre"]
        );
        let null_row = row_cv(&[("name", ColVal::Null)]);
        assert_eq!(
            parse_filter_expr("name ^@ 'P'").unwrap().eval(&null_row),
            None
        );
        for bad in [
            "name ^@ 5",
            "5 ^@ 'P'",
            "name ^@ true",
            "true ^@ 'P'",
            "name + 1 ^@ 'P'",
            "name ^@ pre + 1",
            "LENGTH(name) ^@ '8'",
            "name ^@ 'P' ^@ 't'",
            "name ^ 'P'",
            "name ^@",
            "name ^@ 'P' LIKE 't%'",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn concat_concat_ws_follow_pg_semantics() {
        // PG: NULL arguments are ignored (unlike ||), any type
        // renders as text, CONCAT_WS joins only non-NULL values
        // and a NULL separator is NULL.
        let row = text_row(&[("first", "Ada"), ("last", "Lovelace"), ("sep", "-")]);
        for (expr, want) in [
            ("CONCAT(first, ' ', last) = 'Ada Lovelace'", Some(true)),
            ("CONCAT(first, NULL, last) = 'AdaLovelace'", Some(true)),
            ("CONCAT(missing, 'x') = 'x'", Some(true)),
            ("CONCAT(NULL, NULL) = ''", Some(true)),
            ("CONCAT() = ''", Some(true)),
            ("CONCAT(NULL) IS NULL", Some(false)),
            // Any-type arguments, as in PG.
            ("CONCAT('n=', 42, ' ', true) = 'n=42 true'", Some(true)),
            ("CONCAT(first, 1 + 2) = 'Ada3'", Some(true)),
            ("CONCAT(LOWER(first), '!') = 'ada!'", Some(true)),
            (
                "CONCAT_WS(', ', first, NULL, last) = 'Ada, Lovelace'",
                Some(true),
            ),
            ("CONCAT_WS(sep, first, last) = 'Ada-Lovelace'", Some(true)),
            ("CONCAT_WS(',', NULL, NULL) = ''", Some(true)),
            ("CONCAT_WS(',') = ''", Some(true)),
            ("CONCAT_WS(NULL, first) IS NULL", Some(true)),
            ("CONCAT_WS(missing, first) IS NULL", Some(true)),
            ("CONCAT_WS('', first, last) = 'AdaLovelace'", Some(true)),
            ("CONCAT(first, last) LIKE 'Ada%'", Some(true)),
            ("CONCAT(first) || '!' = 'Ada!'", Some(true)),
            (
                "COALESCE(CONCAT_WS(NULL, first), 'fallback') = 'fallback'",
                Some(true),
            ),
            (
                "CONCAT_WS(',', first, last) IN ('Ada,Lovelace', 'x')",
                Some(true),
            ),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("CONCAT_WS(sep, first, last) = 'x'")
                .unwrap()
                .columns(),
            vec!["sep", "first", "last"]
        );
        let null_row = row_cv(&[("first", ColVal::Null), ("last", ColVal::Text("L".into()))]);
        assert_eq!(
            parse_filter_expr("CONCAT_WS(' ', first, last) = 'L'")
                .unwrap()
                .eval(&null_row),
            Some(true)
        );
        // Columns literally named concat/concat_ws still work bare.
        assert!(parse_filter_expr("concat = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("concat", "x")])));
        assert!(parse_filter_expr("concat_ws = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("concat_ws", "x")])));
        for bad in [
            "CONCAT_WS()",
            "CONCAT(first,)",
            "CONCAT(first) + 1 = 2",
            "CONCAT_WS(',', first",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn greatest_least_follow_pg_semantics() {
        // PG: NULL arguments are ignored; NULL only when every
        // argument is NULL.
        let row = text_row(&[
            ("a", "10"),
            ("b", "2"),
            ("name", "Ada"),
            ("active", "t"),
            ("score", "NaN"),
        ]);
        for (expr, want) in [
            ("GREATEST(a, b) = 10", Some(true)),
            ("LEAST(a, b) = 2", Some(true)),
            // Exact-decimal, not text: 10 > 2 numerically.
            ("GREATEST(a, b, 3) = '10'", Some(true)),
            ("GREATEST(NULL, b) = 2", Some(true)),
            ("GREATEST(missing, b) = 2", Some(true)),
            ("GREATEST(NULL, missing) IS NULL", Some(true)),
            ("LEAST(NULL) IS NULL", Some(true)),
            ("GREATEST(b) = 2", Some(true)),
            ("GREATEST(name, 'Bob') = 'Bob'", Some(true)),
            ("LEAST(name, 'Bob') = 'Ada'", Some(true)),
            ("GREATEST(active, false) = true", Some(true)),
            ("LEAST(active, false) = false", Some(true)),
            // PG float ordering: NaN is greatest.
            ("GREATEST(score, 1) = 'NaN'", Some(true)),
            ("LEAST(score, 1) = 1", Some(true)),
            ("GREATEST(a + 1, b) = 11", Some(true)),
            ("GREATEST(LOWER(name), 'a') = 'ada'", Some(true)),
            ("GREATEST(a, b) IN (2, 10)", Some(true)),
            ("GREATEST(a, b) BETWEEN 5 AND 20", Some(true)),
            ("COALESCE(GREATEST(NULL, NULL), 7) = 7", Some(true)),
            ("GREATEST(name, 'x') LIKE 'x'", Some(true)),
            ("GREATEST(a, b) || '!' = '10!'", Some(true)),
            // Incomparable pair (arithmetic vs non-numeric
            // text): unknown, not a guessed winner.
            ("GREATEST(a + 1, 'abc') IS NULL", Some(true)),
            ("GREATEST(a, b) = 2", Some(false)),
            // Regression: boolean literal on the left of an
            // ordering comparison was inverted.
            ("false < active", Some(true)),
            ("true >= active", Some(true)),
            ("true > active", Some(false)),
            ("false > active", Some(false)),
            ("true < active", Some(false)),
        ] {
            assert_eq!(parse_filter_expr(expr).unwrap().eval(&row), want, "{expr}");
        }
        assert_eq!(
            parse_filter_expr("GREATEST(a, b) = 10").unwrap().columns(),
            vec!["a", "b"]
        );
        // Bare boolean predicate, like COALESCE.
        assert!(parse_filter_expr("GREATEST(active, false)")
            .unwrap()
            .evaluate(&row));
        // Columns literally named greatest/least still work bare.
        assert!(parse_filter_expr("greatest = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("greatest", "x")])));
        assert!(parse_filter_expr("least = 'x'")
            .unwrap()
            .evaluate(&text_row(&[("least", "x")])));
        for bad in [
            "GREATEST()",
            "LEAST(a,)",
            "GREATEST(a, b) + 1 = 2",
            "GREATEST(a, b",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn isnull_notnull_postfix_follows_pg_semantics() {
        // PG: `x ISNULL` is `x IS NULL`, `x NOTNULL` is
        // `x IS NOT NULL`; both never yield unknown.
        let row = text_row(&[("name", "Ada"), ("empty", "")]);
        assert!(!parse_filter_expr("name ISNULL").unwrap().evaluate(&row));
        assert!(parse_filter_expr("name NOTNULL").unwrap().evaluate(&row));
        assert!(!parse_filter_expr("empty ISNULL").unwrap().evaluate(&row));
        // Missing column counts as NULL, like IS NULL.
        assert!(parse_filter_expr("missing ISNULL").unwrap().evaluate(&row));
        assert!(!parse_filter_expr("missing NOTNULL").unwrap().evaluate(&row));
        // Same AST as the IS [NOT] NULL spelling for a column.
        assert_eq!(
            parse_filter_expr("name ISNULL").unwrap(),
            parse_filter_expr("name IS NULL").unwrap()
        );
        assert_eq!(
            parse_filter_expr("name NOTNULL").unwrap(),
            parse_filter_expr("name IS NOT NULL").unwrap()
        );
        // Value-led forms: arithmetic, concat, function, literal.
        assert!(parse_filter_expr("(missing + 1) ISNULL")
            .unwrap()
            .evaluate(&row));
        assert!(!parse_filter_expr("(1 + 2) ISNULL").unwrap().evaluate(&row));
        assert!(parse_filter_expr("(name || missing) ISNULL")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("LOWER(name) NOTNULL")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("NULL ISNULL").unwrap().evaluate(&row));
        assert!(!parse_filter_expr("'x' ISNULL").unwrap().evaluate(&row));
        // Combines with NOT / AND / OR and parentheses.
        assert!(parse_filter_expr("NOT name ISNULL").unwrap().evaluate(&row));
        assert!(parse_filter_expr("name NOTNULL AND missing ISNULL")
            .unwrap()
            .evaluate(&row));
        assert!(parse_filter_expr("(name) NOTNULL").unwrap().evaluate(&row));
        assert_eq!(
            parse_filter_expr("name ISNULL").unwrap().columns(),
            vec!["name"]
        );
        for bad in [
            "ISNULL",
            "NOTNULL name",
            "name ISNULL = true",
            "name NOT ISNULL",
            "name ISNULL ISNULL",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn between_symmetric_follows_pg_semantics() {
        let m = |expr: &str, amount: &str| {
            parse_filter_expr(expr)
                .unwrap()
                .eval(&text_row(&[("amount", amount)]))
        };
        // Bounds in either order, inclusive; the plain and
        // ASYMMETRIC forms keep the written order.
        assert_eq!(m("amount BETWEEN SYMMETRIC 20 AND 10", "15"), Some(true));
        assert_eq!(m("amount BETWEEN SYMMETRIC 20 AND 10", "10"), Some(true));
        assert_eq!(m("amount BETWEEN SYMMETRIC 20 AND 10", "20"), Some(true));
        assert_eq!(m("amount BETWEEN SYMMETRIC 20 AND 10", "9"), Some(false));
        assert_eq!(m("amount BETWEEN SYMMETRIC 10 AND 20", "15"), Some(true));
        assert_eq!(m("amount BETWEEN 20 AND 10", "15"), Some(false));
        assert_eq!(m("amount BETWEEN ASYMMETRIC 20 AND 10", "15"), Some(false));
        assert_eq!(m("amount BETWEEN ASYMMETRIC 10 AND 20", "15"), Some(true));
        assert_eq!(
            parse_filter_expr("amount BETWEEN ASYMMETRIC 10 AND 20").unwrap(),
            parse_filter_expr("amount BETWEEN 10 AND 20").unwrap()
        );
        // NOT BETWEEN SYMMETRIC negates the swapped range.
        assert_eq!(
            m("amount NOT BETWEEN SYMMETRIC 20 AND 10", "15"),
            Some(false)
        );
        assert_eq!(
            m("amount NOT BETWEEN SYMMETRIC 20 AND 10", "25"),
            Some(true)
        );
        // Column bounds swap per row; text bounds compare as text.
        let expr = parse_filter_expr("amount BETWEEN SYMMETRIC hi AND lo").unwrap();
        let row = text_row(&[("amount", "15"), ("lo", "10"), ("hi", "20")]);
        assert_eq!(expr.eval(&row), Some(true));
        assert_eq!(expr.columns(), vec!["amount", "hi", "lo"]);
        assert_eq!(m("amount BETWEEN SYMMETRIC 'd' AND 'b'", "c"), Some(true));
        // PG defines SYMMETRIC via LEAST/GREATEST, which ignore a
        // NULL bound unless both are NULL — unlike the plain
        // form, where a NULL bound leaves the outcome unknown
        // unless the other side already decides it.
        assert_eq!(m("amount BETWEEN SYMMETRIC NULL AND 20", "15"), Some(false));
        assert_eq!(m("amount BETWEEN SYMMETRIC NULL AND 20", "20"), Some(true));
        assert_eq!(m("amount BETWEEN SYMMETRIC 20 AND NULL", "20"), Some(true));
        assert_eq!(m("amount BETWEEN SYMMETRIC NULL AND NULL", "15"), None);
        assert_eq!(m("amount BETWEEN NULL AND 20", "15"), None);
        // NULL cell stays unknown, NOT form included; value-led
        // left-hand sides work too.
        let expr = parse_filter_expr("amount NOT BETWEEN SYMMETRIC 20 AND 10").unwrap();
        assert_eq!(expr.eval(&text_row(&[])), None);
        assert_eq!(
            m("amount + 5 BETWEEN SYMMETRIC 20 AND 10", "10"),
            Some(true)
        );
        // The inner AND is still consumed by BETWEEN.
        let expr =
            parse_filter_expr("amount BETWEEN SYMMETRIC 20 AND 10 AND amount != 15").unwrap();
        assert_eq!(expr.eval(&text_row(&[("amount", "15")])), Some(false));
        assert_eq!(expr.eval(&text_row(&[("amount", "16")])), Some(true));
        for bad in [
            "amount SYMMETRIC BETWEEN 10 AND 20",
            "amount BETWEEN SYMMETRIC",
            "amount BETWEEN ASYMMETRIC SYMMETRIC 10 AND 20",
            "symmetric = 1",
            "amount = symmetric",
        ] {
            assert!(parse_filter_expr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn no_filters_forwards_everything() {
        let rf = RowFilter::new();
        assert!(rf.should_forward(&insert_event("public", "t", &[("x", "1")])));
    }
}
