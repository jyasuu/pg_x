//! Operator-facing terminal decoration (colors, tables, spinners).
//!
//! Gated behind the `pretty` feature (on in `default`) so the minimal
//! CDC build does not carry comfy-table/indicatif/colored and their
//! transitive deps (crossterm, console, unicode-width, ...). Without
//! the feature, `Colorize` is an identity shim: same call sites, plain
//! text out — which is also what piped/redirected output should be.

#[cfg(feature = "pretty")]
pub use colored::Colorize;

#[cfg(not(feature = "pretty"))]
pub trait Colorize {
    fn green(&self) -> String;
    fn red(&self) -> String;
    fn yellow(&self) -> String;
    fn cyan(&self) -> String;
    fn bold(&self) -> String;
    fn dimmed(&self) -> String;
    fn underline(&self) -> String;
}

#[cfg(not(feature = "pretty"))]
impl Colorize for str {
    fn green(&self) -> String {
        self.to_owned()
    }
    fn red(&self) -> String {
        self.to_owned()
    }
    fn yellow(&self) -> String {
        self.to_owned()
    }
    fn cyan(&self) -> String {
        self.to_owned()
    }
    fn bold(&self) -> String {
        self.to_owned()
    }
    fn dimmed(&self) -> String {
        self.to_owned()
    }
    fn underline(&self) -> String {
        self.to_owned()
    }
}

/// Plain aligned-column table for builds without comfy-table.
/// Widths are char counts; wide (CJK) glyphs may misalign, which is
/// acceptable for the minimal build's operator output.
#[cfg(not(feature = "pretty"))]
pub fn plain_table(columns: &[String], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = columns.iter().map(|c| c.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(cell.chars().count());
            }
        }
    }
    let render = |cells: &[String]| -> String {
        cells
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let pad = widths.get(i).copied().unwrap_or(0) - c.chars().count();
                format!("{c}{}", " ".repeat(pad))
            })
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_owned()
    };
    let mut out = render(columns);
    out.push('\n');
    out.push_str(
        &widths
            .iter()
            .map(|w| "-".repeat(*w))
            .collect::<Vec<_>>()
            .join("  "),
    );
    for row in rows {
        out.push('\n');
        out.push_str(&render(row));
    }
    out
}

#[cfg(all(test, not(feature = "pretty")))]
mod tests {
    use super::*;

    #[test]
    fn colorize_shim_is_identity_and_chains() {
        assert_eq!("ok".green().bold(), "ok");
        assert_eq!(String::from("x").dimmed(), "x");
        assert_eq!("y".cyan().underline(), "y");
    }

    #[test]
    fn plain_table_aligns_columns() {
        let cols = vec!["id".to_string(), "name".to_string()];
        let rows = vec![
            vec!["1".to_string(), "alice".to_string()],
            vec!["22".to_string(), "bo".to_string()],
        ];
        assert_eq!(
            plain_table(&cols, &rows),
            "id  name\n--  -----\n1   alice\n22  bo"
        );
    }
}
