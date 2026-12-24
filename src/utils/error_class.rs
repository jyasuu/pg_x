//! Operator-facing error classification for structured logs, DLQ records,
//! and metrics.
//!
//! Three classes, answering "what should a human do with this failure?":
//! - `retryable`: transient downstream/source trouble (connection loss,
//!   timeout, HTTP 429/5xx, PG serialization/deadlock). Redelivery is the
//!   correct response; alert only if it persists.
//! - `non_retryable`: the event itself is rejected (HTTP 400/404/409/422,
//!   ES mapping/parse errors, PG constraint/type errors on the row).
//!   Retrying the same bytes will fail the same way; the event needs
//!   fixing or skipping, not more attempts.
//! - `operator`: credentials, permissions, or configuration are wrong
//!   (HTTP 401/403, auth failures, missing publication/table). Nothing
//!   recovers until a human changes something.
//!
//! Classification is deliberately conservative: unknown errors are
//! `retryable`, because at-least-once redelivery must never be given up
//! on a guess. The class is advisory — it labels logs/metrics/DLQ
//! records and drives alert routing; it does not change retry behavior.
//!
//! Sinks surface `anyhow` errors, so classification walks the error chain:
//! `io::Error` kinds first (structured), then documented message patterns
//! from reqwest (`(404 Not Found)`), the ES bulk path (`HTTP 400 ...`),
//! and PostgreSQL server messages.

use std::io::ErrorKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Retryable,
    NonRetryable,
    Operator,
}

impl ErrorClass {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorClass::Retryable => "retryable",
            ErrorClass::NonRetryable => "non_retryable",
            ErrorClass::Operator => "operator",
        }
    }

    /// All classes, for metric label rendering.
    pub const ALL: [ErrorClass; 3] = [
        ErrorClass::Retryable,
        ErrorClass::NonRetryable,
        ErrorClass::Operator,
    ];

    pub fn index(self) -> usize {
        match self {
            ErrorClass::Retryable => 0,
            ErrorClass::NonRetryable => 1,
            ErrorClass::Operator => 2,
        }
    }
}

const OPERATOR_PATTERNS: &[&str] = &[
    "(401",
    "(403",
    "http 401",
    "http 403",
    "unauthorized",
    "forbidden",
    "authentication failed",
    "password authentication",
    "no pg_hba.conf entry",
    "permission denied",
    "access denied",
    "invalid api key",
    "does not exist",
    "duplicate key value violates unique constraint",
];

const NON_RETRYABLE_PATTERNS: &[&str] = &[
    "(400",
    "(404",
    "(409",
    "(422",
    "http 400",
    "http 404",
    "http 409",
    "http 422",
    "bad request",
    "unprocessable",
    "mapping_parsing_exception",
    "document_parsing_exception",
    "strict_dynamic_mapping_exception",
    "invalid input syntax",
    "value too long for type",
    "violates check constraint",
    "violates not-null constraint",
    "violates foreign key constraint",
    "null value in column",
];

const RETRYABLE_PATTERNS: &[&str] = &[
    "(429",
    "(500",
    "(502",
    "(503",
    "(504",
    "http 429",
    "http 500",
    "http 502",
    "http 503",
    "http 504",
    "too many requests",
    "timed out",
    "timeout",
    "connection refused",
    "connection reset",
    "connection closed",
    "broken pipe",
    "temporarily unavailable",
    "could not serialize",
    "deadlock detected",
    "lock timeout",
    "the database system is starting up",
    "the database system is shutting down",
];

/// Classify an error chain. Unknown → `Retryable` (never give up
/// redelivery on a guess).
pub fn classify(err: &anyhow::Error) -> ErrorClass {
    for cause in err.chain() {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            match io.kind() {
                ErrorKind::PermissionDenied => return ErrorClass::Operator,
                ErrorKind::InvalidInput | ErrorKind::InvalidData => {
                    return ErrorClass::NonRetryable
                }
                ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::TimedOut
                | ErrorKind::Interrupted
                | ErrorKind::WouldBlock
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
                | ErrorKind::NotConnected => return ErrorClass::Retryable,
                _ => {}
            }
        }
    }

    let text = format!("{err:#}").to_lowercase();
    // Operator before non-retryable: 401/403 are 4xx but mean "fix the
    // credentials", not "the event is poison".
    if OPERATOR_PATTERNS.iter().any(|p| text.contains(p)) {
        return ErrorClass::Operator;
    }
    if NON_RETRYABLE_PATTERNS.iter().any(|p| text.contains(p)) {
        return ErrorClass::NonRetryable;
    }
    if RETRYABLE_PATTERNS.iter().any(|p| text.contains(p)) {
        return ErrorClass::Retryable;
    }
    ErrorClass::Retryable
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class_of(msg: &str) -> ErrorClass {
        classify(&anyhow::anyhow!("{msg}"))
    }

    #[test]
    fn http_statuses_classify_by_meaning() {
        // reqwest error_for_status wording.
        assert_eq!(
            class_of("HTTP status client error (404 Not Found) for url (https://x)"),
            ErrorClass::NonRetryable
        );
        assert_eq!(
            class_of("HTTP status client error (401 Unauthorized) for url (https://x)"),
            ErrorClass::Operator
        );
        assert_eq!(
            class_of("HTTP status server error (503 Service Unavailable) for url (https://x)"),
            ErrorClass::Retryable
        );
        // ES bulk path wording.
        assert_eq!(
            class_of("ES _bulk failed (HTTP 400 Bad Request): mapping_parsing_exception"),
            ErrorClass::NonRetryable
        );
        assert_eq!(
            class_of("ES _bulk failed (HTTP 429 Too Many Requests): es_rejected_execution"),
            ErrorClass::Retryable
        );
    }

    #[test]
    fn pg_server_messages_classify() {
        assert_eq!(
            class_of("password authentication failed for user \"pgx\""),
            ErrorClass::Operator
        );
        assert_eq!(
            class_of("permission denied for table users"),
            ErrorClass::Operator
        );
        assert_eq!(
            class_of("publication \"my_pub\" does not exist"),
            ErrorClass::Operator
        );
        assert_eq!(
            class_of("null value in column \"email\" violates not-null constraint"),
            ErrorClass::NonRetryable
        );
        assert_eq!(
            class_of("could not serialize access due to concurrent update"),
            ErrorClass::Retryable
        );
        assert_eq!(
            class_of("duplicate key value violates unique constraint \"users_pkey\""),
            ErrorClass::Operator
        );
    }

    #[test]
    fn io_kinds_classify_structurally() {
        let err = anyhow::Error::new(std::io::Error::from(ErrorKind::ConnectionRefused))
            .context("webhook POST failed");
        assert_eq!(classify(&err), ErrorClass::Retryable);
        let err = anyhow::Error::new(std::io::Error::from(ErrorKind::PermissionDenied));
        assert_eq!(classify(&err), ErrorClass::Operator);
    }

    #[test]
    fn unknown_errors_default_to_retryable() {
        assert_eq!(
            class_of("something entirely unexpected"),
            ErrorClass::Retryable
        );
        // Numbers that merely contain a status code must not match:
        // patterns require the reqwest/ES framing, not bare digits.
        assert_eq!(class_of("lsn 0/4040A0 advanced"), ErrorClass::Retryable);
    }
}
