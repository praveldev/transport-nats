//! NATS subjects: which pattern is one (rule TN-2), which subjects a pattern matches, and which two patterns can match
//! the same one (rule TN-5).

/// The token that matches exactly one token of a subject.
const ONE: &str = "*";

/// The token that matches all the tokens that are left, at least one.
const REST: &str = ">";

/// Tells whether `subject` is a NATS subject (rule TN-2): not empty, no white space or control character, no empty
/// part between dots, and `>` only as the last part. A line break would otherwise end a command of the protocol.
pub(crate) fn is_valid(subject: &str) -> bool {
    if subject.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    let mut parts = subject.split('.').peekable();
    while let Some(part) = parts.next() {
        if part.is_empty() || (part == REST && parts.peek().is_some()) {
            return false;
        }
    }
    true
}

/// Tells whether a pattern has the token `*` or `>`, so that it takes more than one subject.
pub(crate) fn has_wildcard(pattern: &str) -> bool {
    pattern
        .split('.')
        .any(|token| token == ONE || token == REST)
}

/// Tells whether a subscription to `pattern` receives a message published to `subject`. A `*` or `>` in the subject is
/// an ordinary text, as it is for the server.
pub(crate) fn matches(pattern: &str, subject: &str) -> bool {
    let mut parts = subject.split('.');
    for token in pattern.split('.') {
        let Some(part) = parts.next() else {
            return false;
        };
        if token == REST {
            return true;
        }
        if token != ONE && token != part {
            return false;
        }
    }
    parts.next().is_none()
}

/// Returns a subject that both patterns match, or `None` when there is none.
pub(crate) fn overlap(left: &str, right: &str) -> Option<String> {
    let mut left = left.split('.');
    let mut right = right.split('.');
    let mut shared: Vec<&str> = Vec::new();
    loop {
        match (left.next(), right.next()) {
            (None, None) => return Some(shared.join(".")),
            (Some(REST), Some(other)) => {
                shared.push(other);
                shared.extend(right);
                return Some(shared.join("."));
            }
            (Some(other), Some(REST)) => {
                shared.push(other);
                shared.extend(left);
                return Some(shared.join("."));
            }
            (Some(ONE), Some(token)) | (Some(token), Some(ONE)) => shared.push(token),
            (Some(first), Some(second)) if first == second => shared.push(first),
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// TN-2: what is a subject and what is not.
    #[test]
    fn tn2_subjects() {
        for subject in [
            "sum",
            "orders.created",
            "orders.*",
            "orders.>",
            ">",
            "*",
            "a*b.c>d",
            r#"{"cmd":"sum"}"#,
        ] {
            assert!(is_valid(subject), "{subject:?}");
        }
        for subject in [
            "",
            " ",
            "get sum",
            "a\tb",
            "a\r\nPUB x 0",
            "a\0",
            ".a",
            "a.",
            "a..b",
            "a.>.b",
            r#"{"cmd":"a b"}"#,
        ] {
            assert!(!is_valid(subject), "{subject:?}");
        }
    }

    /// Wildcards of a subscription match; those of a published subject are text.
    #[test]
    fn matching() {
        assert!(matches("orders.*", "orders.get"));
        assert!(matches("orders.>", "orders.get.one"));
        assert!(matches(">", "a"));
        assert!(!matches("orders.*", "orders"));
        assert!(!matches("orders.*", "orders.get.one"));
        assert!(!matches("orders.>", "orders"));
        assert!(!matches("orders.get", "orders.*"));
        assert!(!matches("orders.get", "orders.>"));
        assert!(matches("orders.*", "orders.>"));
    }

    /// TN-5: a table of subjects that do and do not overlap, with the subject both match.
    #[test]
    fn tn5_overlapping_subjects() {
        for (left, right, shared) in [
            ("a", "a", Some("a")),
            ("a", "b", None),
            ("orders.*", "orders.get", Some("orders.get")),
            ("orders.get", "orders.*", Some("orders.get")),
            ("orders.*", "orders", None),
            ("orders.*", "orders.a.b", None),
            ("orders.>", "orders.a.b", Some("orders.a.b")),
            ("orders.a.b", "orders.>", Some("orders.a.b")),
            ("orders.>", "orders", None),
            (">", "a.b", Some("a.b")),
            (">", ">", Some(">")),
            ("a.*", "*.b", Some("a.b")),
            ("a.*.c", "a.b.*", Some("a.b.c")),
            ("*.*", "*", None),
            ("a.*.c", "a.b.d", None),
        ] {
            assert_eq!(overlap(left, right).as_deref(), shared, "{left} {right}");
        }
    }
}
