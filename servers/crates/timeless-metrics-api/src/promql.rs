//! Storage-independent PromQL syntax parsing.
//!
//! PromQL remains a Rust API concern: the SQLite extension never sees language
//! syntax.  The parser produces a complete AST, while `query` deliberately
//! lowers only matrix rows whose semantics have passed the pinned Prometheus
//! oracle.  A syntactically valid but unshipped expression is therefore an
//! explicit error rather than an empty result or a fallback execution path.

pub(crate) use promql_parser::label::MatchOp;
pub(crate) use promql_parser::parser::{AtModifier, Expr, NumberLiteral, Offset, VectorSelector};

/// The most brackets and operators a query may hold. The parser and the
/// lowering passes recurse once per level, and a long operator chain or
/// deep bracketing overflowed a worker thread's stack and aborted the
/// process (#160). Every query that can pass the evaluator's nesting limit
/// of 16 holds far fewer than this.
pub(crate) const MAX_QUERY_OPERATORS: usize = 1024;

/// The longest query accepted, in bytes.
pub(crate) const MAX_QUERY_BYTES: usize = 256 * 1024;

/// Refuse, before any recursive pass, a query whose shape could nest past
/// [`MAX_QUERY_OPERATORS`]: one linear scan counting brackets and operators
/// outside string literals and comments. It over-counts (a label matcher's
/// `=` is one), which only makes it stricter than the depth it bounds.
pub(crate) fn check_query_shape(input: &str) -> Result<(), String> {
    // Parsing and lowering run before the request's deadline starts, so
    // their cost is bounded here by the query's size (#169).
    if input.len() > MAX_QUERY_BYTES {
        return Err(format!(
            "query is longer than {} KiB",
            MAX_QUERY_BYTES >> 10
        ));
    }
    let bytes = input.as_bytes();
    let mut count = 0usize;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            quote @ (b'"' | b'\'' | b'`') => {
                index += 1;
                while index < bytes.len() && bytes[index] != quote {
                    if quote != b'`' && bytes[index] == b'\\' {
                        index += 1;
                    }
                    index += 1;
                }
            }
            b'#' => {
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
            }
            b'(' | b'[' | b'{' | b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'=' | b'<' | b'>'
            | b'!' => count += 1,
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                if matches!(
                    &input[start..index],
                    "and" | "or" | "unless" | "atan2" | "default" | "if" | "ifnot"
                ) {
                    count += 1;
                }
                continue;
            }
            _ => {}
        }
        if count > MAX_QUERY_OPERATORS {
            return Err(format!(
                "query holds more than {MAX_QUERY_OPERATORS} operators and brackets"
            ));
        }
        index += 1;
    }
    Ok(())
}

pub(crate) fn parse(input: &str) -> Result<Expr, String> {
    check_query_shape(input)?;
    if let Some(number) = parse_underscored_root_number(input)? {
        return Ok(Expr::NumberLiteral(NumberLiteral::new(number)));
    }
    let input = quote_raw_strings(input);
    // The parser panics on some inputs (a non-finite or huge numeric
    // offset reaches `Duration::from_secs_f64`); that is a bad query, not
    // a dropped connection (#197).
    std::panic::catch_unwind(|| promql_parser::parser::parse(&input)).unwrap_or_else(|_| {
        Err("parse error: the query holds a value out of range (an offset or duration?)".into())
    })
}

/// Rewrite backtick raw strings as double-quoted ones. A raw string takes
/// no escapes, but the parser applied them, so `` `a\d` `` was "unknown
/// escape sequence" (#197). Comments and other strings are left alone.
fn quote_raw_strings(input: &str) -> std::borrow::Cow<'_, str> {
    if !input.contains('`') {
        return std::borrow::Cow::Borrowed(input);
    }
    let mut output = String::with_capacity(input.len() + 8);
    let mut chars = input.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '"' | '\'' => {
                output.push(ch);
                let mut escaped = false;
                for inner in chars.by_ref() {
                    output.push(inner);
                    if escaped {
                        escaped = false;
                    } else if inner == '\\' {
                        escaped = true;
                    } else if inner == ch {
                        break;
                    }
                }
            }
            '#' => {
                output.push(ch);
                for inner in chars.by_ref() {
                    output.push(inner);
                    if inner == '\n' {
                        break;
                    }
                }
            }
            '`' => {
                output.push('"');
                let mut closed = false;
                for inner in chars.by_ref() {
                    match inner {
                        '`' => {
                            closed = true;
                            break;
                        }
                        '\\' => output.push_str("\\\\"),
                        '"' => output.push_str("\\\""),
                        '\n' => output.push_str("\\n"),
                        '\r' => output.push_str("\\r"),
                        '\t' => output.push_str("\\t"),
                        other => output.push(other),
                    }
                }
                if !closed {
                    // Leave an unterminated raw string for the parser to
                    // report as it would.
                    return std::borrow::Cow::Borrowed(input);
                }
                output.push('"');
            }
            other => output.push(other),
        }
    }
    std::borrow::Cow::Owned(output)
}

fn parse_underscored_root_number(input: &str) -> Result<Option<f64>, String> {
    let value = input.trim();
    if !value.contains('_') {
        return Ok(None);
    }
    let unsigned = value.strip_prefix(['+', '-']).unwrap_or(value);
    let starts_numeric = unsigned
        .as_bytes()
        .first()
        .is_some_and(|byte| byte.is_ascii_digit())
        || unsigned.starts_with('.')
            && unsigned
                .as_bytes()
                .get(1)
                .is_some_and(|byte| byte.is_ascii_digit());
    if !starts_numeric {
        return Ok(None);
    }

    // This compatibility shim recognizes one complete root literal. An
    // underscore later in a metric name (for example `20 - metric_name`)
    // belongs to the ordinary PromQL parser, not to this numeric token.
    if !value.bytes().all(|byte| {
        byte.is_ascii_hexdigit()
            || matches!(byte, b'x' | b'X' | b'e' | b'E' | b'_' | b'.' | b'+' | b'-')
    }) {
        return Ok(None);
    }

    let bytes = value.as_bytes();
    let hexadecimal = unsigned.starts_with("0x") || unsigned.starts_with("0X");
    for (index, byte) in bytes.iter().enumerate() {
        if *byte != b'_' {
            continue;
        }
        let previous = index.checked_sub(1).and_then(|at| bytes.get(at)).copied();
        let next = bytes.get(index + 1).copied();
        let digit = |candidate: u8| {
            if hexadecimal {
                candidate.is_ascii_hexdigit()
            } else {
                candidate.is_ascii_digit()
            }
        };
        let follows_prefix = hexadecimal && matches!(previous, Some(b'x' | b'X'));
        if !previous.is_some_and(digit) && !follows_prefix || !next.is_some_and(digit) {
            return Err(format!(
                "invalid underscore in numeric literal at byte {index}"
            ));
        }
    }
    let compact = value.replace('_', "");
    promql_parser::util::parse_str_radix(&compact)
        .map(Some)
        .map_err(|error| format!("invalid numeric literal: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn parses_selectors_range_values_and_complete_durations() {
        let Expr::VectorSelector(selector) =
            parse(r#"cpu_usage{host="web-1",env!="dev",zone=~"us-.*"}"#).unwrap()
        else {
            panic!("vector selector expected")
        };
        assert_eq!(selector.name.as_deref(), Some("cpu_usage"));
        assert_eq!(selector.matchers.matchers.len(), 3);

        let Expr::MatrixSelector(selector) = parse("cpu_usage[1h30m250ms]").unwrap() else {
            panic!("matrix selector expected")
        };
        assert_eq!(selector.range, Duration::from_millis(5_400_250));

        assert!(matches!(parse("NaN").unwrap(), Expr::NumberLiteral(_)));
        let Expr::NumberLiteral(number) = parse("00_1_23_4.56_7_8").unwrap() else {
            panic!("number literal expected")
        };
        assert_eq!(number.val, 1234.5678);
        let Expr::NumberLiteral(number) = parse("0x_1_2").unwrap() else {
            panic!("number literal expected")
        };
        assert_eq!(number.val, 18.0);
        assert!(matches!(
            parse(r#""hello\nworld""#).unwrap(),
            Expr::StringLiteral(_)
        ));
    }

    #[test]
    fn root_underscored_number_shim_does_not_capture_binary_metric_names() {
        let expression = parse("20 - arithmetic_lhs").unwrap();
        assert!(matches!(expression, Expr::Binary(_)));
        assert!(parse("1__0").is_err());
    }

    #[test]
    fn preserves_duplicate_matchers() {
        let Expr::VectorSelector(selector) =
            parse(r#"{__name__="cpu",host="nope",host="web-1"}"#).unwrap()
        else {
            panic!("vector selector expected")
        };
        assert_eq!(selector.matchers.matchers.len(), 3);
    }

    #[test]
    fn parses_prometheus_three_quoted_utf8_metric_and_label_names() {
        let Expr::VectorSelector(selector) =
            parse(r#"{"oracle.metric/温度","node.name"="東京"}"#).unwrap()
        else {
            panic!("vector selector expected")
        };
        assert_eq!(selector.name, None);
        assert_eq!(selector.matchers.matchers.len(), 2);
        assert_eq!(selector.matchers.matchers[0].name, "__name__");
        assert_eq!(selector.matchers.matchers[0].value, "oracle.metric/温度");
        assert_eq!(selector.matchers.matchers[1].name, "node.name");
        assert_eq!(selector.matchers.matchers[1].value, "東京");

        let Expr::VectorSelector(escaped) = parse(r#"{"oracle.\"quoted\"\\温度"}"#).unwrap()
        else {
            panic!("vector selector expected")
        };
        assert_eq!(escaped.name, None);
        assert_eq!(escaped.matchers.matchers.len(), 1);
        assert_eq!(escaped.matchers.matchers[0].name, "__name__");
        assert_eq!(
            escaped.matchers.matchers[0].value,
            "oracle.\"quoted\"\\温度"
        );
    }

    #[test]
    fn parses_prometheus_line_comments_without_treating_hashes_in_strings_as_comments() {
        for query in [
            "# leading comment\noracle_temporal # trailing comment",
            "oracle_temporal\n# between operands\n+ 1",
            "sum(\n  # argument comment\n  oracle_temporal\n)",
            r##"label_replace(oracle_temporal, "note", "#literal", "job", ".*")"##,
            r#"`# raw string`"#,
        ] {
            assert!(parse(query).is_ok(), "{query:?} did not parse");
        }
        assert!(parse("# only a comment").is_err());
    }

    #[test]
    fn malformed_promql_is_rejected_by_the_parser() {
        for query in [
            "avg_over_time(cpu)",
            "cpu[0s]",
            "cpu +",
            "{host=",
            "1__2",
            "1_",
            "1._2",
        ] {
            assert!(parse(query).is_err(), "{query} unexpectedly parsed");
        }
    }
}

#[cfg(test)]
mod parse_guard_tests {
    use super::*;

    /// A backtick string is raw: no escapes, so `\d` is two characters
    /// (#197).
    #[test]
    fn raw_strings_take_no_escapes() {
        let Expr::VectorSelector(selector) = parse("up{path=~`a\\d*\"x`}").unwrap() else {
            panic!("not a selector");
        };
        let matcher = selector
            .matchers
            .matchers
            .iter()
            .find(|matcher| matcher.name == "path")
            .unwrap();
        assert_eq!(matcher.value, "a\\d*\"x");
        // Escapes in ordinary strings and backticks inside them are kept.
        assert!(parse("up{path=\"a`b\"}").is_ok());
        assert!(parse("up{path=`unterminated}").is_err());
    }

    /// An offset the parser cannot represent is a parse error, not a panic
    /// that drops the connection (#197).
    #[test]
    fn an_out_of_range_offset_is_a_parse_error() {
        for query in [
            "up offset 1e400",
            "up offset 1e300",
            "up offset -1e300",
            "up offset Inf",
        ] {
            assert!(parse(query).is_err(), "{query}");
        }
    }
}
