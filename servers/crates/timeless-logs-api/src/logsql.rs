//! Strict planning for the LogsQL surface owned by the Rust logs API.
//!
//! Language syntax stays out of the SQLite extension.  This module turns a
//! supported query into the public [`QuerySpec`] storage contract and never
//! silently drops a term or pipe it does not understand.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;
use std::net::IpAddr;
use std::sync::OnceLock;

use chrono::{DateTime, Datelike, Utc};
use regex::{Regex, RegexBuilder};

use serde_json::Value;

use crate::{
    FieldCompareOp, LogField, LogPredicate, MetadataExact, NumericOp, PatternMatchMode,
    PatternMatcher, QuerySpec, TimestampUnit, ValueTypeKind,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogsqlOutput {
    Rows,
    Count,
    /// Ordered API-owned transforms over bounded rows from the public logs
    /// virtual table. LogsQL syntax and state never enter the extension.
    Pipeline,
}

#[derive(Clone, Debug)]
pub struct LogsqlPlan {
    pub spec: QuerySpec,
    pub output: LogsqlOutput,
    /// VictoriaLogs query-time offset in nanoseconds. Row responses apply it
    /// after storage selection; API-owned pipelines receive an internal
    /// offset operation at the exact upstream position.
    pub time_offset_ns: i64,
    /// Explicit top-level VictoriaLogs partial-response policy. `false` is a
    /// supported fail-closed request; `true` is rejected during planning
    /// until the server has a compatible multiple-owner topology.
    pub(crate) allow_partial_response: Option<bool>,
    /// Distinguishes an explicit `limit`/`head` from the API default so a
    /// tighter server policy can lower only the default without rewriting a
    /// caller's request.
    pub limit_explicit: bool,
    pub(crate) pipeline: Vec<PipelineOp>,
    pub(crate) implicit_result_limit: Option<usize>,
}

/// Cap on the SOURCE length of a user-supplied regex.
///
/// `size_limit` below already bounds the COMPILED program, and the regex
/// crate is linear-time in the subject (no catastrophic backtracking).
/// Neither bounds compilation cost against the pattern text itself, which
/// an unauthenticated request path can otherwise make arbitrarily long: a
/// megabyte-length expression is never a legitimate log filter. Matches
/// `MAX_REGEX_PATTERN_BYTES` in timeless-metrics-api, whose comment
/// already claimed to mirror "the LogsQL side's posture" — it does now.
const MAX_REGEX_PATTERN_BYTES: usize = 1024;

const MAX_QUERY_BACKED_LIST_DEPTH: usize = 8;
const MAX_QUERY_BACKED_LISTS: usize = 32;
const MAX_COMMON_CASE_UPPERCASE: usize = 10;
const MAX_COMMON_CASE_VALUES: usize = 8_192;
const MAX_COMMON_CASE_STATE_BYTES: usize = 4 * 1024 * 1024;

struct ParseContext {
    timestamp_unit: TimestampUnit,
    query_now: i64,
    inherited_time_offset_ns: i64,
    /// Compiled VictoriaLogs `global_filter` inherited by nested queries.
    /// Keeping the AST in the request-owned parser context avoids textual
    /// substitution and preserves the declaration-time option scope.
    inherited_global_filter: Option<LogPredicate>,
    query_backed_depth: usize,
    query_backed_lists: usize,
    common_case_values: usize,
    common_case_state_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ParseMode {
    Query,
    /// Parse the local filter owned by a `global_filter=(...)` value. Its
    /// query options still scope nested subqueries, but its own inherited or
    /// explicit global predicate is not applied to the value itself, matching
    /// VictoriaLogs' stored `q.f` behavior.
    GlobalFilterValue,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PipelineField {
    Exact { path: Vec<String>, name: String },
    Prefix { prefix: String },
    All,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StatsKind {
    Count,
    CountEmpty,
    CountUniq,
    CountUniqHash,
    UniqValues,
    Values,
    Sum,
    Avg,
    Min,
    Max,
    Median,
    Quantile,
    Stddev,
    SumLen,
    Any,
    FieldMin,
    FieldMax,
    RowAny,
    RowMin,
    RowMax,
    JsonValues,
    Histogram,
    Rate,
    RateSum,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RunningStatsKind {
    Count,
    Sum,
    Min,
    Max,
    First { offset: usize },
    Last { offset: usize },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RunningStatsMode {
    Running,
    Total,
}

impl RunningStatsMode {
    pub(crate) const fn operation(self) -> &'static str {
        match self {
            Self::Running => "running_stats",
            Self::Total => "total_stats",
        }
    }
}

fn parse_field_values_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let rest = segment
        .strip_prefix("field_values")
        .expect("caller checked field_values prefix")
        .trim();
    let words = pipeline_words(rest)?;
    let Some(field) = words.first() else {
        return Err(LogsqlError::malformed(
            "LogsQL field_values requires a field name",
        ));
    };
    let field = parse_pipeline_field(field, false)?;
    let mut filter = None;
    let mut limit = None;
    let mut index = 1usize;
    while index < words.len() {
        match words[index].as_str() {
            "filter" if filter.is_none() => {
                let value = words.get(index + 1).ok_or_else(|| {
                    LogsqlError::malformed("LogsQL field_values filter requires a value")
                })?;
                filter = Some(quoted_value(value)?.unwrap_or_else(|| value.clone()));
                index += 2;
            }
            "limit" if limit.is_none() => {
                let value = words.get(index + 1).ok_or_else(|| {
                    LogsqlError::malformed("LogsQL field_values limit requires a value")
                })?;
                limit = Some(parse_pipeline_usize("field_values limit", value)?);
                index += 2;
            }
            token => {
                return Err(LogsqlError::malformed(format!(
                    "unexpected LogsQL field_values token {token:?}"
                )))
            }
        }
    }
    Ok(PipelineOp::FieldValues {
        field,
        filter,
        limit,
    })
}

fn parse_field_names_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let rest = segment
        .strip_prefix("field_names")
        .expect("caller checked field_names prefix")
        .trim();
    let words = pipeline_words(rest)?;
    let mut filter = None;
    let mut result_name = "name".to_owned();
    let mut index = 0usize;
    if words.get(index).is_some_and(|word| word == "filter") {
        let value = words
            .get(index + 1)
            .ok_or_else(|| LogsqlError::malformed("LogsQL field_names filter requires a value"))?;
        filter = Some(quoted_value(value)?.unwrap_or_else(|| value.clone()));
        index += 2;
    }
    if words.get(index).is_some_and(|word| word == "as") {
        index += 1;
    }
    if let Some(alias) = words.get(index) {
        result_name = pipeline_field_name(&parse_pipeline_field(alias, false)?)?;
        index += 1;
    }
    if index != words.len() {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL field_names token {:?}",
            words[index]
        )));
    }
    Ok(PipelineOp::FieldNames {
        filter,
        result_name,
    })
}

fn parse_project_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let rest = segment
        .strip_prefix("fields")
        .or_else(|| segment.strip_prefix("keep"))
        .expect("caller checked projection prefix")
        .trim();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL fields/keep requires at least one field",
        ));
    }
    let fields = split_top_level(rest, ',')?
        .into_iter()
        .map(|field| parse_pipeline_field(field.trim(), true))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PipelineOp::Project(fields))
}

fn is_delete_pipe(segment: &str) -> bool {
    segment
        .split_whitespace()
        .next()
        .is_some_and(is_delete_alias)
}

fn is_delete_alias(command: &str) -> bool {
    ["delete", "del", "drop", "rm"]
        .iter()
        .any(|alias| command.eq_ignore_ascii_case(alias))
}

fn parse_delete_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let command_end = segment.find(char::is_whitespace).unwrap_or(segment.len());
    let command = &segment[..command_end];
    if !is_delete_alias(command) {
        return Err(LogsqlError::malformed(format!(
            "unsupported LogsQL delete alias {command:?}"
        )));
    }
    let fields = segment[command_end..].trim();
    if fields.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {command} requires at least one field"
        )));
    }
    let fields = split_top_level(fields, ',')?
        .into_iter()
        .map(|field| parse_delete_field(field.trim()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PipelineOp::Delete(fields))
}

fn parse_sample_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "sample")?;
    let [command, value] = tokens.as_slice() else {
        return Err(LogsqlError::malformed(
            "LogsQL sample requires exactly one positive unsigned value",
        ));
    };
    if !command.eq_ignore_ascii_case("sample") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL sample pipe, not {command:?}"
        )));
    }
    let value = quoted_value(value)?.unwrap_or_else(|| value.clone());
    let sample = parse_len_range_bound(&value).ok_or_else(|| {
        LogsqlError::malformed(format!(
            "LogsQL sample requires a positive unsigned value, not {value:?}"
        ))
    })?;
    if sample == 0 {
        return Err(LogsqlError::malformed(
            "LogsQL sample value must be greater than zero",
        ));
    }
    Ok(PipelineOp::Sample(sample))
}

fn parse_generate_sequence_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "generate_sequence")?;
    let [command, value] = tokens.as_slice() else {
        return Err(LogsqlError::malformed(
            "LogsQL generate_sequence requires exactly one positive number",
        ));
    };
    if !command.eq_ignore_ascii_case("generate_sequence") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL generate_sequence pipe, not {command:?}"
        )));
    }
    let value = quoted_value(value)?.unwrap_or_else(|| value.clone());
    if value.starts_with('+') {
        return Err(LogsqlError::malformed(
            "LogsQL generate_sequence does not accept a leading plus",
        ));
    }
    let parsed = parse_logsql_math_number(&value).ok_or_else(|| {
        LogsqlError::malformed(format!(
            "LogsQL generate_sequence requires a positive number, not {value:?}"
        ))
    })?;
    if parsed < 1.0 {
        return Err(LogsqlError::malformed(
            "LogsQL generate_sequence value must be at least one",
        ));
    }
    // VictoriaLogs parses N as float64 and then converts it to uint64. That
    // intentionally truncates positive fractions and accepts its existing
    // decimal, duration, byte, scientific, and base-zero numeric spellings.
    let count = parsed as u64;
    if count == 0 {
        return Err(LogsqlError::malformed(
            "LogsQL generate_sequence value must produce at least one row",
        ));
    }
    Ok(PipelineOp::GenerateSequence(count))
}

fn parse_set_stream_fields_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let operation = "set_stream_fields";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL set_stream_fields pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL set_stream_fields pipe, not {command:?}"
        )));
    }
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "unexpected text attached to LogsQL set_stream_fields pipe",
        ));
    }
    let mut rest = segment[operation.len()..].trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL set_stream_fields requires at least one field",
        ));
    }

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL set_stream_fields requires at least one field after its condition",
        ));
    }

    let fields = split_top_level(rest, ',')?
        .into_iter()
        .map(|field| {
            let field = field.trim();
            if field.is_empty() {
                return Err(LogsqlError::malformed(
                    "LogsQL set_stream_fields requires a field after each comma",
                ));
            }
            if field.starts_with('(') {
                return Err(LogsqlError::malformed(
                    "LogsQL set_stream_fields fields cannot be parenthesized",
                ));
            }
            parse_delete_field(field)
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PipelineOp::SetStreamFields(SetStreamFieldsSpec {
        fields,
        condition,
    }))
}

fn parse_delete_field(value: &str) -> Result<PipelineField, LogsqlError> {
    if value == "*" {
        return Ok(PipelineField::All);
    }
    if matches!(value.chars().next(), Some('"' | '\'' | '`')) {
        let (field, consumed) = parse_quoted_prefix(value)?.ok_or_else(|| {
            LogsqlError::malformed(format!("invalid quoted LogsQL delete field {value:?}"))
        })?;
        let field = if field.is_empty() {
            "_msg".to_owned()
        } else {
            field
        };
        return match &value[consumed..] {
            "" => Ok(PipelineField::Exact {
                path: vec![field.clone()],
                name: field,
            }),
            "*" => Ok(PipelineField::Prefix { prefix: field }),
            _ => Err(LogsqlError::malformed(format!(
                "unexpected text after quoted LogsQL delete field {value:?}"
            ))),
        };
    }
    if let Some(prefix) = value.strip_suffix('*') {
        if prefix.is_empty() || prefix.contains('*') || prefix.chars().any(char::is_whitespace) {
            return Err(LogsqlError::malformed(format!(
                "invalid LogsQL delete field prefix {value:?}"
            )));
        }
        return Ok(PipelineField::Prefix {
            prefix: prefix.to_owned(),
        });
    }
    parse_pipeline_field(value, false)
}

fn parse_filter_pipe(segment: &str, context: &mut ParseContext) -> Result<PipelineOp, LogsqlError> {
    let expression = segment
        .strip_prefix("filter")
        .or_else(|| segment.strip_prefix("where"))
        .expect("caller checked filter prefix")
        .trim();
    if expression.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL filter/where requires an expression",
        ));
    }
    let tokens = lex_logical_tokens(expression)?;
    let expression = LogicalParser::new(tokens).parse()?;
    Ok(PipelineOp::Filter(compile_logical_expression(
        &expression,
        None,
        context,
    )?))
}

fn parse_stats_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let command = segment
        .get(.."stats".len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL stats pipe is empty"))?;
    if !command.eq_ignore_ascii_case("stats") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL stats pipe, not {command:?}"
        )));
    }
    let mut rest = segment["stats".len()..].trim();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL stats requires at least one function",
        ));
    }
    // Optional VictoriaLogs grouping: `stats by (a, b) ...` (canonical)
    // or `stats (a, b) ...` (the bare form running_stats also accepts —
    // unambiguous because every stats function has a name before its
    // parenthesis).
    let mut group_by = Vec::new();
    if starts_format_keyword(rest, "by") {
        let tail = rest["by".len()..].trim_start();
        let (fields, after) = parse_running_stats_group(tail, "stats")?;
        group_by = fields;
        rest = after;
    } else if rest.starts_with('(') {
        let (fields, after) = parse_running_stats_group(rest, "stats")?;
        group_by = fields;
        rest = after;
    }
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL stats requires at least one function",
        ));
    }
    let expressions = split_top_level(rest, ',')?
        .into_iter()
        .map(|expression| parse_stats_expression(expression.trim()))
        .collect::<Result<Vec<_>, _>>()?;
    let mut group_names = std::collections::BTreeSet::new();
    for field in &group_by {
        let PipelineField::Exact { name, .. } = field else {
            return Err(LogsqlError::malformed(
                "LogsQL stats group requires exact fields",
            ));
        };
        if !group_names.insert(name.clone()) {
            return Err(LogsqlError::malformed(format!(
                "duplicate LogsQL stats group field {name:?}"
            )));
        }
    }
    let mut aliases = std::collections::BTreeSet::new();
    for expression in &expressions {
        if !aliases.insert(expression.alias.clone()) {
            return Err(LogsqlError::malformed(format!(
                "duplicate LogsQL stats result name {:?}",
                expression.alias
            )));
        }
        if group_names.contains(&expression.alias) {
            return Err(LogsqlError::malformed(format!(
                "LogsQL stats result name {:?} collides with a group field",
                expression.alias
            )));
        }
    }
    Ok(PipelineOp::Stats(StatsSpec {
        group_by,
        expressions,
    }))
}

fn parse_stats_expression(expression: &str) -> Result<StatsExpression, LogsqlError> {
    let open = expression.find('(').ok_or_else(|| {
        LogsqlError::malformed(format!(
            "LogsQL stats function requires parentheses: {expression:?}"
        ))
    })?;
    let close = matching_parenthesis(expression, open)?;
    let function_source = expression[..open].trim();
    if function_source.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL stats function name is empty",
        ));
    }
    let function = function_source.to_ascii_lowercase();
    let args = &expression[open + 1..close];
    let kind = match function.as_str() {
        "count" => StatsKind::Count,
        "count_empty" => StatsKind::CountEmpty,
        "count_uniq" => StatsKind::CountUniq,
        "count_uniq_hash" => StatsKind::CountUniqHash,
        "uniq_values" => StatsKind::UniqValues,
        "values" => StatsKind::Values,
        "sum" => StatsKind::Sum,
        "avg" => StatsKind::Avg,
        "min" => StatsKind::Min,
        "max" => StatsKind::Max,
        "median" => StatsKind::Median,
        "quantile" => StatsKind::Quantile,
        "stddev" => StatsKind::Stddev,
        "sum_len" => StatsKind::SumLen,
        "any" => StatsKind::Any,
        "field_min" => StatsKind::FieldMin,
        "field_max" => StatsKind::FieldMax,
        "row_any" => StatsKind::RowAny,
        "row_min" => StatsKind::RowMin,
        "row_max" => StatsKind::RowMax,
        "json_values" => StatsKind::JsonValues,
        "histogram" => StatsKind::Histogram,
        "rate" => StatsKind::Rate,
        "rate_sum" => StatsKind::RateSum,
        _ => {
            return Err(LogsqlError::unsupported(format!(
                "unsupported LogsQL stats function {function_source:?}"
            )))
        }
    };
    let mut arguments = if args.trim().is_empty() {
        Vec::new()
    } else {
        split_top_level(args, ',')?
    };
    let quantile = if kind == StatsKind::Quantile {
        let Some(phi_source) = arguments.first().map(String::as_str) else {
            return Err(LogsqlError::malformed(
                "LogsQL quantile requires a phi argument",
            ));
        };
        let phi = parse_victorialogs_decimal(phi_source).ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL quantile phi must be a decimal number; got {phi_source:?}"
            ))
        })?;
        if !(0.0..=1.0).contains(&phi) {
            return Err(LogsqlError::malformed(format!(
                "LogsQL quantile phi must be in [0,1]; got {phi_source:?}"
            )));
        }
        arguments.remove(0);
        Some(phi)
    } else {
        None
    };
    let mut fields = arguments
        .into_iter()
        .map(|field| parse_pipeline_field(field.trim(), true))
        .collect::<Result<Vec<_>, _>>()?;
    match kind {
        StatsKind::RowMin | StatsKind::RowMax if fields.is_empty() => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} requires a comparison field"
            )))
        }
        StatsKind::RowMin | StatsKind::RowMax
            if !matches!(fields.first(), Some(PipelineField::Exact { .. })) =>
        {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} comparison field must be exact"
            )))
        }
        StatsKind::RowMin | StatsKind::RowMax if fields.len() == 1 => {
            fields.push(PipelineField::All);
        }
        StatsKind::Any if fields.len() != 1 => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL any requires exactly one field; got {}",
                fields.len()
            )))
        }
        StatsKind::FieldMin | StatsKind::FieldMax if fields.len() != 2 => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} requires exactly two fields; got {}",
                fields.len()
            )))
        }
        StatsKind::Any | StatsKind::FieldMin | StatsKind::FieldMax
            if fields
                .iter()
                .any(|field| !matches!(field, PipelineField::Exact { .. })) =>
        {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} requires exact field names"
            )))
        }
        StatsKind::Rate if !fields.is_empty() => {
            return Err(LogsqlError::malformed(
                "LogsQL rate() does not accept fields",
            ))
        }
        StatsKind::CountUniq | StatsKind::CountUniqHash if fields.is_empty() => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} requires at least one field"
            )))
        }
        StatsKind::CountUniq | StatsKind::CountUniqHash
            if fields
                .iter()
                .any(|field| !matches!(field, PipelineField::Exact { .. })) =>
        {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} requires exact field names"
            )))
        }
        StatsKind::Histogram if !matches!(fields.as_slice(), [PipelineField::Exact { .. }]) => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL histogram requires exactly one exact field; got {}",
                fields.len()
            )))
        }
        StatsKind::Rate => {}
        _ if fields.is_empty() => fields.push(PipelineField::All),
        _ => {}
    }
    let json_values_label_fields = (kind == StatsKind::JsonValues).then(|| fields.clone());
    if kind == StatsKind::JsonValues {
        let mut unique_fields = Vec::with_capacity(fields.len());
        for field in fields {
            if !unique_fields.contains(&field) {
                unique_fields.push(field);
            }
        }
        fields = unique_fields;
    }

    let tail = expression[close + 1..].trim();
    let (sort_fields, limit, alias) = if kind == StatsKind::JsonValues {
        let tail = parse_json_values_stats_tail(tail)?;
        (tail.sort_fields, tail.limit, tail.alias)
    } else {
        let words = pipeline_words(tail)?;
        let mut limit = None;
        let mut alias = None;
        let mut index = 0usize;
        while index < words.len() {
            match words[index].as_str() {
                "limit" if limit.is_none() => {
                    let value = words.get(index + 1).ok_or_else(|| {
                        LogsqlError::malformed(format!("LogsQL {function} limit requires a value"))
                    })?;
                    limit = Some(parse_pipeline_usize(&function, value)?);
                    index += 2;
                }
                "as" if alias.is_none() => {
                    let value = words.get(index + 1).ok_or_else(|| {
                        LogsqlError::malformed(format!("LogsQL {function} alias requires a value"))
                    })?;
                    alias = Some(pipeline_field_name(&parse_pipeline_field(value, false)?)?);
                    index += 2;
                }
                token if alias.is_none() && index + 1 == words.len() => {
                    alias = Some(pipeline_field_name(&parse_pipeline_field(token, false)?)?);
                    index += 1;
                }
                token => {
                    return Err(LogsqlError::malformed(format!(
                        "unexpected LogsQL {function} token {token:?}"
                    )))
                }
            }
        }
        (Vec::new(), limit, alias)
    };
    let canonical = if kind == StatsKind::JsonValues {
        canonical_json_values(
            json_values_label_fields
                .as_deref()
                .expect("json_values label fields were captured"),
            &sort_fields,
            limit,
        )
    } else {
        format!("{function}({})", args.trim())
    };
    if limit.is_some()
        && !matches!(
            kind,
            StatsKind::CountUniq
                | StatsKind::CountUniqHash
                | StatsKind::UniqValues
                | StatsKind::Values
                | StatsKind::JsonValues
        )
    {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {function} does not accept limit"
        )));
    }
    Ok(StatsExpression {
        kind,
        fields,
        alias: alias.unwrap_or(canonical),
        limit,
        quantile,
        sort_fields,
    })
}

fn canonical_json_values(
    fields: &[PipelineField],
    sort_fields: &[PipelineSortField],
    limit: Option<usize>,
) -> String {
    let fields = fields
        .iter()
        .map(canonical_json_values_selector)
        .collect::<Vec<_>>()
        .join(", ");
    let mut output = format!("json_values({fields})");
    if !sort_fields.is_empty() {
        let fields = sort_fields
            .iter()
            .map(|field| {
                let descending = field.descending;
                let PipelineField::Exact { name, .. } = &field.field else {
                    unreachable!("json_values sort fields are exact")
                };
                let mut field = quote_victorialogs_token(name);
                if descending {
                    field.push_str(" desc");
                }
                field
            })
            .collect::<Vec<_>>()
            .join(", ");
        output.push_str(" sort by (");
        output.push_str(&fields);
        output.push(')');
    }
    if let Some(limit) = limit.filter(|limit| *limit > 0) {
        output.push_str(" limit ");
        output.push_str(&limit.to_string());
    }
    output
}

fn canonical_json_values_selector(field: &PipelineField) -> String {
    match field {
        PipelineField::Exact { name, .. } => quote_victorialogs_token(name),
        PipelineField::Prefix { prefix } => {
            let mut field = quote_victorialogs_token(prefix);
            field.push('*');
            field
        }
        PipelineField::All => "*".into(),
    }
}

fn quote_victorialogs_token(value: &str) -> String {
    let word = !value.is_empty() && value.chars().all(victorialogs_token_word_character);
    let keyword = matches!(
        value.to_ascii_lowercase().as_str(),
        "and"
            | "or"
            | "not"
            | "now"
            | "offset"
            | "contains_all"
            | "contains_any"
            | "json_array_contains_any"
            | "contains_common_case"
            | "eq_field"
            | "equals_common_case"
            | "exact"
            | "i"
            | "in"
            | "ipv4_range"
            | "ipv6_range"
            | "le_field"
            | "len_range"
            | "lt_field"
            | "pattern_match"
            | "pattern_match_full"
            | "pattern_match_prefix"
            | "pattern_match_suffix"
            | "range"
            | "re"
            | "seq"
            | "string_range"
            | "value_type"
            | "options"
            | "if"
            | "by"
            | "as"
            | "from"
            | "block_stats"
            | "blocks_count"
            | "coalesce"
            | "collapse_nums"
            | "copy"
            | "cp"
            | "decolorize"
            | "del"
            | "delete"
            | "drop"
            | "drop_empty_fields"
            | "extract"
            | "extract_regexp"
            | "eval"
            | "facets"
            | "field_names"
            | "field_values"
            | "fields"
            | "filter"
            | "first"
            | "format"
            | "generate_sequence"
            | "hash"
            | "join"
            | "json_array_concat"
            | "json_array_len"
            | "head"
            | "keep"
            | "last"
            | "len"
            | "limit"
            | "math"
            | "mv"
            | "order"
            | "pack_json"
            | "pack_logfmt"
            | "query_stats"
            | "rename"
            | "replace"
            | "replace_regexp"
            | "rm"
            | "running_stats"
            | "sample"
            | "set_stream_fields"
            | "skip"
            | "sort"
            | "split"
            | "stats"
            | "stats_remote"
            | "stream_context"
            | "time_add"
            | "top"
            | "total_stats"
            | "union"
            | "uniq"
            | "unpack_json"
            | "unpack_logfmt"
            | "unpack_syslog"
            | "unpack_words"
            | "unroll"
            | "where"
            | "any"
            | "avg"
            | "count"
            | "count_empty"
            | "count_uniq"
            | "count_uniq_hash"
            | "field_max"
            | "field_min"
            | "histogram"
            | "json_values"
            | "max"
            | "median"
            | "min"
            | "quantile"
            | "rate"
            | "rate_sum"
            | "row_any"
            | "row_max"
            | "row_min"
            | "stddev"
            | "sum"
            | "sum_len"
            | "uniq_values"
            | "values"
            | "abs"
            | "ceil"
            | "exp"
            | "floor"
            | "ln"
            | "rand"
            | "round"
    );
    if word && !keyword {
        value.to_owned()
    } else {
        serde_json::to_string(value).unwrap_or_else(|_| format!("{value:?}"))
    }
}

fn victorialogs_token_word_character(character: char) -> bool {
    if character.is_ascii() {
        return character == '_' || character.is_ascii_alphanumeric();
    }
    static WORD_RUNE: OnceLock<Regex> = OnceLock::new();
    let matcher = WORD_RUNE.get_or_init(|| {
        Regex::new(r"^(?:\p{L}|\p{Nd})$")
            .expect("VictoriaLogs Unicode token-rune expression must compile")
    });
    let mut encoded = [0_u8; 4];
    matcher.is_match(character.encode_utf8(&mut encoded))
}

struct JsonValuesStatsTail {
    sort_fields: Vec<PipelineSortField>,
    limit: Option<usize>,
    alias: Option<String>,
}

fn parse_json_values_stats_tail(tail: &str) -> Result<JsonValuesStatsTail, LogsqlError> {
    let tokens = lex_first_pipe(tail, "json_values")?;
    let mut cursor = 0usize;
    let mut sort_fields = Vec::new();
    if tokens.get(cursor).is_some_and(|token| {
        token.eq_ignore_ascii_case("sort") || token.eq_ignore_ascii_case("order")
    }) {
        cursor += 1;
        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("by"))
        {
            cursor += 1;
        }
        sort_fields = parse_first_sort_fields(&tokens, &mut cursor, "json_values")?;
    }

    let mut limit = None;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("limit"))
    {
        cursor += 1;
        let token = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL json_values limit requires a value"))?;
        let value = quoted_value(token)?.unwrap_or_else(|| token.clone());
        let parsed = parse_replace_limit(&value, "json_values")?;
        limit = Some(usize::try_from(parsed).map_err(|_| {
            LogsqlError::malformed(format!(
                "LogsQL json_values limit {value:?} exceeds this platform"
            ))
        })?);
        cursor += 1;
    }

    let explicit_as = tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("as"));
    if explicit_as {
        cursor += 1;
    }
    let alias = if let Some(token) = tokens.get(cursor) {
        if matches!(token.as_str(), "(" | ")" | ",") {
            return Err(LogsqlError::malformed(
                "LogsQL json_values alias requires an exact field name",
            ));
        }
        cursor += 1;
        Some(pipeline_field_name(&parse_pipeline_field(token, false)?)?)
    } else if explicit_as {
        return Err(LogsqlError::malformed(
            "LogsQL json_values alias requires a value",
        ));
    } else {
        None
    };
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL json_values token {token:?}"
        )));
    }
    Ok(JsonValuesStatsTail {
        sort_fields,
        limit,
        alias,
    })
}

fn parse_running_stats_pipe(
    segment: &str,
    mode: RunningStatsMode,
) -> Result<PipelineOp, LogsqlError> {
    let operation = mode.operation();
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed(format!("LogsQL {operation} pipe is empty")))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL {operation} pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} requires whitespace before its arguments"
        )));
    }
    let mut rest = command_tail.trim_start();
    let mut group_by = Vec::new();
    if starts_format_keyword(rest, "by") {
        rest = rest["by".len()..].trim_start();
        let (fields, tail) = parse_running_stats_group(rest, operation)?;
        group_by = fields;
        rest = tail;
    } else if rest.starts_with('(') {
        let (fields, tail) = parse_running_stats_group(rest, operation)?;
        group_by = fields;
        rest = tail;
    }
    if rest.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} requires at least one function"
        )));
    }

    let expressions = split_top_level(rest, ',')?
        .into_iter()
        .map(|expression| parse_running_stats_expression(expression.trim(), operation))
        .collect::<Result<Vec<_>, _>>()?;
    let mut aliases = BTreeSet::new();
    for expression in &expressions {
        if !aliases.insert(expression.alias_name.clone()) {
            return Err(LogsqlError::malformed(format!(
                "duplicate LogsQL {operation} result name {:?}",
                expression.alias_name
            )));
        }
    }
    Ok(PipelineOp::RunningStats(RunningStatsSpec {
        mode,
        group_by,
        expressions,
    }))
}

fn parse_running_stats_group<'a>(
    rest: &'a str,
    operation: &str,
) -> Result<(Vec<PipelineField>, &'a str), LogsqlError> {
    if !rest.starts_with('(') {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} by requires parenthesized fields"
        )));
    }
    let close = matching_parenthesis(rest, 0).map_err(|_| {
        LogsqlError::malformed(format!("unterminated LogsQL {operation} group fields"))
    })?;
    let source = rest[1..close].trim();
    if source.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} group requires at least one field"
        )));
    }
    let fields = split_top_level(source, ',')?
        .into_iter()
        .map(|field| parse_running_stats_exact_field(field.trim(), "group", operation))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((fields, rest[close + 1..].trim_start()))
}

fn parse_running_stats_expression(
    expression: &str,
    operation: &str,
) -> Result<RunningStatsExpression, LogsqlError> {
    let open = expression.find('(').ok_or_else(|| {
        LogsqlError::malformed(format!(
            "LogsQL {operation} function requires parentheses: {expression:?}"
        ))
    })?;
    let close = matching_parenthesis(expression, open).map_err(|_| {
        LogsqlError::malformed(format!(
            "unterminated LogsQL {operation} function {expression:?}"
        ))
    })?;
    let function_source = expression[..open].trim();
    let function = function_source.to_ascii_lowercase();
    let args_source = expression[open + 1..close].trim();
    let mut fields = if args_source.is_empty() {
        Vec::new()
    } else {
        split_top_level(args_source, ',')?
            .into_iter()
            .map(|field| parse_pipeline_field(field.trim(), true))
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut tail = pipeline_words(expression[close + 1..].trim())?;

    let mut offset = 0usize;
    let kind = match function.as_str() {
        "count" | "sum" | "min" | "max" => {
            if fields.is_empty() {
                fields.push(PipelineField::All);
            }
            match function.as_str() {
                "count" => RunningStatsKind::Count,
                "sum" => RunningStatsKind::Sum,
                "min" => RunningStatsKind::Min,
                "max" => RunningStatsKind::Max,
                _ => unreachable!(),
            }
        }
        "first" | "last" => {
            if fields.len() != 1 {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} {function} requires exactly one field"
                )));
            }
            if !matches!(fields.first(), Some(PipelineField::Exact { .. })) {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} {function} requires an exact field"
                )));
            }
            if tail
                .first()
                .is_some_and(|token| token.eq_ignore_ascii_case("offset"))
            {
                if tail.len() < 2 {
                    return Err(LogsqlError::malformed(format!(
                        "LogsQL {operation} {function} offset requires a value"
                    )));
                }
                offset = parse_pipeline_usize(&format!("{operation} {function} offset"), &tail[1])?;
                tail.drain(..2);
            }
            if function == "first" {
                RunningStatsKind::First { offset }
            } else {
                RunningStatsKind::Last { offset }
            }
        }
        _ => {
            return Err(LogsqlError::malformed(format!(
                "unsupported LogsQL {operation} function {function_source:?}"
            )))
        }
    };

    let canonical_args = if args_source.is_empty() {
        "*"
    } else {
        args_source
    };
    let mut canonical = format!("{function}({canonical_args})");
    if offset > 0 {
        canonical.push_str(&format!(" offset {offset}"));
    }
    let explicit_alias = match tail.as_slice() {
        [] => None,
        [keyword] if keyword.eq_ignore_ascii_case("as") => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} {function} alias requires a value"
            )))
        }
        [keyword, alias] if keyword.eq_ignore_ascii_case("as") => Some(alias.as_str()),
        [alias] => Some(alias.as_str()),
        _ => {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL {operation} {function} token {:?}",
                tail.first().map_or("", String::as_str)
            )))
        }
    };
    let alias = if let Some(alias) = explicit_alias {
        parse_pipeline_field(alias, false)?
    } else {
        PipelineField::Exact {
            path: vec![canonical.clone()],
            name: canonical,
        }
    };
    let alias_name = pipeline_field_name(&alias)?;
    Ok(RunningStatsExpression {
        kind,
        fields,
        alias,
        alias_name,
    })
}

fn parse_running_stats_exact_field(
    source: &str,
    role: &str,
    operation: &str,
) -> Result<PipelineField, LogsqlError> {
    match parse_pipeline_field(source, false)? {
        field @ PipelineField::Exact { .. } => Ok(field),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(format!(
            "LogsQL {operation} {role} requires an exact field"
        ))),
    }
}

fn parse_first_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    parse_first_last_spec(segment, "first").map(PipelineOp::First)
}

fn parse_last_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    parse_first_last_spec(segment, "last").map(PipelineOp::Last)
}

fn parse_top_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "top")?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL top pipe is empty"));
    };
    if !command.eq_ignore_ascii_case("top") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL top pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    let mut limit = 10usize;
    if tokens.get(cursor).is_some_and(|token| {
        token
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_digit() || matches!(character, '+' | '-'))
    }) {
        let value = &tokens[cursor];
        limit = value.parse::<usize>().map_err(|_| {
            LogsqlError::malformed(format!(
                "LogsQL top requires a positive integer limit, not {value:?}"
            ))
        })?;
        if limit == 0 {
            return Err(LogsqlError::malformed(
                "LogsQL top limit must be greater than zero",
            ));
        }
        cursor += 1;
    }

    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("by"))
    {
        cursor += 1;
    }
    let by_fields = parse_top_fields(&tokens, &mut cursor)?;
    if by_fields.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL top requires at least one exact field",
        ));
    }

    let mut hits_field = "hits".to_owned();
    let mut rank_field = None;
    while let Some(token) = tokens.get(cursor) {
        if token.eq_ignore_ascii_case("hits") {
            cursor += 1;
            if tokens
                .get(cursor)
                .is_some_and(|token| token.eq_ignore_ascii_case("as"))
            {
                cursor += 1;
            }
            let value = tokens.get(cursor).ok_or_else(|| {
                LogsqlError::malformed("LogsQL top hits requires a result field name")
            })?;
            if matches!(value.as_str(), "," | "(" | ")") {
                return Err(LogsqlError::malformed(
                    "LogsQL top hits requires a result field name",
                ));
            }
            hits_field = pipeline_field_name(&parse_first_exact_field(value, "hits", "top")?)?;
            cursor += 1;
            continue;
        }
        if token.eq_ignore_ascii_case("rank") {
            cursor += 1;
            let explicit_as = tokens
                .get(cursor)
                .is_some_and(|token| token.eq_ignore_ascii_case("as"));
            if explicit_as {
                cursor += 1;
            }
            let name = match tokens.get(cursor) {
                Some(value) if !matches!(value.as_str(), "," | "(" | ")") => {
                    cursor += 1;
                    pipeline_field_name(&parse_first_exact_field(value, "rank", "top")?)?
                }
                _ if explicit_as => {
                    return Err(LogsqlError::malformed(
                        "LogsQL top rank as requires a result field name",
                    ))
                }
                _ => "rank".to_owned(),
            };
            rank_field = Some(name);
            continue;
        }
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL top token {token:?}"
        )));
    }

    hits_field = unique_top_result_name(hits_field, &by_fields);
    rank_field = rank_field.map(|name| unique_top_result_name(name, &by_fields));
    Ok(PipelineOp::Top(TopSpec {
        limit,
        by_fields,
        hits_field,
        rank_field,
    }))
}

fn parse_uniq_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "uniq")?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL uniq pipe is empty"));
    };
    if !command.eq_ignore_ascii_case("uniq") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL uniq pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    let explicit_by = tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("by"));
    if explicit_by {
        cursor += 1;
    }
    let by_fields = parse_uniq_fields(&tokens, &mut cursor)?;
    if by_fields.is_empty() {
        return Err(LogsqlError::malformed(if explicit_by {
            "LogsQL uniq requires fields after by"
        } else {
            "LogsQL uniq requires at least one exact field"
        }));
    }

    let mut filter = None;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("filter"))
    {
        cursor += 1;
        let value = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL uniq filter requires a substring"))?;
        if matches!(value.as_str(), "," | "(" | ")") {
            return Err(LogsqlError::malformed(
                "LogsQL uniq filter requires a substring",
            ));
        }
        let value = quoted_value(value)?.unwrap_or_else(|| value.clone());
        if by_fields.len() != 1 && !value.is_empty() {
            return Err(LogsqlError::malformed(
                "LogsQL uniq filter applies only to a single field",
            ));
        }
        filter = Some(value);
        cursor += 1;
    }

    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("with"))
    {
        cursor += 1;
        if tokens
            .get(cursor)
            .is_none_or(|token| !token.eq_ignore_ascii_case("hits"))
        {
            return Err(LogsqlError::malformed("LogsQL uniq with requires hits"));
        }
    }
    let hits_field = if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("hits"))
    {
        cursor += 1;
        Some(unique_top_result_name("hits".into(), &by_fields))
    } else {
        None
    };

    let mut limit = None;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("limit"))
    {
        cursor += 1;
        let value = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL uniq limit requires a value"))?;
        limit = Some(parse_pipeline_usize("uniq limit", value)?);
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL uniq token {token:?}"
        )));
    }
    Ok(PipelineOp::Uniq(UniqSpec {
        by_fields,
        filter,
        hits_field,
        limit,
    }))
}

const FACETS_DEFAULT_LIMIT: usize = 10;
const FACETS_DEFAULT_MAX_VALUES_PER_FIELD: usize = 1_000;
const FACETS_DEFAULT_MAX_VALUE_LEN: usize = 128;

fn parse_facets_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "facets")?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL facets pipe is empty"));
    };
    if !command.eq_ignore_ascii_case("facets") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL facets pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    let mut limit = FACETS_DEFAULT_LIMIT;
    if tokens.get(cursor).is_some_and(|token| {
        token.chars().next().is_some_and(|character| {
            character.is_ascii_digit() || matches!(character, '+' | '-' | '.')
        })
    }) {
        limit = parse_facets_positive_number("limit", &tokens[cursor])?;
        cursor += 1;
    }

    let mut max_values_per_field = FACETS_DEFAULT_MAX_VALUES_PER_FIELD;
    let mut max_value_len = FACETS_DEFAULT_MAX_VALUE_LEN;
    let mut keep_const_fields = false;
    while let Some(token) = tokens.get(cursor) {
        if token.eq_ignore_ascii_case("max_values_per_field") {
            cursor += 1;
            let value = tokens.get(cursor).ok_or_else(|| {
                LogsqlError::malformed(
                    "LogsQL facets max_values_per_field requires a positive number",
                )
            })?;
            max_values_per_field = parse_facets_positive_number("max_values_per_field", value)?;
            cursor += 1;
        } else if token.eq_ignore_ascii_case("max_value_len") {
            cursor += 1;
            let value = tokens.get(cursor).ok_or_else(|| {
                LogsqlError::malformed("LogsQL facets max_value_len requires a positive number")
            })?;
            max_value_len = parse_facets_positive_number("max_value_len", value)?;
            cursor += 1;
        } else if token.eq_ignore_ascii_case("keep_const_fields") {
            keep_const_fields = true;
            cursor += 1;
        } else {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL facets token {token:?}"
            )));
        }
    }

    Ok(PipelineOp::Facets(FacetsSpec {
        limit,
        max_values_per_field,
        max_value_len,
        keep_const_fields,
    }))
}

fn parse_facets_positive_number(name: &str, value: &str) -> Result<usize, LogsqlError> {
    let parsed = value.parse::<f64>().map_err(|_| {
        LogsqlError::malformed(format!(
            "LogsQL facets {name} requires a positive number, not {value:?}"
        ))
    })?;
    if !parsed.is_finite() || parsed < 1.0 || parsed > usize::MAX as f64 {
        return Err(LogsqlError::malformed(format!(
            "LogsQL facets {name} requires a finite number of at least one, not {value:?}"
        )));
    }
    // VictoriaLogs v1.52.0 parses these nominally integer arguments as
    // float64 and truncates positive fractional values during uint64
    // conversion. Preserve that pinned language behavior explicitly.
    Ok(parsed as usize)
}

fn parse_coalesce_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "coalesce")?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL coalesce pipe is empty"));
    };
    if !command.eq_ignore_ascii_case("coalesce") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL coalesce pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    if tokens.get(cursor).is_none_or(|token| token != "(") {
        return Err(LogsqlError::malformed(
            "LogsQL coalesce requires parenthesized source fields",
        ));
    }
    cursor += 1;
    let mut sources = Vec::new();
    loop {
        match tokens.get(cursor).map(String::as_str) {
            Some(")") if sources.is_empty() => {
                return Err(LogsqlError::malformed(
                    "LogsQL coalesce requires at least one source field",
                ));
            }
            Some(")") => {
                cursor += 1;
                break;
            }
            Some(",") | None => {
                return Err(LogsqlError::malformed(
                    "LogsQL coalesce requires a field after each comma",
                ));
            }
            Some(token) => {
                sources.push(parse_delete_field(token)?);
                cursor += 1;
                match tokens.get(cursor).map(String::as_str) {
                    Some(")") => {
                        cursor += 1;
                        break;
                    }
                    Some(",") => {
                        cursor += 1;
                        if tokens.get(cursor).is_some_and(|token| token == ")") {
                            cursor += 1;
                            break;
                        }
                    }
                    Some(token) => {
                        return Err(LogsqlError::malformed(format!(
                            "unexpected LogsQL coalesce source token {token:?}; expected ',' or ')'"
                        )));
                    }
                    None => {
                        return Err(LogsqlError::malformed(
                            "unterminated LogsQL coalesce source fields",
                        ));
                    }
                }
            }
        }
    }

    let mut default_value = String::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("default"))
    {
        cursor += 1;
        let value = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL coalesce default requires a value"))?;
        if matches!(value.as_str(), "(" | ")" | ",") {
            return Err(LogsqlError::malformed(
                "LogsQL coalesce default requires a scalar token",
            ));
        }
        default_value = quoted_value(value)?.unwrap_or_else(|| value.clone());
        cursor += 1;
    }

    let mut destination = PipelineField::Exact {
        path: vec!["_msg".into()],
        name: "_msg".into(),
    };
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("as"))
    {
        cursor += 1;
        let value = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL coalesce as requires a destination field")
        })?;
        destination = match parse_delete_field(value)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL coalesce destination must be an exact field",
                ));
            }
        };
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL coalesce token {token:?}"
        )));
    }

    Ok(PipelineOp::Coalesce(CoalesceSpec {
        sources,
        destination,
        default_value,
    }))
}

fn parse_copy_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "copy")?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL copy pipe is empty"));
    };
    if !command.eq_ignore_ascii_case("copy") && !command.eq_ignore_ascii_case("cp") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL copy/cp pipe, not {command:?}"
        )));
    }

    Ok(PipelineOp::Copy(CopySpec {
        pairs: parse_field_pairs(&tokens, "copy")?,
    }))
}

fn parse_rename_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "rename")?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL rename pipe is empty"));
    };
    if !command.eq_ignore_ascii_case("rename") && !command.eq_ignore_ascii_case("mv") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL rename/mv pipe, not {command:?}"
        )));
    }

    Ok(PipelineOp::Rename(RenameSpec {
        pairs: parse_field_pairs(&tokens, "rename")?,
    }))
}

fn parse_format_pipe(segment: &str, context: &mut ParseContext) -> Result<PipelineOp, LogsqlError> {
    let command = segment
        .get(.."format".len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL format pipe is empty"))?;
    if !command.eq_ignore_ascii_case("format") {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL format pipe, not {command:?}"
        )));
    }
    let mut rest = segment["format".len()..].trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed("LogsQL format requires a pattern"));
    }

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, "format")?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL format requires a pattern after its condition",
        ));
    }

    let (pattern, consumed) = if let Some((pattern, consumed)) = parse_quoted_prefix(rest)? {
        (pattern, consumed)
    } else {
        let consumed = rest.find(char::is_whitespace).unwrap_or(rest.len());
        (rest[..consumed].to_owned(), consumed)
    };
    let steps = parse_format_pattern(&pattern)?;
    rest = rest[consumed..].trim_start();

    let tokens = pipeline_words(rest)?;
    let mut cursor = 0usize;
    let mut destination = PipelineField::Exact {
        path: vec!["_msg".into()],
        name: "_msg".into(),
    };
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("as"))
    {
        cursor += 1;
        let field = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL format as requires a destination field")
        })?;
        destination = match parse_delete_field(field)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL format destination must be an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut keep_original_fields = false;
    let mut skip_empty_results = false;
    if let Some(modifier) = tokens.get(cursor) {
        if modifier.eq_ignore_ascii_case("keep_original_fields") {
            keep_original_fields = true;
            cursor += 1;
        } else if modifier.eq_ignore_ascii_case("skip_empty_results") {
            skip_empty_results = true;
            cursor += 1;
        }
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL format token {token:?}"
        )));
    }

    Ok(PipelineOp::Format(FormatSpec {
        pattern,
        steps,
        destination,
        keep_original_fields,
        skip_empty_results,
        condition,
    }))
}

fn parse_replace_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let operation = "replace";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL replace pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL replace pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL replace requires whitespace before its arguments",
        ));
    }
    let mut rest = command_tail.trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL replace requires two parenthesized substrings",
        ));
    }

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };

    if !rest.starts_with('(') {
        return Err(LogsqlError::malformed(
            "LogsQL replace requires two parenthesized substrings",
        ));
    }
    let close = matching_parenthesis(rest, 0)?;
    let arguments = split_top_level(&rest[1..close], ',')?;
    if arguments.len() != 2 {
        return Err(LogsqlError::malformed(format!(
            "LogsQL replace requires exactly two substrings, got {}",
            arguments.len()
        )));
    }
    let old_substring = parse_replace_argument(&arguments[0], operation, "old substring")?;
    let new_substring = parse_replace_argument(&arguments[1], operation, "new substring")?;
    rest = rest[close + 1..].trim_start();

    let tokens = pipeline_words(rest)?;
    let mut cursor = 0usize;
    let mut field = parse_delete_field("_msg")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("at"))
    {
        cursor += 1;
        let value = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL replace at requires an exact field"))?;
        field = match parse_delete_field(value)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL replace at requires an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut limit = 0u64;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("limit"))
    {
        cursor += 1;
        let value = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL replace limit requires an unsigned integer")
        })?;
        let value = quoted_value(value)?.unwrap_or_else(|| value.clone());
        limit = parse_replace_limit(&value, operation)?;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL replace token {token:?}"
        )));
    }

    Ok(PipelineOp::Replace(ReplaceSpec {
        old_substring,
        new_substring,
        field,
        limit,
        condition,
    }))
}

fn parse_replace_argument(value: &str, operation: &str, role: &str) -> Result<String, LogsqlError> {
    let value = value.trim();
    if let Some(value) = quoted_value(value)? {
        return Ok(value);
    }
    if value.is_empty()
        || value.chars().any(char::is_whitespace)
        || value
            .chars()
            .any(|character| matches!(character, '(' | ')' | ',' | '"' | '\'' | '`'))
    {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} {role} must be one token or a quoted value"
        )));
    }
    Ok(value.to_owned())
}

fn parse_replace_limit(value: &str, operation: &str) -> Result<u64, LogsqlError> {
    const MAX_TEXT_LEN: usize = "18_446_744_073_709_551_615".len();
    if value.is_empty() || value.len() > MAX_TEXT_LEN || (value.len() > 1 && value.starts_with('0'))
    {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} limit must be an unsigned integer, not {value:?}"
        )));
    }
    let mut parsed = 0u64;
    for byte in value.bytes() {
        if byte == b'_' {
            continue;
        }
        if !byte.is_ascii_digit() {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} limit must be an unsigned integer, not {value:?}"
            )));
        }
        parsed = parsed
            .checked_mul(10)
            .and_then(|parsed| parsed.checked_add(u64::from(byte - b'0')))
            .ok_or_else(|| {
                LogsqlError::malformed(format!(
                    "LogsQL {operation} limit must be an unsigned integer, not {value:?}"
                ))
            })?;
    }
    Ok(parsed)
}

fn parse_replace_regexp_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let operation = "replace_regexp";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL replace_regexp pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL replace_regexp pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL replace_regexp requires whitespace before its arguments",
        ));
    }
    let mut rest = command_tail.trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL replace_regexp requires a regexp and replacement",
        ));
    }

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };

    if !rest.starts_with('(') {
        return Err(LogsqlError::malformed(
            "LogsQL replace_regexp requires a parenthesized regexp and replacement",
        ));
    }
    let close = matching_parenthesis(rest, 0)?;
    let arguments = split_top_level(&rest[1..close], ',')?;
    if arguments.len() != 2 {
        return Err(LogsqlError::malformed(format!(
            "LogsQL replace_regexp requires exactly two arguments, got {}",
            arguments.len()
        )));
    }
    let pattern = parse_replace_argument(&arguments[0], operation, "regexp")?;
    let replacement = parse_replace_argument(&arguments[1], operation, "replacement")?;
    let regex = compile_user_regex(&pattern, "replace_regexp regexp", true)?;
    let replacement = parse_regexp_replacement(&replacement);
    rest = rest[close + 1..].trim_start();

    let tokens = pipeline_words(rest)?;
    let mut cursor = 0usize;
    let mut field = parse_delete_field("_msg")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("at"))
    {
        cursor += 1;
        let value = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL replace_regexp at requires an exact field")
        })?;
        field = match parse_delete_field(value)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL replace_regexp at requires an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut limit = 0u64;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("limit"))
    {
        cursor += 1;
        let value = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL replace_regexp limit requires an unsigned integer")
        })?;
        let value = quoted_value(value)?.unwrap_or_else(|| value.clone());
        limit = parse_replace_limit(&value, operation)?;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL replace_regexp token {token:?}"
        )));
    }

    Ok(PipelineOp::ReplaceRegexp(ReplaceRegexpSpec {
        regex,
        replacement,
        field,
        limit,
        condition,
    }))
}

fn parse_extract_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let operation = "extract";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL extract pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL extract pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL extract requires whitespace before its pattern",
        ));
    }
    let mut rest = command_tail.trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed("LogsQL extract requires a pattern"));
    }

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL extract requires a pattern after its condition",
        ));
    }

    let (pattern, consumed) = if let Some((pattern, consumed)) = parse_quoted_prefix(rest)? {
        (pattern, consumed)
    } else {
        let consumed = rest.find(char::is_whitespace).unwrap_or(rest.len());
        (rest[..consumed].to_owned(), consumed)
    };
    let steps = parse_extract_pattern(&pattern)?;
    rest = rest[consumed..].trim_start();

    let tokens = pipeline_words(rest)?;
    let mut cursor = 0usize;
    let mut source = parse_delete_field("_msg")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("from"))
    {
        cursor += 1;
        let field = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL extract from requires an exact field"))?;
        source = match parse_delete_field(field)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL extract from requires an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut keep_original_fields = false;
    let mut skip_empty_results = false;
    if let Some(modifier) = tokens.get(cursor) {
        if modifier.eq_ignore_ascii_case("keep_original_fields") {
            keep_original_fields = true;
            cursor += 1;
        } else if modifier.eq_ignore_ascii_case("skip_empty_results") {
            skip_empty_results = true;
            cursor += 1;
        }
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL extract token {token:?}"
        )));
    }

    Ok(PipelineOp::Extract(ExtractSpec {
        pattern,
        steps,
        source,
        keep_original_fields,
        skip_empty_results,
        condition,
    }))
}

fn parse_extract_regexp_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let operation = "extract_regexp";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL extract_regexp pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL extract_regexp pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL extract_regexp requires whitespace before its pattern",
        ));
    }
    let mut rest = command_tail.trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL extract_regexp requires a pattern",
        ));
    }

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL extract_regexp requires a pattern after its condition",
        ));
    }

    let (pattern, consumed) = if let Some((pattern, consumed)) = parse_quoted_prefix(rest)? {
        (pattern, consumed)
    } else {
        let consumed = rest.find(char::is_whitespace).unwrap_or(rest.len());
        (rest[..consumed].to_owned(), consumed)
    };
    let regex = compile_user_regex(&pattern, "extract_regexp regexp", true)?;
    let mut captures = Vec::new();
    for (index, name) in regex.capture_names().enumerate() {
        let Some(name) = name else {
            continue;
        };
        let field = match parse_delete_field(name)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL extract_regexp capture {name:?} is not an exact field"
                )));
            }
        };
        captures.push(ExtractRegexpCapture { index, field });
    }
    if captures.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL extract_regexp pattern {pattern:?} must contain a named capture"
        )));
    }
    rest = rest[consumed..].trim_start();

    let tokens = pipeline_words(rest)?;
    let mut cursor = 0usize;
    let mut source = parse_delete_field("_msg")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("from"))
    {
        cursor += 1;
        let field = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL extract_regexp from requires an exact field")
        })?;
        source = match parse_delete_field(field)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL extract_regexp from requires an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut keep_original_fields = false;
    let mut skip_empty_results = false;
    if let Some(modifier) = tokens.get(cursor) {
        if modifier.eq_ignore_ascii_case("keep_original_fields") {
            keep_original_fields = true;
            cursor += 1;
        } else if modifier.eq_ignore_ascii_case("skip_empty_results") {
            skip_empty_results = true;
            cursor += 1;
        }
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL extract_regexp token {token:?}"
        )));
    }

    Ok(PipelineOp::ExtractRegexp(ExtractRegexpSpec {
        regex,
        captures,
        source,
        keep_original_fields,
        skip_empty_results,
        condition,
    }))
}

fn parse_extract_pattern(pattern: &str) -> Result<Vec<FormatStep>, LogsqlError> {
    let steps = parse_format_pattern(pattern)?;
    if steps.iter().all(|step| step.field.is_none()) {
        return Err(LogsqlError::malformed(format!(
            "LogsQL extract pattern {pattern:?} must contain a named field"
        )));
    }
    for pair in steps.windows(2) {
        if pair[1].prefix.is_empty() {
            let left = pair[0]
                .field
                .as_ref()
                .map_or("", |field| field.name.as_str());
            let right = pair[1]
                .field
                .as_ref()
                .map_or("", |field| field.name.as_str());
            return Err(LogsqlError::malformed(format!(
                "LogsQL extract pattern is missing a delimiter between <{left}> and <{right}>"
            )));
        }
    }
    Ok(steps)
}

fn parse_regexp_replacement(value: &str) -> Vec<RegexpReplacementStep> {
    let mut steps = Vec::new();
    let mut cursor = 0usize;
    while let Some(relative) = value[cursor..].find('$') {
        let dollar = cursor + relative;
        push_regexp_replacement_literal(&mut steps, &value[cursor..dollar]);
        let after_dollar = dollar + 1;
        if value.as_bytes().get(after_dollar) == Some(&b'$') {
            push_regexp_replacement_literal(&mut steps, "$");
            cursor = after_dollar + 1;
            continue;
        }

        let mut name_start = after_dollar;
        let braced = value.as_bytes().get(name_start) == Some(&b'{');
        if braced {
            name_start += 1;
        }
        let name_len = regexp_replacement_name_prefix(&value[name_start..]);
        let name_end = name_start + name_len;
        let end = if braced {
            if name_len == 0 || value.as_bytes().get(name_end) != Some(&b'}') {
                push_regexp_replacement_literal(&mut steps, "$");
                cursor = after_dollar;
                continue;
            }
            name_end + 1
        } else if name_len == 0 {
            push_regexp_replacement_literal(&mut steps, "$");
            cursor = after_dollar;
            continue;
        } else {
            name_end
        };

        let name = &value[name_start..name_end];
        let numeric = name.len() <= 9
            && name.bytes().all(|byte| byte.is_ascii_digit())
            && (name.len() == 1 || !name.starts_with('0'));
        if numeric {
            steps.push(RegexpReplacementStep::CaptureIndex(
                name.parse().expect("at most nine ASCII digits fit usize"),
            ));
        } else {
            steps.push(RegexpReplacementStep::CaptureName(name.to_owned()));
        }
        cursor = end;
    }
    push_regexp_replacement_literal(&mut steps, &value[cursor..]);
    steps
}

fn regexp_replacement_name_prefix(value: &str) -> usize {
    static NAME: OnceLock<Regex> = OnceLock::new();
    NAME.get_or_init(|| {
        RegexBuilder::new(r"^[\p{L}\p{Nd}_]+")
            .size_limit(1 << 16)
            .build()
            .expect("replacement-name regexp is valid")
    })
    .find(value)
    .map_or(0, |matched| matched.end())
}

fn push_regexp_replacement_literal(steps: &mut Vec<RegexpReplacementStep>, value: &str) {
    if value.is_empty() {
        return;
    }
    if let Some(RegexpReplacementStep::Literal(existing)) = steps.last_mut() {
        existing.push_str(value);
    } else {
        steps.push(RegexpReplacementStep::Literal(value.to_owned()));
    }
}

const MAX_MATH_AST_NODES: usize = 4_096;
const MAX_MATH_NESTING: usize = 128;

#[derive(Clone, Debug)]
struct MathToken {
    value: String,
    raw: String,
    quoted: bool,
    separated: bool,
}

struct MathParser {
    tokens: Vec<MathToken>,
    cursor: usize,
    nodes: usize,
}

fn parse_math_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_math_pipe(segment)?;
    let mut parser = MathParser {
        tokens,
        cursor: 0,
        nodes: 0,
    };
    let command = parser
        .take()
        .ok_or_else(|| LogsqlError::malformed("LogsQL math/eval pipe is empty"))?;
    if command.quoted
        || (!command.value.eq_ignore_ascii_case("math")
            && !command.value.eq_ignore_ascii_case("eval"))
    {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL math/eval pipe, not {:?}",
            command.value
        )));
    }
    if parser.peek().is_none() {
        return Err(LogsqlError::malformed(
            "LogsQL math/eval requires at least one expression",
        ));
    }

    let mut entries = Vec::new();
    loop {
        if parser.peek_is(",") {
            return Err(LogsqlError::malformed(
                "LogsQL math/eval requires an expression after each comma",
            ));
        }
        let expression = parser.parse_expression(1, 0)?;
        let destination = if parser.peek().is_none() || parser.peek_is(",") {
            let name = math_expression_string(&expression);
            PipelineField::Exact {
                path: vec![name.clone()],
                name,
            }
        } else {
            if parser.peek_keyword("as") {
                parser.cursor += 1;
            }
            let token = parser.take_compound(false).map_err(|error| {
                LogsqlError::malformed(format!(
                    "LogsQL math/eval requires a destination field: {error}"
                ))
            })?;
            match parse_pipeline_field(&token.raw, false)? {
                field @ PipelineField::Exact { .. } => field,
                PipelineField::Prefix { .. } | PipelineField::All => {
                    return Err(LogsqlError::malformed(
                        "LogsQL math/eval destination must be an exact field",
                    ));
                }
            }
        };
        entries.push(MathEntry {
            expression,
            destination,
        });

        match parser.peek().map(|token| token.value.as_str()) {
            None => break,
            Some(",") => {
                parser.cursor += 1;
                if parser.peek().is_none() {
                    return Err(LogsqlError::malformed(
                        "LogsQL math/eval requires an expression after each comma",
                    ));
                }
            }
            Some(token) => {
                return Err(LogsqlError::malformed(format!(
                    "unexpected LogsQL math/eval token {token:?}; expected ',' or end of pipe"
                )));
            }
        }
    }
    Ok(PipelineOp::Math(MathSpec { entries }))
}

fn parse_len_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    Ok(PipelineOp::Len(parse_length_pipe(segment, "len")?))
}

fn parse_hash_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    Ok(PipelineOp::Hash(parse_length_pipe(segment, "hash")?))
}

fn parse_collapse_nums_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let operation = "collapse_nums";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL collapse_nums pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL collapse_nums pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL collapse_nums requires whitespace before its modifiers",
        ));
    }
    let mut rest = command_tail.trim_start();

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };

    let tokens = pipeline_words(rest)?;
    let mut cursor = 0usize;
    let mut field = parse_delete_field("_msg")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("at"))
    {
        cursor += 1;
        let value = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL collapse_nums at requires an exact field")
        })?;
        field = match parse_delete_field(value)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL collapse_nums at requires an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut prettify = false;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("prettify"))
    {
        prettify = true;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL collapse_nums token {token:?}"
        )));
    }

    Ok(PipelineOp::CollapseNums(CollapseNumsSpec {
        field,
        prettify,
        condition,
    }))
}

fn parse_decolorize_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "decolorize";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL decolorize pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL decolorize pipe, not {command:?}"
        )));
    }
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL decolorize requires whitespace before its field",
        ));
    }

    let tokens = lex_first_pipe(segment, operation)?;
    let field = match tokens.as_slice() {
        [_] => parse_delete_field("_msg")?,
        [_, value] => match parse_delete_field(value)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL decolorize requires one exact field",
                ));
            }
        },
        [_, token, ..] => {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL decolorize token {token:?}; expected one exact field"
            )));
        }
        [] => return Err(LogsqlError::malformed("LogsQL decolorize pipe is empty")),
    };
    Ok(PipelineOp::Decolorize(field))
}

fn parse_split_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "split";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL split pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL split pipe, not {command:?}"
        )));
    }
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL split requires whitespace before its separator",
        ));
    }

    let tokens = pipeline_words(segment)?;
    let separator_token = tokens
        .get(1)
        .ok_or_else(|| LogsqlError::malformed("LogsQL split requires a separator"))?;
    let separator = parse_split_separator(separator_token)?;
    let mut cursor = 2usize;

    let mut source = parse_split_exact_field("_msg", "source")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| !token.eq_ignore_ascii_case("as"))
    {
        if tokens[cursor].eq_ignore_ascii_case("from") {
            cursor += 1;
        }
        let token = tokens
            .get(cursor)
            .ok_or_else(|| LogsqlError::malformed("LogsQL split from requires a source field"))?;
        source = parse_split_exact_field(token, "source")?;
        cursor += 1;
    }

    let mut destination = source.clone();
    if tokens.get(cursor).is_some() {
        if tokens[cursor].eq_ignore_ascii_case("as") {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL split as requires a destination field")
        })?;
        destination = parse_split_exact_field(token, "destination")?;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL split token {token:?}"
        )));
    }

    Ok(PipelineOp::Split(SplitSpec {
        separator,
        source,
        destination,
    }))
}

fn parse_json_array_concat_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "json_array_concat";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL json_array_concat pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL json_array_concat pipe, not {command:?}"
        )));
    }
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL json_array_concat requires whitespace before its delimiter",
        ));
    }

    let tokens = pipeline_words(segment)?;
    let mut cursor = 1usize;
    let mut delimiter = String::new();
    if tokens.get(cursor).is_some_and(|token| {
        !token.eq_ignore_ascii_case("from") && !token.eq_ignore_ascii_case("as")
    }) {
        delimiter = parse_split_separator(&tokens[cursor])?;
        cursor += 1;
    }

    let mut source = parse_json_array_concat_exact_field("_msg", "source")?;
    if tokens
        .get(cursor)
        .is_some_and(|token| !token.eq_ignore_ascii_case("as"))
    {
        if tokens[cursor].eq_ignore_ascii_case("from") {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL json_array_concat from requires a source field")
        })?;
        source = parse_json_array_concat_exact_field(token, "source")?;
        cursor += 1;
    }

    let mut destination = source.clone();
    if tokens.get(cursor).is_some() {
        if tokens[cursor].eq_ignore_ascii_case("as") {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL json_array_concat as requires a destination field")
        })?;
        destination = parse_json_array_concat_exact_field(token, "destination")?;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL json_array_concat token {token:?}"
        )));
    }

    Ok(PipelineOp::JsonArrayConcat(JsonArrayConcatSpec {
        delimiter,
        source,
        destination,
    }))
}

fn parse_json_array_concat_exact_field(
    value: &str,
    role: &str,
) -> Result<PipelineField, LogsqlError> {
    if quoted_value(value)?.is_none() && !is_split_compound_token(value) {
        return Err(LogsqlError::malformed(format!(
            "LogsQL json_array_concat {role} {value:?} must be one exact compound field or a quoted value"
        )));
    }
    match parse_pipeline_field(value, false)? {
        field @ PipelineField::Exact { .. } => Ok(field),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(format!(
            "LogsQL json_array_concat {role} must be an exact field"
        ))),
    }
}

fn parse_split_separator(value: &str) -> Result<String, LogsqlError> {
    if let Some(value) = quoted_value(value)? {
        return Ok(value);
    }
    if value.eq_ignore_ascii_case("as") || value.eq_ignore_ascii_case("from") {
        return Err(LogsqlError::malformed(format!(
            "LogsQL split separator is missing before {value:?}"
        )));
    }
    if !is_split_compound_token(value) {
        return Err(LogsqlError::malformed(format!(
            "LogsQL split separator {value:?} must be one compound token or a quoted value"
        )));
    }
    if value.len() == 1 && matches!(value.as_bytes()[0], b'+' | b'-' | b'/' | b':' | b'.' | b'$') {
        return Err(LogsqlError::malformed(format!(
            "LogsQL split separator {value:?} must be quoted"
        )));
    }
    Ok(value.to_owned())
}

fn parse_split_exact_field(value: &str, role: &str) -> Result<PipelineField, LogsqlError> {
    if quoted_value(value)?.is_none() && !is_split_compound_token(value) {
        return Err(LogsqlError::malformed(format!(
            "LogsQL split {role} {value:?} must be one exact compound field or a quoted value"
        )));
    }
    match parse_pipeline_field(value, false)? {
        field @ PipelineField::Exact { .. } => Ok(field),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(format!(
            "LogsQL split {role} must be an exact field"
        ))),
    }
}

fn is_split_compound_token(value: &str) -> bool {
    !value.is_empty()
        && value.chars().all(|character| {
            character == '_'
                || character.is_alphanumeric()
                || matches!(character, '+' | '-' | '/' | ':' | '.' | '$')
        })
}

fn parse_json_array_len_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    Ok(PipelineOp::JsonArrayLen(parse_length_pipe(
        segment,
        "json_array_len",
    )?))
}

fn parse_unroll_pipe(segment: &str, context: &mut ParseContext) -> Result<PipelineOp, LogsqlError> {
    let operation = "unroll";
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL unroll pipe is empty"))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL unroll pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[operation.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL unroll requires whitespace before its fields",
        ));
    }
    let mut rest = command_tail.trim_start();

    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };

    if starts_format_keyword(rest, "by") {
        rest = rest["by".len()..].trim_start();
    }
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL unroll requires at least one exact field",
        ));
    }

    let tokens = lex_first_pipe(rest, operation)?;
    let mut cursor = 0usize;
    let parenthesized = tokens.get(cursor).is_some_and(|token| token == "(");
    if parenthesized {
        cursor += 1;
    }
    let mut fields = Vec::new();
    loop {
        let Some(token) = tokens.get(cursor) else {
            return Err(LogsqlError::malformed(if parenthesized {
                "unterminated LogsQL unroll fields"
            } else {
                "LogsQL unroll requires at least one exact field"
            }));
        };
        if token == ")" {
            if parenthesized && !fields.is_empty() {
                cursor += 1;
                break;
            }
            return Err(LogsqlError::malformed(
                "LogsQL unroll requires at least one exact field",
            ));
        }
        if matches!(token.as_str(), "(" | ",") {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL unroll field token {token:?}"
            )));
        }
        fields.push(parse_first_exact_field(token, "fields", operation)?);
        cursor += 1;
        match tokens.get(cursor).map(String::as_str) {
            Some(",") => {
                cursor += 1;
                if parenthesized && tokens.get(cursor).is_some_and(|token| token == ")") {
                    cursor += 1;
                    break;
                }
                if tokens.get(cursor).is_none() {
                    return Err(LogsqlError::malformed(if parenthesized {
                        "unterminated LogsQL unroll fields"
                    } else {
                        "LogsQL unroll does not allow an unparenthesized trailing comma"
                    }));
                }
            }
            Some(")") if parenthesized => {
                cursor += 1;
                break;
            }
            None if !parenthesized => break,
            None => {
                return Err(LogsqlError::malformed("unterminated LogsQL unroll fields"));
            }
            Some(token) => {
                return Err(LogsqlError::malformed(format!(
                    "unexpected LogsQL unroll token {token:?}; expected ','{}",
                    if parenthesized { " or ')'" } else { "" }
                )));
            }
        }
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL unroll token {token:?}"
        )));
    }

    Ok(PipelineOp::Unroll(UnrollSpec { fields, condition }))
}

fn parse_join_pipe(segment: &str, context: &mut ParseContext) -> Result<PipelineOp, LogsqlError> {
    const OPERATION: &str = "join";
    let command = segment
        .get(..OPERATION.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL join pipe is empty"))?;
    if !command.eq_ignore_ascii_case(OPERATION) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL join pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[OPERATION.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL join requires whitespace before its fields",
        ));
    }
    let mut rest = command_tail.trim_start();
    if starts_format_keyword(rest, "by") {
        rest = rest["by".len()..].trim_start();
    } else if starts_format_keyword(rest, "on") {
        rest = rest["on".len()..].trim_start();
    }
    if !rest.starts_with('(') {
        return Err(LogsqlError::malformed(
            "LogsQL join requires parenthesized exact fields",
        ));
    }
    let fields_close = matching_parenthesis(rest, 0)
        .map_err(|_| LogsqlError::malformed("unterminated LogsQL join fields"))?;
    let fields_source = rest[1..fields_close].trim();
    if fields_source.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL join requires at least one exact field",
        ));
    }
    let fields_source = fields_source.strip_suffix(',').unwrap_or(fields_source);
    let fields = split_top_level(fields_source, ',')?
        .into_iter()
        .map(|field| parse_first_exact_field(field.trim(), "by", OPERATION))
        .collect::<Result<Vec<_>, _>>()?;
    if fields.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL join requires at least one exact field",
        ));
    }
    rest = rest[fields_close + 1..].trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL join requires a parenthesized query or rows(...) source",
        ));
    }

    let (source, tail) = parse_query_rows_source(rest, context, OPERATION)?;

    let mut inner = false;
    let mut prefix = None;
    let mut tail = tail;
    while !tail.is_empty() {
        if starts_format_keyword(tail, "inner") {
            if inner {
                return Err(LogsqlError::malformed(
                    "LogsQL join inner modifier may appear only once",
                ));
            }
            inner = true;
            tail = tail["inner".len()..].trim_start();
            continue;
        }
        if starts_format_keyword(tail, "prefix") {
            if prefix.is_some() {
                return Err(LogsqlError::malformed(
                    "LogsQL join prefix modifier may appear only once",
                ));
            }
            tail = tail["prefix".len()..].trim_start();
            let (value, remaining) = take_join_compound_token(tail, "prefix")?;
            prefix = Some(value);
            tail = remaining.trim_start();
            continue;
        }
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL join token {tail:?}"
        )));
    }

    Ok(PipelineOp::Join(JoinSpec {
        fields,
        source,
        inner,
        prefix: prefix.unwrap_or_default(),
    }))
}

fn parse_union_pipe(segment: &str, context: &mut ParseContext) -> Result<PipelineOp, LogsqlError> {
    const OPERATION: &str = "union";
    let command = segment
        .get(..OPERATION.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL union pipe is empty"))?;
    if !command.eq_ignore_ascii_case(OPERATION) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL union pipe, not {command:?}"
        )));
    }
    let command_tail = &segment[OPERATION.len()..];
    if command_tail
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL union requires whitespace before its source",
        ));
    }
    let rest = command_tail.trim_start();
    if rest.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL union requires a parenthesized query or rows(...) source",
        ));
    }
    let (source, tail) = parse_query_rows_source(rest, context, OPERATION)?;
    if !tail.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL union token {tail:?}"
        )));
    }
    Ok(PipelineOp::Union(UnionSpec { source }))
}

fn parse_query_rows_source<'a>(
    source: &'a str,
    context: &mut ParseContext,
    operation: &str,
) -> Result<(QueryRowsSource, &'a str), LogsqlError> {
    if starts_format_keyword(source, "rows") {
        let after_keyword = source["rows".len()..].trim_start();
        if !after_keyword.starts_with('(') {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} rows source requires parentheses"
            )));
        }
        let close = matching_parenthesis(after_keyword, 0).map_err(|_| {
            LogsqlError::malformed(format!("unterminated LogsQL {operation} rows source"))
        })?;
        let rows = parse_inline_rows(&after_keyword[1..close], operation)?;
        return Ok((
            QueryRowsSource::Rows(rows),
            after_keyword[close + 1..].trim_start(),
        ));
    }

    if !source.starts_with('(') {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} requires a parenthesized query or rows(...) source"
        )));
    }
    let close = matching_parenthesis(source, 0)
        .map_err(|_| LogsqlError::malformed(format!("unterminated LogsQL {operation} subquery")))?;
    let query_source = source[1..close].trim();
    if query_source.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} subquery cannot be empty"
        )));
    }
    if context.query_backed_depth >= MAX_QUERY_BACKED_LIST_DEPTH {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} nesting exceeds {MAX_QUERY_BACKED_LIST_DEPTH}"
        )));
    }
    if context.query_backed_lists >= MAX_QUERY_BACKED_LISTS {
        return Err(LogsqlError::malformed(format!(
            "LogsQL query contains more than {MAX_QUERY_BACKED_LISTS} nested query compositions"
        )));
    }
    context.query_backed_lists += 1;
    context.query_backed_depth += 1;
    let parsed = parse_with_context(query_source, context);
    context.query_backed_depth -= 1;
    let mut query = parsed.map_err(|error| match error.kind {
        LogsqlErrorKind::Unsupported => error,
        LogsqlErrorKind::Malformed => LogsqlError::malformed(format!(
            "cannot parse LogsQL {operation} subquery: {}",
            error.message
        )),
    })?;
    normalize_query_rows_source(&mut query);
    Ok((
        QueryRowsSource::Query(Box::new(query)),
        source[close + 1..].trim_start(),
    ))
}

fn normalize_query_rows_source(query: &mut LogsqlPlan) {
    if query.output == LogsqlOutput::Count {
        query.output = LogsqlOutput::Pipeline;
        query.pipeline = vec![PipelineOp::Stats(StatsSpec::ungrouped(vec![
            StatsExpression {
                kind: StatsKind::Count,
                fields: vec![PipelineField::All],
                alias: "total".into(),
                limit: None,
                quantile: None,
                sort_fields: Vec::new(),
            },
        ]))];
        query.spec.limit = 0;
        query.spec.offset = 0;
        query.spec.descending = false;
    } else if query.output == LogsqlOutput::Rows && !query.limit_explicit {
        query.spec.limit = 0;
    }
    query.implicit_result_limit = None;
}

fn take_join_compound_token<'a>(
    value: &'a str,
    role: &str,
) -> Result<(String, &'a str), LogsqlError> {
    if value.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL join {role} requires a value"
        )));
    }
    if let Some((decoded, consumed)) = parse_quoted_prefix(value)? {
        return Ok((decoded, &value[consumed..]));
    }
    let end = value.find(char::is_whitespace).unwrap_or(value.len());
    let token = &value[..end];
    if token.is_empty()
        || token
            .chars()
            .any(|character| matches!(character, '(' | ')' | '{' | '}'))
    {
        return Err(LogsqlError::malformed(format!(
            "invalid LogsQL join {role} {token:?}"
        )));
    }
    Ok((token.to_owned(), &value[end..]))
}

fn parse_inline_rows(source: &str, operation: &str) -> Result<Vec<Value>, LogsqlError> {
    let mut rows = Vec::new();
    let mut cursor = 0usize;
    while cursor < source.len() {
        skip_inline_whitespace(source, &mut cursor);
        if cursor == source.len() {
            break;
        }
        if !source[cursor..].starts_with('{') {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} rows expects '{{' at byte {cursor}"
            )));
        }
        cursor += 1;
        let mut row = serde_json::Map::new();
        loop {
            skip_inline_whitespace(source, &mut cursor);
            if cursor >= source.len() {
                return Err(LogsqlError::malformed(format!(
                    "unterminated LogsQL {operation} inline row"
                )));
            }
            if source[cursor..].starts_with('}') {
                cursor += 1;
                break;
            }
            let field_source = take_inline_atom(source, &mut cursor, true, operation)?;
            let field = parse_first_exact_field(&field_source, "rows", operation)?;
            let PipelineField::Exact { path, .. } = field else {
                unreachable!("inline query-row field was checked as exact")
            };
            while source[cursor..]
                .chars()
                .next()
                .is_some_and(char::is_whitespace)
            {
                cursor += source[cursor..].chars().next().unwrap().len_utf8();
            }
            let separator = source[cursor..].chars().next().ok_or_else(|| {
                LogsqlError::malformed(format!(
                    "LogsQL {operation} inline field is missing ':' or '='"
                ))
            })?;
            if !matches!(separator, ':' | '=') {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} inline field {field_source:?} is missing ':' or '='"
                )));
            }
            cursor += separator.len_utf8();
            while source[cursor..]
                .chars()
                .next()
                .is_some_and(char::is_whitespace)
            {
                cursor += source[cursor..].chars().next().unwrap().len_utf8();
            }
            let value_source = take_inline_atom(source, &mut cursor, false, operation)?;
            let value = quoted_value(&value_source)?.unwrap_or(value_source);
            insert_inline_path(&mut row, &path, Value::String(value), operation)?;
            skip_inline_whitespace(source, &mut cursor);
            if source[cursor..].starts_with(',') {
                cursor += 1;
            }
        }
        rows.push(Value::Object(row));
        skip_inline_whitespace(source, &mut cursor);
        if source[cursor..].starts_with(',') {
            cursor += 1;
        }
    }
    Ok(rows)
}

fn skip_inline_whitespace(source: &str, cursor: &mut usize) {
    while let Some(character) = source[*cursor..].chars().next() {
        if !character.is_whitespace() {
            break;
        }
        *cursor += character.len_utf8();
    }
}

fn take_inline_atom(
    source: &str,
    cursor: &mut usize,
    field: bool,
    operation: &str,
) -> Result<String, LogsqlError> {
    if *cursor >= source.len() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} inline row is missing a token"
        )));
    }
    let rest = &source[*cursor..];
    if let Some((_decoded, consumed)) = parse_quoted_prefix(rest)? {
        let token = rest[..consumed].to_owned();
        *cursor += consumed;
        return Ok(token);
    }
    let mut end = *cursor;
    for (relative, character) in rest.char_indices() {
        if character.is_whitespace()
            || character == ','
            || character == '}'
            || (field && matches!(character, ':' | '='))
        {
            break;
        }
        if !field && matches!(character, '{' | '[') {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} inline values must be scalar compound tokens"
            )));
        }
        end = *cursor + relative + character.len_utf8();
    }
    if end == *cursor {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} inline row contains an empty token"
        )));
    }
    let token = source[*cursor..end].to_owned();
    *cursor = end;
    Ok(token)
}

fn insert_inline_path(
    object: &mut serde_json::Map<String, Value>,
    path: &[String],
    value: Value,
    operation: &str,
) -> Result<(), LogsqlError> {
    let Some((last, parents)) = path.split_last() else {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} inline field path is empty"
        )));
    };
    let mut current = object;
    for parent in parents {
        let entry = current
            .entry(parent.clone())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        current = entry.as_object_mut().ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL {operation} inline field {parent:?} conflicts with a scalar"
            ))
        })?;
    }
    current.insert(last.clone(), value);
    Ok(())
}

fn parse_length_pipe(segment: &str, operation: &str) -> Result<UnaryFieldSpec, LogsqlError> {
    let tokens = lex_first_pipe(segment, operation)?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} pipe is empty"
        )));
    };
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL {operation} pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    let parenthesized = tokens.get(cursor).is_some_and(|token| token == "(");
    if parenthesized {
        cursor += 1;
    }
    let source_token = tokens
        .get(cursor)
        .filter(|token| !matches!(token.as_str(), "(" | ")" | ","))
        .ok_or_else(|| {
            LogsqlError::malformed(format!("LogsQL {operation} requires a source field"))
        })?;
    let source = parse_length_exact_field(source_token, operation, "source")?;
    cursor += 1;
    if parenthesized {
        if tokens.get(cursor).is_none_or(|token| token != ")") {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} source is missing ')'"
            )));
        }
        cursor += 1;
    }

    let mut destination = PipelineField::Exact {
        path: vec!["_msg".into()],
        name: "_msg".into(),
    };
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("as"))
    {
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        destination = parse_length_exact_field(token, operation, "destination")?;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL {operation} token {token:?}"
        )));
    }

    Ok(UnaryFieldSpec {
        source,
        destination,
    })
}

fn parse_length_exact_field(
    value: &str,
    operation: &str,
    role: &str,
) -> Result<PipelineField, LogsqlError> {
    if matches!(value.chars().next(), Some('"' | '\'' | '`'))
        && quoted_value(value)?.is_some_and(|value| value.is_empty())
    {
        return Ok(PipelineField::Exact {
            path: vec!["_msg".into()],
            name: "_msg".into(),
        });
    }
    match parse_pipeline_field(value, false)? {
        field @ PipelineField::Exact { .. } => Ok(field),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(format!(
            "LogsQL {operation} {role} must be an exact field"
        ))),
    }
}

fn parse_drop_empty_fields_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let tokens = lex_first_pipe(segment, "drop_empty_fields")?;
    if tokens.len() != 1 || !tokens[0].eq_ignore_ascii_case("drop_empty_fields") {
        return Err(LogsqlError::malformed(
            "LogsQL drop_empty_fields accepts no arguments",
        ));
    }
    Ok(PipelineOp::DropEmptyFields)
}

impl MathParser {
    fn peek(&self) -> Option<&MathToken> {
        self.tokens.get(self.cursor)
    }

    fn take(&mut self) -> Option<MathToken> {
        let token = self.tokens.get(self.cursor)?.clone();
        self.cursor += 1;
        Some(token)
    }

    fn peek_is(&self, value: &str) -> bool {
        self.peek().is_some_and(|token| token.value == value)
    }

    fn peek_keyword(&self, value: &str) -> bool {
        self.peek()
            .is_some_and(|token| !token.quoted && token.value.eq_ignore_ascii_case(value))
    }

    fn charge_node(&mut self) -> Result<(), LogsqlError> {
        self.nodes = self
            .nodes
            .checked_add(1)
            .ok_or_else(|| LogsqlError::malformed("LogsQL math AST size overflow"))?;
        if self.nodes > MAX_MATH_AST_NODES {
            return Err(LogsqlError::malformed(format!(
                "LogsQL math AST exceeds {MAX_MATH_AST_NODES} nodes"
            )));
        }
        Ok(())
    }

    fn parse_expression(
        &mut self,
        minimum_precedence: u8,
        depth: usize,
    ) -> Result<MathExpression, LogsqlError> {
        let mut left = self.parse_operand(depth)?;
        while let Some(operator) = self.peek().and_then(math_binary_operator) {
            let precedence = operator.precedence();
            if precedence < minimum_precedence {
                break;
            }
            self.cursor += 1;
            let right = self.parse_expression(precedence + 1, depth)?;
            self.charge_node()?;
            left = MathExpression::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_operand(&mut self, depth: usize) -> Result<MathExpression, LogsqlError> {
        if depth >= MAX_MATH_NESTING {
            return Err(LogsqlError::malformed(format!(
                "LogsQL math expression nesting exceeds {MAX_MATH_NESTING}"
            )));
        }
        if self.peek_is("(") {
            self.cursor += 1;
            let expression = self.parse_expression(1, depth + 1)?;
            if !self.peek_is(")") {
                return Err(LogsqlError::malformed(
                    "LogsQL math expression is missing ')'",
                ));
            }
            self.cursor += 1;
            return Ok(expression);
        }
        if self.peek_is("-") {
            self.cursor += 1;
            let expression = self.parse_operand(depth + 1)?;
            self.charge_node()?;
            return Ok(MathExpression::UnaryMinus(Box::new(expression)));
        }
        if self.peek_is("+") {
            self.cursor += 1;
            return self.parse_operand(depth + 1);
        }

        if let Some(function) = self.peek().and_then(math_function) {
            self.cursor += 1;
            if !self.peek_is("(") {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL math function {} requires '('",
                    function.name()
                )));
            }
            self.cursor += 1;
            let mut arguments = Vec::new();
            while !self.peek_is(")") {
                if self.peek().is_none() {
                    return Err(LogsqlError::malformed(format!(
                        "LogsQL math function {} is missing ')'",
                        function.name()
                    )));
                }
                arguments.push(self.parse_expression(1, depth + 1)?);
                if self.peek_is(")") {
                    break;
                }
                if !self.peek_is(",") {
                    return Err(LogsqlError::malformed(format!(
                        "LogsQL math function {} expects ',' or ')'",
                        function.name()
                    )));
                }
                self.cursor += 1;
                // VictoriaLogs accepts a trailing comma in function calls.
                if self.peek_is(")") {
                    break;
                }
            }
            self.cursor += 1;
            validate_math_function_arity(function, arguments.len())?;
            self.charge_node()?;
            return Ok(MathExpression::Function {
                function,
                arguments,
            });
        }

        let numeric_prefix = self
            .peek()
            .is_some_and(|token| is_math_number_prefix(&token.value));
        let token = self.take_compound(true)?;
        if numeric_prefix {
            let value = parse_logsql_math_number(&token.value).ok_or_else(|| {
                LogsqlError::malformed(format!("cannot parse LogsQL math number {:?}", token.value))
            })?;
            self.charge_node()?;
            return Ok(MathExpression::Constant {
                value,
                source: token.value,
            });
        }
        let field = parse_pipeline_field(&token.raw, false)?;
        let PipelineField::Exact { path, name } = field else {
            return Err(LogsqlError::malformed(
                "LogsQL math operands must be exact fields",
            ));
        };
        self.charge_node()?;
        Ok(MathExpression::Field { path, name })
    }

    fn take_compound(&mut self, math: bool) -> Result<MathToken, LogsqlError> {
        let mut token = self.take().ok_or_else(|| {
            LogsqlError::malformed("LogsQL math expression is missing an operand")
        })?;
        if token.quoted {
            return Ok(token);
        }
        if !math_compound_token_allowed(&token.value, math) {
            return Err(LogsqlError::malformed(format!(
                "LogsQL math field/number cannot start with {:?}",
                token.value
            )));
        }
        while self.peek().is_some_and(|next| {
            !next.separated && !next.quoted && math_compound_token_allowed(&next.value, math)
        }) {
            let next = self.take().expect("peeked token remains available");
            token.value.push_str(&next.value);
            token.raw.push_str(&next.raw);
        }
        if matches!(token.value.as_str(), "+" | "-" | "/" | ":" | "." | "$") {
            return Err(LogsqlError::malformed(format!(
                "LogsQL math compound token cannot be {:?}",
                token.value
            )));
        }
        Ok(token)
    }
}

fn lex_math_pipe(value: &str) -> Result<Vec<MathToken>, LogsqlError> {
    let mut tokens = Vec::new();
    let mut cursor = 0usize;
    while cursor < value.len() {
        let mut separated = false;
        while let Some(character) = value[cursor..].chars().next() {
            if !character.is_whitespace() {
                break;
            }
            separated = true;
            cursor += character.len_utf8();
        }
        if cursor == value.len() {
            break;
        }
        let rest = &value[cursor..];
        if matches!(rest.chars().next(), Some('"' | '\'' | '`')) {
            let (decoded, consumed) = parse_quoted_prefix(rest)?
                .ok_or_else(|| LogsqlError::malformed("invalid quoted LogsQL math token"))?;
            tokens.push(MathToken {
                value: decoded,
                raw: rest[..consumed].to_owned(),
                quoted: true,
                separated,
            });
            cursor += consumed;
            continue;
        }
        let first = rest
            .chars()
            .next()
            .expect("cursor remains before the string end");
        let consumed = if math_word_character(first) {
            rest.char_indices()
                .take_while(|(_, character)| math_word_character(*character))
                .map(|(index, character)| index + character.len_utf8())
                .last()
                .unwrap_or(first.len_utf8())
        } else {
            first.len_utf8()
        };
        let raw = rest[..consumed].to_owned();
        tokens.push(MathToken {
            value: raw.clone(),
            raw,
            quoted: false,
            separated,
        });
        cursor += consumed;
    }
    Ok(tokens)
}

fn math_word_character(character: char) -> bool {
    character == '_' || character.is_alphanumeric()
}

fn math_compound_token_allowed(token: &str, math: bool) -> bool {
    token.chars().all(math_word_character)
        || matches!(token, ":" | "." | "$")
        || (!math && matches!(token, "+" | "-" | "/"))
}

fn is_math_number_prefix(value: &str) -> bool {
    let value = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    if value
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("inf"))
    {
        return true;
    }
    let value = value.strip_prefix('.').unwrap_or(value);
    value.as_bytes().first().is_some_and(u8::is_ascii_digit)
}

fn math_binary_operator(token: &MathToken) -> Option<MathBinaryOperator> {
    if token.quoted {
        return None;
    }
    match token.value.to_ascii_lowercase().as_str() {
        "^" => Some(MathBinaryOperator::Power),
        "*" => Some(MathBinaryOperator::Multiply),
        "/" => Some(MathBinaryOperator::Divide),
        "%" => Some(MathBinaryOperator::Modulo),
        "+" => Some(MathBinaryOperator::Add),
        "-" => Some(MathBinaryOperator::Subtract),
        "&" => Some(MathBinaryOperator::BitAnd),
        "xor" => Some(MathBinaryOperator::BitXor),
        "or" => Some(MathBinaryOperator::BitOr),
        "default" => Some(MathBinaryOperator::Default),
        _ => None,
    }
}

fn math_function(token: &MathToken) -> Option<MathFunction> {
    if token.quoted {
        return None;
    }
    match token.value.to_ascii_lowercase().as_str() {
        "abs" => Some(MathFunction::Abs),
        "ceil" => Some(MathFunction::Ceil),
        "exp" => Some(MathFunction::Exp),
        "floor" => Some(MathFunction::Floor),
        "ln" => Some(MathFunction::Ln),
        "max" => Some(MathFunction::Max),
        "min" => Some(MathFunction::Min),
        "now" => Some(MathFunction::Now),
        "rand" => Some(MathFunction::Rand),
        "round" => Some(MathFunction::Round),
        _ => None,
    }
}

fn validate_math_function_arity(
    function: MathFunction,
    arguments: usize,
) -> Result<(), LogsqlError> {
    let valid = match function {
        MathFunction::Abs
        | MathFunction::Ceil
        | MathFunction::Exp
        | MathFunction::Floor
        | MathFunction::Ln => arguments == 1,
        MathFunction::Max | MathFunction::Min => arguments >= 2,
        MathFunction::Now | MathFunction::Rand => arguments == 0,
        MathFunction::Round => matches!(arguments, 1 | 2),
    };
    if valid {
        Ok(())
    } else {
        Err(LogsqlError::malformed(format!(
            "LogsQL math function {} received {arguments} argument(s)",
            function.name()
        )))
    }
}

fn math_expression_string(expression: &MathExpression) -> String {
    match expression {
        MathExpression::Constant { source, .. } => source.clone(),
        MathExpression::Field { name, .. } => quote_math_field(name),
        MathExpression::UnaryMinus(argument) => {
            let argument = math_expression_string(argument);
            if matches!(argument_expression_kind(expression), Some(true)) {
                format!("-({argument})")
            } else {
                format!("-{argument}")
            }
        }
        MathExpression::Binary {
            operator,
            left,
            right,
        } => {
            let mut left_text = math_expression_string(left);
            let mut right_text = math_expression_string(right);
            if math_binary_precedence(left).is_some_and(|value| value < operator.precedence()) {
                left_text = format!("({left_text})");
            }
            if math_binary_precedence(right).is_some_and(|value| value <= operator.precedence()) {
                right_text = format!("({right_text})");
            }
            format!("{left_text} {} {right_text}", operator.token())
        }
        MathExpression::Function {
            function,
            arguments,
        } => format!(
            "{}({})",
            function.name(),
            arguments
                .iter()
                .map(math_expression_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn argument_expression_kind(expression: &MathExpression) -> Option<bool> {
    let MathExpression::UnaryMinus(argument) = expression else {
        return None;
    };
    Some(matches!(argument.as_ref(), MathExpression::Binary { .. }))
}

fn math_binary_precedence(expression: &MathExpression) -> Option<u8> {
    match expression {
        MathExpression::Binary { operator, .. } => Some(operator.precedence()),
        _ => None,
    }
}

fn quote_math_field(value: &str) -> String {
    const RESERVED: &[&str] = &[
        "and",
        "or",
        "not",
        "as",
        "default",
        "xor",
        "math",
        "eval",
        "abs",
        "ceil",
        "exp",
        "floor",
        "ln",
        "max",
        "min",
        "now",
        "rand",
        "round",
        "filter",
        "where",
        "fields",
        "keep",
        "delete",
        "del",
        "drop",
        "rm",
        "stats",
        "sort",
        "limit",
        "head",
        "offset",
        "skip",
        "first",
        "last",
        "top",
        "uniq",
        "facets",
        "coalesce",
        "copy",
        "cp",
        "rename",
        "mv",
        "format",
        "field_names",
        "field_values",
        "query_stats",
    ];
    let needs_quote = value.is_empty()
        || !value.chars().all(math_word_character)
        || RESERVED
            .iter()
            .any(|keyword| value.eq_ignore_ascii_case(keyword));
    if needs_quote {
        serde_json::to_string(value).unwrap_or_else(|_| format!("{value:?}"))
    } else {
        value.to_owned()
    }
}

fn starts_format_keyword(value: &str, keyword: &str) -> bool {
    value
        .get(..keyword.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(keyword))
        && value[keyword.len()..]
            .chars()
            .next()
            .is_none_or(|character| character.is_whitespace() || character == '(')
}

fn take_pipeline_condition<'a>(
    value: &'a str,
    operation: &str,
) -> Result<(&'a str, &'a str), LogsqlError> {
    if !value.starts_with('(') {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} if requires a parenthesized filter"
        )));
    }
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    for (index, character) in value.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' => depth += 1,
            ')' => {
                depth = depth.checked_sub(1).ok_or_else(|| {
                    LogsqlError::malformed(format!(
                        "unmatched LogsQL {operation} if closing parenthesis"
                    ))
                })?;
                if depth == 0 {
                    let expression = value[1..index].trim();
                    return Ok((expression, &value[index + character.len_utf8()..]));
                }
            }
            _ => {}
        }
    }
    Err(LogsqlError::malformed(format!(
        "unterminated LogsQL {operation} if filter"
    )))
}

fn parse_format_pattern(pattern: &str) -> Result<Vec<FormatStep>, LogsqlError> {
    let mut steps = Vec::new();
    let mut remaining = pattern;
    loop {
        let Some(open) = remaining.find('<') else {
            if !remaining.is_empty() {
                steps.push(FormatStep {
                    prefix: html_escape::decode_html_entities(remaining).into_owned(),
                    field: None,
                });
            }
            break;
        };
        let prefix = html_escape::decode_html_entities(&remaining[..open]).into_owned();
        remaining = &remaining[open + 1..];
        let Some(close) = remaining.find('>') else {
            return Err(LogsqlError::malformed(format!(
                "LogsQL format pattern {pattern:?} is missing '>'"
            )));
        };
        let mut field = remaining[..close].trim();
        remaining = &remaining[close + 1..];
        if matches!(field, "" | "_" | "*") {
            steps.push(FormatStep {
                prefix,
                field: None,
            });
            continue;
        }
        let mut option = "";
        if let Some(colon) = field.find(':') {
            option = field[..colon].trim();
            field = field[colon + 1..].trim();
        }
        if field.ends_with('*') {
            return Err(LogsqlError::malformed(format!(
                "LogsQL format pattern cannot contain wildcard field {field:?}"
            )));
        }
        if field.is_empty() {
            steps.push(FormatStep {
                prefix,
                field: None,
            });
            continue;
        }
        let path = field.split('.').map(str::to_owned).collect();
        steps.push(FormatStep {
            prefix,
            field: Some(FormatField {
                name: field.to_owned(),
                path,
                option: option.to_owned(),
            }),
        });
    }
    Ok(steps)
}

fn parse_field_pairs(
    tokens: &[String],
    operation: &str,
) -> Result<Vec<(PipelineField, PipelineField)>, LogsqlError> {
    let mut cursor = 1usize;
    let mut pairs = Vec::new();
    loop {
        let source_token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL {operation} requires at least one source/destination pair"
            ))
        })?;
        if source_token == "," {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} requires a source field before each comma"
            )));
        }
        let source = parse_delete_field(source_token)?;
        cursor += 1;

        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("as"))
        {
            cursor += 1;
        }
        let destination_token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed(format!("LogsQL {operation} requires a destination field"))
        })?;
        if destination_token == "," {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} requires a destination field before each comma"
            )));
        }
        let destination = parse_delete_field(destination_token)?;
        cursor += 1;
        pairs.push((source, destination));

        match tokens.get(cursor).map(String::as_str) {
            None => break,
            Some(",") => {
                cursor += 1;
                if cursor == tokens.len() {
                    return Err(LogsqlError::malformed(format!(
                        "LogsQL {operation} requires a pair after each comma"
                    )));
                }
            }
            Some(token) => {
                return Err(LogsqlError::malformed(format!(
                    "unexpected LogsQL {operation} token {token:?}; expected ',' or end of pipe"
                )))
            }
        }
    }

    Ok(pairs)
}

fn parse_uniq_fields(
    tokens: &[String],
    cursor: &mut usize,
) -> Result<Vec<PipelineField>, LogsqlError> {
    if tokens.get(*cursor).is_some_and(|token| token == "(") {
        return parse_first_fields(tokens, cursor, "by", "uniq");
    }
    let mut fields = Vec::new();
    while let Some(token) = tokens.get(*cursor) {
        if token.eq_ignore_ascii_case("filter")
            || token.eq_ignore_ascii_case("with")
            || token.eq_ignore_ascii_case("hits")
            || token.eq_ignore_ascii_case("limit")
        {
            break;
        }
        if matches!(token.as_str(), "," | "(" | ")") {
            return Err(LogsqlError::malformed(
                "LogsQL uniq requires a field after each comma",
            ));
        }
        fields.push(parse_first_exact_field(token, "by", "uniq")?);
        *cursor += 1;
        match tokens.get(*cursor).map(String::as_str) {
            Some(",") => {
                *cursor += 1;
                if tokens.get(*cursor).is_none_or(|token| {
                    token == ","
                        || token.eq_ignore_ascii_case("filter")
                        || token.eq_ignore_ascii_case("with")
                        || token.eq_ignore_ascii_case("hits")
                        || token.eq_ignore_ascii_case("limit")
                }) {
                    return Err(LogsqlError::malformed(
                        "LogsQL uniq requires a field after each comma",
                    ));
                }
            }
            Some(token)
                if token.eq_ignore_ascii_case("filter")
                    || token.eq_ignore_ascii_case("with")
                    || token.eq_ignore_ascii_case("hits")
                    || token.eq_ignore_ascii_case("limit") =>
            {
                break;
            }
            Some(token) => {
                return Err(LogsqlError::malformed(format!(
                    "unexpected LogsQL uniq field token {token:?}; expected ','"
                )))
            }
            None => break,
        }
    }
    Ok(fields)
}

fn parse_top_fields(
    tokens: &[String],
    cursor: &mut usize,
) -> Result<Vec<PipelineField>, LogsqlError> {
    if tokens.get(*cursor).is_some_and(|token| token == "(") {
        return parse_first_fields(tokens, cursor, "by", "top");
    }
    let mut fields = Vec::new();
    while let Some(token) = tokens.get(*cursor) {
        if token.eq_ignore_ascii_case("hits") || token.eq_ignore_ascii_case("rank") {
            break;
        }
        if matches!(token.as_str(), "," | "(" | ")") {
            return Err(LogsqlError::malformed(
                "LogsQL top requires a field after each comma",
            ));
        }
        fields.push(parse_first_exact_field(token, "by", "top")?);
        *cursor += 1;
        match tokens.get(*cursor).map(String::as_str) {
            Some(",") => {
                *cursor += 1;
                if tokens.get(*cursor).is_none_or(|token| {
                    token == ","
                        || token.eq_ignore_ascii_case("hits")
                        || token.eq_ignore_ascii_case("rank")
                }) {
                    return Err(LogsqlError::malformed(
                        "LogsQL top requires a field after each comma",
                    ));
                }
            }
            Some(token)
                if token.eq_ignore_ascii_case("hits") || token.eq_ignore_ascii_case("rank") =>
            {
                break;
            }
            Some(token) => {
                return Err(LogsqlError::malformed(format!(
                    "unexpected LogsQL top field token {token:?}; expected ','"
                )))
            }
            None => break,
        }
    }
    Ok(fields)
}

fn unique_top_result_name(mut name: String, by_fields: &[PipelineField]) -> String {
    while by_fields.iter().any(
        |field| matches!(field, PipelineField::Exact { name: field_name, .. } if field_name == &name),
    ) {
        name.push('s');
    }
    name
}

fn parse_first_last_spec(segment: &str, operation: &str) -> Result<FirstSpec, LogsqlError> {
    let tokens = lex_first_pipe(segment, operation)?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} pipe is empty"
        )));
    };
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL {operation} pipe, not {command:?}"
        )));
    }
    let mut cursor = 1usize;
    let mut limit = 1usize;
    if tokens.get(cursor).is_some_and(|token| {
        token != "("
            && !token.eq_ignore_ascii_case("by")
            && !token.eq_ignore_ascii_case("partition")
            && !token.eq_ignore_ascii_case("rank")
    }) {
        let value = &tokens[cursor];
        limit = value.parse::<usize>().map_err(|_| {
            LogsqlError::malformed(format!(
                "LogsQL {operation} requires a positive integer limit, not {value:?}"
            ))
        })?;
        if limit == 0 {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} limit must be greater than zero"
            )));
        }
        cursor += 1;
    }

    let mut by_fields = Vec::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("by"))
    {
        cursor += 1;
        by_fields = parse_first_sort_fields(&tokens, &mut cursor, operation)?;
    } else if tokens.get(cursor).is_some_and(|token| token == "(") {
        by_fields = parse_first_sort_fields(&tokens, &mut cursor, operation)?;
    }

    let mut partition_by = Vec::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("partition"))
    {
        cursor += 1;
        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("by"))
        {
            cursor += 1;
        }
        partition_by = parse_first_fields(&tokens, &mut cursor, "partition", operation)?;
    }

    let mut rank_field = None;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("rank"))
    {
        cursor += 1;
        let explicit_as = tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("as"));
        if explicit_as {
            cursor += 1;
        }
        let field = match tokens.get(cursor) {
            Some(token) if token != "," && token != "(" && token != ")" => {
                cursor += 1;
                parse_first_exact_field(token, "rank", operation)?
            }
            _ if explicit_as => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} rank as requires a field name"
                )))
            }
            _ => parse_first_exact_field("rank", "rank", operation)?,
        };
        rank_field = Some(field);
    }

    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL {operation} token {token:?}"
        )));
    }
    Ok(FirstSpec {
        limit,
        by_fields,
        partition_by,
        rank_field,
    })
}

fn is_first_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "first")
}

fn is_last_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "last")
}

fn is_top_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "top")
}

fn is_uniq_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "uniq")
}

fn is_facets_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "facets")
}

fn is_sample_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "sample")
}

fn is_coalesce_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "coalesce")
}

fn is_copy_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "copy") || is_first_last_pipe(segment, "cp")
}

fn is_rename_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "rename") || is_first_last_pipe(segment, "mv")
}

fn is_format_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "format")
}

fn is_math_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "math") || is_first_last_pipe(segment, "eval")
}

fn is_len_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "len")
}

fn is_hash_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "hash")
}

fn is_collapse_nums_pipe(segment: &str) -> bool {
    let operation = "collapse_nums";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_decolorize_pipe(segment: &str) -> bool {
    let operation = "decolorize";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_split_pipe(segment: &str) -> bool {
    let operation = "split";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_json_array_concat_pipe(segment: &str) -> bool {
    let operation = "json_array_concat";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_json_array_len_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "json_array_len")
}

fn is_unroll_pipe(segment: &str) -> bool {
    let operation = "unroll";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_join_pipe(segment: &str) -> bool {
    let operation = "join";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_union_pipe(segment: &str) -> bool {
    let operation = "union";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_running_stats_pipe(segment: &str) -> bool {
    let operation = "running_stats";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_total_stats_pipe(segment: &str) -> bool {
    let operation = "total_stats";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_time_add_pipe(segment: &str) -> bool {
    let operation = "time_add";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_generate_sequence_pipe(segment: &str) -> bool {
    let operation = "generate_sequence";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_set_stream_fields_pipe(segment: &str) -> bool {
    let operation = "set_stream_fields";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_json_values_pipe(segment: &str) -> bool {
    let operation = "json_values";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn parse_json_values_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "json_values";
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace() && character != '(')
    {
        return Err(LogsqlError::malformed(
            "unexpected text attached to LogsQL json_values pipe",
        ));
    }
    let expression = parse_stats_expression(segment)?;
    if expression.kind != StatsKind::JsonValues {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL json_values pipe, not {segment:?}"
        )));
    }
    Ok(PipelineOp::Stats(StatsSpec::ungrouped(vec![expression])))
}

fn is_histogram_pipe(segment: &str) -> bool {
    let operation = "histogram";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn parse_histogram_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "histogram";
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace() && character != '(')
    {
        return Err(LogsqlError::malformed(
            "unexpected text attached to LogsQL histogram pipe",
        ));
    }
    let expression = parse_stats_expression(segment)?;
    if expression.kind != StatsKind::Histogram {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL histogram pipe, not {segment:?}"
        )));
    }
    Ok(PipelineOp::Stats(StatsSpec::ungrouped(vec![expression])))
}

fn is_drop_empty_fields_pipe(segment: &str) -> bool {
    let operation = "drop_empty_fields";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_replace_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "replace")
}

fn is_replace_regexp_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "replace_regexp")
}

fn is_extract_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "extract")
}

fn is_extract_regexp_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "extract_regexp")
}

fn is_pack_json_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "pack_json")
}

fn is_pack_logfmt_pipe(segment: &str) -> bool {
    let operation = "pack_logfmt";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_unpack_json_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "unpack_json")
}

fn is_unpack_logfmt_pipe(segment: &str) -> bool {
    let operation = "unpack_logfmt";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_unpack_syslog_pipe(segment: &str) -> bool {
    let operation = "unpack_syslog";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_unpack_words_pipe(segment: &str) -> bool {
    let operation = "unpack_words";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
}

fn is_first_last_pipe(segment: &str, operation: &str) -> bool {
    let Some(command) = segment.get(..operation.len()) else {
        return false;
    };
    command.eq_ignore_ascii_case(operation)
        && segment[operation.len()..]
            .chars()
            .next()
            .is_none_or(|character| character.is_whitespace() || character == '(')
}

fn lex_first_pipe(segment: &str, operation: &str) -> Result<Vec<String>, LogsqlError> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    for character in segment.chars() {
        if let Some(delimiter) = quote {
            current.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => {
                quote = Some(character);
                current.push(character);
            }
            '(' | ')' | ',' => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                tokens.push(character.to_string());
            }
            _ if character.is_whitespace() => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
            }
            _ => current.push(character),
        }
    }
    if quote.is_some() {
        return Err(LogsqlError::malformed(format!(
            "unterminated quoted field in LogsQL {operation} pipe"
        )));
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

fn parse_pack_json_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "pack_json";
    let tokens = lex_first_pipe(segment, operation)?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL pack_json pipe is empty"));
    };
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL pack_json pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    let mut fields = Vec::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("fields"))
    {
        cursor += 1;
        fields = parse_pack_fields(&tokens, &mut cursor, operation)?;
        if fields
            .iter()
            .any(|field| matches!(field, PipelineField::All))
        {
            fields.clear();
        }
    }

    let mut destination = parse_pipeline_field("_msg", false)?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("as"))
    {
        // VictoriaLogs treats a terminal `as` as the omitted default `_msg`.
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        if matches!(token.as_str(), "(" | ")" | ",") {
            return Err(LogsqlError::malformed(
                "LogsQL pack_json result must be an exact field",
            ));
        }
        destination = match parse_delete_field(token)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL pack_json result must be an exact field",
                ));
            }
        };
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL pack_json token {token:?}"
        )));
    }

    Ok(PipelineOp::PackJson(PackJsonSpec {
        fields,
        destination,
    }))
}

fn parse_pack_fields(
    tokens: &[String],
    cursor: &mut usize,
    operation: &str,
) -> Result<Vec<PipelineField>, LogsqlError> {
    if tokens.get(*cursor).is_none_or(|token| token != "(") {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} fields requires parenthesized fields"
        )));
    }
    *cursor += 1;
    let mut fields = Vec::new();
    loop {
        match tokens.get(*cursor).map(String::as_str) {
            Some(")") => {
                *cursor += 1;
                return Ok(fields);
            }
            Some(",") | None => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} fields requires a field after each comma"
                )));
            }
            Some(token) => {
                fields.push(parse_delete_field(token)?);
                *cursor += 1;
                match tokens.get(*cursor).map(String::as_str) {
                    Some(")") => {
                        *cursor += 1;
                        return Ok(fields);
                    }
                    Some(",") => {
                        *cursor += 1;
                        if tokens.get(*cursor).is_some_and(|token| token == ")") {
                            *cursor += 1;
                            return Ok(fields);
                        }
                    }
                    Some(token) => {
                        return Err(LogsqlError::malformed(format!(
                            "unexpected LogsQL {operation} fields token {token:?}; expected ',' or ')'"
                        )));
                    }
                    None => {
                        return Err(LogsqlError::malformed(format!(
                            "unterminated LogsQL {operation} fields"
                        )));
                    }
                }
            }
        }
    }
}

fn parse_pack_logfmt_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = "pack_logfmt";
    let tokens = lex_first_pipe(segment, operation)?;
    let Some(command) = tokens.first() else {
        return Err(LogsqlError::malformed("LogsQL pack_logfmt pipe is empty"));
    };
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL pack_logfmt pipe, not {command:?}"
        )));
    }

    let mut cursor = 1usize;
    let mut fields = Vec::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("fields"))
    {
        cursor += 1;
        fields = parse_pack_fields(&tokens, &mut cursor, operation)?;
        if fields
            .iter()
            .any(|field| matches!(field, PipelineField::All))
        {
            fields.clear();
        }
    }

    let mut destination = parse_pipeline_field("_msg", false)?;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("as"))
    {
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        if matches!(token.as_str(), "(" | ")" | ",") {
            return Err(LogsqlError::malformed(
                "LogsQL pack_logfmt result must be an exact field",
            ));
        }
        destination = match parse_delete_field(token)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL pack_logfmt result must be an exact field",
                ));
            }
        };
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL pack_logfmt token {token:?}"
        )));
    }

    Ok(PipelineOp::PackLogfmt(PackLogfmtSpec {
        fields,
        destination,
    }))
}

fn parse_unpack_json_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let parsed = parse_unpack_pipe(segment, context, "unpack_json", true)?;
    Ok(PipelineOp::UnpackJson(UnpackJsonSpec {
        source: parsed.source,
        fields: parsed.fields,
        preserve_keys: parsed.preserve_keys,
        result_prefix: parsed.result_prefix,
        keep_original_fields: parsed.keep_original_fields,
        skip_empty_results: parsed.skip_empty_results,
        condition: parsed.condition,
    }))
}

fn parse_unpack_logfmt_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    let parsed = parse_unpack_pipe(segment, context, "unpack_logfmt", false)?;
    debug_assert!(parsed.preserve_keys.is_empty());
    Ok(PipelineOp::UnpackLogfmt(UnpackLogfmtSpec {
        source: parsed.source,
        fields: parsed.fields,
        result_prefix: parsed.result_prefix,
        keep_original_fields: parsed.keep_original_fields,
        skip_empty_results: parsed.skip_empty_results,
        condition: parsed.condition,
    }))
}

fn parse_unpack_syslog_pipe(
    segment: &str,
    context: &mut ParseContext,
) -> Result<PipelineOp, LogsqlError> {
    const OPERATION: &str = "unpack_syslog";
    let command = segment
        .get(..OPERATION.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL unpack_syslog pipe is empty"))?;
    if !command.eq_ignore_ascii_case(OPERATION) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL unpack_syslog pipe, not {command:?}"
        )));
    }
    if segment[OPERATION.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "unexpected text attached to LogsQL unpack_syslog pipe",
        ));
    }

    let mut rest = segment[OPERATION.len()..].trim_start();
    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, OPERATION)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };

    let tokens = lex_first_pipe(rest, OPERATION)?;
    let mut cursor = 0usize;
    let mut source = parse_pipeline_field("_msg", false)?;
    let source_is_implicit = tokens.get(cursor).is_none_or(|token| {
        ["offset", "result_prefix", "keep_original_fields"]
            .iter()
            .any(|keyword| token.eq_ignore_ascii_case(keyword))
    });
    if !source_is_implicit {
        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("from"))
        {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL unpack_syslog from requires an exact source field")
        })?;
        source = match parse_delete_field(token)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(
                    "LogsQL unpack_syslog source must be an exact field",
                ));
            }
        };
        cursor += 1;
    }

    let mut offset_seconds = None;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("offset"))
    {
        cursor += 1;
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL unpack_syslog offset requires a duration")
        })?;
        let duration = quoted_value(token)?.unwrap_or_else(|| token.clone());
        let nanoseconds = parse_victorialogs_human_duration(&duration).ok_or_else(|| {
            LogsqlError::malformed(format!("invalid LogsQL unpack_syslog offset {duration:?}"))
        })?;
        offset_seconds = Some(nanoseconds / 1_000_000_000);
        cursor += 1;
    }

    let mut result_prefix = String::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("result_prefix"))
    {
        cursor += 1;
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL unpack_syslog result_prefix requires a prefix")
        })?;
        if matches!(token.as_str(), "(" | ")" | ",") {
            return Err(LogsqlError::malformed(
                "LogsQL unpack_syslog result_prefix requires a prefix",
            ));
        }
        result_prefix = quoted_value(token)?.unwrap_or_else(|| token.clone());
        cursor += 1;
    }

    let mut keep_original_fields = false;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("keep_original_fields"))
    {
        keep_original_fields = true;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL unpack_syslog token {token:?}"
        )));
    }

    let divisor = match context.timestamp_unit {
        TimestampUnit::Milliseconds => 1_000,
        TimestampUnit::Microseconds => 1_000_000,
    };
    let query_now_seconds = context.query_now.div_euclid(divisor);
    let current_year = DateTime::<Utc>::from_timestamp(query_now_seconds, 0)
        .map_or(1970, |timestamp| timestamp.year());

    Ok(PipelineOp::UnpackSyslog(UnpackSyslogSpec {
        source,
        offset_seconds,
        result_prefix,
        keep_original_fields,
        condition,
        current_year,
        query_now_seconds,
    }))
}

fn parse_unpack_words_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    const OPERATION: &str = "unpack_words";
    let command = segment
        .get(..OPERATION.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL unpack_words pipe is empty"))?;
    if !command.eq_ignore_ascii_case(OPERATION) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL unpack_words pipe, not {command:?}"
        )));
    }
    if segment[OPERATION.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "unexpected text attached to LogsQL unpack_words pipe",
        ));
    }

    let tokens = lex_first_pipe(segment[OPERATION.len()..].trim_start(), OPERATION)?;
    let mut cursor = 0usize;
    let mut source = parse_pipeline_field("_msg", false)?;
    if tokens.get(cursor).is_some_and(|token| {
        !token.eq_ignore_ascii_case("as") && !token.eq_ignore_ascii_case("drop_duplicates")
    }) {
        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("from"))
        {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL unpack_words from requires an exact source field")
        })?;
        source = parse_unpack_words_exact_field(token, "source")?;
        cursor += 1;
    }

    let mut destination = source.clone();
    if tokens
        .get(cursor)
        .is_some_and(|token| !token.eq_ignore_ascii_case("drop_duplicates"))
    {
        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("as"))
        {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed("LogsQL unpack_words as requires an exact destination field")
        })?;
        destination = parse_unpack_words_exact_field(token, "destination")?;
        cursor += 1;
    }

    let mut drop_duplicates = false;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("drop_duplicates"))
    {
        drop_duplicates = true;
        cursor += 1;
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL unpack_words token {token:?}"
        )));
    }

    Ok(PipelineOp::UnpackWords(UnpackWordsSpec {
        source,
        destination,
        drop_duplicates,
    }))
}

fn parse_unpack_words_exact_field(token: &str, role: &str) -> Result<PipelineField, LogsqlError> {
    match parse_delete_field(token)? {
        field @ PipelineField::Exact { .. } => Ok(field),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(format!(
            "LogsQL unpack_words {role} must be an exact field"
        ))),
    }
}

fn parse_time_add_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    const OPERATION: &str = "time_add";
    let command = segment
        .get(..OPERATION.len())
        .ok_or_else(|| LogsqlError::malformed("LogsQL time_add pipe is empty"))?;
    if !command.eq_ignore_ascii_case(OPERATION) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL time_add pipe, not {command:?}"
        )));
    }
    if segment[OPERATION.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(
            "LogsQL time_add requires whitespace before its duration",
        ));
    }

    let tokens = pipeline_words(segment[OPERATION.len()..].trim_start())?;
    let duration_token = tokens
        .first()
        .ok_or_else(|| LogsqlError::malformed("LogsQL time_add requires a duration"))?;
    let duration = quoted_value(duration_token)?.unwrap_or_else(|| duration_token.clone());
    let offset_ns = parse_victorialogs_human_duration(&duration).ok_or_else(|| {
        LogsqlError::malformed(format!("invalid LogsQL time_add duration {duration:?}"))
    })?;

    let field = match tokens.as_slice() {
        [_] => parse_pipeline_field("_time", false)?,
        [_, at, field] if at.eq_ignore_ascii_case("at") => {
            match parse_pipeline_field(field, false)? {
                field @ PipelineField::Exact { .. } => field,
                PipelineField::Prefix { .. } | PipelineField::All => {
                    return Err(LogsqlError::malformed(
                        "LogsQL time_add at requires an exact field",
                    ))
                }
            }
        }
        [_, at] if at.eq_ignore_ascii_case("at") => {
            return Err(LogsqlError::malformed(
                "LogsQL time_add at requires an exact field",
            ))
        }
        [_, token, ..] => {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL time_add token {token:?}"
            )))
        }
        [] => unreachable!("duration token was required above"),
    };

    Ok(PipelineOp::TimeAdd(TimeAddSpec { offset_ns, field }))
}

struct ParsedUnpackSpec {
    source: PipelineField,
    fields: Vec<PipelineField>,
    preserve_keys: Vec<PipelineField>,
    result_prefix: String,
    keep_original_fields: bool,
    skip_empty_results: bool,
    condition: Option<LogPredicate>,
}

fn parse_unpack_pipe(
    segment: &str,
    context: &mut ParseContext,
    operation: &str,
    allow_preserve_keys: bool,
) -> Result<ParsedUnpackSpec, LogsqlError> {
    let command = segment
        .get(..operation.len())
        .ok_or_else(|| LogsqlError::malformed(format!("LogsQL {operation} pipe is empty")))?;
    if !command.eq_ignore_ascii_case(operation) {
        return Err(LogsqlError::malformed(format!(
            "expected LogsQL {operation} pipe, not {command:?}"
        )));
    }
    if segment[operation.len()..]
        .chars()
        .next()
        .is_some_and(|character| !character.is_whitespace())
    {
        return Err(LogsqlError::malformed(format!(
            "unexpected text attached to LogsQL {operation} pipe"
        )));
    }
    let mut rest = segment[operation.len()..].trim_start();
    let condition = if starts_format_keyword(rest, "if") {
        rest = rest["if".len()..].trim_start();
        let (expression, tail) = take_pipeline_condition(rest, operation)?;
        rest = tail.trim_start();
        if expression.is_empty() {
            Some(LogPredicate::True)
        } else {
            let tokens = lex_logical_tokens(expression)?;
            let expression = LogicalParser::new(tokens).parse()?;
            Some(compile_logical_expression(&expression, None, context)?)
        }
    } else {
        None
    };

    let tokens = lex_first_pipe(rest, operation)?;
    let mut cursor = 0usize;
    let mut source = parse_pipeline_field("_msg", false)?;
    let source_is_implicit = tokens.get(cursor).is_none_or(|token| {
        [
            "fields",
            "result_prefix",
            "keep_original_fields",
            "skip_empty_results",
        ]
        .iter()
        .any(|keyword| token.eq_ignore_ascii_case(keyword))
            || (allow_preserve_keys && token.eq_ignore_ascii_case("preserve_keys"))
    });
    if !source_is_implicit {
        if tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("from"))
        {
            cursor += 1;
        }
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL {operation} from requires an exact source field"
            ))
        })?;
        source = match parse_delete_field(token)? {
            field @ PipelineField::Exact { .. } => field,
            PipelineField::Prefix { .. } | PipelineField::All => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} source must be an exact field"
                )));
            }
        };
        cursor += 1;
    }

    let mut fields = Vec::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("fields"))
    {
        cursor += 1;
        fields = parse_unpack_field_list(&tokens, &mut cursor, operation, "fields", true)?;
        if fields
            .iter()
            .any(|field| matches!(field, PipelineField::All))
        {
            fields.clear();
        }
    }

    let mut preserve_keys = Vec::new();
    if allow_preserve_keys
        && tokens
            .get(cursor)
            .is_some_and(|token| token.eq_ignore_ascii_case("preserve_keys"))
    {
        cursor += 1;
        preserve_keys =
            parse_unpack_field_list(&tokens, &mut cursor, operation, "preserve_keys", false)?;
    }

    let mut result_prefix = String::new();
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("result_prefix"))
    {
        cursor += 1;
        let token = tokens.get(cursor).ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL {operation} result_prefix requires a prefix"
            ))
        })?;
        if matches!(token.as_str(), "(" | ")" | ",") {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {operation} result_prefix requires a prefix"
            )));
        }
        result_prefix = quoted_value(token)?.unwrap_or_else(|| token.clone());
        cursor += 1;
    }

    let mut keep_original_fields = false;
    let mut skip_empty_results = false;
    if let Some(modifier) = tokens.get(cursor) {
        if modifier.eq_ignore_ascii_case("keep_original_fields") {
            keep_original_fields = true;
            cursor += 1;
        } else if modifier.eq_ignore_ascii_case("skip_empty_results") {
            skip_empty_results = true;
            cursor += 1;
        }
    }
    if let Some(token) = tokens.get(cursor) {
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL {operation} token {token:?}"
        )));
    }

    Ok(ParsedUnpackSpec {
        source,
        fields,
        preserve_keys,
        result_prefix,
        keep_original_fields,
        skip_empty_results,
        condition,
    })
}

fn parse_unpack_field_list(
    tokens: &[String],
    cursor: &mut usize,
    operation: &str,
    clause: &str,
    allow_wildcards: bool,
) -> Result<Vec<PipelineField>, LogsqlError> {
    if tokens.get(*cursor).is_none_or(|token| token != "(") {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} {clause} requires parenthesized fields"
        )));
    }
    *cursor += 1;
    let mut fields = Vec::new();
    loop {
        match tokens.get(*cursor).map(String::as_str) {
            Some(")") if fields.is_empty() && clause == "fields" => {
                *cursor += 1;
                return Ok(fields);
            }
            Some(")") => {
                *cursor += 1;
                return Ok(fields);
            }
            Some(",") | None => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} {clause} requires a field after each comma"
                )));
            }
            Some(token) => {
                let field = parse_delete_field(token)?;
                if !allow_wildcards && !matches!(field, PipelineField::Exact { .. }) {
                    return Err(LogsqlError::malformed(format!(
                        "LogsQL {operation} preserve_keys requires exact fields"
                    )));
                }
                fields.push(field);
                *cursor += 1;
                match tokens.get(*cursor).map(String::as_str) {
                    Some(")") => {
                        *cursor += 1;
                        return Ok(fields);
                    }
                    Some(",") => {
                        *cursor += 1;
                        if tokens.get(*cursor).is_some_and(|token| token == ")") {
                            *cursor += 1;
                            return Ok(fields);
                        }
                    }
                    Some(token) => {
                        return Err(LogsqlError::malformed(format!(
                            "LogsQL {operation} {clause} requires commas, not {token:?}"
                        )));
                    }
                    None => {
                        return Err(LogsqlError::malformed(format!(
                            "unterminated LogsQL {operation} {clause} list"
                        )));
                    }
                }
            }
        }
    }
}

fn parse_first_sort_fields(
    tokens: &[String],
    cursor: &mut usize,
    operation: &str,
) -> Result<Vec<PipelineSortField>, LogsqlError> {
    if tokens.get(*cursor).is_none_or(|token| token != "(") {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} by requires parenthesized fields"
        )));
    }
    *cursor += 1;
    let mut fields = Vec::new();
    loop {
        match tokens.get(*cursor).map(String::as_str) {
            Some(")") => {
                *cursor += 1;
                return Ok(fields);
            }
            Some(",") | None => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} by requires a field after each comma"
                )))
            }
            Some(token) => {
                let field = parse_first_exact_field(token, "sort", operation)?;
                *cursor += 1;
                let descending = match tokens.get(*cursor).map(String::as_str) {
                    Some(direction) if direction.eq_ignore_ascii_case("desc") => {
                        *cursor += 1;
                        true
                    }
                    Some(direction) if direction.eq_ignore_ascii_case("asc") => {
                        *cursor += 1;
                        false
                    }
                    _ => false,
                };
                fields.push(PipelineSortField { field, descending });
                match tokens.get(*cursor).map(String::as_str) {
                    Some(")") => {
                        *cursor += 1;
                        return Ok(fields);
                    }
                    Some(",") => {
                        *cursor += 1;
                        if tokens.get(*cursor).is_some_and(|token| token == ")") {
                            *cursor += 1;
                            return Ok(fields);
                        }
                    }
                    Some(token) => {
                        return Err(LogsqlError::malformed(format!(
                            "unexpected LogsQL {operation} by token {token:?}; expected ',' or ')'"
                        )))
                    }
                    None => {
                        return Err(LogsqlError::malformed(format!(
                            "unterminated LogsQL {operation} by fields"
                        )))
                    }
                }
            }
        }
    }
}

fn parse_first_fields(
    tokens: &[String],
    cursor: &mut usize,
    clause: &str,
    operation: &str,
) -> Result<Vec<PipelineField>, LogsqlError> {
    if tokens.get(*cursor).is_none_or(|token| token != "(") {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {operation} {clause} requires parenthesized fields"
        )));
    }
    *cursor += 1;
    let mut fields = Vec::new();
    loop {
        match tokens.get(*cursor).map(String::as_str) {
            Some(")") => {
                *cursor += 1;
                return Ok(fields);
            }
            Some(",") | None => {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {operation} {clause} requires a field after each comma"
                )))
            }
            Some(token) => {
                fields.push(parse_first_exact_field(token, clause, operation)?);
                *cursor += 1;
                match tokens.get(*cursor).map(String::as_str) {
                    Some(")") => {
                        *cursor += 1;
                        return Ok(fields);
                    }
                    Some(",") => {
                        *cursor += 1;
                        if tokens.get(*cursor).is_some_and(|token| token == ")") {
                            *cursor += 1;
                            return Ok(fields);
                        }
                    }
                    Some(token) => {
                        return Err(LogsqlError::malformed(format!(
                            "unexpected LogsQL {operation} {clause} token {token:?}; expected ',' or ')'"
                        )))
                    }
                    None => {
                        return Err(LogsqlError::malformed(format!(
                            "unterminated LogsQL {operation} {clause} fields"
                        )))
                    }
                }
            }
        }
    }
}

fn parse_first_exact_field(
    value: &str,
    clause: &str,
    operation: &str,
) -> Result<PipelineField, LogsqlError> {
    match parse_pipeline_field(value, false)? {
        field @ PipelineField::Exact { .. } => Ok(field),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(format!(
            "LogsQL {operation} {clause} requires an exact field"
        ))),
    }
}

fn parse_pipeline_field(value: &str, allow_wildcard: bool) -> Result<PipelineField, LogsqlError> {
    let value = strip_optional_field_parentheses(value)?;
    if allow_wildcard && value == "*" {
        return Ok(PipelineField::All);
    }
    if allow_wildcard && !matches!(value.chars().next(), Some('"' | '\'' | '`')) {
        if let Some(prefix) = value.strip_suffix('*') {
            if prefix.is_empty() || prefix.contains('*') {
                return Err(LogsqlError::malformed(format!(
                    "invalid LogsQL field prefix {value:?}"
                )));
            }
            return Ok(PipelineField::Prefix {
                prefix: prefix.to_owned(),
            });
        }
    }
    if value.contains('*') && !matches!(value.chars().next(), Some('"' | '\'' | '`')) {
        return Err(LogsqlError::malformed(format!(
            "wildcards are not allowed in LogsQL field {value:?}"
        )));
    }
    let path = parse_field_path(value)?;
    let name = if path.len() == 1 {
        path[0].clone()
    } else {
        path.join(".")
    };
    Ok(PipelineField::Exact { path, name })
}

fn pipeline_field_name(field: &PipelineField) -> Result<String, LogsqlError> {
    match field {
        PipelineField::Exact { name, .. } => Ok(name.clone()),
        PipelineField::Prefix { .. } | PipelineField::All => Err(LogsqlError::malformed(
            "LogsQL result names cannot contain wildcards",
        )),
    }
}

fn strip_optional_field_parentheses(value: &str) -> Result<&str, LogsqlError> {
    let value = value.trim();
    if let Some(inner) = value.strip_prefix('(') {
        let inner = inner.strip_suffix(')').ok_or_else(|| {
            LogsqlError::malformed("unterminated parenthesized LogsQL field name")
        })?;
        if inner.trim().is_empty() || split_top_level(inner, ',')?.len() != 1 {
            return Err(LogsqlError::malformed(
                "parenthesized LogsQL field name must contain exactly one field",
            ));
        }
        Ok(inner.trim())
    } else {
        Ok(value)
    }
}

fn matching_parenthesis(value: &str, open: usize) -> Result<usize, LogsqlError> {
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    for (relative, character) in value[open..].char_indices() {
        let index = open + relative;
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' => depth += 1,
            ')' => {
                depth = depth.checked_sub(1).ok_or_else(|| {
                    LogsqlError::malformed("unmatched LogsQL stats closing parenthesis")
                })?;
                if depth == 0 {
                    return Ok(index);
                }
            }
            _ => {}
        }
    }
    Err(LogsqlError::malformed("unterminated LogsQL stats function"))
}

fn pipeline_words(value: &str) -> Result<Vec<String>, LogsqlError> {
    split_top_level(value, ' ')
}

fn split_top_level(value: &str, delimiter: char) -> Result<Vec<String>, LogsqlError> {
    let mut output = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut parentheses = 0usize;
    let mut brackets = 0usize;
    for character in value.chars() {
        if let Some(quote_delimiter) = quote {
            current.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' && quote_delimiter != '`' {
                escaped = true;
            } else if character == quote_delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => {
                quote = Some(character);
                current.push(character);
            }
            '(' => {
                parentheses += 1;
                current.push(character);
            }
            ')' => {
                parentheses = parentheses.checked_sub(1).ok_or_else(|| {
                    LogsqlError::malformed("unmatched LogsQL closing parenthesis")
                })?;
                current.push(character);
            }
            '[' => {
                brackets += 1;
                current.push(character);
            }
            ']' => {
                brackets = brackets
                    .checked_sub(1)
                    .ok_or_else(|| LogsqlError::malformed("unmatched LogsQL closing bracket"))?;
                current.push(character);
            }
            _ if character == delimiter && parentheses == 0 && brackets == 0 => {
                if delimiter == ' ' {
                    if !current.trim().is_empty() {
                        output.push(current.trim().to_owned());
                        current.clear();
                    }
                } else {
                    output.push(current.trim().to_owned());
                    current.clear();
                }
            }
            _ => current.push(character),
        }
    }
    if quote.is_some() || parentheses != 0 || brackets != 0 {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL pipeline expression",
        ));
    }
    if !current.trim().is_empty() || delimiter != ' ' {
        output.push(current.trim().to_owned());
    }
    if output.iter().any(String::is_empty) {
        return Err(LogsqlError::malformed(
            "empty item in LogsQL pipeline expression",
        ));
    }
    Ok(output)
}

fn contains_top_level(value: &str, needle: char) -> Result<bool, LogsqlError> {
    let mut quote = None;
    let mut escaped = false;
    let mut groups = 0usize;
    for character in value.chars() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' | '[' => groups = groups.saturating_add(1),
            ')' | ']' => {
                groups = groups
                    .checked_sub(1)
                    .ok_or_else(|| LogsqlError::malformed("unmatched LogsQL closing group"))?
            }
            _ if character == needle && groups == 0 => return Ok(true),
            _ => {}
        }
    }
    if quote.is_some() || groups != 0 {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL function expression",
        ));
    }
    Ok(false)
}

#[derive(Clone, Debug)]
pub(crate) struct StatsExpression {
    pub kind: StatsKind,
    pub fields: Vec<PipelineField>,
    pub alias: String,
    pub limit: Option<usize>,
    pub quantile: Option<f64>,
    pub sort_fields: Vec<PipelineSortField>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RunningStatsExpression {
    pub kind: RunningStatsKind,
    pub fields: Vec<PipelineField>,
    pub alias: PipelineField,
    pub alias_name: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RunningStatsSpec {
    pub mode: RunningStatsMode,
    pub group_by: Vec<PipelineField>,
    pub expressions: Vec<RunningStatsExpression>,
}

/// `stats [by (fields...)] fn(), ...` — grouped aggregation. An empty
/// `group_by` is the classic whole-result stats row; with groups, one
/// output row per distinct group-value tuple carrying the group fields
/// plus every aggregate.
#[derive(Clone, Debug)]
pub(crate) struct StatsSpec {
    pub group_by: Vec<PipelineField>,
    pub expressions: Vec<StatsExpression>,
}

impl StatsSpec {
    pub(crate) fn ungrouped(expressions: Vec<StatsExpression>) -> Self {
        Self {
            group_by: Vec::new(),
            expressions,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PipelineSortField {
    pub field: PipelineField,
    pub descending: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FirstSpec {
    pub limit: usize,
    pub by_fields: Vec<PipelineSortField>,
    pub partition_by: Vec<PipelineField>,
    pub rank_field: Option<PipelineField>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TopSpec {
    pub limit: usize,
    pub by_fields: Vec<PipelineField>,
    pub hits_field: String,
    pub rank_field: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct UniqSpec {
    pub by_fields: Vec<PipelineField>,
    pub filter: Option<String>,
    pub hits_field: Option<String>,
    /// Zero and absence both mean unbounded at the language layer. The hard
    /// API result/state limits still apply.
    pub limit: Option<usize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FacetsSpec {
    pub limit: usize,
    pub max_values_per_field: usize,
    pub max_value_len: usize,
    pub keep_const_fields: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CoalesceSpec {
    pub sources: Vec<PipelineField>,
    pub destination: PipelineField,
    pub default_value: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CopySpec {
    pub pairs: Vec<(PipelineField, PipelineField)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RenameSpec {
    pub pairs: Vec<(PipelineField, PipelineField)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FormatField {
    pub name: String,
    pub path: Vec<String>,
    pub option: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FormatStep {
    pub prefix: String,
    pub field: Option<FormatField>,
}

#[derive(Clone, Debug)]
pub(crate) struct FormatSpec {
    pub pattern: String,
    pub steps: Vec<FormatStep>,
    pub destination: PipelineField,
    pub keep_original_fields: bool,
    pub skip_empty_results: bool,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MathBinaryOperator {
    Power,
    Multiply,
    Divide,
    Modulo,
    Add,
    Subtract,
    BitAnd,
    BitXor,
    BitOr,
    Default,
}

impl MathBinaryOperator {
    fn precedence(self) -> u8 {
        match self {
            Self::Power => 7,
            Self::Multiply | Self::Divide | Self::Modulo => 6,
            Self::Add | Self::Subtract => 5,
            Self::BitAnd => 4,
            Self::BitXor => 3,
            Self::BitOr => 2,
            Self::Default => 1,
        }
    }

    fn token(self) -> &'static str {
        match self {
            Self::Power => "^",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Modulo => "%",
            Self::Add => "+",
            Self::Subtract => "-",
            Self::BitAnd => "&",
            Self::BitXor => "xor",
            Self::BitOr => "or",
            Self::Default => "default",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MathFunction {
    Abs,
    Ceil,
    Exp,
    Floor,
    Ln,
    Max,
    Min,
    Now,
    Rand,
    Round,
}

impl MathFunction {
    fn name(self) -> &'static str {
        match self {
            Self::Abs => "abs",
            Self::Ceil => "ceil",
            Self::Exp => "exp",
            Self::Floor => "floor",
            Self::Ln => "ln",
            Self::Max => "max",
            Self::Min => "min",
            Self::Now => "now",
            Self::Rand => "rand",
            Self::Round => "round",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum MathExpression {
    Constant {
        value: f64,
        source: String,
    },
    Field {
        path: Vec<String>,
        name: String,
    },
    UnaryMinus(Box<MathExpression>),
    Binary {
        operator: MathBinaryOperator,
        left: Box<MathExpression>,
        right: Box<MathExpression>,
    },
    Function {
        function: MathFunction,
        arguments: Vec<MathExpression>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct MathEntry {
    pub expression: MathExpression,
    pub destination: PipelineField,
}

#[derive(Clone, Debug)]
pub(crate) struct MathSpec {
    pub entries: Vec<MathEntry>,
}

#[derive(Clone, Debug)]
pub(crate) struct UnaryFieldSpec {
    pub source: PipelineField,
    pub destination: PipelineField,
}

#[derive(Clone, Debug)]
pub(crate) struct CollapseNumsSpec {
    pub field: PipelineField,
    pub prettify: bool,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) struct ReplaceSpec {
    pub old_substring: String,
    pub new_substring: String,
    pub field: PipelineField,
    /// Zero means unbounded at the language layer. API work and response
    /// limits remain authoritative.
    pub limit: u64,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) enum RegexpReplacementStep {
    Literal(String),
    CaptureIndex(usize),
    CaptureName(String),
}

#[derive(Clone, Debug)]
pub(crate) struct ReplaceRegexpSpec {
    pub regex: Regex,
    pub replacement: Vec<RegexpReplacementStep>,
    pub field: PipelineField,
    /// Zero means unbounded at the language layer. API work and response
    /// limits remain authoritative.
    pub limit: u64,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) struct ExtractSpec {
    pub pattern: String,
    pub steps: Vec<FormatStep>,
    pub source: PipelineField,
    pub keep_original_fields: bool,
    pub skip_empty_results: bool,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) struct ExtractRegexpCapture {
    pub index: usize,
    pub field: PipelineField,
}

#[derive(Clone, Debug)]
pub(crate) struct ExtractRegexpSpec {
    pub regex: Regex,
    pub captures: Vec<ExtractRegexpCapture>,
    pub source: PipelineField,
    pub keep_original_fields: bool,
    pub skip_empty_results: bool,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PackJsonSpec {
    pub fields: Vec<PipelineField>,
    pub destination: PipelineField,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PackLogfmtSpec {
    pub fields: Vec<PipelineField>,
    pub destination: PipelineField,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SplitSpec {
    pub separator: String,
    pub source: PipelineField,
    pub destination: PipelineField,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JsonArrayConcatSpec {
    pub delimiter: String,
    pub source: PipelineField,
    pub destination: PipelineField,
}

#[derive(Clone, Debug)]
pub(crate) struct UnrollSpec {
    pub fields: Vec<PipelineField>,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) enum QueryRowsSource {
    Query(Box<LogsqlPlan>),
    Rows(Vec<Value>),
}

#[derive(Clone, Debug)]
pub(crate) struct JoinSpec {
    pub fields: Vec<PipelineField>,
    pub source: QueryRowsSource,
    pub inner: bool,
    pub prefix: String,
}

#[derive(Clone, Debug)]
pub(crate) struct UnionSpec {
    pub source: QueryRowsSource,
}

#[derive(Clone, Debug)]
pub(crate) struct UnpackJsonSpec {
    pub source: PipelineField,
    pub fields: Vec<PipelineField>,
    pub preserve_keys: Vec<PipelineField>,
    pub result_prefix: String,
    pub keep_original_fields: bool,
    pub skip_empty_results: bool,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) struct UnpackLogfmtSpec {
    pub source: PipelineField,
    pub fields: Vec<PipelineField>,
    pub result_prefix: String,
    pub keep_original_fields: bool,
    pub skip_empty_results: bool,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) struct UnpackSyslogSpec {
    pub source: PipelineField,
    pub offset_seconds: Option<i64>,
    pub result_prefix: String,
    pub keep_original_fields: bool,
    pub condition: Option<LogPredicate>,
    pub current_year: i32,
    pub query_now_seconds: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct UnpackWordsSpec {
    pub source: PipelineField,
    pub destination: PipelineField,
    pub drop_duplicates: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TimeAddSpec {
    pub offset_ns: i64,
    pub field: PipelineField,
}

#[derive(Clone, Debug)]
pub(crate) struct SetStreamFieldsSpec {
    pub fields: Vec<PipelineField>,
    pub condition: Option<LogPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) enum PipelineOp {
    SortTime {
        descending: bool,
    },
    SortFields {
        fields: Vec<PipelineSortField>,
        descending: bool,
    },
    Offset(usize),
    Limit(usize),
    Sample(u64),
    FieldValues {
        field: PipelineField,
        filter: Option<String>,
        limit: Option<usize>,
    },
    FieldNames {
        filter: Option<String>,
        result_name: String,
    },
    Project(Vec<PipelineField>),
    Delete(Vec<PipelineField>),
    Filter(LogPredicate),
    Stats(StatsSpec),
    RunningStats(RunningStatsSpec),
    QueryStats,
    First(FirstSpec),
    Last(FirstSpec),
    Top(TopSpec),
    Uniq(UniqSpec),
    Facets(FacetsSpec),
    Coalesce(CoalesceSpec),
    Copy(CopySpec),
    Rename(RenameSpec),
    Format(FormatSpec),
    Math(MathSpec),
    Len(UnaryFieldSpec),
    Hash(UnaryFieldSpec),
    CollapseNums(CollapseNumsSpec),
    Decolorize(PipelineField),
    Split(SplitSpec),
    JsonArrayConcat(JsonArrayConcatSpec),
    JsonArrayLen(UnaryFieldSpec),
    Unroll(UnrollSpec),
    Join(JoinSpec),
    Union(UnionSpec),
    DropEmptyFields,
    Replace(ReplaceSpec),
    ReplaceRegexp(ReplaceRegexpSpec),
    Extract(ExtractSpec),
    ExtractRegexp(ExtractRegexpSpec),
    PackJson(PackJsonSpec),
    PackLogfmt(PackLogfmtSpec),
    UnpackJson(UnpackJsonSpec),
    UnpackLogfmt(UnpackLogfmtSpec),
    UnpackSyslog(UnpackSyslogSpec),
    UnpackWords(UnpackWordsSpec),
    TimeAdd(TimeAddSpec),
    /// Internal query-option operation. This is not user pipeline syntax and
    /// does not consume pipeline state; it shifts the storage-owned `_time`
    /// value before observable downstream pipes.
    QueryTimeOffset(i64),
    GenerateSequence(u64),
    SetStreamFields(SetStreamFieldsSpec),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogsqlErrorKind {
    Malformed,
    Unsupported,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogsqlError {
    pub kind: LogsqlErrorKind,
    pub message: String,
}

impl LogsqlError {
    fn malformed(message: impl Into<String>) -> Self {
        Self {
            kind: LogsqlErrorKind::Malformed,
            message: message.into(),
        }
    }

    fn unsupported(message: impl Into<String>) -> Self {
        Self {
            kind: LogsqlErrorKind::Unsupported,
            message: message.into(),
        }
    }
}

impl fmt::Display for LogsqlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for LogsqlError {}

pub fn parse(query: &str, timestamp_unit: TimestampUnit) -> Result<LogsqlPlan, LogsqlError> {
    parse_at(query, timestamp_unit, now(timestamp_unit))
}

/// Parse with one request-owned evaluation instant.
///
/// This is public so embedded users and deterministic semantic tests can use
/// the same planner as the HTTP route without substituting another parser.
pub fn parse_at(
    query: &str,
    timestamp_unit: TimestampUnit,
    query_now: i64,
) -> Result<LogsqlPlan, LogsqlError> {
    let mut context = ParseContext {
        timestamp_unit,
        query_now,
        inherited_time_offset_ns: 0,
        inherited_global_filter: None,
        query_backed_depth: 0,
        query_backed_lists: 0,
        common_case_values: 0,
        common_case_state_bytes: 0,
    };
    parse_with_context(query, &mut context)
}

/// The live-tail filter parser: one filter expression, no pipelines, the
/// COMPLETE predicate retained (the logical path only copies pushdown
/// conjuncts into the spec; tail matching needs the whole expression).
pub(crate) fn parse_tail_filter(
    query: &str,
    timestamp_unit: TimestampUnit,
) -> Result<LogPredicate, LogsqlError> {
    let mut context = ParseContext {
        timestamp_unit,
        query_now: now(timestamp_unit),
        inherited_time_offset_ns: 0,
        inherited_global_filter: None,
        query_backed_depth: 0,
        query_backed_lists: 0,
        common_case_values: 0,
        common_case_state_bytes: 0,
    };
    parse_global_filter_value(query, &mut context)
}

fn parse_with_context(query: &str, context: &mut ParseContext) -> Result<LogsqlPlan, LogsqlError> {
    parse_with_context_mode(query, context, ParseMode::Query)
}

fn parse_with_context_mode(
    query: &str,
    context: &mut ParseContext,
    mode: ParseMode,
) -> Result<LogsqlPlan, LogsqlError> {
    let inherited_time_offset_ns = context.inherited_time_offset_ns;
    let inherited_global_filter = context.inherited_global_filter.clone();
    let result = parse_with_scoped_context(query, context, mode);
    context.inherited_time_offset_ns = inherited_time_offset_ns;
    context.inherited_global_filter = inherited_global_filter;
    result
}

fn parse_global_filter_value(
    source: &str,
    context: &mut ParseContext,
) -> Result<LogPredicate, LogsqlError> {
    let plan = parse_with_context_mode(source, context, ParseMode::GlobalFilterValue)?;
    if plan.output != LogsqlOutput::Rows || !plan.pipeline.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL global_filter cannot contain top-level pipelines",
        ));
    }
    Ok(plan.spec.predicate.unwrap_or(LogPredicate::True))
}

fn parse_with_scoped_context(
    query: &str,
    context: &mut ParseContext,
    mode: ParseMode,
) -> Result<LogsqlPlan, LogsqlError> {
    let timestamp_unit = context.timestamp_unit;
    let query_now = context.query_now;
    let prepared_query = prepare_query_layout(query)?;
    let prepared_query = prepared_query.as_ref();
    reject_deferred_query_parallelism_options(prepared_query)?;
    let options = parse_leading_query_options(prepared_query)?;
    let mut explicit_global_filter = None;
    for source in &options.global_filters {
        // Sibling options are not installed while the global-filter value is
        // parsed. It sees the parent scope, while its own nested query options
        // remain fully functional.
        explicit_global_filter = Some(parse_global_filter_value(source, context)?);
    }
    if options.allow_partial_response == Some(true) {
        return Err(partial_response_deferred_error());
    }
    let global_filter = explicit_global_filter.or_else(|| context.inherited_global_filter.clone());
    let time_offset_ns = options
        .time_offset_ns
        .unwrap_or(context.inherited_time_offset_ns);
    context.inherited_time_offset_ns = time_offset_ns;
    context.inherited_global_filter = global_filter.clone();
    let query = options.body;
    if mode == ParseMode::GlobalFilterValue && pipeline_segments(query)?.len() != 1 {
        return Err(LogsqlError::malformed(
            "LogsQL global_filter cannot contain top-level pipelines",
        ));
    }
    reject_deferred_stream_context_pipe(query)?;
    reject_deferred_stream_selectors(query)?;
    reject_deferred_stream_id_filters(query)?;
    let mut spec = QuerySpec {
        limit: 100,
        descending: true,
        ..QuerySpec::default()
    };
    let mut output = LogsqlOutput::Rows;
    let mut limit_explicit = false;
    let mut pipeline_stage = 0u8;
    let mut pipeline = Vec::new();
    let mut has_session_thirteen_pipeline = false;
    let mut has_outer_limit = false;
    let mut segments = pipeline_segments(query)?.into_iter();
    let base = segments.next().unwrap_or_default().trim();
    if base.is_empty() {
        return Err(LogsqlError::malformed("LogsQL query is empty"));
    }
    let logical_tokens = lex_logical_tokens(base)?;
    let use_logical_parser = mode == ParseMode::GlobalFilterValue
        || logical_tokens.iter().any(|token| {
            matches!(
                token,
                LogicalToken::And
                    | LogicalToken::Or
                    | LogicalToken::Not
                    | LogicalToken::FieldGroup(_)
            )
        })
        || matches!(logical_tokens.first(), Some(LogicalToken::LeftParen));
    if use_logical_parser {
        let expression = LogicalParser::new(logical_tokens).parse()?;
        let predicate = compile_logical_expression(&expression, None, context)?;
        apply_safe_logical_pushdowns(&predicate, &mut spec)?;
        spec.predicate = Some(predicate);
    } else {
        for term in logsql_terms(base)? {
            match term {
                LogsqlTerm::Token(token) if token == "*" => {}
                LogsqlTerm::Token(token)
                    if token.starts_with("level:")
                        && uses_legacy_exact_syntax(&token, "level:") =>
                {
                    let level = required_logsql_value(&token, "level:")?;
                    if !matches!(
                        level.as_str(),
                        "debug"
                            | "info"
                            | "notice"
                            | "warning"
                            | "error"
                            | "critical"
                            | "alert"
                            | "emergency"
                    ) {
                        return Err(LogsqlError::malformed(format!(
                            "unsupported LogsQL level {level:?}"
                        )));
                    }
                    push_level(&mut spec, level)?;
                }
                LogsqlTerm::Token(token)
                    if token.starts_with("service:")
                        && uses_legacy_exact_syntax(&token, "service:") =>
                {
                    let service = required_logsql_value(&token, "service:")?;
                    push_metadata_eq(&mut spec, "service", service);
                }
                LogsqlTerm::Token(token) if token.starts_with("_time:") => {
                    let window = required_logsql_value(&token, "_time:")?;
                    if let Some(predicate) = parse_repeating_time_range_filter(&window)? {
                        append_predicate(&mut spec, predicate);
                    } else {
                        apply_time_filter(&mut spec, &window, timestamp_unit, query_now)?;
                    }
                }
                LogsqlTerm::Message(message) if spec.message_phrase.is_none() => {
                    spec.message_phrase = Some(message);
                }
                LogsqlTerm::Message(_) => {
                    return Err(LogsqlError::unsupported(
                        "multiple LogsQL message terms are not supported",
                    ))
                }
                LogsqlTerm::Token(token) if metadata_operator(&token).is_some() => {
                    apply_metadata_filter(&mut spec, &token, context)?;
                }
                LogsqlTerm::Token(token) => {
                    if matches!(token.to_ascii_uppercase().as_str(), "AND" | "OR" | "NOT") {
                        return Err(LogsqlError::unsupported(format!(
                            "LogsQL logical operator {token:?} is not implemented yet"
                        )));
                    }
                    if let Some(exact) = parse_exact_filter(&token)? {
                        append_predicate(&mut spec, exact.predicate(LogField::Message));
                        continue;
                    }
                    if let Some(predicate) =
                        parse_common_case_filter(&token, LogField::Message, context)?
                    {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(exact) = parse_multi_exact_filter(&token, context)? {
                        append_predicate(&mut spec, exact.predicate(LogField::Message));
                        continue;
                    }
                    if let Some(predicate) =
                        parse_contains_filter(&token, LogField::Message, context)?
                    {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) = parse_sequence_filter(&token, LogField::Message)? {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) =
                        parse_json_array_contains_any_filter(&token, LogField::Message)?
                    {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) = parse_ipv4_range_filter(&token, LogField::Message)? {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) = parse_ipv6_range_filter(&token, LogField::Message)? {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) = parse_string_range_filter(&token, LogField::Message)? {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) = parse_len_range_filter(&token, LogField::Message)? {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) =
                        parse_field_comparison_filter(&token, LogField::Message)?
                    {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(predicate) = parse_case_insensitive_filter(&token)? {
                        append_predicate(&mut spec, predicate);
                        continue;
                    }
                    if let Some(matcher) = parse_pattern_match_filter(&token)? {
                        append_predicate(
                            &mut spec,
                            LogPredicate::PatternMatch {
                                field: LogField::Message,
                                matcher,
                            },
                        );
                        continue;
                    }
                    if let Some(regex) = parse_regexp_filter(&token)? {
                        append_predicate(
                            &mut spec,
                            LogPredicate::Regex {
                                field: LogField::Message,
                                regex,
                            },
                        );
                        continue;
                    }
                    if let Some(value) = parse_substring_filter(&token)? {
                        append_predicate(
                            &mut spec,
                            LogPredicate::Substring {
                                field: LogField::Message,
                                value,
                                case_insensitive: false,
                            },
                        );
                        continue;
                    }
                    if let Some((value, phrase)) = parse_prefix_filter(&token)? {
                        append_predicate(
                            &mut spec,
                            LogPredicate::Prefix {
                                field: LogField::Message,
                                value,
                                phrase,
                                case_insensitive: false,
                            },
                        );
                        continue;
                    }
                    if token.is_empty() || !token.chars().all(logsql_word_char) {
                        return Err(LogsqlError::unsupported(format!(
                            "unsupported LogsQL term {token:?}"
                        )));
                    }
                    append_predicate(
                        &mut spec,
                        LogPredicate::Word {
                            field: LogField::Message,
                            value: token,
                            case_insensitive: false,
                        },
                    );
                }
            }
        }
    }
    for segment in segments {
        let segment = segment.trim();
        let words: Vec<&str> = segment.split_whitespace().collect();
        if output == LogsqlOutput::Count
            && pipeline_stage == 4
            && matches!(words.first(), Some(&("limit" | "head" | "offset" | "skip")))
        {
            // Pagination now consumes the aggregate row. Retain the count
            // operation in the pipeline so storage counts its complete input,
            // and only then applies pagination to the one-row result.
            has_session_thirteen_pipeline = true;
            pipeline_stage = 0;
        }
        match words.as_slice() {
            [command @ ("limit" | "head")] => {
                advance_pipeline(&mut pipeline_stage, 3, command)?;
                spec.limit = 10;
                limit_explicit = true;
                has_outer_limit = true;
                pipeline.push(PipelineOp::Limit(10));
            }
            [command @ ("limit" | "head"), value] => {
                advance_pipeline(&mut pipeline_stage, 3, command)?;
                spec.limit = parse_pipeline_usize(command, value)?;
                limit_explicit = true;
                has_outer_limit = true;
                pipeline.push(PipelineOp::Limit(spec.limit));
            }
            [command @ ("offset" | "skip"), value] => {
                advance_pipeline(&mut pipeline_stage, 2, command)?;
                spec.offset = parse_pipeline_usize(command, value)?;
                pipeline.push(PipelineOp::Offset(spec.offset));
            }
            _ if is_sort_pipe(segment) => {
                let sort = parse_sort_pipe(segment)?;
                if let PipelineOp::SortTime { descending } = &sort {
                    if !has_session_thirteen_pipeline && output == LogsqlOutput::Rows {
                        advance_pipeline(&mut pipeline_stage, 1, "sort")?;
                        spec.descending = *descending;
                    } else {
                        pipeline_stage = 1;
                        has_session_thirteen_pipeline = true;
                    }
                } else {
                    // General sorting consumes the current pipeline rows,
                    // including aggregate output or an earlier limited set.
                    pipeline_stage = 1;
                    has_session_thirteen_pipeline = true;
                }
                pipeline.push(sort);
            }
            ["stats", function @ ("count(*)" | "count()")] if output == LogsqlOutput::Rows => {
                has_session_thirteen_pipeline |= advance_count_pipeline(&mut pipeline_stage);
                let _ = function;
                output = LogsqlOutput::Count;
                pipeline.push(PipelineOp::Stats(StatsSpec::ungrouped(vec![
                    StatsExpression {
                        kind: StatsKind::Count,
                        fields: vec![PipelineField::All],
                        alias: "total".into(),
                        limit: None,
                        quantile: None,
                        sort_fields: Vec::new(),
                    },
                ])));
            }
            ["stats", function @ ("count(*)" | "count()"), "as", "total"]
            | ["stats", function @ ("count(*)" | "count()"), "total"]
                if output == LogsqlOutput::Rows =>
            {
                has_session_thirteen_pipeline |= advance_count_pipeline(&mut pipeline_stage);
                let _ = function;
                output = LogsqlOutput::Count;
                pipeline.push(PipelineOp::Stats(StatsSpec::ungrouped(vec![
                    StatsExpression {
                        kind: StatsKind::Count,
                        fields: vec![PipelineField::All],
                        alias: "total".into(),
                        limit: None,
                        quantile: None,
                        sort_fields: Vec::new(),
                    },
                ])));
            }
            _ if segment.starts_with("field_values ") => {
                pipeline.push(parse_field_values_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if segment == "field_names" || segment.starts_with("field_names ") => {
                pipeline.push(parse_field_names_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if segment.starts_with("fields ") || segment.starts_with("keep ") => {
                pipeline.push(parse_project_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_delete_pipe(segment) => {
                pipeline.push(parse_delete_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if segment.starts_with("filter ") || segment.starts_with("where ") => {
                pipeline.push(parse_filter_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_stats_pipe(segment) => {
                pipeline.push(parse_stats_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_json_values_pipe(segment) => {
                pipeline.push(parse_json_values_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_histogram_pipe(segment) => {
                pipeline.push(parse_histogram_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if words
                .first()
                .is_some_and(|word| word.eq_ignore_ascii_case("query_stats")) =>
            {
                if words.len() != 1 {
                    return Err(LogsqlError::malformed(
                        "LogsQL query_stats accepts no arguments",
                    ));
                }
                pipeline.push(PipelineOp::QueryStats);
                has_session_thirteen_pipeline = true;
            }
            _ if is_first_pipe(segment) => {
                pipeline.push(parse_first_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_last_pipe(segment) => {
                pipeline.push(parse_last_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_top_pipe(segment) => {
                pipeline.push(parse_top_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_uniq_pipe(segment) => {
                pipeline.push(parse_uniq_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_facets_pipe(segment) => {
                pipeline.push(parse_facets_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_sample_pipe(segment) => {
                pipeline.push(parse_sample_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_coalesce_pipe(segment) => {
                pipeline.push(parse_coalesce_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_copy_pipe(segment) => {
                pipeline.push(parse_copy_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_rename_pipe(segment) => {
                pipeline.push(parse_rename_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_format_pipe(segment) => {
                pipeline.push(parse_format_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_math_pipe(segment) => {
                pipeline.push(parse_math_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_len_pipe(segment) => {
                pipeline.push(parse_len_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_hash_pipe(segment) => {
                pipeline.push(parse_hash_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_collapse_nums_pipe(segment) => {
                pipeline.push(parse_collapse_nums_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_decolorize_pipe(segment) => {
                pipeline.push(parse_decolorize_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_split_pipe(segment) => {
                pipeline.push(parse_split_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_json_array_concat_pipe(segment) => {
                pipeline.push(parse_json_array_concat_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_json_array_len_pipe(segment) => {
                pipeline.push(parse_json_array_len_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_unroll_pipe(segment) => {
                pipeline.push(parse_unroll_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_join_pipe(segment) => {
                pipeline.push(parse_join_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_union_pipe(segment) => {
                pipeline.push(parse_union_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_running_stats_pipe(segment) => {
                pipeline.push(parse_running_stats_pipe(
                    segment,
                    RunningStatsMode::Running,
                )?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_total_stats_pipe(segment) => {
                pipeline.push(parse_running_stats_pipe(segment, RunningStatsMode::Total)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_time_add_pipe(segment) => {
                pipeline.push(parse_time_add_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_generate_sequence_pipe(segment) => {
                pipeline.push(parse_generate_sequence_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_set_stream_fields_pipe(segment) => {
                pipeline.push(parse_set_stream_fields_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_drop_empty_fields_pipe(segment) => {
                pipeline.push(parse_drop_empty_fields_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_replace_pipe(segment) => {
                pipeline.push(parse_replace_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_replace_regexp_pipe(segment) => {
                pipeline.push(parse_replace_regexp_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_extract_regexp_pipe(segment) => {
                pipeline.push(parse_extract_regexp_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_pack_json_pipe(segment) => {
                pipeline.push(parse_pack_json_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_pack_logfmt_pipe(segment) => {
                pipeline.push(parse_pack_logfmt_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_unpack_json_pipe(segment) => {
                pipeline.push(parse_unpack_json_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_unpack_logfmt_pipe(segment) => {
                pipeline.push(parse_unpack_logfmt_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_unpack_syslog_pipe(segment) => {
                pipeline.push(parse_unpack_syslog_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_unpack_words_pipe(segment) => {
                pipeline.push(parse_unpack_words_pipe(segment)?);
                has_session_thirteen_pipeline = true;
            }
            _ if is_extract_pipe(segment) => {
                pipeline.push(parse_extract_pipe(segment, context)?);
                has_session_thirteen_pipeline = true;
            }
            [] => return Err(LogsqlError::malformed("empty LogsQL pipeline")),
            _ => {
                return Err(LogsqlError::unsupported(format!(
                    "unsupported LogsQL pipeline {segment:?}"
                )))
            }
        }
    }
    if has_session_thirteen_pipeline {
        output = LogsqlOutput::Pipeline;
        // Pipeline execution scans a separately bounded public rowset. The
        // ordered sort/offset/limit operations above are replayed by the API
        // and must not also be applied inside the storage cursor.
        spec.limit = 0;
        spec.offset = 0;
        spec.descending = false;
    } else {
        pipeline.clear();
    }
    if let Some(last_sequence) = pipeline
        .iter()
        .rposition(|operation| matches!(operation, PipelineOp::GenerateSequence(_)))
    {
        // The upstream pipe cancels and discards its input, then generates the
        // complete sequence even when the source matched nothing. The last
        // such pipe therefore makes the base filter and every earlier pipe
        // observationally irrelevant. Drop them before query-backed
        // resolution so an ignored prefix cannot perform hidden reads.
        pipeline.drain(..last_sequence);
        spec = QuerySpec::default();
    }
    let generated_source = matches!(pipeline.first(), Some(PipelineOp::GenerateSequence(_)));
    if time_offset_ns != 0 && !generated_source {
        apply_query_time_offset(&mut spec, time_offset_ns, timestamp_unit);
        if output == LogsqlOutput::Pipeline
            && !matches!(pipeline.first(), Some(PipelineOp::QueryStats))
        {
            // VictoriaLogs merges only consecutive leading filter pipes into
            // the storage predicate after applying the query option. Those
            // filters therefore observe source time; every later pipe sees
            // the shifted result time.
            let insertion = pipeline
                .iter()
                .take_while(|operation| matches!(operation, PipelineOp::Filter(_)))
                .count();
            pipeline.insert(insertion, PipelineOp::QueryTimeOffset(time_offset_ns));
        }
    }
    if mode == ParseMode::Query && !generated_source {
        if let Some(global_filter) = global_filter {
            if !matches!(global_filter, LogPredicate::True) {
                // The declaration-time predicate is already offset in its own
                // scope. Attach it only after shifting this query's local
                // filter, then add compatible candidate pushdowns without
                // overwriting a conflicting local exact constraint.
                apply_safe_global_filter_pushdowns(&global_filter, &mut spec)?;
                prepend_predicate(&mut spec, global_filter);
            }
        }
    }
    let cardinality_owned_by_pipeline = pipeline.iter().any(|operation| {
        matches!(
            operation,
            PipelineOp::FieldValues { .. }
                | PipelineOp::FieldNames { .. }
                | PipelineOp::Stats(_)
                | PipelineOp::QueryStats
                | PipelineOp::First(_)
                | PipelineOp::Last(_)
                | PipelineOp::Top(_)
                | PipelineOp::Uniq(_)
                | PipelineOp::Facets(_)
                | PipelineOp::GenerateSequence(_)
        )
    });
    let implicit_result_limit =
        (output == LogsqlOutput::Pipeline && !has_outer_limit && !cardinality_owned_by_pipeline)
            .then_some(100);
    Ok(LogsqlPlan {
        spec,
        output,
        time_offset_ns,
        allow_partial_response: options.allow_partial_response,
        limit_explicit,
        pipeline,
        implicit_result_limit,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ParsedExactFilter {
    Exact(String),
    Prefix(String),
}

impl ParsedExactFilter {
    fn predicate(self, field: LogField) -> LogPredicate {
        match self {
            Self::Exact(value) => LogPredicate::TextualExact { field, value },
            Self::Prefix(value) => LogPredicate::ExactPrefix { field, value },
        }
    }
}

fn parse_exact_filter(token: &str) -> Result<Option<ParsedExactFilter>, LogsqlError> {
    if let Some(value) = token.strip_prefix('=') {
        if value.starts_with('=') {
            return Err(LogsqlError::malformed(
                "an unquoted LogsQL exact value cannot start with =",
            ));
        }
        return parse_exact_argument(value, "LogsQL exact filter").map(Some);
    }

    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case("exact") {
        return Ok(None);
    }
    let inner = token[open..]
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| LogsqlError::malformed("unterminated LogsQL exact() filter"))?;
    if inner.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL exact() requires exactly one value",
        ));
    }
    parse_exact_argument(inner, "LogsQL exact() filter").map(Some)
}

#[derive(Clone, Debug)]
enum ParsedMultiExactFilter {
    Values(Vec<String>),
    Noop,
    Query {
        query: Box<LogsqlPlan>,
        output_path: Vec<String>,
        cache_key: String,
    },
}

impl ParsedMultiExactFilter {
    fn predicate(self, field: LogField) -> LogPredicate {
        match self {
            Self::Values(values) => LogPredicate::TextualIn { field, values },
            Self::Noop => LogPredicate::True,
            Self::Query {
                query,
                output_path,
                cache_key,
            } => LogPredicate::QueryBackedTextualIn {
                field,
                query,
                output_path,
                cache_key,
            },
        }
    }
}

fn parse_multi_exact_filter(
    token: &str,
    context: &mut ParseContext,
) -> Result<Option<ParsedMultiExactFilter>, LogsqlError> {
    let Some(parsed) = parse_value_list(token, "in", context)? else {
        return Ok(None);
    };
    Ok(Some(match parsed {
        ParsedValueList::Values(values) => ParsedMultiExactFilter::Values(values),
        ParsedValueList::Noop => ParsedMultiExactFilter::Noop,
        ParsedValueList::Query {
            query,
            output_path,
            cache_key,
        } => ParsedMultiExactFilter::Query {
            query,
            output_path,
            cache_key,
        },
    }))
}

#[derive(Clone, Debug)]
enum ParsedValueList {
    Values(Vec<String>),
    Noop,
    Query {
        query: Box<LogsqlPlan>,
        output_path: Vec<String>,
        cache_key: String,
    },
}

fn parse_value_list(
    token: &str,
    function: &str,
    context: &mut ParseContext,
) -> Result<Option<ParsedValueList>, LogsqlError> {
    if token.eq_ignore_ascii_case(function) {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {function} filter requires parentheses"
        )));
    }
    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(function) {
        return Ok(None);
    }
    let inner = token[open..]
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| {
            LogsqlError::malformed(format!("unterminated LogsQL {function}() filter"))
        })?;
    if contains_top_level(inner, '|')? {
        let source = inner.trim();
        if source.is_empty() {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function}(subquery) is empty"
            )));
        }
        if context.query_backed_depth >= MAX_QUERY_BACKED_LIST_DEPTH {
            return Err(LogsqlError::malformed(format!(
                "LogsQL query-backed list nesting exceeds {MAX_QUERY_BACKED_LIST_DEPTH}"
            )));
        }
        if context.query_backed_lists >= MAX_QUERY_BACKED_LISTS {
            return Err(LogsqlError::malformed(format!(
                "LogsQL query contains more than {MAX_QUERY_BACKED_LISTS} query-backed lists"
            )));
        }
        context.query_backed_lists += 1;
        context.query_backed_depth += 1;
        // The plan depends on the inherited scope as well as the text: the
        // same subquery under another time_offset or global_filter must not
        // share a cache entry (#228).
        let scope = format!(
            "{}\u{0}{:?}",
            context.inherited_time_offset_ns, context.inherited_global_filter
        );
        let parsed = parse_with_context(source, context);
        context.query_backed_depth -= 1;
        let mut query = parsed.map_err(|error| match error.kind {
            LogsqlErrorKind::Unsupported => error,
            LogsqlErrorKind::Malformed => LogsqlError::malformed(format!(
                "cannot parse LogsQL {function}(subquery): {}",
                error.message
            )),
        })?;
        let output_path = finalize_query_backed_list(&mut query, function)?;
        let cache_key = format!("{}\u{0}{}\u{0}{scope}", source, output_path.join("."));
        return Ok(Some(ParsedValueList::Query {
            query: Box::new(query),
            output_path,
            cache_key,
        }));
    }

    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Some(ParsedValueList::Values(Vec::new())));
    }
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    if inner.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {function}() cannot start with an empty value"
        )));
    }

    let mut values = Vec::new();
    let mut wildcard = false;
    for argument in split_top_level(inner, ',')? {
        let argument = argument.trim();
        if argument == "*" {
            wildcard = true;
            continue;
        }
        let value = if let Some(value) = quoted_value(argument)? {
            value
        } else {
            if argument.is_empty()
                || argument.chars().any(|character| {
                    character.is_whitespace() || matches!(character, '*' | '(' | ')')
                })
            {
                return Err(LogsqlError::malformed(format!(
                    "invalid LogsQL {function}() value {argument:?}"
                )));
            }
            argument.to_owned()
        };
        values.push(value);
    }
    if wildcard {
        return Ok(Some(ParsedValueList::Noop));
    }
    values.sort_unstable();
    values.dedup();
    Ok(Some(ParsedValueList::Values(values)))
}

fn finalize_query_backed_list(
    query: &mut LogsqlPlan,
    function: &str,
) -> Result<Vec<String>, LogsqlError> {
    let (field, append_uniq) = match query.pipeline.last() {
        Some(PipelineOp::Project(fields)) => {
            let [field @ PipelineField::Exact { .. }] = fields.as_slice() else {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {function}(subquery) must end in fields/keep with one exact field"
                )));
            };
            (field.clone(), true)
        }
        Some(PipelineOp::Uniq(spec)) => {
            let [field @ PipelineField::Exact { .. }] = spec.by_fields.as_slice() else {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL {function}(subquery) must end in uniq with one exact field"
                )));
            };
            (field.clone(), false)
        }
        _ => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function}(subquery) must end in fields/keep or uniq"
            )))
        }
    };
    let PipelineField::Exact { name, .. } = &field else {
        unreachable!("query-backed list output was checked as exact")
    };
    // `uniq` emits its selected field under the field's canonical flattened
    // response name. This is also true for the `uniq` appended after
    // `fields`, so a nested source such as `context.attempt` must be read from
    // that top-level result key rather than traversed as retained JSON again.
    let output_path = vec![name.clone()];
    if append_uniq {
        query.pipeline.push(PipelineOp::Uniq(UniqSpec {
            by_fields: vec![field],
            filter: None,
            hits_field: None,
            limit: None,
        }));
    }
    // A list subquery must consume its complete bounded rowset. The regular
    // HTTP default of 100 rows is a response convenience, not query syntax.
    query.implicit_result_limit = None;
    Ok(output_path)
}

fn parse_common_case_filter(
    token: &str,
    field: LogField,
    context: &mut ParseContext,
) -> Result<Option<LogPredicate>, LogsqlError> {
    for (function, contains) in [
        ("equals_common_case", false),
        ("contains_common_case", true),
    ] {
        if token.eq_ignore_ascii_case(function) {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {function} filter requires parentheses"
            )));
        }
        let Some(open) = token.find('(') else {
            continue;
        };
        if !token[..open].eq_ignore_ascii_case(function) {
            continue;
        }
        let inner = token[open..]
            .strip_prefix('(')
            .and_then(|value| value.strip_suffix(')'))
            .ok_or_else(|| {
                LogsqlError::malformed(format!("unterminated LogsQL {function}() filter"))
            })?;
        let phrases = parse_common_case_arguments(inner, function)?;
        let values = common_case_values(&phrases, context)?;
        return Ok(Some(if contains {
            if values.iter().any(String::is_empty) {
                LogPredicate::True
            } else if values.is_empty() {
                LogPredicate::Or(Vec::new())
            } else {
                LogPredicate::TextualContainsAny { field, values }
            }
        } else {
            LogPredicate::TextualIn { field, values }
        }));
    }
    Ok(None)
}

fn parse_common_case_arguments(inner: &str, function: &str) -> Result<Vec<String>, LogsqlError> {
    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    if contains_top_level(inner, '|')? {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {function}() accepts only static phrases"
        )));
    }
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    if inner.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {function}() cannot start with an empty phrase"
        )));
    }

    let mut phrases = Vec::new();
    for argument in split_top_level(inner, ',')? {
        let argument = argument.trim();
        let phrase = if let Some(value) = quoted_value(argument)? {
            value
        } else {
            if argument.is_empty()
                || argument == "*"
                || argument.chars().any(|character| {
                    character.is_whitespace() || matches!(character, '(' | ')' | '|')
                })
            {
                return Err(LogsqlError::malformed(format!(
                    "invalid LogsQL {function}() phrase {argument:?}"
                )));
            }
            argument.to_owned()
        };
        phrases.push(phrase);
    }
    Ok(phrases)
}

fn common_case_values(
    phrases: &[String],
    context: &mut ParseContext,
) -> Result<Vec<String>, LogsqlError> {
    let mut values = BTreeSet::new();
    let mut state_bytes = 0usize;
    for phrase in phrases {
        for value in common_case_phrase_variants(phrase)? {
            if values.contains(&value) {
                continue;
            }
            let total_values = context
                .common_case_values
                .checked_add(values.len())
                .and_then(|values| values.checked_add(1))
                .ok_or_else(|| LogsqlError::malformed("LogsQL common-case value count overflow"))?;
            if total_values > MAX_COMMON_CASE_VALUES {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL common-case expansion exceeds {MAX_COMMON_CASE_VALUES} values"
                )));
            }
            let value_bytes = value
                .len()
                .checked_add(64)
                .ok_or_else(|| LogsqlError::malformed("LogsQL common-case state size overflow"))?;
            let next_state_bytes = state_bytes
                .checked_add(value_bytes)
                .ok_or_else(|| LogsqlError::malformed("LogsQL common-case state size overflow"))?;
            let total_bytes = context
                .common_case_state_bytes
                .checked_add(next_state_bytes)
                .ok_or_else(|| LogsqlError::malformed("LogsQL common-case state size overflow"))?;
            if total_bytes > MAX_COMMON_CASE_STATE_BYTES {
                return Err(LogsqlError::malformed(format!(
                    "LogsQL common-case expansion exceeds {MAX_COMMON_CASE_STATE_BYTES} state bytes"
                )));
            }
            state_bytes = next_state_bytes;
            values.insert(value);
        }
    }
    context.common_case_values += values.len();
    context.common_case_state_bytes += state_bytes;
    Ok(values.into_iter().collect())
}

fn common_case_phrase_variants(phrase: &str) -> Result<Vec<String>, LogsqlError> {
    let mut uppercase = 0usize;
    let mut whole_uppercase_bytes = 0usize;
    let mut combination_bytes = 0usize;
    for character in phrase.chars() {
        let is_uppercase = common_case_uppercase(character);
        uppercase += usize::from(is_uppercase);
        if uppercase > MAX_COMMON_CASE_UPPERCASE {
            return Err(LogsqlError::malformed(format!(
                "LogsQL common-case phrase {phrase:?} contains more than {MAX_COMMON_CASE_UPPERCASE} uppercase letters"
            )));
        }
        whole_uppercase_bytes = whole_uppercase_bytes
            .checked_add(crate::pipeline::simple_uppercase_char(character).len_utf8())
            .ok_or_else(|| LogsqlError::malformed("LogsQL common-case state size overflow"))?;
        combination_bytes = combination_bytes
            .checked_add(if is_uppercase {
                character
                    .len_utf8()
                    .max(crate::pipeline::simple_lowercase_char(character).len_utf8())
            } else {
                character.len_utf8()
            })
            .ok_or_else(|| LogsqlError::malformed("LogsQL common-case state size overflow"))?;
    }
    let combinations = 1usize << uppercase;
    let maximum_phrase_state = combination_bytes
        .checked_add(64)
        .and_then(|bytes| bytes.checked_mul(combinations))
        .and_then(|bytes| bytes.checked_add(whole_uppercase_bytes))
        .and_then(|bytes| bytes.checked_add(64))
        .ok_or_else(|| LogsqlError::malformed("LogsQL common-case state size overflow"))?;
    if maximum_phrase_state > MAX_COMMON_CASE_STATE_BYTES {
        return Err(LogsqlError::malformed(format!(
            "LogsQL common-case expansion exceeds {MAX_COMMON_CASE_STATE_BYTES} state bytes"
        )));
    }

    let mut values = BTreeSet::new();
    values.insert(crate::pipeline::format_simple_uppercase(phrase));
    for mask in 0..combinations {
        let mut value = String::with_capacity(phrase.len());
        let mut uppercase_index = 0usize;
        for character in phrase.chars() {
            if common_case_uppercase(character) {
                if mask & (1usize << uppercase_index) != 0 {
                    value.push(crate::pipeline::simple_lowercase_char(character));
                } else {
                    value.push(character);
                }
                uppercase_index += 1;
            } else {
                value.push(character);
            }
        }
        values.insert(value);
    }
    Ok(values.into_iter().collect())
}

fn common_case_uppercase(character: char) -> bool {
    static UPPERCASE: OnceLock<Regex> = OnceLock::new();
    let uppercase = UPPERCASE.get_or_init(|| {
        Regex::new(r"^\p{Lu}$").expect("Unicode uppercase-letter regex is a build-time constant")
    });
    let mut encoded = [0u8; 4];
    uppercase.is_match(character.encode_utf8(&mut encoded))
}

fn parse_contains_filter(
    token: &str,
    field: LogField,
    context: &mut ParseContext,
) -> Result<Option<LogPredicate>, LogsqlError> {
    if let Some(parsed) = parse_value_list(token, "contains_all", context)? {
        return Ok(Some(match parsed {
            ParsedValueList::Noop => LogPredicate::True,
            ParsedValueList::Values(mut values) => {
                values.retain(|value| !value.is_empty());
                if values.is_empty() {
                    LogPredicate::True
                } else {
                    LogPredicate::TextualContainsAll { field, values }
                }
            }
            ParsedValueList::Query {
                query,
                output_path,
                cache_key,
            } => LogPredicate::QueryBackedTextualContainsAll {
                field,
                query,
                output_path,
                cache_key,
            },
        }));
    }
    if let Some(parsed) = parse_value_list(token, "contains_any", context)? {
        return Ok(Some(match parsed {
            ParsedValueList::Noop => LogPredicate::True,
            ParsedValueList::Values(values) => {
                if values.iter().any(String::is_empty) {
                    LogPredicate::True
                } else if values.is_empty() {
                    LogPredicate::Or(Vec::new())
                } else {
                    LogPredicate::TextualContainsAny { field, values }
                }
            }
            ParsedValueList::Query {
                query,
                output_path,
                cache_key,
            } => LogPredicate::QueryBackedTextualContainsAny {
                field,
                query,
                output_path,
                cache_key,
            },
        }));
    }
    Ok(None)
}

fn parse_sequence_filter(
    token: &str,
    field: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "seq";

    // The bare name remains an ordinary word/exact field value upstream. It
    // becomes a sequence function only when followed by an opening parenthesis.
    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let inner = token[open..]
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| LogsqlError::malformed("unterminated LogsQL seq() filter"))?;
    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Some(LogPredicate::True));
    }
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    if inner.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL seq() cannot start with an empty value",
        ));
    }

    let mut phrases = Vec::new();
    for argument in split_top_level(inner, ',')? {
        let argument = argument.trim();
        let phrase = if let Some(value) = quoted_value(argument)? {
            value
        } else {
            if argument.is_empty()
                || argument.chars().any(|character| {
                    character.is_whitespace() || matches!(character, '*' | '(' | ')')
                })
            {
                return Err(LogsqlError::malformed(format!(
                    "invalid LogsQL seq() value {argument:?}"
                )));
            }
            argument.to_owned()
        };
        if !phrase.is_empty() {
            phrases.push(phrase);
        }
    }
    Ok(Some(if phrases.is_empty() {
        LogPredicate::True
    } else {
        LogPredicate::TextualSequence { field, phrases }
    }))
}

fn parse_json_array_contains_any_filter(
    token: &str,
    field: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "json_array_contains_any";

    // VictoriaLogs treats the bare function name as an ordinary word filter.
    // It becomes a function only when the case-insensitive name is followed by
    // an opening parenthesis.
    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let inner = token[open..]
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| {
            LogsqlError::malformed(format!("unterminated LogsQL {FUNCTION}() filter"))
        })?;
    if contains_top_level(inner, '|')? {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {FUNCTION}() accepts only a static value list"
        )));
    }

    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Some(LogPredicate::JsonArrayContainsAny {
            field,
            values: Vec::new(),
        }));
    }
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    if inner.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {FUNCTION}() cannot start with an empty value"
        )));
    }

    let mut values = Vec::new();
    for argument in split_top_level(inner, ',')? {
        let argument = argument.trim();
        let value = if let Some(value) = quoted_value(argument)? {
            value
        } else {
            if argument.is_empty()
                || argument.chars().any(|character| {
                    character.is_whitespace() || matches!(character, '*' | '(' | ')')
                })
            {
                return Err(LogsqlError::malformed(format!(
                    "invalid LogsQL {FUNCTION}() value {argument:?}"
                )));
            }
            argument.to_owned()
        };
        values.push(value);
    }
    values.sort_unstable();
    values.dedup();
    Ok(Some(LogPredicate::JsonArrayContainsAny { field, values }))
}

fn parse_ipv4_range_filter(
    token: &str,
    field: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "ipv4_range";

    // As in VictoriaLogs, the bare name is still an ordinary word. It is a
    // function only when the case-insensitive name is followed by `(`.
    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let close = matching_parenthesis(token, open)?;
    if close + 1 != token.len() {
        return Err(LogsqlError::malformed(format!(
            "unexpected text after LogsQL {FUNCTION}() filter"
        )));
    }
    let inner = token[open + 1..close].trim();
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    let arguments = if inner.is_empty() {
        Vec::new()
    } else {
        split_top_level(inner, ',')?
            .into_iter()
            .map(|argument| {
                let argument = argument.trim();
                if argument.is_empty() {
                    return Err(LogsqlError::malformed(format!(
                        "empty LogsQL {FUNCTION}() argument"
                    )));
                }
                Ok(quoted_value(argument)?.unwrap_or_else(|| argument.to_owned()))
            })
            .collect::<Result<Vec<_>, LogsqlError>>()?
    };

    let (minimum, maximum) = match arguments.as_slice() {
        [value] => parse_ipv4_or_cidr(value).ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL {FUNCTION}() requires a valid IPv4 address or CIDR, not {value:?}"
            ))
        })?,
        [minimum, maximum] => {
            let minimum = parse_ipv4_address(minimum).ok_or_else(|| {
                LogsqlError::malformed(format!(
                    "LogsQL {FUNCTION}() has invalid lower IPv4 bound {minimum:?}"
                ))
            })?;
            let maximum = parse_ipv4_address(maximum).ok_or_else(|| {
                LogsqlError::malformed(format!(
                    "LogsQL {FUNCTION}() has invalid upper IPv4 bound {maximum:?}"
                ))
            })?;
            (minimum, maximum)
        }
        _ => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {FUNCTION}() accepts one address/CIDR or two address bounds"
            )))
        }
    };
    Ok(Some(LogPredicate::Ipv4Range {
        field,
        minimum,
        maximum,
    }))
}

pub(crate) fn parse_ipv4_address(value: &str) -> Option<u32> {
    if !(7..=15).contains(&value.len()) {
        return None;
    }
    let mut address = 0u32;
    let mut count = 0usize;
    for octet in value.split('.') {
        count += 1;
        if !(1..=3).contains(&octet.len()) || !octet.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let octet = octet.parse::<u16>().ok()?;
        if octet > u16::from(u8::MAX) {
            return None;
        }
        address = (address << 8) | u32::from(octet);
    }
    (count == 4).then_some(address)
}

fn parse_ipv4_or_cidr(value: &str) -> Option<(u32, u32)> {
    let Some((address, prefix)) = value.split_once('/') else {
        let address = parse_ipv4_address(value)?;
        return Some((address, address));
    };
    if prefix.contains('/') {
        return None;
    }
    let address = parse_ipv4_address(address)?;
    let prefix = parse_ipv4_prefix(prefix)?;
    let host_mask = if prefix == 0 {
        u32::MAX
    } else {
        (1u32 << (32 - prefix)) - 1
    };
    Some((address & !host_mask, address | host_mask))
}

fn parse_ipv4_prefix(value: &str) -> Option<u32> {
    parse_ip_prefix(value, 32)
}

fn parse_ip_prefix(value: &str, maximum: u64) -> Option<u32> {
    if value.is_empty()
        || value.len() > "18_446_744_073_709_551_615".len()
        || (value.len() > 1 && value.starts_with('0'))
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'_')
    {
        return None;
    }
    let mut prefix = 0u64;
    for digit in value.bytes().filter(|byte| *byte != b'_') {
        prefix = prefix.checked_mul(10)?;
        prefix = prefix.checked_add(u64::from(digit - b'0'))?;
    }
    (prefix <= maximum).then_some(prefix as u32)
}

fn parse_ipv6_range_filter(
    token: &str,
    field: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "ipv6_range";

    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let close = matching_parenthesis(token, open)?;
    if close + 1 != token.len() {
        return Err(LogsqlError::malformed(format!(
            "unexpected text after LogsQL {FUNCTION}() filter"
        )));
    }
    let inner = token[open + 1..close].trim();
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    let arguments = if inner.is_empty() {
        Vec::new()
    } else {
        split_top_level(inner, ',')?
            .into_iter()
            .map(|argument| {
                let argument = argument.trim();
                if argument.is_empty() {
                    return Err(LogsqlError::malformed(format!(
                        "empty LogsQL {FUNCTION}() argument"
                    )));
                }
                Ok(quoted_value(argument)?.unwrap_or_else(|| argument.to_owned()))
            })
            .collect::<Result<Vec<_>, LogsqlError>>()?
    };

    let (minimum, maximum) = match arguments.as_slice() {
        [value] => parse_ipv6_or_cidr(value).ok_or_else(|| {
            LogsqlError::malformed(format!(
                "LogsQL {FUNCTION}() requires a valid IP address or IPv6 CIDR, not {value:?}"
            ))
        })?,
        [minimum, maximum] => {
            let minimum = parse_ipv6_address(minimum).ok_or_else(|| {
                LogsqlError::malformed(format!(
                    "LogsQL {FUNCTION}() has invalid lower IP bound {minimum:?}"
                ))
            })?;
            let maximum = parse_ipv6_address(maximum).ok_or_else(|| {
                LogsqlError::malformed(format!(
                    "LogsQL {FUNCTION}() has invalid upper IP bound {maximum:?}"
                ))
            })?;
            (minimum, maximum)
        }
        _ => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {FUNCTION}() accepts one address/CIDR or two address bounds"
            )))
        }
    };
    Ok(Some(LogPredicate::Ipv6Range {
        field,
        minimum,
        maximum,
    }))
}

pub(crate) fn parse_ipv6_address(value: &str) -> Option<[u8; 16]> {
    if !(2..=45).contains(&value.len()) {
        return None;
    }
    match value.parse::<IpAddr>().ok()? {
        IpAddr::V4(address) => Some(address.to_ipv6_mapped().octets()),
        IpAddr::V6(address) => Some(address.octets()),
    }
}

fn parse_ipv6_or_cidr(value: &str) -> Option<([u8; 16], [u8; 16])> {
    let Some((address, prefix)) = value.split_once('/') else {
        let address = parse_ipv6_address(value)?;
        return Some((address, address));
    };
    if prefix.contains('/') {
        return None;
    }
    let address = parse_ipv6_address(address)?;
    let prefix = parse_ip_prefix(prefix, 128)? as usize;
    let mut minimum = address;
    let mut maximum = address;
    let whole_bytes = prefix / 8;
    let remaining_bits = prefix % 8;
    let suffix_start = if remaining_bits == 0 {
        whole_bytes
    } else {
        let mask = u8::MAX << (8 - remaining_bits);
        minimum[whole_bytes] &= mask;
        maximum[whole_bytes] |= !mask;
        whole_bytes + 1
    };
    for index in suffix_start..16 {
        minimum[index] = 0;
        maximum[index] = u8::MAX;
    }
    Some((minimum, maximum))
}

fn parse_string_range_filter(
    token: &str,
    field: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "string_range";

    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let close = matching_parenthesis(token, open)?;
    if close + 1 != token.len() {
        return Err(LogsqlError::malformed(format!(
            "unexpected text after LogsQL {FUNCTION}() filter"
        )));
    }
    let inner = token[open + 1..close].trim();
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    let arguments = if inner.is_empty() {
        Vec::new()
    } else {
        split_top_level(inner, ',')?
            .into_iter()
            .map(|argument| {
                let argument = argument.trim();
                if argument.is_empty() {
                    return Err(LogsqlError::malformed(format!(
                        "empty LogsQL {FUNCTION}() argument"
                    )));
                }
                let quoted = quoted_value(argument)?;
                if quoted.is_none() && argument.contains('*') {
                    return Err(LogsqlError::malformed(format!(
                        "unquoted wildcard in LogsQL {FUNCTION}() argument"
                    )));
                }
                Ok(quoted.unwrap_or_else(|| argument.to_owned()))
            })
            .collect::<Result<Vec<_>, LogsqlError>>()?
    };
    let [minimum, maximum] = arguments.as_slice() else {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {FUNCTION}() requires exactly two bounds"
        )));
    };
    Ok(Some(LogPredicate::StringRange {
        field,
        minimum: minimum.clone(),
        maximum: maximum.clone(),
    }))
}

fn parse_len_range_filter(
    token: &str,
    field: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "len_range";

    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    if !token[..open].eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let close = matching_parenthesis(token, open)?;
    if close + 1 != token.len() {
        return Err(LogsqlError::malformed(format!(
            "unexpected text after LogsQL {FUNCTION}() filter"
        )));
    }
    let inner = token[open + 1..close].trim();
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    let arguments = if inner.is_empty() {
        Vec::new()
    } else {
        split_top_level(inner, ',')?
            .into_iter()
            .map(|argument| {
                let argument = argument.trim();
                if argument.is_empty() {
                    return Err(LogsqlError::malformed(format!(
                        "empty LogsQL {FUNCTION}() argument"
                    )));
                }
                Ok(quoted_value(argument)?.unwrap_or_else(|| argument.to_owned()))
            })
            .collect::<Result<Vec<_>, LogsqlError>>()?
    };
    let [minimum, maximum] = arguments.as_slice() else {
        return Err(LogsqlError::malformed(format!(
            "LogsQL {FUNCTION}() requires exactly two bounds"
        )));
    };
    let minimum = parse_len_range_bound(minimum).ok_or_else(|| {
        LogsqlError::malformed(format!(
            "invalid LogsQL {FUNCTION}() minimum bound {minimum:?}"
        ))
    })?;
    let maximum = parse_len_range_bound(maximum).ok_or_else(|| {
        LogsqlError::malformed(format!(
            "invalid LogsQL {FUNCTION}() maximum bound {maximum:?}"
        ))
    })?;
    Ok(Some(LogPredicate::LenRange {
        field,
        minimum,
        maximum,
    }))
}

fn parse_len_range_bound(value: &str) -> Option<u64> {
    if value.eq_ignore_ascii_case("inf") || value.eq_ignore_ascii_case("+inf") {
        return Some(u64::MAX);
    }
    if invalid_base_zero_integer(value) {
        return None;
    }
    parse_prefixed_u64(value)
        .or_else(|| parse_human_bytes(value))
        .or_else(|| parse_human_duration_ns(value))
}

fn parse_field_comparison_filter(
    token: &str,
    left: LogField,
) -> Result<Option<LogPredicate>, LogsqlError> {
    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    let Some(operator) = ([
        ("eq_field", FieldCompareOp::Equal),
        ("le_field", FieldCompareOp::LessOrEqual),
        ("lt_field", FieldCompareOp::Less),
    ])
    .into_iter()
    .find_map(|(name, operator)| token[..open].eq_ignore_ascii_case(name).then_some(operator)) else {
        return Ok(None);
    };
    if matches!(left, LogField::FieldPrefix(_)) {
        return Err(LogsqlError::malformed(
            "LogsQL field comparisons require one concrete left-hand field; wildcard prefixes are ambiguous",
        ));
    }
    let close = matching_parenthesis(token, open)?;
    if close + 1 != token.len() {
        return Err(LogsqlError::malformed(
            "unexpected text after LogsQL field-comparison filter",
        ));
    }
    let inner = token[open + 1..close].trim();
    let inner = inner.strip_suffix(',').unwrap_or(inner).trim_end();
    let arguments = if inner.is_empty() {
        Vec::new()
    } else {
        split_top_level(inner, ',')?
    };
    let [right] = arguments.as_slice() else {
        return Err(LogsqlError::malformed(
            "LogsQL field-comparison filter requires exactly one field",
        ));
    };
    let right = right.trim();
    if right.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL field-comparison filter requires a non-empty field",
        ));
    }
    if quoted_value(right)?.is_none() && right.contains('*') {
        return Err(LogsqlError::malformed(
            "unquoted wildcard in LogsQL field-comparison field",
        ));
    }
    let right = parse_field_selector(right)?;
    if matches!(right, LogField::FieldPrefix(_)) {
        return Err(LogsqlError::malformed(
            "LogsQL field comparisons require one concrete right-hand field",
        ));
    }
    Ok(Some(LogPredicate::FieldCompare {
        left,
        right,
        operator,
    }))
}

pub(crate) fn logsql_field_comparison(left: &str, right: &str, operator: FieldCompareOp) -> bool {
    match operator {
        FieldCompareOp::Equal => left == right,
        FieldCompareOp::LessOrEqual | FieldCompareOp::Less => {
            let ordering = match (
                parse_logsql_math_number(left),
                parse_logsql_math_number(right),
            ) {
                (Some(left), Some(right)) => left.partial_cmp(&right),
                _ => Some(left.as_bytes().cmp(right.as_bytes())),
            };
            match (operator, ordering) {
                (FieldCompareOp::LessOrEqual, Some(ordering)) => !ordering.is_gt(),
                (FieldCompareOp::Less, Some(ordering)) => ordering.is_lt(),
                _ => false,
            }
        }
    }
}

/// VictoriaLogs' `sort`/`first` value order: exact signed integer, exact
/// unsigned integer, RFC3339 timestamp, general math value, then natural UTF-8
/// byte order. This is deliberately separate from field-comparison ordering,
/// which also recognizes IPv4 addresses before its bytewise fallback.
pub(crate) fn logsql_sort_comparison(left: &str, right: &str) -> Ordering {
    if left == right {
        return Ordering::Equal;
    }
    if let (Some(left), Some(right)) = (
        parse_victorialogs_sort_i64(left),
        parse_victorialogs_sort_i64(right),
    ) {
        return left.cmp(&right);
    }
    if let (Some(left), Some(right)) = (
        parse_victorialogs_uint(left),
        parse_victorialogs_uint(right),
    ) {
        return left.cmp(&right);
    }
    if let (Some(left), Some(right)) = (
        parse_victorialogs_timestamp(left),
        parse_victorialogs_timestamp(right),
    ) {
        return left.cmp(&right);
    }
    if let (Some(left), Some(right)) = (
        parse_victorialogs_sort_number(left),
        parse_victorialogs_sort_number(right),
    ) {
        if let Some(ordering) = left.partial_cmp(&right) {
            return ordering;
        }
    }
    natural_comparison(left.as_bytes(), right.as_bytes())
}

fn parse_victorialogs_sort_i64(value: &str) -> Option<i64> {
    let (negative, unsigned) = value
        .strip_prefix('-')
        .map_or((false, value), |value| (true, value));
    let magnitude = parse_victorialogs_uint(unsigned)?;
    if negative {
        if magnitude == 1u64 << 63 {
            Some(i64::MIN)
        } else {
            i64::try_from(magnitude).ok().map(|value| -value)
        }
    } else {
        i64::try_from(magnitude).ok()
    }
}

pub(crate) fn parse_victorialogs_sort_number(value: &str) -> Option<f64> {
    parse_victorialogs_decimal(value)
        .or_else(|| parse_victorialogs_human_duration(value).map(|value| value as f64))
        .or_else(|| parse_victorialogs_human_bytes(value).map(|value| value as f64))
        .or_else(|| {
            is_likely_math_number(value)
                .then(|| parse_go_number(value))
                .flatten()
        })
        .filter(|value| !value.is_nan())
}

fn natural_comparison(mut left: &[u8], mut right: &[u8]) -> Ordering {
    loop {
        let common = left.len().min(right.len());
        let mut index = 0usize;
        while index < common {
            let left_byte = left[index];
            let right_byte = right[index];
            let left_digit = left_byte.is_ascii_digit();
            let right_digit = right_byte.is_ascii_digit();
            match (left_digit, right_digit) {
                (true, true) => break,
                (true, false) => return Ordering::Less,
                (false, true) => return Ordering::Greater,
                (false, false) if left_byte != right_byte => return left_byte.cmp(&right_byte),
                (false, false) => index += 1,
            }
        }
        left = &left[index..];
        right = &right[index..];
        if left.is_empty() || right.is_empty() {
            return left.len().cmp(&right.len());
        }

        let left_digits = left.iter().take_while(|byte| byte.is_ascii_digit()).count();
        let right_digits = right
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        let left_number = parse_natural_u64(&left[..left_digits]);
        let right_number = parse_natural_u64(&right[..right_digits]);
        let (Some(left_number), Some(right_number)) = (left_number, right_number) else {
            return left.cmp(right);
        };
        match left_number.cmp(&right_number) {
            Ordering::Equal => {}
            ordering => return ordering,
        }
        match left_digits.cmp(&right_digits) {
            Ordering::Equal => {}
            ordering => return ordering,
        }
        left = &left[left_digits..];
        right = &right[right_digits..];
    }
}

fn parse_natural_u64(digits: &[u8]) -> Option<u64> {
    digits.iter().try_fold(0u64, |value, digit| {
        value.checked_mul(10)?.checked_add(u64::from(*digit - b'0'))
    })
}

pub(crate) fn parse_logsql_math_number(value: &str) -> Option<f64> {
    parse_victorialogs_decimal(value)
        .or_else(|| parse_victorialogs_human_duration(value).map(|value| value as f64))
        .or_else(|| parse_victorialogs_human_bytes(value).map(|value| value as f64))
        .or_else(|| {
            is_likely_math_number(value)
                .then(|| parse_go_number(value))
                .flatten()
        })
        .or_else(|| parse_victorialogs_timestamp(value).map(|value| value as f64))
        .or_else(|| parse_victorialogs_ipv4(value).map(|value| value as f64))
        .filter(|value| !value.is_nan())
}

fn parse_victorialogs_decimal(value: &str) -> Option<f64> {
    const MAX_TEXT: usize = "-18_446_744_073_709_551_615".len();
    if value.is_empty() || value.len() > MAX_TEXT || value.starts_with('+') {
        return None;
    }
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    if unsigned.is_empty() {
        return None;
    }
    let mut parts = unsigned.split('.');
    let integer = parts.next()?;
    let fraction = parts.next();
    if parts.next().is_some() {
        return None;
    }
    parse_victorialogs_uint(integer)?;
    if let Some(fraction) = fraction {
        if fraction.is_empty() {
            return None;
        }
        let trimmed = fraction
            .char_indices()
            .find(|(index, character)| *character != '0' || *index + 1 == fraction.len())
            .map(|(index, _)| &fraction[index..])
            .unwrap_or(fraction);
        parse_victorialogs_uint(trimmed)?;
    }
    value.replace('_', "").parse::<f64>().ok()
}

fn parse_victorialogs_uint(value: &str) -> Option<u64> {
    if value.is_empty()
        || value.len() > "18_446_744_073_709_551_615".len()
        || (value.len() > 1 && value.starts_with('0'))
    {
        return None;
    }
    let mut result = 0u64;
    for byte in value.bytes() {
        if byte == b'_' {
            continue;
        }
        if !byte.is_ascii_digit() {
            return None;
        }
        result = result
            .checked_mul(10)?
            .checked_add(u64::from(byte - b'0'))?;
    }
    Some(result)
}

pub(crate) fn parse_victorialogs_human_duration(value: &str) -> Option<i64> {
    parse_victorialogs_human_segments(
        value,
        &[
            ("ms", 1_000_000),
            ("ns", 1),
            ("µs", 1_000),
            ("y", 365 * 24 * 3_600_000_000_000),
            ("w", 7 * 24 * 3_600_000_000_000),
            ("d", 24 * 3_600_000_000_000),
            ("h", 3_600_000_000_000),
            ("m", 60_000_000_000),
            ("s", 1_000_000_000),
        ],
        false,
    )
}

fn parse_victorialogs_human_bytes(value: &str) -> Option<i64> {
    parse_victorialogs_human_segments(
        value,
        &[
            ("TiB", 1_i64 << 40),
            ("GiB", 1_i64 << 30),
            ("MiB", 1_i64 << 20),
            ("KiB", 1_i64 << 10),
            ("Ti", 1_i64 << 40),
            ("Gi", 1_i64 << 30),
            ("Mi", 1_i64 << 20),
            ("Ki", 1_i64 << 10),
            ("TB", 1_000_000_000_000),
            ("GB", 1_000_000_000),
            ("MB", 1_000_000),
            ("KB", 1_000),
            ("T", 1_000_000_000_000),
            ("G", 1_000_000_000),
            ("M", 1_000_000),
            ("K", 1_000),
            ("B", 1),
        ],
        true,
    )
}

fn parse_victorialogs_human_segments(
    value: &str,
    units: &[(&str, i64)],
    allow_unsuffixed_integer: bool,
) -> Option<i64> {
    if value.is_empty() || value.starts_with('+') {
        return None;
    }
    let negative = value.starts_with('-');
    let mut remaining = value.strip_prefix('-').unwrap_or(value);
    if remaining.is_empty() {
        return None;
    }
    let mut total = 0i64;
    while !remaining.is_empty() {
        let (number, used) = parse_victorialogs_float_prefix(remaining)?;
        remaining = &remaining[used..];
        let Some((suffix, multiplier)) = units
            .iter()
            .find(|(suffix, _)| remaining.starts_with(*suffix))
            .copied()
        else {
            if allow_unsuffixed_integer && remaining.is_empty() && number.fract() == 0.0 {
                total = saturating_victorialogs_sum(total, number);
                break;
            }
            return None;
        };
        total = saturating_victorialogs_sum(total, number * multiplier as f64);
        remaining = &remaining[suffix.len()..];
    }
    Some(if negative { -total } else { total })
}

fn parse_victorialogs_float_prefix(value: &str) -> Option<(f64, usize)> {
    let mut used = 0usize;
    for (index, byte) in value.bytes().enumerate() {
        if byte.is_ascii_digit() || byte == b'.' || byte == b'_' {
            used = index + 1;
        } else {
            break;
        }
    }
    (used > 0)
        .then(|| parse_victorialogs_decimal(&value[..used]).map(|value| (value, used)))
        .flatten()
}

fn saturating_victorialogs_sum(total: i64, component: f64) -> i64 {
    if !component.is_finite() || component < 0.0 || component >= i64::MAX as f64 {
        return i64::MAX;
    }
    total.saturating_add(component.trunc() as i64)
}

fn is_likely_math_number(value: &str) -> bool {
    let value = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    if value.is_empty() {
        return false;
    }
    if value.eq_ignore_ascii_case("inf") {
        return true;
    }
    let value = value.strip_prefix('.').unwrap_or(value);
    !value.is_empty()
        && value.as_bytes()[0].is_ascii_digit()
        && value.matches('.').count() <= 1
        && !value.contains(':')
        && value.matches('-').count() <= 2
}

fn parse_go_number(value: &str) -> Option<f64> {
    let compact = value.replace('_', "");
    let floating = match compact.to_ascii_lowercase().as_str() {
        "inf" | "+inf" => Some(f64::INFINITY),
        "-inf" => Some(f64::NEG_INFINITY),
        "nan" | "+nan" | "-nan" => Some(f64::NAN),
        _ => compact.parse::<f64>().ok(),
    };
    floating.or_else(|| parse_go_base_zero_i64(&compact).map(|value| value as f64))
}

fn parse_go_base_zero_i64(value: &str) -> Option<i64> {
    let (negative, unsigned) = if let Some(value) = value.strip_prefix('-') {
        (true, value)
    } else {
        (false, value.strip_prefix('+').unwrap_or(value))
    };
    let (digits, radix) = if let Some(digits) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        (digits, 16)
    } else if let Some(digits) = unsigned
        .strip_prefix("0b")
        .or_else(|| unsigned.strip_prefix("0B"))
    {
        (digits, 2)
    } else if let Some(digits) = unsigned
        .strip_prefix("0o")
        .or_else(|| unsigned.strip_prefix("0O"))
    {
        (digits, 8)
    } else if unsigned.len() > 1 && unsigned.starts_with('0') {
        (&unsigned[1..], 8)
    } else {
        (unsigned, 10)
    };
    if digits.is_empty() {
        return None;
    }
    let magnitude = i128::from_str_radix(digits, radix).ok()?;
    let signed = if negative { -magnitude } else { magnitude };
    i64::try_from(signed).ok()
}

fn parse_victorialogs_timestamp(value: &str) -> Option<i64> {
    if value.len() < "2006-01-02T15:04:05".len() {
        return None;
    }
    let mut normalized = value.to_owned();
    if normalized.as_bytes().get(10) == Some(&b' ') {
        normalized.replace_range(10..11, "T");
    }
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(&normalized) {
        return timestamp.timestamp_nanos_opt();
    }
    if normalized.len() >= 5 {
        let offset = normalized.len() - 5;
        if matches!(normalized.as_bytes().get(offset), Some(b'+' | b'-'))
            && normalized.as_bytes()[offset + 1..]
                .iter()
                .all(u8::is_ascii_digit)
        {
            normalized.insert(offset + 3, ':');
            if let Ok(timestamp) = DateTime::parse_from_rfc3339(&normalized) {
                return timestamp.timestamp_nanos_opt();
            }
        }
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(timestamp) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return timestamp.and_utc().timestamp_nanos_opt();
        }
    }
    None
}

fn parse_victorialogs_ipv4(value: &str) -> Option<u32> {
    let octets = value
        .split('.')
        .map(|octet| {
            (!octet.is_empty()
                && octet.len() <= 3
                && octet.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| octet.parse::<u16>().ok())
            .flatten()
            .filter(|octet| *octet <= 255)
            .map(|octet| octet as u8)
        })
        .collect::<Option<Vec<_>>>()?;
    let [a, b, c, d] = octets.as_slice() else {
        return None;
    };
    Some(u32::from_be_bytes([*a, *b, *c, *d]))
}

fn invalid_base_zero_integer(value: &str) -> bool {
    let value = value.strip_prefix('+').unwrap_or(value);
    if !valid_numeric_underscores(value) {
        return false;
    }
    let compact = value.replace('_', "");
    compact.len() > 1
        && compact.starts_with('0')
        && compact.bytes().all(|byte| byte.is_ascii_digit())
        && compact.bytes().any(|byte| matches!(byte, b'8' | b'9'))
}

fn parse_prefixed_u64(value: &str) -> Option<u64> {
    let value = value.strip_prefix('+').unwrap_or(value);
    if value.is_empty() || value.starts_with('-') || !valid_numeric_underscores(value) {
        return None;
    }
    let compact = value.replace('_', "");
    let (digits, radix) = if let Some(digits) = compact
        .strip_prefix("0x")
        .or_else(|| compact.strip_prefix("0X"))
    {
        (digits, 16)
    } else if let Some(digits) = compact
        .strip_prefix("0b")
        .or_else(|| compact.strip_prefix("0B"))
    {
        (digits, 2)
    } else if let Some(digits) = compact
        .strip_prefix("0o")
        .or_else(|| compact.strip_prefix("0O"))
    {
        (digits, 8)
    } else if compact.len() > 1 && compact.starts_with('0') {
        (&compact[1..], 8)
    } else {
        (compact.as_str(), 10)
    };
    (!digits.is_empty())
        .then(|| u64::from_str_radix(digits, radix).ok())
        .flatten()
}

fn valid_numeric_underscores(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.first() == Some(&b'_') || bytes.last() == Some(&b'_') {
        return false;
    }
    bytes.windows(2).all(|pair| pair != b"__")
}

fn parse_human_bytes(value: &str) -> Option<u64> {
    parse_human_segments(
        value,
        &[
            ("TiB", 1_u64 << 40),
            ("GiB", 1_u64 << 30),
            ("MiB", 1_u64 << 20),
            ("KiB", 1_u64 << 10),
            ("Ti", 1_u64 << 40),
            ("Gi", 1_u64 << 30),
            ("Mi", 1_u64 << 20),
            ("Ki", 1_u64 << 10),
            ("TB", 1_000_000_000_000),
            ("GB", 1_000_000_000),
            ("MB", 1_000_000),
            ("KB", 1_000),
            ("T", 1_000_000_000_000),
            ("G", 1_000_000_000),
            ("M", 1_000_000),
            ("K", 1_000),
            ("B", 1),
        ],
        true,
    )
}

fn parse_human_duration_ns(value: &str) -> Option<u64> {
    parse_human_segments(
        value,
        &[
            ("ms", 1_000_000),
            ("ns", 1),
            ("µs", 1_000),
            ("y", 365 * 24 * 3_600_000_000_000),
            ("w", 7 * 24 * 3_600_000_000_000),
            ("d", 24 * 3_600_000_000_000),
            ("h", 3_600_000_000_000),
            ("m", 60_000_000_000),
            ("s", 1_000_000_000),
        ],
        false,
    )
}

fn parse_human_segments(
    value: &str,
    units: &[(&str, u64)],
    allow_unsuffixed_integer: bool,
) -> Option<u64> {
    if value.is_empty() {
        return None;
    }
    let negative = value.starts_with('-');
    let mut remaining = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    if remaining.is_empty() {
        return None;
    }
    let mut total = 0_u64;
    let mut saw_suffix = false;
    while !remaining.is_empty() {
        let (number, used) = parse_positive_float_prefix(remaining)?;
        remaining = &remaining[used..];
        let Some((suffix, multiplier)) = units
            .iter()
            .find(|(suffix, _)| remaining.starts_with(*suffix))
            .copied()
        else {
            if allow_unsuffixed_integer && remaining.is_empty() && number.fract() == 0.0 {
                total = saturating_human_sum(total, number);
                break;
            }
            return None;
        };
        saw_suffix = true;
        total = saturating_human_sum(total, number * multiplier as f64);
        remaining = &remaining[suffix.len()..];
    }
    if negative && total != 0 {
        None
    } else {
        (saw_suffix || allow_unsuffixed_integer).then_some(total)
    }
}

fn parse_positive_float_prefix(value: &str) -> Option<(f64, usize)> {
    let bytes = value.as_bytes();
    let mut index = 0;
    let mut digits = 0;
    while matches!(bytes.get(index), Some(b'0'..=b'9' | b'_')) {
        if bytes[index].is_ascii_digit() {
            digits += 1;
        }
        index += 1;
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        while matches!(bytes.get(index), Some(b'0'..=b'9' | b'_')) {
            if bytes[index].is_ascii_digit() {
                digits += 1;
            }
            index += 1;
        }
    }
    if digits == 0 {
        return None;
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        let exponent = index;
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        let exponent_start = index;
        while matches!(bytes.get(index), Some(b'0'..=b'9' | b'_')) {
            index += 1;
        }
        if exponent_start == index {
            index = exponent;
        }
    }
    let token = &value[..index];
    if !valid_numeric_underscores(token) {
        return None;
    }
    let number = token.replace('_', "").parse::<f64>().ok()?;
    number.is_finite().then_some((number, index))
}

fn saturating_human_sum(total: u64, component: f64) -> u64 {
    const MAX: u64 = i64::MAX as u64;
    if !component.is_finite() || component >= MAX as f64 {
        return MAX;
    }
    total.saturating_add(component.trunc() as u64).min(MAX)
}

fn parse_exact_prefix_argument(value: &str) -> Result<Option<String>, LogsqlError> {
    if !value.ends_with('*') {
        return Ok(None);
    }
    match parse_exact_argument(value, "LogsQL exact-prefix filter")? {
        ParsedExactFilter::Prefix(value) => Ok(Some(value)),
        ParsedExactFilter::Exact(_) => Ok(None),
    }
}

fn parse_exact_argument(value: &str, context: &str) -> Result<ParsedExactFilter, LogsqlError> {
    if value.is_empty() {
        return Err(LogsqlError::malformed(format!(
            "{context} requires a value"
        )));
    }
    if value == "*" {
        return Ok(ParsedExactFilter::Prefix(String::new()));
    }
    if let Some((decoded, consumed)) = parse_quoted_prefix(value)? {
        return match &value[consumed..] {
            "" => Ok(ParsedExactFilter::Exact(decoded)),
            "*" => Ok(ParsedExactFilter::Prefix(decoded)),
            _ => Err(LogsqlError::malformed(format!(
                "unexpected characters after {context} value {value:?}"
            ))),
        };
    }
    if value
        .chars()
        .any(|character| character.is_whitespace() || matches!(character, ',' | '(' | ')'))
    {
        return Err(LogsqlError::malformed(format!(
            "{context} requires exactly one value"
        )));
    }
    if let Some(prefix) = value.strip_suffix('*') {
        return Ok(ParsedExactFilter::Prefix(prefix.to_owned()));
    }
    Ok(ParsedExactFilter::Exact(value.to_owned()))
}

fn parse_case_insensitive_filter(token: &str) -> Result<Option<LogPredicate>, LogsqlError> {
    let Some(inner) = token.strip_prefix("i(") else {
        return Ok(None);
    };
    let inner = inner
        .strip_suffix(')')
        .ok_or_else(|| LogsqlError::malformed("unterminated LogsQL case-insensitive filter"))?;
    if inner.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL case-insensitive filter requires a value",
        ));
    }
    if let Some(value) = parse_substring_filter(inner)? {
        return Ok(Some(LogPredicate::Substring {
            field: LogField::Message,
            value: value.to_lowercase(),
            case_insensitive: true,
        }));
    }
    if let Some((value, phrase)) = parse_prefix_filter(inner)? {
        return Ok(Some(LogPredicate::Prefix {
            field: LogField::Message,
            value: value.to_lowercase(),
            phrase,
            case_insensitive: true,
        }));
    }
    if let Some(value) = quoted_value(inner)? {
        return Ok(Some(LogPredicate::Phrase {
            field: LogField::Message,
            value: value.to_lowercase(),
            case_insensitive: true,
        }));
    }
    if !inner.chars().all(logsql_word_char) {
        return Err(LogsqlError::unsupported(format!(
            "unsupported LogsQL case-insensitive filter {token:?}"
        )));
    }
    Ok(Some(LogPredicate::Word {
        field: LogField::Message,
        value: inner.to_lowercase(),
        case_insensitive: true,
    }))
}

fn parse_regexp_filter(token: &str) -> Result<Option<regex::Regex>, LogsqlError> {
    let Some(value) = token.strip_prefix('~') else {
        return Ok(None);
    };
    let pattern = quoted_value(value)?.ok_or_else(|| {
        LogsqlError::malformed("LogsQL regexp filter requires a quoted pattern after ~")
    })?;
    compile_user_regex(&pattern, "regexp", false).map(Some)
}

/// Compile a user-supplied LogsQL regex under the shared budget: a source
/// length cap plus a 1 MiB compiled-program limit. Every user-supplied
/// pattern in this module goes through here so a new call site cannot
/// silently skip the cap.
fn compile_user_regex(
    pattern: &str,
    context: &str,
    dot_matches_new_line: bool,
) -> Result<Regex, LogsqlError> {
    if pattern.len() > MAX_REGEX_PATTERN_BYTES {
        // Echo a bounded prefix: the whole point is that the pattern may
        // be enormous, and the error travels back to the client.
        let preview: String = pattern.chars().take(48).collect();
        return Err(LogsqlError::malformed(format!(
            "invalid LogsQL {context} {preview:?}...: pattern is {} bytes, exceeds the {MAX_REGEX_PATTERN_BYTES}-byte limit",
            pattern.len()
        )));
    }
    RegexBuilder::new(pattern)
        .dot_matches_new_line(dot_matches_new_line)
        .size_limit(1 << 20)
        .build()
        .map_err(|error| {
            LogsqlError::malformed(format!("invalid LogsQL {context} {pattern:?}: {error}"))
        })
}

fn parse_pattern_match_filter(token: &str) -> Result<Option<PatternMatcher>, LogsqlError> {
    let functions = [
        ("pattern_match", PatternMatchMode::Any),
        ("pattern_match_full", PatternMatchMode::Full),
        ("pattern_match_prefix", PatternMatchMode::Prefix),
        ("pattern_match_suffix", PatternMatchMode::Suffix),
    ];
    let Some(open) = token.find('(') else {
        return Ok(None);
    };
    let Some((name, mode)) = functions
        .into_iter()
        .find(|(name, _)| token[..open].eq_ignore_ascii_case(name))
    else {
        return Ok(None);
    };
    let inner = token[open..]
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| LogsqlError::malformed(format!("unterminated LogsQL {name} filter")))?;
    let pattern = match quoted_value(inner)? {
        Some(pattern) => pattern,
        None if inner.is_empty() => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {name} requires one pattern"
            )))
        }
        None if !is_unquoted_pattern_argument(inner) => {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {name} requires exactly one pattern argument"
            )))
        }
        None => inner.to_owned(),
    };
    Ok(Some(PatternMatcher::new(&pattern, mode)))
}

fn is_unquoted_pattern_argument(value: &str) -> bool {
    !value.is_empty()
        && value.chars().all(|character| {
            logsql_word_char(character) || matches!(character, '+' | '-' | '/' | ':' | '.' | '$')
        })
        && !(value.len() == 1
            && matches!(value.as_bytes()[0], b'+' | b'-' | b'/' | b':' | b'.' | b'$'))
}

fn parse_substring_filter(token: &str) -> Result<Option<String>, LogsqlError> {
    let Some(value) = token
        .strip_prefix('*')
        .and_then(|value| value.strip_suffix('*'))
    else {
        return Ok(None);
    };
    if value.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL substring filter requires a non-empty value",
        ));
    }
    Ok(Some(
        quoted_value(value)?.unwrap_or_else(|| value.to_owned()),
    ))
}

fn parse_prefix_filter(token: &str) -> Result<Option<(String, bool)>, LogsqlError> {
    let Some(value) = token.strip_suffix('*') else {
        return Ok(None);
    };
    if value.is_empty() || value.starts_with('*') {
        return Ok(None);
    }
    if let Some(value) = quoted_value(value)? {
        return Ok(Some((value, true)));
    }
    if !value.chars().all(logsql_word_char) {
        return Ok(None);
    }
    Ok(Some((value.to_owned(), false)))
}

/// Push `level` down, or, when an earlier term already pushed a different
/// one, keep that and require this one too as a residual: a second term
/// used to replace the first, so `level:error level:info` returned every
/// info row (#227).
fn push_level(spec: &mut QuerySpec, level: String) -> Result<(), LogsqlError> {
    if !matches!(
        level.as_str(),
        "debug" | "info" | "notice" | "warning" | "error" | "critical" | "alert" | "emergency"
    ) {
        return Err(LogsqlError::malformed(format!(
            "unsupported LogsQL level {level:?}"
        )));
    }
    match spec.level.as_deref() {
        Some(existing) if existing != level => append_predicate(
            spec,
            LogPredicate::Exact {
                field: LogField::Level,
                value: level,
            },
        ),
        _ => spec.level = Some(level),
    }
    Ok(())
}

/// As [`push_level`], for `service` and the indexed host/path/status keys.
fn push_metadata_eq(spec: &mut QuerySpec, key: &str, value: String) {
    let existing = if key == "service" {
        spec.service.as_deref()
    } else {
        spec.metadata_eq.get(key).map(String::as_str)
    };
    match existing {
        Some(existing) if existing != value => append_predicate(
            spec,
            LogPredicate::Exact {
                field: LogField::Metadata(vec![key.to_owned()]),
                value,
            },
        ),
        _ if key == "service" => spec.service = Some(value),
        _ => {
            spec.metadata_eq.insert(key.to_owned(), value);
        }
    }
}

fn append_predicate(spec: &mut QuerySpec, predicate: LogPredicate) {
    spec.predicate = Some(match spec.predicate.take() {
        None => predicate,
        Some(LogPredicate::And(mut predicates)) => {
            predicates.push(predicate);
            LogPredicate::And(predicates)
        }
        Some(existing) => LogPredicate::And(vec![existing, predicate]),
    });
}

fn prepend_predicate(spec: &mut QuerySpec, predicate: LogPredicate) {
    spec.predicate = Some(match spec.predicate.take() {
        None => predicate,
        Some(LogPredicate::And(mut existing)) => {
            let mut predicates = Vec::with_capacity(existing.len() + 1);
            predicates.push(predicate);
            predicates.append(&mut existing);
            LogPredicate::And(predicates)
        }
        Some(existing) => LogPredicate::And(vec![predicate, existing]),
    });
}

fn logsql_word_char(character: char) -> bool {
    character == '_' || character.is_alphanumeric()
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum LogicalToken {
    Atom(String),
    FieldGroup(String),
    And,
    Or,
    Not,
    LeftParen,
    RightParen,
}

fn lex_logical_tokens(input: &str) -> Result<Vec<LogicalToken>, LogsqlError> {
    let mut tokens = Vec::new();
    let mut index = 0usize;
    while index < input.len() {
        let Some(character) = input[index..].chars().next() else {
            break;
        };
        if character.is_whitespace() {
            index += character.len_utf8();
            continue;
        }
        if character == '(' {
            tokens.push(LogicalToken::LeftParen);
            index += 1;
            continue;
        }
        if character == ')' {
            tokens.push(LogicalToken::RightParen);
            index += 1;
            continue;
        }

        let start = index;
        let mut field_group = None;
        while index < input.len() {
            let character = input[index..]
                .chars()
                .next()
                .expect("index remains on a UTF-8 boundary");
            if character.is_whitespace() || character == ')' {
                break;
            }
            if matches!(character, '"' | '\'' | '`') {
                let (_, consumed) = parse_quoted_prefix(&input[index..])?
                    .expect("known quote delimiter starts a quoted value");
                index += consumed;
                continue;
            }
            if character == '(' {
                let prefix = &input[start..index];
                if prefix.ends_with(':') && prefix != "_time:" {
                    field_group = Some(prefix[..prefix.len() - 1].to_owned());
                    index += 1;
                    break;
                }
                index = if is_time_range_prefix(prefix) {
                    scan_time_range(input, index)?
                } else {
                    scan_balanced_parentheses(input, index)?
                };
                continue;
            }
            if character == '[' {
                let prefix = &input[start..index];
                if is_time_range_prefix(prefix) {
                    index = scan_time_range(input, index)?;
                    continue;
                }
            }
            index += character.len_utf8();
        }
        if let Some(field) = field_group {
            // `-field:(a OR b)` negates the group, as `-field:a` negates
            // one value; the `-` used to become part of the field name
            // (#221).
            let field = match field.strip_prefix('-') {
                Some(field) => {
                    tokens.push(LogicalToken::Not);
                    field.to_owned()
                }
                None => field,
            };
            if field.is_empty() {
                return Err(LogsqlError::malformed(
                    "LogsQL field-scoped group requires a field name",
                ));
            }
            tokens.push(LogicalToken::FieldGroup(field));
            tokens.push(LogicalToken::LeftParen);
            continue;
        }
        if index == start {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL token near {:?}",
                &input[index..]
            )));
        }
        push_logical_atom(&mut tokens, &input[start..index])?;
    }
    combine_repeating_time_range_offset_tokens(tokens)
}

fn is_time_range_prefix(prefix: &str) -> bool {
    prefix == "_time:"
        || prefix.eq_ignore_ascii_case("range")
        || prefix.strip_prefix("_time:").is_some_and(|function| {
            function.eq_ignore_ascii_case("day_range")
                || function.eq_ignore_ascii_case("week_range")
        })
        || prefix
            .get(prefix.len().saturating_sub(6)..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(":range"))
}

/// The name an `offset` error uses for a `_time:` filter that may carry
/// one: every `_time:` filter may, not only day_range and week_range;
/// `_time:5m offset 1h` used to become two search words (#220).
fn time_filter_offset_name(atom: &str) -> Option<&str> {
    repeating_time_range_name(atom).or_else(|| atom.starts_with("_time:").then_some("_time"))
}

fn repeating_time_range_name(atom: &str) -> Option<&str> {
    let value = atom.strip_prefix("_time:")?;
    ["day_range", "week_range"].into_iter().find(|function| {
        value
            .get(..function.len())
            .is_some_and(|name| name.eq_ignore_ascii_case(function))
    })
}

fn combine_repeating_time_range_offset_tokens(
    tokens: Vec<LogicalToken>,
) -> Result<Vec<LogicalToken>, LogsqlError> {
    let mut combined = Vec::with_capacity(tokens.len());
    let mut index = 0usize;
    while index < tokens.len() {
        let LogicalToken::Atom(atom) = &tokens[index] else {
            combined.push(tokens[index].clone());
            index += 1;
            continue;
        };
        if let Some(function) = time_filter_offset_name(atom) {
            if matches!(tokens.get(index + 1), Some(LogicalToken::Atom(offset)) if offset.eq_ignore_ascii_case("offset"))
            {
                let (duration, consumed) = match (tokens.get(index + 2), tokens.get(index + 3)) {
                    (Some(LogicalToken::Atom(duration)), _) => (duration.clone(), 3),
                    (Some(LogicalToken::Not), Some(LogicalToken::Atom(duration))) => {
                        (format!("-{duration}"), 4)
                    }
                    _ => {
                        return Err(LogsqlError::malformed(format!(
                            "LogsQL {function} offset requires one duration"
                        )))
                    }
                };
                combined.push(LogicalToken::Atom(format!("{atom} offset {duration}")));
                index += consumed;
                continue;
            }
        }
        combined.push(tokens[index].clone());
        index += 1;
    }
    Ok(combined)
}

fn scan_balanced_parentheses(input: &str, start: usize) -> Result<usize, LogsqlError> {
    let mut depth = 0usize;
    let mut index = start;
    while index < input.len() {
        let character = input[index..]
            .chars()
            .next()
            .expect("index remains on a UTF-8 boundary");
        if matches!(character, '"' | '\'' | '`') {
            let (_, consumed) = parse_quoted_prefix(&input[index..])?
                .expect("known quote delimiter starts a quoted value");
            index += consumed;
            continue;
        }
        if character == '(' {
            depth = depth.saturating_add(1);
        } else if character == ')' {
            depth = depth
                .checked_sub(1)
                .ok_or_else(|| LogsqlError::malformed("unmatched LogsQL closing parenthesis"))?;
            index += 1;
            if depth == 0 {
                return Ok(index);
            }
            continue;
        }
        index += character.len_utf8();
    }
    Err(LogsqlError::malformed(
        "unterminated LogsQL function arguments",
    ))
}

fn scan_time_range(input: &str, start: usize) -> Result<usize, LogsqlError> {
    for (relative, character) in input[start + 1..].char_indices() {
        if matches!(character, ']' | ')') {
            return Ok(start + 1 + relative + character.len_utf8());
        }
    }
    Err(LogsqlError::malformed("unterminated LogsQL time range"))
}

fn push_logical_atom(tokens: &mut Vec<LogicalToken>, atom: &str) -> Result<(), LogsqlError> {
    if atom.is_empty() {
        return Err(LogsqlError::malformed("empty LogsQL logical token"));
    }
    // VictoriaLogs operators are case-insensitive: a lowercase `or`
    // inside a group used to become a search word (#219).
    match atom {
        _ if atom.eq_ignore_ascii_case("and") => tokens.push(LogicalToken::And),
        _ if atom.eq_ignore_ascii_case("or") => tokens.push(LogicalToken::Or),
        _ if atom.eq_ignore_ascii_case("not") => tokens.push(LogicalToken::Not),
        _ if atom.starts_with('-') && atom.len() > 1 => {
            tokens.push(LogicalToken::Not);
            tokens.push(LogicalToken::Atom(atom[1..].to_owned()));
        }
        _ => tokens.push(LogicalToken::Atom(atom.to_owned())),
    }
    Ok(())
}

#[derive(Clone, Debug)]
enum LogicalExpression {
    Atom(String),
    Field(String, Box<LogicalExpression>),
    And(Vec<LogicalExpression>),
    Or(Vec<LogicalExpression>),
    Not(Box<LogicalExpression>),
}

/// The most nested `(`, `NOT` and `field:(` levels a filter may have.
/// Parsing, compiling, evaluating and dropping a filter each recurse once
/// per level, and 5,000 nested parentheses (10 KB of query) overflowed a
/// request thread's stack and aborted the server (#210).
const MAX_FILTER_NESTING: usize = 128;

struct LogicalParser {
    tokens: Vec<LogicalToken>,
    index: usize,
    depth: usize,
}

impl LogicalParser {
    fn new(tokens: Vec<LogicalToken>) -> Self {
        Self {
            tokens,
            index: 0,
            depth: 0,
        }
    }

    /// Parse one nested level with `parse`, refusing past MAX_FILTER_NESTING.
    fn nested<T>(
        &mut self,
        parse: impl FnOnce(&mut Self) -> Result<T, LogsqlError>,
    ) -> Result<T, LogsqlError> {
        if self.depth >= MAX_FILTER_NESTING {
            return Err(LogsqlError::malformed(format!(
                "LogsQL filter nesting exceeds {MAX_FILTER_NESTING}"
            )));
        }
        self.depth += 1;
        let result = parse(self);
        self.depth -= 1;
        result
    }

    fn parse(mut self) -> Result<LogicalExpression, LogsqlError> {
        if self.tokens.is_empty() {
            return Err(LogsqlError::malformed("LogsQL query is empty"));
        }
        let expression = self.parse_or()?;
        if self.index != self.tokens.len() {
            return Err(LogsqlError::malformed(format!(
                "unexpected LogsQL logical token {:?}",
                self.tokens[self.index]
            )));
        }
        Ok(expression)
    }

    fn parse_or(&mut self) -> Result<LogicalExpression, LogsqlError> {
        let mut expressions = vec![self.parse_and()?];
        while self.consume(&LogicalToken::Or) {
            expressions.push(self.parse_and()?);
        }
        Ok(combine_logical_or(expressions))
    }

    fn parse_and(&mut self) -> Result<LogicalExpression, LogsqlError> {
        let mut expressions = vec![self.parse_unary()?];
        loop {
            if self.consume(&LogicalToken::And) || self.next_starts_expression() {
                expressions.push(self.parse_unary()?);
            } else {
                break;
            }
        }
        Ok(combine_logical_and(expressions))
    }

    fn parse_unary(&mut self) -> Result<LogicalExpression, LogsqlError> {
        if self.consume(&LogicalToken::Not) {
            let operand = self.nested(Self::parse_unary)?;
            return Ok(LogicalExpression::Not(Box::new(operand)));
        }
        match self.tokens.get(self.index).cloned() {
            Some(LogicalToken::Atom(atom)) => {
                self.index += 1;
                Ok(LogicalExpression::Atom(atom))
            }
            Some(LogicalToken::LeftParen) => {
                self.index += 1;
                let expression = self.nested(Self::parse_or)?;
                self.expect(LogicalToken::RightParen)?;
                Ok(expression)
            }
            Some(LogicalToken::FieldGroup(field)) => {
                self.index += 1;
                self.expect(LogicalToken::LeftParen)?;
                let expression = self.nested(Self::parse_or)?;
                self.expect(LogicalToken::RightParen)?;
                Ok(LogicalExpression::Field(field, Box::new(expression)))
            }
            Some(token) => Err(LogsqlError::malformed(format!(
                "expected LogsQL filter, found {token:?}"
            ))),
            None => Err(LogsqlError::malformed(
                "LogsQL logical expression ends unexpectedly",
            )),
        }
    }

    fn consume(&mut self, expected: &LogicalToken) -> bool {
        if self.tokens.get(self.index) == Some(expected) {
            self.index += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: LogicalToken) -> Result<(), LogsqlError> {
        if self.consume(&expected) {
            Ok(())
        } else {
            Err(LogsqlError::malformed(format!(
                "expected LogsQL logical token {expected:?}"
            )))
        }
    }

    fn next_starts_expression(&self) -> bool {
        matches!(
            self.tokens.get(self.index),
            Some(
                LogicalToken::Atom(_)
                    | LogicalToken::FieldGroup(_)
                    | LogicalToken::Not
                    | LogicalToken::LeftParen
            )
        )
    }
}

fn combine_logical_and(expressions: Vec<LogicalExpression>) -> LogicalExpression {
    if expressions.len() == 1 {
        expressions.into_iter().next().unwrap()
    } else {
        LogicalExpression::And(expressions)
    }
}

fn combine_logical_or(expressions: Vec<LogicalExpression>) -> LogicalExpression {
    if expressions.len() == 1 {
        expressions.into_iter().next().unwrap()
    } else {
        LogicalExpression::Or(expressions)
    }
}

fn compile_logical_expression(
    expression: &LogicalExpression,
    inherited_field: Option<&LogField>,
    context: &mut ParseContext,
) -> Result<LogPredicate, LogsqlError> {
    match expression {
        LogicalExpression::Atom(atom) => compile_logical_atom(atom, inherited_field, context),
        LogicalExpression::Field(field, expression) => {
            let field = parse_field_selector(field)?;
            compile_logical_expression(expression, Some(&field), context)
        }
        LogicalExpression::And(expressions) => {
            let mut predicates = Vec::with_capacity(expressions.len());
            for expression in expressions {
                predicates.push(compile_logical_expression(
                    expression,
                    inherited_field,
                    context,
                )?);
            }
            Ok(LogPredicate::And(predicates))
        }
        LogicalExpression::Or(expressions) => {
            let mut predicates = Vec::with_capacity(expressions.len());
            for expression in expressions {
                predicates.push(compile_logical_expression(
                    expression,
                    inherited_field,
                    context,
                )?);
            }
            Ok(LogPredicate::Or(predicates))
        }
        LogicalExpression::Not(expression) => Ok(LogPredicate::Not(Box::new(
            compile_logical_expression(expression, inherited_field, context)?,
        ))),
    }
}

fn compile_logical_atom(
    atom: &str,
    inherited_field: Option<&LogField>,
    context: &mut ParseContext,
) -> Result<LogPredicate, LogsqlError> {
    if atom == "*" {
        return Ok(LogPredicate::True);
    }
    if atom.starts_with("_time:") {
        let mut spec = QuerySpec::default();
        let value = required_logsql_value(atom, "_time:")?;
        if let Some(predicate) = parse_repeating_time_range_filter(&value)? {
            return Ok(predicate);
        }
        apply_time_filter(&mut spec, &value, context.timestamp_unit, context.query_now)?;
        return Ok(LogPredicate::Timestamp {
            minimum: spec.ts_min,
            maximum: spec.ts_max,
        });
    }
    if let Some((operator, typed)) = metadata_operator(atom) {
        let width = if typed { 2 } else { 1 };
        let field = parse_field_selector(&atom[..operator])?;
        let value = &atom[operator + width..];
        return compile_field_filter(&field, value, typed, context);
    }
    let field = inherited_field.cloned().unwrap_or(LogField::Message);
    compile_unqualified_filter(&field, atom, context)
}

fn compile_field_filter(
    field: &LogField,
    value: &str,
    typed: bool,
    context: &mut ParseContext,
) -> Result<LogPredicate, LogsqlError> {
    if matches!(field, LogField::FieldPrefix(_)) && value.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL field prefix requires a non-empty filter",
        ));
    }
    if typed {
        if let Some(value) = parse_exact_prefix_argument(value)? {
            return Ok(LogPredicate::ExactPrefix {
                field: field.clone(),
                value,
            });
        }
        let expected = parse_metadata_value(value, true)?;
        return Ok(match (field, expected) {
            (LogField::Message | LogField::Level, Value::String(value)) => LogPredicate::Exact {
                field: field.clone(),
                value,
            },
            (LogField::Message | LogField::Level, _) => {
                return Err(LogsqlError::unsupported(
                    "typed exact matching on message or level requires a string",
                ))
            }
            (_, value) => LogPredicate::TypedExact {
                field: field.clone(),
                value,
            },
        });
    }
    if let Some(exact) = parse_exact_filter(value)? {
        return Ok(exact.predicate(field.clone()));
    }
    if let Some(predicate) = parse_common_case_filter(value, field.clone(), context)? {
        return Ok(predicate);
    }
    if let Some(exact) = parse_multi_exact_filter(value, context)? {
        return Ok(exact.predicate(field.clone()));
    }
    if let Some(predicate) = parse_contains_filter(value, field.clone(), context)? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_sequence_filter(value, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_json_array_contains_any_filter(value, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_ipv4_range_filter(value, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_ipv6_range_filter(value, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_string_range_filter(value, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_len_range_filter(value, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_field_comparison_filter(value, field.clone())? {
        return Ok(predicate);
    }
    // The same value forms the top-level path (apply_metadata_filter)
    // and unqualified atoms accept: without them, `host:web*`,
    // `host:~"web.*"`, `host:*eb*` and `host:i(web)` inside AND/OR/NOT,
    // `| filter` and live tail fell through to an exact match on the
    // raw text and matched nothing (#218).
    if let Some(predicate) = parse_case_insensitive_filter(value)? {
        return Ok(predicate_for_field(predicate, field));
    }
    if let Some(matcher) = parse_pattern_match_filter(value)? {
        return Ok(LogPredicate::PatternMatch {
            field: field.clone(),
            matcher,
        });
    }
    if let Some(regex) = parse_regexp_filter(value)? {
        return Ok(LogPredicate::Regex {
            field: field.clone(),
            regex,
        });
    }
    if let Some(value) = parse_substring_filter(value)? {
        return Ok(LogPredicate::Substring {
            field: field.clone(),
            value,
            case_insensitive: false,
        });
    }
    if let Some((value, phrase)) = parse_prefix_filter(value)? {
        return Ok(LogPredicate::Prefix {
            field: field.clone(),
            value,
            phrase,
            case_insensitive: false,
        });
    }
    if empty_group_value(value)? {
        return Ok(LogPredicate::Empty {
            field: field.clone(),
        });
    }
    if value == "*" {
        return Ok(LogPredicate::AnyValue {
            field: field.clone(),
        });
    }
    if let Some(kind) = value_type_filter(value)? {
        return Ok(LogPredicate::ValueType {
            field: field.clone(),
            kind,
        });
    }
    if let Some(predicates) = numeric_filter_for_field(field, value)? {
        return Ok(if predicates.len() == 1 {
            predicates.into_iter().next().unwrap()
        } else {
            LogPredicate::And(predicates)
        });
    }
    let quoted = quoted_value(value)?;
    if matches!(field, LogField::FieldPrefix(_)) {
        if let Some(value) = quoted {
            return Ok(LogPredicate::Phrase {
                field: field.clone(),
                value,
                case_insensitive: false,
            });
        }
        if value.chars().all(logsql_word_char) {
            return Ok(LogPredicate::Word {
                field: field.clone(),
                value: value.to_owned(),
                case_insensitive: false,
            });
        }
    }
    let value = quoted.unwrap_or_else(|| value.to_owned());
    Ok(LogPredicate::Exact {
        field: field.clone(),
        value,
    })
}

fn compile_unqualified_filter(
    field: &LogField,
    atom: &str,
    context: &mut ParseContext,
) -> Result<LogPredicate, LogsqlError> {
    if let Some(value) = quoted_value(atom)? {
        return Ok(if value.is_empty() && !matches!(field, LogField::Message) {
            LogPredicate::Empty {
                field: field.clone(),
            }
        } else {
            LogPredicate::Phrase {
                field: field.clone(),
                value,
                case_insensitive: false,
            }
        });
    }
    if let Some(exact) = parse_exact_filter(atom)? {
        return Ok(exact.predicate(field.clone()));
    }
    if let Some(predicate) = parse_common_case_filter(atom, field.clone(), context)? {
        return Ok(predicate);
    }
    if let Some(exact) = parse_multi_exact_filter(atom, context)? {
        return Ok(exact.predicate(field.clone()));
    }
    if let Some(predicate) = parse_contains_filter(atom, field.clone(), context)? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_sequence_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_json_array_contains_any_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_ipv4_range_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_ipv6_range_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_string_range_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_len_range_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_field_comparison_filter(atom, field.clone())? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_case_insensitive_filter(atom)? {
        return Ok(predicate_for_field(predicate, field));
    }
    if let Some(matcher) = parse_pattern_match_filter(atom)? {
        return Ok(LogPredicate::PatternMatch {
            field: field.clone(),
            matcher,
        });
    }
    if let Some(regex) = parse_regexp_filter(atom)? {
        return Ok(LogPredicate::Regex {
            field: field.clone(),
            regex,
        });
    }
    if let Some(value) = parse_substring_filter(atom)? {
        return Ok(LogPredicate::Substring {
            field: field.clone(),
            value,
            case_insensitive: false,
        });
    }
    if let Some((value, phrase)) = parse_prefix_filter(atom)? {
        return Ok(LogPredicate::Prefix {
            field: field.clone(),
            value,
            phrase,
            case_insensitive: false,
        });
    }
    if let Some(kind) = value_type_filter(atom)? {
        return Ok(LogPredicate::ValueType {
            field: field.clone(),
            kind,
        });
    }
    if let Some(predicates) = numeric_filter_for_field(field, atom)? {
        return Ok(if predicates.len() == 1 {
            predicates.into_iter().next().unwrap()
        } else {
            LogPredicate::And(predicates)
        });
    }
    if atom.is_empty() || !atom.chars().all(logsql_word_char) {
        return Err(LogsqlError::unsupported(format!(
            "unsupported LogsQL logical filter {atom:?}"
        )));
    }
    Ok(LogPredicate::Word {
        field: field.clone(),
        value: atom.to_owned(),
        case_insensitive: false,
    })
}

fn predicate_for_field(predicate: LogPredicate, field: &LogField) -> LogPredicate {
    match predicate {
        LogPredicate::Word {
            value,
            case_insensitive,
            ..
        } => LogPredicate::Word {
            field: field.clone(),
            value,
            case_insensitive,
        },
        LogPredicate::Phrase {
            value,
            case_insensitive,
            ..
        } => LogPredicate::Phrase {
            field: field.clone(),
            value,
            case_insensitive,
        },
        LogPredicate::Prefix {
            value,
            phrase,
            case_insensitive,
            ..
        } => LogPredicate::Prefix {
            field: field.clone(),
            value,
            phrase,
            case_insensitive,
        },
        LogPredicate::Substring {
            value,
            case_insensitive,
            ..
        } => LogPredicate::Substring {
            field: field.clone(),
            value,
            case_insensitive,
        },
        other => other,
    }
}

fn numeric_filter_for_field(
    field: &LogField,
    value: &str,
) -> Result<Option<Vec<LogPredicate>>, LogsqlError> {
    let comparison = [
        (">=", NumericOp::GreaterOrEqual),
        ("<=", NumericOp::LessOrEqual),
        (">", NumericOp::Greater),
        ("<", NumericOp::Less),
    ]
    .into_iter()
    .find_map(|(prefix, operator)| value.strip_prefix(prefix).map(|value| (operator, value)));
    if let Some((operator, value)) = comparison {
        return Ok(Some(vec![LogPredicate::Numeric {
            field: field.clone(),
            operator,
            value: parse_numeric_value(value)?,
        }]));
    }
    let Some((inner, lower_operator, upper_operator)) = numeric_range_shape(value)? else {
        return Ok(None);
    };
    let (lower, upper) = inner.split_once(',').ok_or_else(|| {
        LogsqlError::malformed("LogsQL numeric range requires lower and upper bounds")
    })?;
    if upper.contains(',') {
        return Err(LogsqlError::malformed(
            "LogsQL numeric range accepts exactly two bounds",
        ));
    }
    Ok(Some(vec![
        LogPredicate::Numeric {
            field: field.clone(),
            operator: lower_operator,
            value: parse_numeric_value(lower.trim())?,
        },
        LogPredicate::Numeric {
            field: field.clone(),
            operator: upper_operator,
            value: parse_numeric_value(upper.trim())?,
        },
    ]))
}

fn numeric_range_shape(value: &str) -> Result<Option<(&str, NumericOp, NumericOp)>, LogsqlError> {
    let Some((inner, lower_operator)) = value
        .strip_prefix("range(")
        .map(|inner| (inner, NumericOp::Greater))
        .or_else(|| {
            value
                .strip_prefix("range[")
                .map(|inner| (inner, NumericOp::GreaterOrEqual))
        })
    else {
        // Only `range(` and `range[` open a numeric range; `ranges` or
        // `rangeland` is an ordinary word (#241).
        return Ok(None);
    };
    let (inner, upper_operator) = if let Some(inner) = inner.strip_suffix(')') {
        (inner, NumericOp::Less)
    } else if let Some(inner) = inner.strip_suffix(']') {
        (inner, NumericOp::LessOrEqual)
    } else {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL numeric range filter",
        ));
    };
    Ok(Some((inner, lower_operator, upper_operator)))
}

fn apply_safe_logical_pushdowns(
    predicate: &LogPredicate,
    spec: &mut QuerySpec,
) -> Result<(), LogsqlError> {
    match predicate {
        LogPredicate::And(predicates) => {
            for predicate in predicates {
                apply_safe_logical_pushdowns(predicate, spec)?;
            }
        }
        LogPredicate::Timestamp { minimum, maximum } => {
            if let Some(minimum) = minimum {
                spec.ts_min = Some(spec.ts_min.map_or(*minimum, |value| value.max(*minimum)));
            }
            if let Some(maximum) = maximum {
                spec.ts_max = Some(spec.ts_max.map_or(*maximum, |value| value.min(*maximum)));
            }
        }
        LogPredicate::Exact { field, value }
        | LogPredicate::TypedExact {
            field,
            value: Value::String(value),
        } => apply_exact_pushdown(field, value, spec)?,
        _ => {}
    }
    Ok(())
}

/// Add sound candidate pushdowns for an inherited global predicate without
/// replacing a conflicting exact constraint already owned by the local
/// query. The complete global predicate remains in `spec.predicate`, so these
/// fields are only read-pruning hints.
fn apply_safe_global_filter_pushdowns(
    predicate: &LogPredicate,
    spec: &mut QuerySpec,
) -> Result<(), LogsqlError> {
    match predicate {
        LogPredicate::And(predicates) => {
            for predicate in predicates {
                apply_safe_global_filter_pushdowns(predicate, spec)?;
            }
        }
        LogPredicate::Timestamp { minimum, maximum } => {
            if let Some(minimum) = minimum {
                spec.ts_min = Some(spec.ts_min.map_or(*minimum, |value| value.max(*minimum)));
            }
            if let Some(maximum) = maximum {
                spec.ts_max = Some(spec.ts_max.map_or(*maximum, |value| value.min(*maximum)));
            }
        }
        LogPredicate::Exact { field, value }
        | LogPredicate::TypedExact {
            field,
            value: Value::String(value),
        } => apply_compatible_global_exact_pushdown(field, value, spec)?,
        _ => {}
    }
    Ok(())
}

fn apply_compatible_global_exact_pushdown(
    field: &LogField,
    value: &str,
    spec: &mut QuerySpec,
) -> Result<(), LogsqlError> {
    match field {
        LogField::Level => {
            if !matches!(
                value,
                "debug"
                    | "info"
                    | "notice"
                    | "warning"
                    | "error"
                    | "critical"
                    | "alert"
                    | "emergency"
            ) {
                return Err(LogsqlError::malformed(format!(
                    "unsupported LogsQL level {value:?}"
                )));
            }
            if spec
                .level
                .as_deref()
                .is_none_or(|existing| existing == value)
            {
                spec.level = Some(value.to_owned());
            }
        }
        LogField::Metadata(path) if path.as_slice() == ["service"] => {
            if spec
                .service
                .as_deref()
                .is_none_or(|existing| existing == value)
            {
                spec.service = Some(value.to_owned());
            }
        }
        LogField::Metadata(path) if matches!(path.as_slice(), [key] if matches!(key.as_str(), "host" | "path" | "status")) =>
        {
            let key = &path[0];
            if spec
                .metadata_eq
                .get(key)
                .is_none_or(|existing| existing == value)
            {
                spec.metadata_eq.insert(key.clone(), value.to_owned());
            }
        }
        LogField::Message | LogField::Time | LogField::Metadata(_) | LogField::FieldPrefix(_) => {}
    }
    Ok(())
}

fn apply_exact_pushdown(
    field: &LogField,
    value: &str,
    spec: &mut QuerySpec,
) -> Result<(), LogsqlError> {
    match field {
        LogField::Level => {
            if !matches!(
                value,
                "debug"
                    | "info"
                    | "notice"
                    | "warning"
                    | "error"
                    | "critical"
                    | "alert"
                    | "emergency"
            ) {
                return Err(LogsqlError::malformed(format!(
                    "unsupported LogsQL level {value:?}"
                )));
            }
            push_level(spec, value.to_owned())?;
        }
        LogField::Metadata(path) if path.as_slice() == ["service"] => {
            push_metadata_eq(spec, "service", value.to_owned());
        }
        LogField::Metadata(path) if matches!(path.as_slice(), [key] if matches!(key.as_str(), "host" | "path" | "status")) =>
        {
            push_metadata_eq(spec, &path[0], value.to_owned());
        }
        LogField::Message | LogField::Time | LogField::Metadata(_) | LogField::FieldPrefix(_) => {}
    }
    Ok(())
}

/// Remove VictoriaLogs-compatible comments and one optional terminal
/// semicolon without changing byte offsets or line boundaries.
///
/// The common path borrows the caller's query. A copy is made only when a
/// comment or terminal semicolon actually needs to be replaced. LogsQL syntax
/// remains API-owned; this normalized text is never sent to the extension.
fn prepare_query_layout(input: &str) -> Result<Cow<'_, str>, LogsqlError> {
    let mut comment_ranges = Vec::new();
    let mut semicolons = Vec::new();
    let mut quote = None;
    let mut escaped = false;
    let mut comment_start = None;
    let mut last_meaningful = None;

    for (index, character) in input.char_indices() {
        if let Some(start) = comment_start {
            if character == '\n' {
                comment_ranges.push((start, index));
                comment_start = None;
            }
            continue;
        }

        if let Some((delimiter, _)) = quote {
            last_meaningful = Some(index);
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }

        match character {
            '#' => comment_start = Some(index),
            '"' | '\'' | '`' => {
                quote = Some((character, index));
                last_meaningful = Some(index);
            }
            ';' => {
                semicolons.push(index);
                last_meaningful = Some(index);
            }
            character if !character.is_whitespace() => last_meaningful = Some(index),
            _ => {}
        }
    }

    if let Some(start) = comment_start {
        comment_ranges.push((start, input.len()));
    }
    if let Some((_, start)) = quote {
        let (line, column) = source_line_column(input, start);
        return Err(LogsqlError::malformed(format!(
            "unterminated LogsQL quoted string starting at line {line}, column {column}"
        )));
    }

    if semicolons.len() > 1
        || semicolons
            .first()
            .is_some_and(|offset| Some(*offset) != last_meaningful)
    {
        let offset = semicolons
            .iter()
            .copied()
            .find(|offset| Some(*offset) != last_meaningful)
            .unwrap_or(semicolons[0]);
        let (line, column) = source_line_column(input, offset);
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL semicolon at line {line}, column {column}; only one terminal semicolon is allowed"
        )));
    }

    if comment_ranges.is_empty() && semicolons.is_empty() {
        return Ok(Cow::Borrowed(input));
    }

    let mut prepared = input.as_bytes().to_vec();
    for (start, end) in comment_ranges {
        prepared[start..end].fill(b' ');
    }
    if let Some(offset) = semicolons.first() {
        prepared[*offset] = b' ';
    }
    Ok(Cow::Owned(
        String::from_utf8(prepared).expect("ASCII replacement preserves valid UTF-8"),
    ))
}

fn source_line_column(source: &str, byte_offset: usize) -> (usize, usize) {
    let prefix = &source[..byte_offset];
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = prefix
        .rsplit_once('\n')
        .map_or(prefix, |(_, suffix)| suffix)
        .chars()
        .count()
        + 1;
    (line, column)
}

struct ParsedQueryOptions<'a> {
    body: &'a str,
    time_offset_ns: Option<i64>,
    /// Every declaration is parsed for strictness and request-cost
    /// accounting; VictoriaLogs retains only the final duplicate.
    global_filters: Vec<String>,
    /// Every declaration is validated even though this single-owner API
    /// cannot execute VictoriaLogs's cluster-only partial-response contract.
    allow_partial_response: Option<bool>,
}

const PARTIAL_RESPONSE_DEFERRED_MESSAGE: &str = "LogsQL allow_partial_response is deferred: Timeless has one authoritative SQLite/libSQL storage owner; partial responses require multiple independent storage owners, unavailable-owner error classification, deterministic merge, and explicit response-completeness metadata";

pub(crate) fn partial_response_deferred_error() -> LogsqlError {
    LogsqlError::unsupported(PARTIAL_RESPONSE_DEFERRED_MESSAGE)
}

fn parse_victorialogs_bool(value: &str) -> Option<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

pub(crate) fn parse_partial_response_http(value: &str) -> Result<bool, LogsqlError> {
    if value.is_empty() {
        // VictoriaLogs treats an empty form value as omitted and retains the
        // fail-closed default. Query-option values remain strictly required.
        return Ok(false);
    }
    parse_victorialogs_bool(value).ok_or_else(|| {
        LogsqlError::malformed(format!(
            "invalid LogsQL allow_partial_response HTTP parameter boolean {value:?}"
        ))
    })
}

/// Parse one optional leading VictoriaLogs `options(...)` clause and return
/// its API-owned declarations plus the remaining query body.
///
/// Option names are deliberately case-sensitive, while the `options` keyword
/// is case-insensitive. A duplicate option uses its last value and one
/// trailing comma is accepted, matching the pinned VictoriaLogs parser.
fn parse_leading_query_options(query: &str) -> Result<ParsedQueryOptions<'_>, LogsqlError> {
    const KEYWORD: &str = "options";

    let no_options = || ParsedQueryOptions {
        body: query,
        time_offset_ns: None,
        global_filters: Vec::new(),
        allow_partial_response: None,
    };

    let trimmed = query.trim_start();
    let Some(keyword) = trimmed.get(..KEYWORD.len()) else {
        return Ok(no_options());
    };
    if !keyword.eq_ignore_ascii_case(KEYWORD)
        || trimmed[KEYWORD.len()..]
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_alphanumeric() || character == '_')
    {
        return Ok(no_options());
    }
    let after_keyword = trimmed[KEYWORD.len()..].trim_start();
    if !after_keyword.starts_with('(') {
        return Ok(no_options());
    }
    let close = matching_query_parenthesis(after_keyword, 0)
        .map_err(|_| LogsqlError::malformed("unterminated LogsQL options(...) clause"))?;
    let body = after_keyword[close + 1..].trim_start();
    if body.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL options(...) must be followed by a query",
        ));
    }

    let mut inner = after_keyword[1..close].trim();
    if let Some(without_trailing_comma) = inner.strip_suffix(',') {
        inner = without_trailing_comma.trim_end();
    }
    if inner.is_empty() {
        return Ok(ParsedQueryOptions {
            body,
            time_offset_ns: None,
            global_filters: Vec::new(),
            allow_partial_response: None,
        });
    }

    let mut time_offset_ns = None;
    let mut global_filters = Vec::new();
    let mut allow_partial_response = None;
    for item in split_query_option_items(inner)? {
        let Some((name, value)) = split_query_option_assignment(&item) else {
            return Err(LogsqlError::malformed(format!(
                "LogsQL query option {item:?} requires '='"
            )));
        };
        let name = name.trim();
        let name = quoted_value(name)?.unwrap_or_else(|| name.to_owned());
        if name.is_empty() {
            return Err(LogsqlError::malformed(
                "LogsQL query option name must not be empty",
            ));
        }
        let value = value.trim();
        if value.is_empty() {
            return Err(LogsqlError::malformed(format!(
                "LogsQL {name} query option requires a value"
            )));
        }

        match name.as_str() {
            "time_offset" => {
                let duration = quoted_value(value)?.unwrap_or_else(|| value.to_owned());
                time_offset_ns = Some(
                    parse_victorialogs_human_duration(&duration).ok_or_else(|| {
                        LogsqlError::malformed(format!(
                            "invalid LogsQL time_offset duration {duration:?}"
                        ))
                    })?,
                );
            }
            // The all-depth Q03 detector normally handles these before this
            // parser. Keep the boundary explicit for quoted option names.
            "concurrency" | "parallel_readers" => {
                return Err(LogsqlError::unsupported(format!(
                    "LogsQL {name} query option is deferred: Timeless does not implement VictoriaLogs intra-query worker or reader fan-out"
                )))
            }
            "global_filter" => {
                global_filters.push(parse_global_filter_option_value(value)?);
            }
            "ignore_global_time_filter" => {
                return Err(LogsqlError::unsupported(format!(
                    "LogsQL {name} query option is not implemented yet"
                )))
            }
            "allow_partial_response" => {
                let value = quoted_value(value)?.unwrap_or_else(|| value.to_owned());
                let parsed = parse_victorialogs_bool(&value).ok_or_else(|| {
                    LogsqlError::malformed(format!(
                        "invalid LogsQL allow_partial_response boolean {value:?}"
                    ))
                })?;
                allow_partial_response = Some(parsed);
            }
            _ => {
                return Err(LogsqlError::malformed(format!(
                    "unknown LogsQL query option {name:?}"
                )))
            }
        }
    }
    Ok(ParsedQueryOptions {
        body,
        time_offset_ns,
        global_filters,
        allow_partial_response,
    })
}

fn parse_global_filter_option_value(value: &str) -> Result<String, LogsqlError> {
    let value = value.trim();
    if !value.starts_with('(') {
        return Err(LogsqlError::malformed(
            "LogsQL global_filter value must be parenthesized",
        ));
    }
    let close = matching_query_parenthesis(value, 0)
        .map_err(|_| LogsqlError::malformed("unterminated LogsQL global_filter value"))?;
    if close + 1 != value.len() {
        return Err(LogsqlError::malformed(
            "unexpected text after LogsQL global_filter value",
        ));
    }
    let source = value[1..close].trim();
    if source.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL global_filter requires a filter",
        ));
    }
    Ok(source.to_owned())
}

/// Split an options clause without confusing mixed-open time ranges such as
/// `_time:[start,end)` with the parentheses around `global_filter=(...)`.
fn split_query_option_items(value: &str) -> Result<Vec<String>, LogsqlError> {
    let mut output = Vec::new();
    let mut start = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut groups = Vec::new();

    for (index, character) in value.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' | '[' | '{' => groups.push(QueryOptionGroup {
                open: character,
                time_range: is_query_option_time_range_open(value, index),
            }),
            ')' | ']' | '}' => close_query_group(&mut groups, character)?,
            ',' if groups.is_empty() => {
                output.push(value[start..index].trim().to_owned());
                start = index + character.len_utf8();
            }
            _ => {}
        }
    }
    if quote.is_some() || !groups.is_empty() {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL query option expression",
        ));
    }
    output.push(value[start..].trim().to_owned());
    if output.iter().any(String::is_empty) {
        return Err(LogsqlError::malformed(
            "empty item in LogsQL options clause",
        ));
    }
    Ok(output)
}

fn matching_query_parenthesis(value: &str, open: usize) -> Result<usize, LogsqlError> {
    let mut groups = Vec::new();
    let mut quote = None;
    let mut escaped = false;
    for (relative, character) in value[open..].char_indices() {
        let index = open + relative;
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' | '[' | '{' => groups.push(QueryOptionGroup {
                open: character,
                time_range: is_query_option_time_range_open(value, index),
            }),
            ')' | ']' | '}' => {
                close_query_group(&mut groups, character)?;
                if groups.is_empty() {
                    return Ok(index);
                }
            }
            _ => {}
        }
    }
    Err(LogsqlError::malformed(
        "unterminated LogsQL query option group",
    ))
}

#[derive(Clone, Copy)]
struct QueryOptionGroup {
    open: char,
    time_range: bool,
}

fn is_query_option_time_range_open(value: &str, index: usize) -> bool {
    value[..index].trim_end().ends_with("_time:")
}

fn close_query_group(groups: &mut Vec<QueryOptionGroup>, close: char) -> Result<(), LogsqlError> {
    let group = groups
        .pop()
        .ok_or_else(|| LogsqlError::malformed("unmatched LogsQL query option closing group"))?;
    let compatible = matches!((group.open, close), ('(', ')') | ('[', ']') | ('{', '}'))
        || (group.time_range && matches!((group.open, close), ('[', ')') | ('(', ']')));
    if !compatible {
        return Err(LogsqlError::malformed(
            "mismatched LogsQL query option group",
        ));
    }
    Ok(())
}

fn split_query_option_assignment(item: &str) -> Option<(&str, &str)> {
    let mut quote = None;
    let mut escaped = false;
    let mut depth = 0usize;
    for (index, character) in item.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' | '[' => depth = depth.saturating_add(1),
            ')' | ']' => depth = depth.saturating_sub(1),
            '=' if depth == 0 => return Some((&item[..index], &item[index + 1..])),
            _ => {}
        }
    }
    None
}

/// Reject VictoriaLogs stream selectors before planning or storage access.
///
/// An unquoted `{` is reserved for `_stream:{...}` (the `_stream:` prefix is
/// optional) in LogsQL except inside the grammar's explicit `rows(...)`
/// inline-data source. Timeless deliberately does not reinterpret a selector
/// as a row-metadata predicate: VictoriaLogs applies it to an ingestion-owned,
/// tenant-scoped stream identity before evaluating ordinary row filters.
/// Comments have already been blanked by `prepare_query_layout`, preserving
/// source offsets, while quoted braces and inline-row objects remain data.
fn reject_deferred_stream_selectors(query: &str) -> Result<(), LogsqlError> {
    let mut quote = None;
    let mut escaped = false;
    let mut inline_rows_groups = Vec::new();
    for (index, character) in query.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '(' => {
                enter_parenthesized_group(query, index, &mut inline_rows_groups);
            }
            ')' => {
                inline_rows_groups.pop();
            }
            '{' if !inline_rows_groups.last().copied().unwrap_or(false) => {
                let (line, column) = source_line_column(query, index);
                return Err(LogsqlError::unsupported(format!(
                    "LogsQL stream selector at line {line}, column {column} is deferred: Timeless does not store a VictoriaLogs-compatible stream identity"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Reject the reserved VictoriaLogs `_stream_id:<id>` filter before Timeless
/// can reinterpret it as ordinary row metadata equality.
///
/// Bare `_stream_id` words, values containing that text, projections, nested
/// metadata paths, and inline `rows(...)` objects remain ordinary data. Both
/// quoted and unquoted top-level field spellings are recognized.
fn reject_deferred_stream_id_filters(query: &str) -> Result<(), LogsqlError> {
    let mut quote = None;
    let mut escaped = false;
    let mut inline_rows_groups = Vec::new();
    for (index, character) in query.char_indices() {
        if let Some((delimiter, quote_start)) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
                let after_quote = index + character.len_utf8();
                let is_stream_id_field = !inline_rows_groups.last().copied().unwrap_or(false)
                    && quoted_value(&query[quote_start..after_quote])?.as_deref()
                        == Some("_stream_id")
                    && query[after_quote..]
                        .chars()
                        .find(|character| !character.is_whitespace())
                        == Some(':');
                if is_stream_id_field {
                    return deferred_stream_id_error(query, quote_start);
                }
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some((character, index)),
            '(' => enter_parenthesized_group(query, index, &mut inline_rows_groups),
            ')' => {
                inline_rows_groups.pop();
            }
            '_' if !inline_rows_groups.last().copied().unwrap_or(false)
                && query[index..]
                    .get(.."_stream_id".len())
                    .is_some_and(|field| field.eq_ignore_ascii_case("_stream_id")) =>
            {
                let before_is_field_boundary = query[..index]
                    .chars()
                    .next_back()
                    .is_none_or(|character| !logsql_word_char(character) && character != '.');
                let after_name = index + "_stream_id".len();
                let after_is_field_boundary = query[after_name..]
                    .chars()
                    .next()
                    .is_none_or(|character| !logsql_word_char(character) && character != '.');
                let followed_by_colon = query[after_name..]
                    .chars()
                    .find(|character| !character.is_whitespace())
                    == Some(':');
                if before_is_field_boundary && after_is_field_boundary && followed_by_colon {
                    return deferred_stream_id_error(query, index);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn enter_parenthesized_group(query: &str, open: usize, inline_rows_groups: &mut Vec<bool>) {
    let prefix = query[..open].trim_end();
    let identifier_start = prefix
        .char_indices()
        .rev()
        .find(|(_, character)| !character.is_ascii_alphanumeric() && *character != '_')
        .map_or(0, |(offset, character)| offset + character.len_utf8());
    let begins_inline_rows = prefix[identifier_start..].eq_ignore_ascii_case("rows");
    let nested_inline_rows = inline_rows_groups.last().copied().unwrap_or(false);
    inline_rows_groups.push(begins_inline_rows || nested_inline_rows);
}

fn deferred_stream_id_error(query: &str, offset: usize) -> Result<(), LogsqlError> {
    let (line, column) = source_line_column(query, offset);
    Err(LogsqlError::unsupported(format!(
        "LogsQL _stream_id filter at line {line}, column {column} is deferred: Timeless does not store a VictoriaLogs-compatible stream identity"
    )))
}

/// Reject VictoriaLogs intra-query parallelism controls before planning.
///
/// Each Timeless log query deliberately owns one public SQLite cursor on one
/// reader thread. The server-wide reader pool admits independent requests; it
/// cannot be relabeled as VictoriaLogs CPU-worker or I/O-reader fan-out within
/// one query. Comments have already been blanked without changing offsets.
fn reject_deferred_query_parallelism_options(query: &str) -> Result<(), LogsqlError> {
    let mut cursor = 0usize;
    let mut quote = None;
    let mut escaped = false;

    while cursor < query.len() {
        let character = query[cursor..].chars().next().unwrap();
        let width = character.len_utf8();
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            cursor += width;
            continue;
        }

        match character {
            '"' | '\'' | '`' => {
                quote = Some(character);
                cursor += width;
            }
            character if character.is_ascii_alphabetic() || character == '_' => {
                let token_start = cursor;
                cursor += width;
                while cursor < query.len() {
                    let next = query[cursor..].chars().next().unwrap();
                    if !next.is_ascii_alphanumeric() && next != '_' {
                        break;
                    }
                    cursor += next.len_utf8();
                }
                if !query[token_start..cursor].eq_ignore_ascii_case("options") {
                    continue;
                }
                let mut open = cursor;
                while open < query.len() {
                    let next = query[open..].chars().next().unwrap();
                    if !next.is_whitespace() {
                        break;
                    }
                    open += next.len_utf8();
                }
                if query[open..].starts_with('(') {
                    cursor = reject_deferred_parallelism_inside_options(query, open)?;
                }
            }
            _ => cursor += width,
        }
    }
    Ok(())
}

fn reject_deferred_parallelism_inside_options(
    query: &str,
    open: usize,
) -> Result<usize, LogsqlError> {
    let mut cursor = open + 1;
    let mut depth = 1usize;
    let mut quote = None;
    let mut escaped = false;
    let mut expect_option_name = true;

    while cursor < query.len() {
        let character = query[cursor..].chars().next().unwrap();
        let width = character.len_utf8();
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            cursor += width;
            continue;
        }

        match character {
            '"' | '\'' | '`' => {
                quote = Some(character);
                if depth == 1 && expect_option_name {
                    expect_option_name = false;
                }
                cursor += width;
            }
            '(' => {
                depth += 1;
                cursor += width;
            }
            ')' if depth == 1 => return Ok(cursor + width),
            ')' => {
                depth -= 1;
                cursor += width;
            }
            ',' if depth == 1 => {
                expect_option_name = true;
                cursor += width;
            }
            character if depth == 1 && expect_option_name && character.is_whitespace() => {
                cursor += width;
            }
            character
                if depth == 1
                    && expect_option_name
                    && (character.is_ascii_alphabetic() || character == '_') =>
            {
                let option_start = cursor;
                cursor += width;
                while cursor < query.len() {
                    let next = query[cursor..].chars().next().unwrap();
                    if !next.is_ascii_alphanumeric() && next != '_' {
                        break;
                    }
                    cursor += next.len_utf8();
                }
                let option = &query[option_start..cursor];
                if matches!(option, "concurrency" | "parallel_readers") {
                    let (line, column) = source_line_column(query, option_start);
                    return Err(LogsqlError::unsupported(format!(
                        "LogsQL {option} query option at line {line}, column {column} is deferred: Timeless executes each log query through one public SQLite cursor; server reader pools and request admission do not implement VictoriaLogs intra-query CPU or I/O parallelism"
                    )));
                }
                expect_option_name = false;
            }
            _ => {
                if depth == 1 && expect_option_name {
                    expect_option_name = false;
                }
                cursor += width;
            }
        }
    }

    Ok(cursor)
}

/// Reject the VictoriaLogs `stream_context` pipe before planning or storage.
///
/// The operation performs additional tenant- and `_stream_id`-scoped reads
/// around every matching row. Timeless cannot reinterpret it as adjacency in
/// the ordinary row result because the retained format has no compatible
/// stored stream identity. Base-filter words, quoted text, comments, field
/// names, and quoted pipeline separators remain ordinary data; a genuine
/// nested query pipe is rejected under the same prerequisite.
fn reject_deferred_stream_context_pipe(query: &str) -> Result<(), LogsqlError> {
    let mut quote = None;
    let mut escaped = false;
    for (separator, character) in query.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' | '`' => quote = Some(character),
            '|' => {
                let after_separator = separator + character.len_utf8();
                let tail = &query[after_separator..];
                let operation = tail.trim_start();
                let leading_bytes = tail.len() - operation.len();
                let operation_end = operation
                    .char_indices()
                    .find(|(_, character)| character.is_whitespace())
                    .map_or(operation.len(), |(offset, _)| offset);
                if operation[..operation_end].eq_ignore_ascii_case("stream_context") {
                    let (line, column) = source_line_column(query, after_separator + leading_bytes);
                    return Err(LogsqlError::unsupported(format!(
                        "LogsQL stream_context pipe at line {line}, column {column} is deferred: Timeless does not store the VictoriaLogs-compatible stream identity required for same-stream surrounding reads"
                    )));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn pipeline_segments(input: &str) -> Result<Vec<&str>, LogsqlError> {
    let mut segments = Vec::new();
    let mut start = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut groups = 0usize;
    for (index, character) in input.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        if matches!(character, '"' | '\'' | '`') {
            quote = Some(character);
        } else if matches!(character, '(' | '[') {
            groups = groups.saturating_add(1);
        } else if matches!(character, ')' | ']') {
            groups = groups
                .checked_sub(1)
                .ok_or_else(|| LogsqlError::malformed("unmatched LogsQL closing group"))?;
        } else if character == '|' && groups == 0 {
            segments.push(&input[start..index]);
            start = index + character.len_utf8();
        }
    }
    if quote.is_some() {
        return Err(LogsqlError::malformed("unterminated LogsQL quoted string"));
    }
    if groups != 0 {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL parenthesized expression",
        ));
    }
    segments.push(&input[start..]);
    Ok(segments)
}

fn parse_pipeline_usize(command: &str, value: &str) -> Result<usize, LogsqlError> {
    value
        .parse::<usize>()
        .map_err(|_| LogsqlError::malformed(format!("invalid LogsQL {command} value {value:?}")))
}

fn advance_pipeline(stage: &mut u8, next: u8, name: &str) -> Result<(), LogsqlError> {
    if next <= *stage {
        return Err(LogsqlError::unsupported(format!(
            "duplicate or out-of-order LogsQL {name} pipeline"
        )));
    }
    *stage = next;
    Ok(())
}

/// A preceding offset/limit changes the input count and must be replayed over
/// rows. A later pagination stage instead applies to the aggregate result.
fn advance_count_pipeline(stage: &mut u8) -> bool {
    let requires_rows = *stage >= 2;
    *stage = 4;
    requires_rows
}

fn is_sort_pipe(segment: &str) -> bool {
    is_first_last_pipe(segment, "sort") || is_first_last_pipe(segment, "order")
}

fn is_stats_pipe(segment: &str) -> bool {
    let operation = "stats";
    segment
        .get(..operation.len())
        .is_some_and(|command| command.eq_ignore_ascii_case(operation))
        && segment[operation.len()..]
            .chars()
            .next()
            .is_some_and(char::is_whitespace)
}

fn parse_sort_pipe(segment: &str) -> Result<PipelineOp, LogsqlError> {
    let operation = segment.split_whitespace().next().unwrap_or("sort");
    let tokens = lex_first_pipe(segment, operation)?;
    let mut cursor = 1;
    if tokens
        .get(cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case("by"))
    {
        cursor += 1;
    }
    if tokens.get(cursor).is_none_or(|token| token != "(") {
        return Err(LogsqlError::unsupported(
            "LogsQL sort requires explicit parenthesized fields",
        ));
    }
    let fields = parse_first_sort_fields(&tokens, &mut cursor, operation)?;
    if fields.is_empty() {
        return Err(LogsqlError::unsupported(
            "LogsQL sort requires at least one explicit field",
        ));
    }
    let descending = match tokens.get(cursor).map(String::as_str) {
        Some(direction) if direction.eq_ignore_ascii_case("desc") => {
            cursor += 1;
            true
        }
        Some(direction) if direction.eq_ignore_ascii_case("asc") => {
            cursor += 1;
            false
        }
        _ => false,
    };
    if let Some(token) = tokens.get(cursor) {
        if ["limit", "offset", "rank", "partition"]
            .iter()
            .any(|keyword| token.eq_ignore_ascii_case(keyword))
        {
            return Err(LogsqlError::unsupported("LogsQL sort inline limit/offset/rank/partition clauses are unsupported; use following offset and limit pipes"));
        }
        return Err(LogsqlError::malformed(format!(
            "unexpected LogsQL sort token {token:?}"
        )));
    }
    if let [PipelineSortField {
        field: PipelineField::Exact { path, .. },
        descending: field_descending,
    }] = fields.as_slice()
    {
        if path == &["_time"] {
            return Ok(PipelineOp::SortTime {
                descending: descending ^ field_descending,
            });
        }
    }
    Ok(PipelineOp::SortFields { fields, descending })
}

enum LogsqlTerm {
    Token(String),
    Message(String),
}

fn logsql_terms(input: &str) -> Result<Vec<LogsqlTerm>, LogsqlError> {
    let mut raw_terms = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut time_range = false;
    let mut numeric_range = false;
    let mut parenthesis_depth = 0usize;
    for character in input.chars() {
        if let Some(delimiter) = quote {
            current.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        if matches!(character, '"' | '\'' | '`') {
            quote = Some(character);
            current.push(character);
            continue;
        }
        current.push(character);
        if matches!(character, '(' | '[') {
            let prefix = &current[..current.len() - 1];
            let active_prefix = prefix
                .rsplit(|character: char| character.is_whitespace() || character == '(')
                .next()
                .unwrap_or(prefix);
            if active_prefix == "_time:" {
                time_range = true;
            } else if is_time_range_prefix(active_prefix) {
                numeric_range = true;
            }
        }
        if time_range && matches!(character, ']' | ')') {
            time_range = false;
        } else if numeric_range && matches!(character, ']' | ')') {
            numeric_range = false;
        } else if !time_range && !numeric_range && character == '(' {
            parenthesis_depth = parenthesis_depth.saturating_add(1);
        } else if !time_range && !numeric_range && character == ')' {
            parenthesis_depth = parenthesis_depth
                .checked_sub(1)
                .ok_or_else(|| LogsqlError::malformed("unmatched LogsQL closing parenthesis"))?;
        }
        if character.is_whitespace() && !time_range && !numeric_range && parenthesis_depth == 0 {
            current.pop();
            if !current.is_empty() {
                raw_terms.push(std::mem::take(&mut current));
            }
        }
    }
    if quote.is_some() {
        return Err(LogsqlError::malformed("unterminated LogsQL quoted string"));
    }
    if time_range {
        return Err(LogsqlError::malformed("unterminated LogsQL time range"));
    }
    if numeric_range {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL numeric range filter",
        ));
    }
    if parenthesis_depth != 0 {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL parenthesized expression",
        ));
    }
    if !current.is_empty() {
        raw_terms.push(current);
    }

    let raw_terms = combine_repeating_time_range_offset_terms(raw_terms)?;
    let mut terms = Vec::with_capacity(raw_terms.len());
    for raw in raw_terms {
        if let Some((message, consumed)) = parse_quoted_prefix(&raw)? {
            if consumed == raw.len() {
                terms.push(LogsqlTerm::Message(message));
                continue;
            }
        }
        terms.push(LogsqlTerm::Token(raw));
    }
    Ok(terms)
}

fn combine_repeating_time_range_offset_terms(
    raw_terms: Vec<String>,
) -> Result<Vec<String>, LogsqlError> {
    let mut combined = Vec::with_capacity(raw_terms.len());
    let mut index = 0usize;
    while index < raw_terms.len() {
        let term = &raw_terms[index];
        if let Some(function) = time_filter_offset_name(term) {
            if raw_terms
                .get(index + 1)
                .is_some_and(|value| value.eq_ignore_ascii_case("offset"))
            {
                let duration = raw_terms.get(index + 2).ok_or_else(|| {
                    LogsqlError::malformed(format!(
                        "LogsQL {function} offset requires one duration"
                    ))
                })?;
                combined.push(format!("{term} offset {duration}"));
                index += 3;
                continue;
            }
        }
        combined.push(term.clone());
        index += 1;
    }
    Ok(combined)
}

fn required_logsql_value(token: &str, prefix: &str) -> Result<String, LogsqlError> {
    let value = token
        .strip_prefix(prefix)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| LogsqlError::malformed(format!("LogsQL {prefix} term requires a value")))?;
    Ok(quoted_value(value)?.unwrap_or_else(|| value.to_owned()))
}

/// The legacy `level:x` / `service:x` shortcut applies only to a plain word
/// or one quoted value; any other value syntax (`api*`, `~"re"`, `i(...)`,
/// `exact(...)`, ...) goes through the general field filter, which the
/// shortcut used to swallow as a literal (#226).
fn uses_legacy_exact_syntax(token: &str, prefix: &str) -> bool {
    token.strip_prefix(prefix).is_some_and(|value| {
        // An empty value takes it too, for its `requires a value` error.
        value.chars().all(logsql_word_char) || matches!(quoted_value(value), Ok(Some(_)))
    })
}

fn apply_metadata_filter(
    spec: &mut QuerySpec,
    token: &str,
    context: &mut ParseContext,
) -> Result<(), LogsqlError> {
    let Some((operator, typed)) = metadata_operator(token) else {
        return Err(LogsqlError::unsupported(format!(
            "unsupported LogsQL term {token:?}"
        )));
    };
    let operator_width = if typed { 2 } else { 1 };
    let field_text = &token[..operator];
    let value = &token[operator + operator_width..];
    let field = parse_field_selector(field_text)?;
    if matches!(field, LogField::FieldPrefix(_)) {
        append_predicate(spec, compile_field_filter(&field, value, typed, context)?);
        return Ok(());
    }
    let path = parse_field_path(field_text)?;
    if typed {
        if let Some(value) = parse_exact_prefix_argument(value)? {
            append_predicate(
                spec,
                LogPredicate::ExactPrefix {
                    field: log_field(&path),
                    value,
                },
            );
            return Ok(());
        }
    } else if let Some(exact) = parse_exact_filter(value)? {
        append_predicate(spec, exact.predicate(log_field(&path)));
        return Ok(());
    } else if let Some(predicate) = parse_common_case_filter(value, log_field(&path), context)? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(exact) = parse_multi_exact_filter(value, context)? {
        append_predicate(spec, exact.predicate(log_field(&path)));
        return Ok(());
    } else if let Some(predicate) = parse_contains_filter(value, log_field(&path), context)? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_sequence_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_json_array_contains_any_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_ipv4_range_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_ipv6_range_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_string_range_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_len_range_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    } else if let Some(predicate) = parse_field_comparison_filter(value, log_field(&path))? {
        append_predicate(spec, predicate);
        return Ok(());
    }
    if !typed {
        if let Some(predicate) = parse_case_insensitive_filter(value)? {
            append_predicate(spec, predicate_for_field(predicate, &log_field(&path)));
            return Ok(());
        }
        if let Some(matcher) = parse_pattern_match_filter(value)? {
            append_predicate(
                spec,
                LogPredicate::PatternMatch {
                    field: log_field(&path),
                    matcher,
                },
            );
            return Ok(());
        }
        if let Some(regex) = parse_regexp_filter(value)? {
            append_predicate(
                spec,
                LogPredicate::Regex {
                    field: log_field(&path),
                    regex,
                },
            );
            return Ok(());
        }
        if let Some(value) = parse_substring_filter(value)? {
            append_predicate(
                spec,
                LogPredicate::Substring {
                    field: log_field(&path),
                    value,
                    case_insensitive: false,
                },
            );
            return Ok(());
        }
        if let Some((value, phrase)) = parse_prefix_filter(value)? {
            append_predicate(
                spec,
                LogPredicate::Prefix {
                    field: log_field(&path),
                    value,
                    phrase,
                    case_insensitive: false,
                },
            );
            return Ok(());
        }
        if let Some(kind) = value_type_filter(value)? {
            append_predicate(
                spec,
                LogPredicate::ValueType {
                    field: log_field(&path),
                    kind,
                },
            );
            return Ok(());
        }
        if let Some(predicates) = numeric_filter(&path, value)? {
            for predicate in predicates {
                append_predicate(spec, predicate);
            }
            return Ok(());
        }
    }
    if !typed && empty_group_value(value)? {
        append_predicate(
            spec,
            LogPredicate::Empty {
                field: log_field(&path),
            },
        );
        return Ok(());
    }
    if !typed && value == "*" {
        append_predicate(
            spec,
            LogPredicate::AnyValue {
                field: log_field(&path),
            },
        );
        return Ok(());
    }
    let expected = parse_metadata_value(value, typed)?;

    if path.as_slice() == ["level"] {
        let Value::String(level) = expected else {
            return Err(LogsqlError::unsupported(
                "LogsQL level exact matching requires a string value",
            ));
        };
        push_level(spec, level)?;
        return Ok(());
    }
    if matches!(path.as_slice(), [field] if field == "_msg" || field == "message") {
        let Value::String(value) = expected else {
            return Err(LogsqlError::unsupported(
                "LogsQL message exact matching requires a string value",
            ));
        };
        append_predicate(
            spec,
            LogPredicate::Exact {
                field: LogField::Message,
                value,
            },
        );
        return Ok(());
    }

    // Reuse declared posting-list columns as a sound candidate prefilter.
    // The typed predicate remains in metadata_exact, so a JSON number `500`
    // never aliases the string `"500"` after decoding.
    if path.len() == 1 {
        let key = &path[0];
        if matches!(key.as_str(), "service" | "host" | "path" | "status") {
            if let Value::String(value) = &expected {
                push_metadata_eq(spec, key, value.clone());
            }
        }
    }
    spec.metadata_exact.push(MetadataExact { path, expected });
    Ok(())
}

fn value_type_filter(value: &str) -> Result<Option<ValueTypeKind>, LogsqlError> {
    let Some(inner) = value.strip_prefix("value_type(") else {
        return Ok(None);
    };
    let inner = inner
        .strip_suffix(')')
        .ok_or_else(|| LogsqlError::malformed("unterminated LogsQL value_type filter"))?;
    let kind = match inner {
        "string" => ValueTypeKind::String,
        "uint64" => ValueTypeKind::Uint64,
        "int64" => ValueTypeKind::Int64,
        "float64" => ValueTypeKind::Float64,
        "bool" => ValueTypeKind::Bool,
        "null" => ValueTypeKind::Null,
        "array" => ValueTypeKind::Array,
        "object" => ValueTypeKind::Object,
        "number" => ValueTypeKind::Number,
        "const" | "dict" | "ipv4" | "iso8601" => {
            return Err(LogsqlError::unsupported(format!(
                "LogsQL value_type({inner}) is a VictoriaLogs physical encoding; Timeless exposes retained logical value types"
            )))
        }
        _ => {
            return Err(LogsqlError::malformed(format!(
                "unknown LogsQL logical value type {inner:?}"
            )))
        }
    };
    Ok(Some(kind))
}

fn numeric_filter(path: &[String], value: &str) -> Result<Option<Vec<LogPredicate>>, LogsqlError> {
    numeric_filter_for_field(&log_field(path), value)
}

fn parse_numeric_value(value: &str) -> Result<serde_json::Number, LogsqlError> {
    match serde_json::from_str::<Value>(value) {
        Ok(Value::Number(value)) => Ok(value),
        _ => Err(LogsqlError::malformed(format!(
            "LogsQL numeric filter requires a JSON number, not {value:?}"
        ))),
    }
}

fn empty_group_value(value: &str) -> Result<bool, LogsqlError> {
    let Some(inner) = value
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
    else {
        return Ok(false);
    };
    Ok(quoted_value(inner)?.is_some_and(|value| value.is_empty()))
}

fn log_field(path: &[String]) -> LogField {
    match path {
        [field] if field == "_msg" || field == "message" => LogField::Message,
        [field] if field == "level" => LogField::Level,
        [field] if field == "_time" => LogField::Time,
        _ => LogField::Metadata(path.to_vec()),
    }
}

fn parse_field_selector(field: &str) -> Result<LogField, LogsqlError> {
    if field.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL metadata filter requires a field name",
        ));
    }
    if let Some((decoded, consumed)) = parse_quoted_prefix(field)? {
        let suffix = &field[consumed..];
        if suffix == "*" {
            return Ok(LogField::FieldPrefix(decoded));
        }
        if suffix.is_empty() {
            if decoded.is_empty() {
                return Err(LogsqlError::malformed(
                    "LogsQL metadata filter requires a non-empty field name",
                ));
            }
            return Ok(log_field(&[decoded]));
        }
        return Err(LogsqlError::malformed(format!(
            "unexpected characters after LogsQL quoted field {field:?}"
        )));
    }
    if let Some(prefix) = field.strip_suffix('*') {
        if prefix.contains('*')
            || prefix.chars().any(|character| {
                character.is_whitespace() || matches!(character, ':' | '"' | '\'' | '`')
            })
        {
            return Err(LogsqlError::malformed(format!(
                "invalid LogsQL field prefix {field:?}"
            )));
        }
        return Ok(LogField::FieldPrefix(prefix.to_owned()));
    }
    if field.contains('*') {
        return Err(LogsqlError::malformed(format!(
            "invalid LogsQL wildcard field {field:?}"
        )));
    }
    Ok(log_field(&parse_field_path(field)?))
}

fn metadata_operator(token: &str) -> Option<(usize, bool)> {
    let mut quote = None;
    let mut escaped = false;
    let mut parenthesis_depth = 0usize;
    for (index, character) in token.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' && delimiter != '`' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        if matches!(character, '"' | '\'' | '`') {
            quote = Some(character);
        } else if character == '(' {
            parenthesis_depth = parenthesis_depth.saturating_add(1);
        } else if character == ')' {
            parenthesis_depth = parenthesis_depth.saturating_sub(1);
        } else if character == ':' && parenthesis_depth == 0 {
            return Some((index, token[index + 1..].starts_with('=')));
        }
    }
    None
}

fn parse_field_path(field: &str) -> Result<Vec<String>, LogsqlError> {
    if field.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL metadata filter requires a field name",
        ));
    }
    if let Some(field) = quoted_value(field)? {
        if field.is_empty() {
            return Err(LogsqlError::malformed(
                "LogsQL metadata filter requires a non-empty field name",
            ));
        }
        return Ok(vec![field]);
    }
    let path = field
        .split('.')
        .map(str::trim)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if path.iter().any(|segment| {
        segment.is_empty()
            || segment.chars().any(|character| {
                character.is_whitespace()
                    || matches!(character, ':' | '"' | '\'' | '`')
                    || character == '*'
            })
    }) {
        return Err(LogsqlError::malformed(format!(
            "invalid LogsQL metadata field path {field:?}"
        )));
    }
    Ok(path)
}

fn parse_metadata_value(value: &str, typed: bool) -> Result<Value, LogsqlError> {
    if value.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL metadata filter requires a value; quote an empty string as \"\"",
        ));
    }
    if let Some(value) = quoted_value(value)? {
        return Ok(Value::String(value));
    }
    if !typed {
        return Ok(Value::String(value.to_owned()));
    }
    match value {
        "null" => Ok(Value::Null),
        "true" => Ok(Value::Bool(true)),
        "false" => Ok(Value::Bool(false)),
        _ => match serde_json::from_str::<Value>(value) {
            Ok(value @ Value::Number(_)) => Ok(value),
            Ok(Value::Array(_) | Value::Object(_)) => Err(LogsqlError::unsupported(
                "P0 typed LogsQL equality supports JSON primitives; select a nested leaf for arrays or objects",
            )),
            Ok(Value::String(value)) => Ok(Value::String(value)),
            Ok(Value::Null | Value::Bool(_)) => unreachable!("handled above"),
            Err(_) => Ok(Value::String(value.to_owned())),
        },
    }
}

fn quoted_value(value: &str) -> Result<Option<String>, LogsqlError> {
    let Some((decoded, consumed)) = parse_quoted_prefix(value)? else {
        return Ok(None);
    };
    if consumed != value.len() {
        return Err(LogsqlError::malformed(format!(
            "unexpected characters after LogsQL quoted value {value:?}"
        )));
    }
    Ok(Some(decoded))
}

fn parse_quoted_prefix(value: &str) -> Result<Option<(String, usize)>, LogsqlError> {
    let Some(delimiter) = value.chars().next() else {
        return Ok(None);
    };
    if !matches!(delimiter, '"' | '\'' | '`') {
        return Ok(None);
    }
    let mut escaped = false;
    for (relative, character) in value[delimiter.len_utf8()..].char_indices() {
        let index = delimiter.len_utf8() + relative;
        if delimiter != '`' {
            if escaped {
                escaped = false;
                continue;
            }
            if character == '\\' {
                escaped = true;
                continue;
            }
        }
        if character == delimiter {
            let inner = &value[delimiter.len_utf8()..index];
            let decoded = if delimiter == '`' {
                inner.to_owned()
            } else {
                decode_quoted_escapes(inner)?
            };
            return Ok(Some((decoded, index + delimiter.len_utf8())));
        }
    }
    Err(LogsqlError::malformed(format!(
        "unterminated LogsQL quoted value {value:?}"
    )))
}

fn decode_quoted_escapes(value: &str) -> Result<String, LogsqlError> {
    let mut decoded = Vec::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'\\' {
            let character = value[index..]
                .chars()
                .next()
                .expect("index remains on a UTF-8 boundary");
            let width = character.len_utf8();
            decoded.extend_from_slice(&bytes[index..index + width]);
            index += width;
            continue;
        }
        index += 1;
        let escape = *bytes.get(index).ok_or_else(|| {
            LogsqlError::malformed("LogsQL quoted value ends with an incomplete escape")
        })?;
        index += 1;
        match escape {
            b'a' => decoded.push(0x07),
            b'b' => decoded.push(0x08),
            b'f' => decoded.push(0x0c),
            b'n' => decoded.push(b'\n'),
            b'r' => decoded.push(b'\r'),
            b't' => decoded.push(b'\t'),
            b'v' => decoded.push(0x0b),
            b'\\' => decoded.push(b'\\'),
            b'\'' => decoded.push(b'\''),
            b'"' => decoded.push(b'"'),
            b'x' => {
                let value = decode_digits(bytes, &mut index, 2, 16)?;
                decoded.push(value as u8);
            }
            b'u' => {
                let value = decode_digits(bytes, &mut index, 4, 16)?;
                push_unicode_escape(&mut decoded, value)?;
            }
            b'U' => {
                let value = decode_digits(bytes, &mut index, 8, 16)?;
                push_unicode_escape(&mut decoded, value)?;
            }
            b'0'..=b'7' => {
                index -= 1;
                let value = decode_digits(bytes, &mut index, 3, 8)?;
                if value > u8::MAX as u32 {
                    return Err(LogsqlError::malformed(
                        "LogsQL octal escape exceeds one byte",
                    ));
                }
                decoded.push(value as u8);
            }
            _ => {
                return Err(LogsqlError::malformed(format!(
                    "invalid LogsQL quoted escape \\{}",
                    char::from(escape)
                )))
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| {
        LogsqlError::unsupported(
            "LogsQL byte escape decodes to non-UTF-8 data, which the retained log model cannot store",
        )
    })
}

fn decode_digits(
    bytes: &[u8],
    index: &mut usize,
    count: usize,
    radix: u32,
) -> Result<u32, LogsqlError> {
    let end = index
        .checked_add(count)
        .ok_or_else(|| LogsqlError::malformed("LogsQL quoted numeric escape length overflows"))?;
    let digits = bytes
        .get(*index..end)
        .ok_or_else(|| LogsqlError::malformed("incomplete LogsQL quoted numeric escape"))?;
    let mut value = 0u32;
    for digit in digits {
        let digit = char::from(*digit).to_digit(radix).ok_or_else(|| {
            LogsqlError::malformed("invalid digit in LogsQL quoted numeric escape")
        })?;
        value = value * radix + digit;
    }
    *index = end;
    Ok(value)
}

fn push_unicode_escape(decoded: &mut Vec<u8>, value: u32) -> Result<(), LogsqlError> {
    let character = char::from_u32(value).ok_or_else(|| {
        LogsqlError::malformed(format!("invalid LogsQL Unicode escape U+{value:04X}"))
    })?;
    let mut buffer = [0; 4];
    decoded.extend_from_slice(character.encode_utf8(&mut buffer).as_bytes());
    Ok(())
}

fn parse_duration_ms(value: &str) -> Option<i64> {
    let split = value.find(|character: char| !character.is_ascii_digit())?;
    let count: i64 = value[..split].parse().ok()?;
    let multiplier = match &value[split..] {
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    count.checked_mul(multiplier)
}

fn parse_repeating_time_range_filter(value: &str) -> Result<Option<LogPredicate>, LogsqlError> {
    if let Some(predicate) = parse_day_range_filter(value)? {
        return Ok(Some(predicate));
    }
    parse_week_range_filter(value)
}

fn parse_repeating_time_range_offset(suffix: &str, function: &str) -> Result<i64, LogsqlError> {
    if suffix.is_empty() {
        // Deterministic compatibility choice: an omitted offset means UTC,
        // not the process's mutable local timezone.
        return Ok(0);
    }
    let mut words = suffix.split_whitespace();
    let keyword = words.next().unwrap_or_default();
    let duration = words.next().ok_or_else(|| {
        LogsqlError::malformed(format!("LogsQL {function} offset requires one duration"))
    })?;
    if !keyword.eq_ignore_ascii_case("offset") || words.next().is_some() {
        return Err(LogsqlError::malformed(format!(
            "unexpected text after LogsQL {function}: {suffix:?}"
        )));
    }
    parse_victorialogs_human_duration(duration).ok_or_else(|| {
        LogsqlError::malformed(format!("invalid LogsQL {function} offset {duration:?}"))
    })
}

fn parse_day_range_filter(value: &str) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "day_range";
    const NANOSECONDS_PER_MINUTE: i64 = 60_000_000_000;
    const NANOSECONDS_PER_HOUR: i64 = 60 * NANOSECONDS_PER_MINUTE;
    const NANOSECONDS_PER_DAY: i64 = 24 * NANOSECONDS_PER_HOUR;

    let Some(name) = value.get(..FUNCTION.len()) else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let remainder = &value[FUNCTION.len()..];
    let Some(open) = remainder.chars().next() else {
        return Err(LogsqlError::malformed(
            "LogsQL day_range requires '[' or '(' and two bounds",
        ));
    };
    if !matches!(open, '[' | '(') {
        return Err(LogsqlError::malformed(
            "LogsQL day_range must start with '[' or '('",
        ));
    }
    let Some((close_relative, close)) = remainder[open.len_utf8()..]
        .char_indices()
        .find(|(_, character)| matches!(character, ']' | ')'))
    else {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL day_range filter",
        ));
    };
    let close_index = open.len_utf8() + close_relative;
    let inner = &remainder[open.len_utf8()..close_index];
    let (start, end) = inner
        .split_once(',')
        .ok_or_else(|| LogsqlError::malformed("LogsQL day_range requires exactly two bounds"))?;
    if end.contains(',') {
        return Err(LogsqlError::malformed(
            "LogsQL day_range accepts exactly two bounds",
        ));
    }
    let start_ns = parse_day_clock_ns(start.trim()).ok_or_else(|| {
        LogsqlError::malformed(format!("invalid LogsQL day_range start {start:?}"))
    })?;
    let mut end_ns = parse_day_clock_ns(end.trim())
        .ok_or_else(|| LogsqlError::malformed(format!("invalid LogsQL day_range end {end:?}")))?;
    let start_inclusive = open == '[';
    let mut end_inclusive = close == ']';
    if !end_inclusive && end_ns == 0 {
        // VictoriaLogs subtracts one nanosecond from an open end, wrapping
        // midnight to the final nanosecond of the day.
        end_ns = NANOSECONDS_PER_DAY - 1;
        end_inclusive = true;
    }

    let suffix = remainder[close_index + close.len_utf8()..].trim();
    let offset_ns = parse_repeating_time_range_offset(suffix, FUNCTION)?;
    Ok(Some(LogPredicate::DayRange {
        start_ns,
        end_ns,
        start_inclusive,
        end_inclusive,
        offset_ns,
    }))
}

fn parse_week_range_filter(value: &str) -> Result<Option<LogPredicate>, LogsqlError> {
    const FUNCTION: &str = "week_range";

    let Some(name) = value.get(..FUNCTION.len()) else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case(FUNCTION) {
        return Ok(None);
    }
    let remainder = &value[FUNCTION.len()..];
    let Some(open) = remainder.chars().next() else {
        return Err(LogsqlError::malformed(
            "LogsQL week_range requires '[' or '(' and two bounds",
        ));
    };
    if !matches!(open, '[' | '(') {
        return Err(LogsqlError::malformed(
            "LogsQL week_range must start with '[' or '('",
        ));
    }
    let Some((close_relative, close)) = remainder[open.len_utf8()..]
        .char_indices()
        .find(|(_, character)| matches!(character, ']' | ')'))
    else {
        return Err(LogsqlError::malformed(
            "unterminated LogsQL week_range filter",
        ));
    };
    let close_index = open.len_utf8() + close_relative;
    let inner = &remainder[open.len_utf8()..close_index];
    let (start, end) = inner
        .split_once(',')
        .ok_or_else(|| LogsqlError::malformed("LogsQL week_range requires exactly two bounds"))?;
    if end.contains(',') {
        return Err(LogsqlError::malformed(
            "LogsQL week_range accepts exactly two bounds",
        ));
    }
    let mut start_day = parse_weekday(start.trim()).ok_or_else(|| {
        LogsqlError::malformed(format!("invalid LogsQL week_range start {start:?}"))
    })?;
    let mut end_day = parse_weekday(end.trim())
        .ok_or_else(|| LogsqlError::malformed(format!("invalid LogsQL week_range end {end:?}")))?;
    if open == '(' {
        start_day = (start_day + 1) % 7;
    }
    if close == ')' {
        end_day = (end_day + 6) % 7;
    }
    let suffix = remainder[close_index + close.len_utf8()..].trim();
    let offset_ns = parse_repeating_time_range_offset(suffix, FUNCTION)?;
    Ok(Some(LogPredicate::WeekRange {
        start_day,
        end_day,
        offset_ns,
    }))
}

fn parse_weekday(value: &str) -> Option<u8> {
    match value.to_ascii_lowercase().as_str() {
        "sun" | "sunday" => Some(0),
        "mon" | "monday" => Some(1),
        "tue" | "tuesday" => Some(2),
        "wed" | "wednesday" => Some(3),
        "thu" | "thursday" => Some(4),
        "fri" | "friday" => Some(5),
        "sat" | "saturday" => Some(6),
        _ => None,
    }
}

fn parse_day_clock_ns(value: &str) -> Option<i64> {
    const NANOSECONDS_PER_MINUTE: i64 = 60_000_000_000;
    const NANOSECONDS_PER_HOUR: i64 = 60 * NANOSECONDS_PER_MINUTE;
    const NANOSECONDS_PER_DAY: i64 = 24 * NANOSECONDS_PER_HOUR;

    let (hours, minutes) = match value.as_bytes() {
        [hour_tens, hour_ones, b':', minute_tens, minute_ones] => {
            ((hour_tens, hour_ones), (minute_tens, minute_ones))
        }
        [hour_tens, hour_ones, minute_tens, minute_ones] => {
            ((hour_tens, hour_ones), (minute_tens, minute_ones))
        }
        _ => return None,
    };
    let decimal_pair = |(tens, ones): (&u8, &u8)| {
        tens.is_ascii_digit()
            .then_some(i64::from(*tens - b'0') * 10)
            .and_then(|value| {
                ones.is_ascii_digit()
                    .then_some(value + i64::from(*ones - b'0'))
            })
    };
    let hours = decimal_pair(hours)?;
    let minutes = decimal_pair(minutes)?;
    if hours > 24 || minutes > 60 {
        return None;
    }
    Some(
        (hours * NANOSECONDS_PER_HOUR + minutes * NANOSECONDS_PER_MINUTE)
            .min(NANOSECONDS_PER_DAY - 1),
    )
}

fn apply_time_filter(
    spec: &mut QuerySpec,
    value: &str,
    timestamp_unit: TimestampUnit,
    query_now: i64,
) -> Result<(), LogsqlError> {
    // `<filter> offset <duration>` moves the whole window back by the
    // duration, as in VictoriaLogs (#220).
    if let Some((window, offset)) = split_time_offset(value)? {
        let offset = match timestamp_unit {
            TimestampUnit::Milliseconds => offset / 1_000_000,
            TimestampUnit::Microseconds => offset / 1_000,
        };
        let mut shifted = QuerySpec::default();
        apply_time_filter(&mut shifted, window, timestamp_unit, query_now)?;
        let shift = |bound: Option<i64>| {
            bound
                .map(|bound| {
                    bound.checked_sub(offset).ok_or_else(|| {
                        LogsqlError::malformed("LogsQL time offset moves the window out of range")
                    })
                })
                .transpose()
        };
        let (lower, upper) = (shift(shifted.ts_min)?, shift(shifted.ts_max)?);
        if matches!((lower, upper), (Some(lower), Some(upper)) if lower > upper) {
            // An empty window (`_time:0s`) stays empty.
            spec.ts_min = lower;
            spec.ts_max = upper;
            return Ok(());
        }
        return tighten_time_bounds(spec, lower, upper);
    }
    if matches!(value.as_bytes().first(), Some(b'[' | b'(')) {
        let start_inclusive = value.starts_with('[');
        let end_inclusive = value.ends_with(']');
        if !matches!(value.as_bytes().last(), Some(b']' | b')')) {
            return Err(LogsqlError::malformed(format!(
                "unterminated LogsQL time range {value:?}"
            )));
        }
        let inner = &value[1..value.len() - 1];
        let (start, end) = inner.split_once(',').ok_or_else(|| {
            LogsqlError::malformed(format!("LogsQL time range requires two bounds: {value:?}"))
        })?;
        let start = native_time_bound(
            parse_absolute_time_ns(start.trim())?,
            timestamp_unit,
            true,
            start_inclusive,
        )?;
        let end = native_time_bound(
            parse_absolute_time_ns(end.trim())?,
            timestamp_unit,
            false,
            end_inclusive,
        )?;
        tighten_time_bounds(spec, Some(start), Some(end))?;
        return Ok(());
    }

    for (operator, lower, inclusive) in [
        (">=", true, true),
        ("<=", false, true),
        (">", true, false),
        ("<", false, false),
    ] {
        let Some(bound) = value.strip_prefix(operator) else {
            continue;
        };
        let bound = native_time_bound(
            parse_absolute_time_ns(bound.trim())?,
            timestamp_unit,
            lower,
            inclusive,
        )?;
        return tighten_time_bounds(spec, lower.then_some(bound), (!lower).then_some(bound));
    }

    let duration_ms = parse_duration_ms(value).ok_or_else(|| {
        LogsqlError::malformed(format!("unsupported LogsQL time window {value:?}"))
    })?;
    let upper = query_now
        .checked_sub(1)
        .ok_or_else(|| LogsqlError::malformed("relative LogsQL upper time bound underflows"))?;
    if duration_ms == 0 {
        // The upstream interval is [now, now), which is valid but empty.
        // Preserve that distinction from a contradictory user-supplied
        // absolute range: inclusive storage bounds execute this as an empty,
        // bounded scan.
        spec.ts_min = Some(query_now);
        spec.ts_max = Some(upper);
        return Ok(());
    }
    tighten_time_bounds(
        spec,
        Some(query_now.saturating_sub(duration_from_millis(duration_ms, timestamp_unit))),
        Some(upper),
    )
}

/// Split `<window> offset <duration>` into the window and the offset in
/// nanoseconds.
fn split_time_offset(value: &str) -> Result<Option<(&str, i64)>, LogsqlError> {
    let mut words = value.rsplitn(3, char::is_whitespace);
    let (Some(duration), Some(keyword), Some(window)) = (words.next(), words.next(), words.next())
    else {
        return Ok(None);
    };
    if !keyword.eq_ignore_ascii_case("offset") {
        return Ok(None);
    }
    let offset = parse_victorialogs_human_duration(duration).ok_or_else(|| {
        LogsqlError::malformed(format!("invalid LogsQL _time offset {duration:?}"))
    })?;
    Ok(Some((window.trim_end(), offset)))
}

/// An absolute time bound as exact nanoseconds since the epoch: a bare
/// integer in seconds, milliseconds, microseconds or nanoseconds (by
/// magnitude, as for ingest), or an RFC 3339 time.
fn parse_absolute_time_ns(value: &str) -> Result<i128, LogsqlError> {
    if value.is_empty() {
        return Err(LogsqlError::malformed(
            "LogsQL absolute time bound must not be empty",
        ));
    }
    if let Ok(value) = value.parse::<i64>() {
        let magnitude = value.unsigned_abs();
        let scale: i128 = if magnitude < 100_000_000_000 {
            1_000_000_000
        } else if magnitude < 100_000_000_000_000 {
            1_000_000
        } else if magnitude < 100_000_000_000_000_000 {
            1_000
        } else {
            1
        };
        return Ok(i128::from(value) * scale);
    }
    DateTime::parse_from_rfc3339(value)
        .map(|datetime| {
            i128::from(datetime.timestamp()) * 1_000_000_000
                + i128::from(datetime.timestamp_subsec_nanos())
        })
        .map_err(|error| {
            LogsqlError::malformed(format!("invalid LogsQL absolute time {value:?}: {error}"))
        })
}

/// The inclusive stored-unit bound for a comparison with an exact instant
/// (#252): a lower bound rounds up and an upper bound down, so a bound
/// between two stored ticks keeps exactly the rows on its side, before 1970
/// as after; an exclusive bound on a tick steps past it.
fn native_time_bound(
    ns: i128,
    timestamp_unit: TimestampUnit,
    lower: bool,
    inclusive: bool,
) -> Result<i64, LogsqlError> {
    let unit: i128 = match timestamp_unit {
        TimestampUnit::Milliseconds => 1_000_000,
        TimestampUnit::Microseconds => 1_000,
    };
    let floor = ns.div_euclid(unit);
    let exact = ns.rem_euclid(unit) == 0;
    let ceil = if exact { floor } else { floor + 1 };
    let bound = match (lower, inclusive) {
        (true, true) => ceil,
        (true, false) => floor + 1,
        (false, true) => floor,
        (false, false) => ceil - 1,
    };
    i64::try_from(bound).map_err(|_| {
        LogsqlError::malformed(if lower {
            "LogsQL lower time bound is out of range"
        } else {
            "LogsQL upper time bound is out of range"
        })
    })
}

fn tighten_time_bounds(
    spec: &mut QuerySpec,
    lower: Option<i64>,
    upper: Option<i64>,
) -> Result<(), LogsqlError> {
    if let Some(lower) = lower {
        spec.ts_min = Some(spec.ts_min.map_or(lower, |current| current.max(lower)));
    }
    if let Some(upper) = upper {
        spec.ts_max = Some(spec.ts_max.map_or(upper, |current| current.min(upper)));
    }
    if matches!((spec.ts_min, spec.ts_max), (Some(lower), Some(upper)) if lower > upper) {
        return Err(LogsqlError::malformed(
            "LogsQL time range has no representable timestamps",
        ));
    }
    Ok(())
}

fn now(timestamp_unit: TimestampUnit) -> i64 {
    micros_to_native(Utc::now().timestamp_micros(), timestamp_unit)
}

fn micros_to_native(micros: i64, timestamp_unit: TimestampUnit) -> i64 {
    match timestamp_unit {
        TimestampUnit::Milliseconds => micros / 1_000,
        TimestampUnit::Microseconds => micros,
    }
}

fn duration_from_millis(duration: i64, timestamp_unit: TimestampUnit) -> i64 {
    match timestamp_unit {
        TimestampUnit::Milliseconds => duration,
        TimestampUnit::Microseconds => duration.saturating_mul(1_000),
    }
}

fn apply_query_time_offset(
    spec: &mut QuerySpec,
    time_offset_ns: i64,
    timestamp_unit: TimestampUnit,
) {
    spec.ts_min = spec
        .ts_min
        .map(|bound| shift_native_lower_bound(bound, time_offset_ns, timestamp_unit));
    spec.ts_max = spec
        .ts_max
        .map(|bound| shift_native_upper_bound(bound, time_offset_ns, timestamp_unit));
    if let Some(predicate) = spec.predicate.as_mut() {
        apply_query_time_offset_to_predicate(predicate, time_offset_ns, timestamp_unit);
    }
}

fn apply_query_time_offset_to_predicate(
    predicate: &mut LogPredicate,
    time_offset_ns: i64,
    timestamp_unit: TimestampUnit,
) {
    match predicate {
        LogPredicate::And(predicates) | LogPredicate::Or(predicates) => {
            for predicate in predicates {
                apply_query_time_offset_to_predicate(predicate, time_offset_ns, timestamp_unit);
            }
        }
        LogPredicate::Not(predicate) => {
            apply_query_time_offset_to_predicate(predicate, time_offset_ns, timestamp_unit)
        }
        LogPredicate::Timestamp { minimum, maximum } => {
            *minimum = minimum
                .map(|bound| shift_native_lower_bound(bound, time_offset_ns, timestamp_unit));
            *maximum = maximum
                .map(|bound| shift_native_upper_bound(bound, time_offset_ns, timestamp_unit));
        }
        LogPredicate::DayRange { offset_ns, .. } | LogPredicate::WeekRange { offset_ns, .. } => {
            *offset_ns = offset_ns.saturating_add(time_offset_ns);
        }
        _ => {}
    }
}

fn shift_native_lower_bound(bound: i64, time_offset_ns: i64, timestamp_unit: TimestampUnit) -> i64 {
    let nanoseconds_per_unit = timestamp_unit_nanoseconds(timestamp_unit);
    let shifted = i128::from(bound) * nanoseconds_per_unit - i128::from(time_offset_ns);
    let floor = shifted.div_euclid(nanoseconds_per_unit);
    let ceiling = floor + i128::from(shifted.rem_euclid(nanoseconds_per_unit) != 0);
    clamp_native_timestamp(ceiling)
}

fn shift_native_upper_bound(bound: i64, time_offset_ns: i64, timestamp_unit: TimestampUnit) -> i64 {
    let nanoseconds_per_unit = timestamp_unit_nanoseconds(timestamp_unit);
    let shifted = i128::from(bound) * nanoseconds_per_unit - i128::from(time_offset_ns);
    clamp_native_timestamp(shifted.div_euclid(nanoseconds_per_unit))
}

fn timestamp_unit_nanoseconds(timestamp_unit: TimestampUnit) -> i128 {
    match timestamp_unit {
        TimestampUnit::Milliseconds => 1_000_000,
        TimestampUnit::Microseconds => 1_000,
    }
}

fn clamp_native_timestamp(timestamp: i128) -> i64 {
    i64::try_from(timestamp).unwrap_or_else(|_| {
        if timestamp.is_negative() {
            i64::MIN
        } else {
            i64::MAX
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Perl classes compile in this crate on its own, not only when the
    /// workspace's metrics server unifies the regex feature in (#251), and
    /// they are Unicode-aware.
    #[test]
    fn regex_perl_classes_compile_standalone() {
        let regex = compile_user_regex(r"^\w+\s\d+\b", "regexp", false).unwrap();
        assert!(regex.is_match("café 42"));
    }

    /// Deep filter nesting is refused instead of overflowing the stack and
    /// aborting the server (#210). Checked on a 2 MiB thread, the size of a
    /// request thread's stack, through every place a filter is parsed.
    #[test]
    fn deep_filter_nesting_is_refused_on_a_request_sized_stack() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let parse = |query: &str| parse_at(query, TimestampUnit::Microseconds, 0);
                let parens = |n: usize| format!("{}error{}", "(".repeat(n), ")".repeat(n));
                let nots = |n: usize| format!("{}error", "NOT ".repeat(n));
                let fields = |n: usize| format!("{}x{}", "host:(".repeat(n), ")".repeat(n));
                for deep in [parens(5_000), nots(5_000), fields(5_000)] {
                    for query in [
                        deep.clone(),
                        format!("* | filter {deep}"),
                        format!("options(global_filter=({deep})) *"),
                    ] {
                        let error = parse(&query).expect_err("deep nesting is refused");
                        assert!(error.to_string().contains("nesting exceeds"), "{error}");
                    }
                }
                for query in [
                    parens(100),
                    nots(100),
                    format!("* | filter {}", parens(100)),
                ] {
                    parse(&query).expect("100 levels parse");
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Every user-supplied regex entry point must carry the source-length
    /// cap, not just the compiled-program `size_limit`: compile cost
    /// scales with the pattern text, and these paths are reachable from an
    /// unauthenticated request (issue #46).
    #[test]
    fn oversized_user_regexes_are_rejected_at_every_entry_point() {
        let huge = "a".repeat(MAX_REGEX_PATTERN_BYTES + 1);
        let at_cap = "a".repeat(MAX_REGEX_PATTERN_BYTES);

        for query in [
            format!(r#"~"{huge}""#),
            format!(r#"* | replace_regexp ("{huge}", "x")"#),
            format!(r#"* | extract_regexp "{huge}""#),
        ] {
            let error = parse_at(&query, TimestampUnit::Microseconds, 0)
                .expect_err("an oversized pattern must be refused");
            assert!(
                error.to_string().contains("exceeds the")
                    && error.to_string().contains("byte limit"),
                "wrong rejection for {}: {error:?}",
                &query[..40.min(query.len())]
            );
            // The whole pattern must not be echoed back to the caller.
            assert!(
                error.to_string().len() < MAX_REGEX_PATTERN_BYTES,
                "the error echoed the oversized pattern back"
            );
        }

        // The cap is a boundary, not a ban: a pattern exactly at the limit
        // still compiles.
        parse_at(&format!(r#"~"{at_cap}""#), TimestampUnit::Microseconds, 0)
            .expect("a pattern exactly at the cap is still accepted");
    }

    #[test]
    fn stats_by_grammar_is_exact_and_strict() {
        for query in [
            "* | stats by (host) count()",
            "* | stats by (host, service) count() as hits, sum(bytes) as total",
            "* | stats (host) count()",
            r#"* | stats by ("nested.field") count_uniq(client_mac)"#,
            "* | STATS BY (host) COUNT()",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            let [PipelineOp::Stats(spec)] = plan.pipeline.as_slice() else {
                panic!("unexpected stats-by plan: {plan:?}");
            };
            assert!(!spec.group_by.is_empty(), "{query:?}");
            assert!(!spec.expressions.is_empty(), "{query:?}");
        }

        // Ungrouped stays ungrouped.
        let plan = parse_at("* | stats count() as n", TimestampUnit::Microseconds, 0).unwrap();
        let [PipelineOp::Stats(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected stats plan: {plan:?}");
        };
        assert!(spec.group_by.is_empty());

        // The bare count fast path is untouched by grouping.
        let counted = parse_at("* | stats count()", TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(counted.output, LogsqlOutput::Count);

        for malformed in [
            "* | stats by () count()",
            "* | stats by (host)",
            "* | stats by (host, host) count()",
            "* | stats by (host) count() as host",
            "* | stats by (host*) count()",
            "* | stats by (*) count()",
            "* | stats by host count()",
            "* | stats by (host",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    use serde_json::json;

    #[test]
    fn workload_shapes_preserve_the_existing_strict_subset() {
        let plan = parse(
            "_time:5m level:error | limit 100",
            TimestampUnit::Microseconds,
        )
        .unwrap();
        assert_eq!(plan.spec.level.as_deref(), Some("error"));
        assert_eq!(plan.spec.limit, 100);
        assert!(plan.spec.ts_min.is_some());
        assert_eq!(plan.output, LogsqlOutput::Rows);

        let plan = parse(
            "_time:1h level:error | stats count(*)",
            TimestampUnit::Microseconds,
        )
        .unwrap();
        assert_eq!(plan.spec.level.as_deref(), Some("error"));
        assert_eq!(plan.output, LogsqlOutput::Count);

        let plan = parse(
            "_time:15m \"timeout\" | limit 50",
            TimestampUnit::Microseconds,
        )
        .unwrap();
        assert_eq!(plan.spec.message_phrase.as_deref(), Some("timeout"));

        for unsupported in [
            "* | block_stats",
            "* | blocks_count",
            "_time:5q",
            "level:made-up",
        ] {
            assert!(
                parse(unsupported, TimestampUnit::Microseconds).is_err(),
                "{unsupported:?} silently broadened"
            );
        }

        // Lowercase `or` is an operator, as in VictoriaLogs (#219).
        let either = parse("level:error or level:critical", TimestampUnit::Microseconds).unwrap();
        assert!(matches!(either.spec.predicate, Some(LogPredicate::Or(_))));

        let block_stats = parse("* | block_stats", TimestampUnit::Microseconds).unwrap_err();
        assert_eq!(block_stats.kind, LogsqlErrorKind::Unsupported);
        assert_eq!(
            block_stats.message,
            "unsupported LogsQL pipeline \"block_stats\""
        );

        let blocks_count = parse("* | blocks_count", TimestampUnit::Microseconds).unwrap_err();
        assert_eq!(blocks_count.kind, LogsqlErrorKind::Unsupported);
        assert_eq!(
            blocks_count.message,
            "unsupported LogsQL pipeline \"blocks_count\""
        );
    }

    #[test]
    fn session_nineteen_stream_selectors_fail_with_an_explicit_storage_prerequisite() {
        for (query, line, column) in [
            (r#"{case="one"}"#, 1, 1),
            (r#"_stream:{case=~"one|two"}"#, 1, 9),
            (r#"λ {case="one"}"#, 1, 3),
            ("*\n| filter {service=\"api\"}", 2, 10),
            (r#"* | union ({case="one"})"#, 1, 12),
        ] {
            let error = parse(query, TimestampUnit::Microseconds).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Unsupported, "{query:?}");
            assert_eq!(
                error.message,
                format!(
                    "LogsQL stream selector at line {line}, column {column} is deferred: Timeless does not store a VictoriaLogs-compatible stream identity"
                ),
                "{query:?}"
            );
        }

        for query in [
            r#""literal { brace }""#,
            "'literal { brace }'",
            "`literal { brace }`",
        ] {
            let quoted = parse(query, TimestampUnit::Microseconds).unwrap();
            assert_eq!(
                quoted.spec.message_phrase.as_deref(),
                Some("literal { brace }"),
                "{query:?}"
            );
        }

        let commented = parse(
            "* # {case=\"ignored\"}\n| limit 1",
            TimestampUnit::Microseconds,
        )
        .unwrap();
        assert_eq!(commented.spec.limit, 1);

        for inline_rows in [
            r#"* | union rows({"case":"left","value":"x"})"#,
            r#"* | join by (case) rows({"case":"left","value":"x"})"#,
        ] {
            assert!(
                parse(inline_rows, TimestampUnit::Microseconds).is_ok(),
                "{inline_rows:?}"
            );
        }
    }

    #[test]
    fn session_nineteen_set_stream_fields_grammar_is_strict() {
        for query in [
            "* | set_stream_fields foo, bar",
            "* | SET_STREAM_FIELDS foo*, *",
            r#"* | set_stream_fields "if", "by", "as""#,
            "* | set_stream_fields if (kind:=admin) foo, nested*",
            "* | set_stream_fields if () foo",
        ] {
            let plan = parse(query, TimestampUnit::Microseconds).unwrap();
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert!(
                matches!(plan.pipeline.as_slice(), [PipelineOp::SetStreamFields(_)]),
                "{query:?}: {:?}",
                plan.pipeline
            );
        }

        for malformed in [
            "* | set_stream_fields",
            "* | set_stream_fields if",
            "* | set_stream_fields if kind:=admin foo",
            "* | set_stream_fields if (kind:=admin)",
            "* | set_stream_fields ,foo",
            "* | set_stream_fields foo,",
            "* | set_stream_fields foo,,bar",
            "* | set_stream_fields foo bar",
            "* | set_stream_fields foo*bar",
            "* | set_stream_fields (foo)",
            "* | set_stream_fields foo *",
            "* | set_stream_fields.extra foo",
        ] {
            assert!(
                parse(malformed, TimestampUnit::Microseconds).is_err(),
                "{malformed:?} silently broadened"
            );
        }
    }

    #[test]
    fn session_nineteen_stream_context_fails_with_an_explicit_storage_prerequisite() {
        for (query, line, column) in [
            ("* | stream_context before 1", 1, 5),
            ("*\n| stream_context after 1", 2, 3),
            ("* | STREAM_CONTEXT before 0 after 0", 1, 5),
            ("* | limit 1 | stream_context after 1", 1, 15),
            ("case:in(* | stream_context before 1 | fields case)", 1, 13),
        ] {
            let error = parse(query, TimestampUnit::Microseconds).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Unsupported, "{query:?}");
            assert_eq!(
                error.message,
                format!(
                    "LogsQL stream_context pipe at line {line}, column {column} is deferred: Timeless does not store the VictoriaLogs-compatible stream identity required for same-stream surrounding reads"
                ),
                "{query:?}"
            );
        }

        for ordinary_data in [
            "stream_context",
            r#"service:="stream_context""#,
            r#""literal | stream_context before 1""#,
            "* # | stream_context before 1\n| limit 1",
            "* | fields stream_context",
        ] {
            assert!(
                parse(ordinary_data, TimestampUnit::Microseconds).is_ok(),
                "{ordinary_data:?}"
            );
        }
    }

    #[test]
    fn session_nineteen_query_parallelism_options_fail_with_an_explicit_architecture_prerequisite()
    {
        for (query, option, line, column) in [
            ("options(concurrency=1) *", "concurrency", 1, 9),
            (
                "options ( parallel_readers = 3 ) *",
                "parallel_readers",
                1,
                11,
            ),
            (
                "case:in(options(concurrency=1) case:=phrase-exact | fields case)",
                "concurrency",
                1,
                17,
            ),
            (
                "case:in(options(parallel_readers=1) case:=phrase-exact | fields case)",
                "parallel_readers",
                1,
                17,
            ),
        ] {
            let error = parse(query, TimestampUnit::Microseconds).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Unsupported, "{query:?}");
            assert_eq!(
                error.message,
                format!(
                    "LogsQL {option} query option at line {line}, column {column} is deferred: Timeless executes each log query through one public SQLite cursor; server reader pools and request admission do not implement VictoriaLogs intra-query CPU or I/O parallelism"
                ),
                "{query:?}"
            );
        }

        for ordinary_data in [
            r#""options(concurrency=1)""#,
            r#"service:="options(parallel_readers=2)""#,
            "* # options(concurrency=1)\n| limit 1",
            "* | fields concurrency, parallel_readers",
        ] {
            assert!(
                parse(ordinary_data, TimestampUnit::Microseconds).is_ok(),
                "{ordinary_data:?}"
            );
        }
    }

    #[test]
    fn session_nineteen_time_offset_shifts_query_bounds_before_storage() {
        let plan = parse_at(
            "options(time_offset=1s) _time:[1800000002000000,1800000004000000)",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(plan.spec.ts_min, Some(1_800_000_001_000_000));
        assert_eq!(plan.spec.ts_max, Some(1_800_000_002_999_999));
        assert_eq!(plan.time_offset_ns, 1_000_000_000);

        let negative = parse_at(
            "options(time_offset=-1s) _time:[1800000000000000,1800000002000000)",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(negative.spec.ts_min, Some(1_800_000_001_000_000));
        assert_eq!(negative.spec.ts_max, Some(1_800_000_002_999_999));

        let positive_subunit = parse_at(
            "options(time_offset=500ns) _time:[1800000000000000,1800000000000001]",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(positive_subunit.spec.ts_min, Some(1_800_000_000_000_000));
        assert_eq!(positive_subunit.spec.ts_max, Some(1_800_000_000_000_000));

        let negative_subunit = parse_at(
            "options(time_offset=-500ns) _time:[1800000000000000,1800000000000001]",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(negative_subunit.spec.ts_min, Some(1_800_000_000_000_001));
        assert_eq!(negative_subunit.spec.ts_max, Some(1_800_000_000_000_001));
    }

    #[test]
    fn session_nineteen_time_offset_grammar_pipeline_order_and_repeating_ranges_are_exact() {
        let plan = parse_at(
            "OPTIONS(time_offset=1s, time_offset=500ns,) * | fields _time",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(plan.time_offset_ns, 500);
        assert!(matches!(
            plan.pipeline.as_slice(),
            [PipelineOp::QueryTimeOffset(500), PipelineOp::Project(_)]
        ));

        let leading_filters = parse_at(
            "options(time_offset=1s) * | filter _time:1m | filter level:=error | fields _time",
            TimestampUnit::Microseconds,
            1_800_000_000_000_000,
        )
        .unwrap();
        assert!(matches!(
            leading_filters.pipeline.as_slice(),
            [
                PipelineOp::Filter(_),
                PipelineOp::Filter(_),
                PipelineOp::QueryTimeOffset(1_000_000_000),
                PipelineOp::Project(_)
            ]
        ));

        let day = parse_at(
            "options(time_offset=1h) _time:day_range[10:00,12:00) offset 2h",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert!(matches!(
            day.spec.predicate,
            Some(LogPredicate::DayRange {
                offset_ns: 10_800_000_000_000,
                ..
            })
        ));
        let week = parse_at(
            "options(time_offset=-1h) _time:week_range[Mon,Fri] offset 2h",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert!(matches!(
            week.spec.predicate,
            Some(LogPredicate::WeekRange {
                offset_ns: 3_600_000_000_000,
                ..
            })
        ));

        assert_eq!(
            parse_at("options() *", TimestampUnit::Microseconds, 0)
                .unwrap()
                .time_offset_ns,
            0
        );
        for malformed in [
            "options(time_offset=) *",
            "options(time_offset=1) *",
            "options(time_offset=+1s) *",
            "options(time_offset=1hour) *",
            "options(TIME_OFFSET=1s) *",
            "options(time_offset=1s",
            "options(time_offset=1s)",
            "options(time_offset=\"one second\") *",
            "options(time_offset=1s,,) *",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_nineteen_global_filter_is_scoped_composed_and_time_exact() {
        fn query_backed_plan(predicate: &LogPredicate) -> Option<&LogsqlPlan> {
            match predicate {
                LogPredicate::And(predicates) | LogPredicate::Or(predicates) => {
                    predicates.iter().find_map(query_backed_plan)
                }
                LogPredicate::Not(predicate) => query_backed_plan(predicate),
                LogPredicate::QueryBackedTextualIn { query, .. }
                | LogPredicate::QueryBackedTextualContainsAll { query, .. }
                | LogPredicate::QueryBackedTextualContainsAny { query, .. } => Some(query),
                _ => None,
            }
        }

        fn has_typed_exact(predicate: &LogPredicate, field: &str, value: &str) -> bool {
            match predicate {
                LogPredicate::And(predicates) | LogPredicate::Or(predicates) => predicates
                    .iter()
                    .any(|predicate| has_typed_exact(predicate, field, value)),
                LogPredicate::Not(predicate) => has_typed_exact(predicate, field, value),
                LogPredicate::TypedExact {
                    field: LogField::Metadata(path),
                    value: Value::String(actual),
                } => path.as_slice() == [field] && actual == value,
                _ => false,
            }
        }

        // The global predicate is retained even when a conflicting local
        // legacy pushdown exists; neither side may overwrite the other.
        let conflict = parse_at(
            "options(global_filter=(level:=error)) level:warning",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(conflict.spec.level.as_deref(), Some("warning"));
        assert!(matches!(
            conflict.spec.predicate,
            Some(LogPredicate::Exact {
                field: LogField::Level,
                ref value,
            }) if value == "error"
        ));

        // Query-backed filters inherit the compiled global predicate without
        // textual substitution.
        let inherited = parse_at(
            "options(global_filter=(common_value:=\"VictoriaMetrics\")) case:in(common_group:=common | fields case)",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let nested = query_backed_plan(inherited.spec.predicate.as_ref().unwrap()).unwrap();
        assert!(has_typed_exact(
            nested.spec.predicate.as_ref().unwrap(),
            "common_value",
            "VictoriaMetrics"
        ));

        // A sibling time_offset rewrites the local query only. A global
        // filter can declare its own offset, and a nested declaration sees
        // the inherited parent offset while it is parsed.
        let sibling = parse_at(
            "options(time_offset=1s, global_filter=(_time:[1800000002000000,1800000004000000))) *",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(sibling.spec.ts_min, Some(1_800_000_002_000_000));
        assert_eq!(sibling.spec.ts_max, Some(1_800_000_003_999_999));

        let explicit = parse_at(
            "options(global_filter=(options(time_offset=1s) _time:[1800000002000000,1800000004000000))) *",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(explicit.spec.ts_min, Some(1_800_000_001_000_000));
        assert_eq!(explicit.spec.ts_max, Some(1_800_000_002_999_999));

        let parent = parse_at(
            "options(time_offset=1s) case:in(options(global_filter=(_time:[1800000002000000,1800000004000000))) page_group:=page | fields case)",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let nested = query_backed_plan(parent.spec.predicate.as_ref().unwrap()).unwrap();
        assert_eq!(nested.spec.ts_min, Some(1_800_000_001_000_000));
        assert_eq!(nested.spec.ts_max, Some(1_800_000_002_999_999));

        let mixed_range = parse_at(
            "options(global_filter=(_time:(1800000002000000,1800000004000000])) *",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(mixed_range.spec.ts_min, Some(1_800_000_002_000_001));
        assert_eq!(mixed_range.spec.ts_max, Some(1_800_000_004_000_000));
    }

    #[test]
    fn session_nineteen_global_filter_grammar_is_strict() {
        for malformed in [
            "options(global_filter=*) *",
            "options(global_filter=()) *",
            "options(global_filter=(* | fields case)) *",
            "options(global_filter=(* | fields case), global_filter=(*)) *",
            "options(GLOBAL_FILTER=(*)) *",
            "options(global_filter=(*)",
            "options(global_filter=(*))",
            "options(global_filter=(common_value:=)) *",
            "options(global_filter=(*) trailing) *",
            "options(time_offset=1s] *",
            "options(global_filter=(*]) *",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_nineteen_partial_response_has_an_explicit_topology_prerequisite() {
        const MESSAGE: &str = "LogsQL allow_partial_response is deferred: Timeless has one authoritative SQLite/libSQL storage owner; partial responses require multiple independent storage owners, unavailable-owner error classification, deterministic merge, and explicit response-completeness metadata";

        for query in [
            "options(allow_partial_response=true) *",
            "options(allow_partial_response=1) *",
            "options(allow_partial_response=t) *",
            "options(allow_partial_response=T) *",
            "options(allow_partial_response=TRUE) *",
            "options(allow_partial_response=True) *",
            r#"options(allow_partial_response="true") *"#,
            "case:in(options(allow_partial_response=true) * | fields case)",
            "* | union (options(allow_partial_response=true) *)",
            "options(global_filter=(options(allow_partial_response=true) *)) *",
            "OPTIONS(allow_partial_response=false, allow_partial_response=true,) *",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(
                error.kind,
                LogsqlErrorKind::Unsupported,
                "{query:?}: {}",
                error.message
            );
            assert_eq!(error.message, MESSAGE, "{query:?}");
        }

        for query in [
            "options(allow_partial_response=false) *",
            "options(allow_partial_response=0) *",
            "options(allow_partial_response=f) *",
            "options(allow_partial_response=F) *",
            "options(allow_partial_response=FALSE) *",
            "options(allow_partial_response=False) *",
            r#"options(allow_partial_response="false") *"#,
            r#"options("allow_partial_response"=false) *"#,
            "OPTIONS(allow_partial_response=true, allow_partial_response=false,) *",
            "case:in(options(allow_partial_response=false) * | fields case)",
            "* | join by (case) (options(allow_partial_response=false) * | fields case) inner",
            "* | union (options(allow_partial_response=false) *)",
            "options(global_filter=(options(allow_partial_response=false) *)) *",
        ] {
            assert!(
                parse_at(query, TimestampUnit::Microseconds, 0).is_ok(),
                "{query:?}"
            );
        }

        for malformed in [
            "options(allow_partial_response=) *",
            "options(allow_partial_response) *",
            "options(allow_partial_response=yes) *",
            "options(allow_partial_response=123) *",
            "options(allow_partial_response=null) *",
            "options(ALLOW_PARTIAL_RESPONSE=true) *",
            "options(allow_partial_response=bogus, allow_partial_response=true) *",
            "options(allow_partial_response=true, global_filter=(* | fields case)) *",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }

        for ordinary_data in [
            r#""allow_partial_response=true""#,
            r#"allow_partial_response:="true""#,
            r#"nested.allow_partial_response:=true"#,
            "* | fields allow_partial_response",
            "* # options(allow_partial_response=true)",
        ] {
            assert!(
                parse_at(ordinary_data, TimestampUnit::Microseconds, 0).is_ok(),
                "{ordinary_data:?}"
            );
        }
    }

    #[test]
    fn session_nineteen_stream_id_filters_fail_with_an_explicit_storage_prerequisite() {
        const STREAM_ID: &str = "0000007b000001c8302bc96e02e54e5524b3a68ec271e55e";
        for (query, line, column) in [
            (format!("_stream_id:{STREAM_ID}"), 1, 1),
            (format!("_STREAM_ID : {STREAM_ID}"), 1, 1),
            (format!(r#""_stream_id":"{STREAM_ID}""#), 1, 1),
            (format!(r#"'_stream_id':"{STREAM_ID}""#), 1, 1),
            (format!(r#"`_stream_id`:{STREAM_ID}"#), 1, 1),
            (format!("λ _stream_id:{STREAM_ID}"), 1, 3),
            (format!("*\n| filter _stream_id:{STREAM_ID}"), 2, 10),
            (format!("_stream_id:in({STREAM_ID}, {STREAM_ID})"), 1, 1),
        ] {
            let error = parse(&query, TimestampUnit::Microseconds).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Unsupported, "{query:?}");
            assert_eq!(
                error.message,
                format!(
                    "LogsQL _stream_id filter at line {line}, column {column} is deferred: Timeless does not store a VictoriaLogs-compatible stream identity"
                ),
                "{query:?}"
            );
        }

        for ordinary_data in [
            "_stream_id",
            r#""_stream_id""#,
            r#"service:"_stream_id""#,
            r#"nested._stream_id:"literal""#,
            "* # _stream_id:000000000000000000000000000000000000000000000000",
            "* | fields _stream_id",
            r#"* | union rows({"_stream_id":"literal"})"#,
        ] {
            assert!(
                parse(ordinary_data, TimestampUnit::Microseconds).is_ok(),
                "{ordinary_data:?}"
            );
        }
    }

    #[test]
    fn relative_time_uses_the_injected_query_clock_exactly() {
        let plan = parse_at(
            "_time:5m",
            TimestampUnit::Microseconds,
            1_800_000_000_123_456,
        )
        .unwrap();
        assert_eq!(plan.spec.ts_min, Some(1_799_999_700_123_456));
        assert_eq!(plan.spec.ts_max, Some(1_800_000_000_123_455));
        assert_eq!(plan.output, LogsqlOutput::Rows);

        let empty = parse_at(
            "_time:0s",
            TimestampUnit::Microseconds,
            1_800_000_000_123_456,
        )
        .unwrap();
        assert_eq!(empty.spec.ts_min, Some(1_800_000_000_123_456));
        assert_eq!(empty.spec.ts_max, Some(1_800_000_000_123_455));
    }

    #[test]
    fn integer_absolute_times_accept_unix_seconds_millis_micros_and_nanos() {
        for (value, expected) in [
            ("1800000001", 1_800_000_001_000_000),
            ("1800000001000", 1_800_000_001_000_000),
            ("1800000001000000", 1_800_000_001_000_000),
            ("1800000001000000000", 1_800_000_001_000_000),
        ] {
            let plan =
                parse_at(&format!("_time:>={value}"), TimestampUnit::Microseconds, 0).unwrap();
            assert_eq!(plan.spec.ts_min, Some(expected), "{value}");
        }

        let milliseconds =
            parse_at("_time:>=1800000001000000", TimestampUnit::Milliseconds, 0).unwrap();
        assert_eq!(milliseconds.spec.ts_min, Some(1_800_000_001_000));
    }

    /// A bound between two stored ticks keeps exactly the rows on its side,
    /// on millisecond tables and before 1970 (#252).
    #[test]
    fn sub_unit_bounds_round_toward_their_side() {
        let range = |query: &str, unit| {
            let plan = parse_at(query, unit, 0).unwrap();
            (plan.spec.ts_min, plan.spec.ts_max)
        };
        let ms = TimestampUnit::Milliseconds;
        // 1970-01-01T00:00:00.0005Z is 500 µs: between ticks 0 and 1 ms.
        assert_eq!(range("_time:>=1970-01-01T00:00:00.0005Z", ms).0, Some(1));
        assert_eq!(range("_time:>1970-01-01T00:00:00.0005Z", ms).0, Some(1));
        assert_eq!(range("_time:<=1970-01-01T00:00:00.0005Z", ms).1, Some(0));
        assert_eq!(range("_time:<1970-01-01T00:00:00.0005Z", ms).1, Some(0));
        assert_eq!(
            range(
                "_time:[1970-01-01T00:00:00.0005Z, 1970-01-01T00:00:00.0025Z)",
                ms
            ),
            (Some(1), Some(2))
        );
        // On a tick, exclusive bounds step past it.
        assert_eq!(range("_time:>1970-01-01T00:00:00.001Z", ms).0, Some(2));
        assert_eq!(range("_time:<1970-01-01T00:00:00.001Z", ms).1, Some(0));
        // Before 1970: -0.5 ms lies between ticks -1 and 0.
        assert_eq!(range("_time:>=1969-12-31T23:59:59.9995Z", ms).0, Some(0));
        assert_eq!(range("_time:<=1969-12-31T23:59:59.9995Z", ms).1, Some(-1));
        // Nanosecond integers keep their sub-microsecond part.
        assert_eq!(
            range("_time:>1800000001000000500", TimestampUnit::Microseconds).0,
            Some(1_800_000_001_000_001)
        );
    }

    #[test]
    fn absolute_ranges_preserve_open_and_closed_microsecond_edges() {
        let closed_open = parse_at(
            "_time:[2027-01-15T08:00:00.000001Z, 2027-01-15T08:00:00.000004Z)",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(closed_open.spec.ts_min, Some(1_800_000_000_000_001));
        assert_eq!(closed_open.spec.ts_max, Some(1_800_000_000_000_003));

        let open_closed = parse_at(
            "_time:(2027-01-15T08:00:00.000001Z, 2027-01-15T08:00:00.000004Z]",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(open_closed.spec.ts_min, Some(1_800_000_000_000_002));
        assert_eq!(open_closed.spec.ts_max, Some(1_800_000_000_000_004));

        for malformed in [
            "_time:[2027-01-15T08:00:00Z,broken)",
            "_time:[2027-01-15T08:00:01Z,2027-01-15T08:00:00Z]",
            "_time:[2027-01-15T08:00:00Z,2027-01-15T08:00:01Z",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn comparison_time_bounds_intersect_without_losing_exclusivity() {
        let plan = parse_at(
            "_time:>2027-01-15T08:00:00.000001Z _time:<=2027-01-15T08:00:00.000004Z",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(plan.spec.ts_min, Some(1_800_000_000_000_002));
        assert_eq!(plan.spec.ts_max, Some(1_800_000_000_000_004));

        let plan = parse_at(
            "_time:>=2027-01-15T08:00:00.000001Z _time:<2027-01-15T08:00:00.000004Z",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(plan.spec.ts_min, Some(1_800_000_000_000_001));
        assert_eq!(plan.spec.ts_max, Some(1_800_000_000_000_003));

        assert!(parse_at(
            "_time:>=2027-01-15T08:00:01Z _time:<2027-01-15T08:00:00Z",
            TimestampUnit::Microseconds,
            0,
        )
        .is_err());
    }

    #[test]
    fn arbitrary_metadata_equality_keeps_paths_and_json_primitive_types() {
        let plan = parse_at(
            r#"app:"my app" nested.ok:=true nested.count:=2 nested.none:=null nested.empty:"""#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(
            plan.spec.metadata_exact,
            vec![
                crate::MetadataExact {
                    path: vec!["app".into()],
                    expected: json!("my app"),
                },
                crate::MetadataExact {
                    path: vec!["nested".into(), "ok".into()],
                    expected: json!(true),
                },
                crate::MetadataExact {
                    path: vec!["nested".into(), "count".into()],
                    expected: json!(2),
                },
                crate::MetadataExact {
                    path: vec!["nested".into(), "none".into()],
                    expected: json!(null),
                },
                crate::MetadataExact {
                    path: vec!["nested".into(), "empty".into()],
                    expected: json!(""),
                },
            ]
        );
        for malformed in ["nested..ok:true", "nested.ok:=", ":value"] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn quoted_message_is_a_case_sensitive_phrase_not_legacy_contains() {
        let plan = parse_at(r#""ssh: login fail""#, TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(plan.spec.message_phrase.as_deref(), Some("ssh: login fail"));
        assert_eq!(plan.spec.message, None);
    }

    #[test]
    fn session_twelve_word_filter_preserves_case_and_unicode_boundaries() {
        assert!(parse_at("alpha", TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at("тест45", TimestampUnit::Microseconds, 0).is_ok());
    }

    #[test]
    fn session_twelve_prefix_filter_accepts_words_and_quoted_phrases() {
        assert!(parse_at("alph*", TimestampUnit::Microseconds, 0).is_ok());
        let phrase = parse_at(r#""ssh: login fai"*"#, TimestampUnit::Microseconds, 0);
        assert!(phrase.is_ok(), "{phrase:?}");
    }

    #[test]
    fn session_twelve_case_insensitive_filters_cover_word_phrase_prefix_and_unicode() {
        for query in ["i(alpha)", r#"i("SSH: LOGIN FAIL")"#, "i(alph*)", "i(café)"] {
            let parsed = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(parsed.is_ok(), "{query}: {parsed:?}");
        }
    }

    #[test]
    fn session_sixteen_exact_filter_accepts_pinned_quoted_unquoted_and_function_forms() {
        assert!(parse_at(r#"="alpha""#, TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at("=alpha", TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at("exact(alpha)", TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at("==alpha", TimestampUnit::Microseconds, 0).is_err());
    }

    #[test]
    fn session_twelve_empty_and_any_filters_preserve_legacy_exact_empty() {
        let legacy = parse_at(r#"probe:"""#, TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(
            legacy.spec.metadata_exact[0].expected,
            Value::String(String::new())
        );
        assert!(legacy.spec.predicate.is_none());

        let compatible = parse_at(r#"probe:("")"#, TimestampUnit::Microseconds, 0).unwrap();
        assert!(compatible.spec.metadata_exact.is_empty());
        assert!(compatible.spec.predicate.is_some());
        assert!(parse_at("probe:*", TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at("nested.leaf:*", TimestampUnit::Microseconds, 0).is_ok());
    }

    #[test]
    fn session_twelve_numeric_filters_are_typed_and_ranges_are_open() {
        for query in [
            "n:>2",
            "n:>=2",
            "n:<10",
            "n:<=10",
            "n:range(2, 10)",
            "n:range[2, 10)",
            "n:range(2, 10]",
            "n:range[2, 10]",
        ] {
            let parsed = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(parsed.is_ok(), "{query}: {parsed:?}");
        }
        assert!(parse_at("n:>two", TimestampUnit::Microseconds, 0).is_err());
        assert!(parse_at("n:range(2)", TimestampUnit::Microseconds, 0).is_err());
    }

    #[test]
    fn session_twelve_value_type_uses_retained_logical_types() {
        for kind in [
            "string", "uint64", "int64", "float64", "bool", "null", "array", "object", "number",
        ] {
            let query = format!("field:value_type({kind})");
            let parsed = parse_at(&query, TimestampUnit::Microseconds, 0);
            assert!(parsed.is_ok(), "{query}: {parsed:?}");
        }
        let physical =
            parse_at("field:value_type(const)", TimestampUnit::Microseconds, 0).unwrap_err();
        assert_eq!(physical.kind, LogsqlErrorKind::Unsupported);
    }

    #[test]
    fn session_twelve_logical_parser_honors_precedence_and_safe_pushdowns() {
        for query in [
            r#"alpha AND ~"before""#,
            r#"="alpha" OR ="ALPHA""#,
            r#"alpha AND NOT ~"before""#,
            r#"(="alpha" OR ="ALPHA") AND ~"ALPHA""#,
            r#"case:(="word-exact" OR ="word-case")"#,
            r#"numeric_group:="numeric" AND (n:<0 OR n:>9)"#,
        ] {
            let parsed = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(parsed.is_ok(), "{query}: {parsed:?}");
        }
        let safe = parse_at(
            r#"service:="api" AND (alpha OR beta)"#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(safe.spec.service.as_deref(), Some("api"));

        let unsafe_branch =
            parse_at(r#"service:="api" OR alpha"#, TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(unsafe_branch.spec.service, None);
    }

    #[test]
    fn session_twelve_substring_filter_is_explicit_and_case_sensitive() {
        assert!(parse_at("*pha*", TimestampUnit::Microseconds, 0).is_ok());
    }

    #[test]
    fn session_twelve_regexp_filter_is_re2_compatible_and_strict() {
        assert!(parse_at(r#"~"alp(ha|ine)""#, TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at(r#"~"(?i)^alpha$""#, TimestampUnit::Microseconds, 0).is_ok());
        assert!(parse_at(r#"~"(""#, TimestampUnit::Microseconds, 0).is_err());
    }

    #[test]
    fn field_qualified_text_matchers_keep_their_match_semantics() {
        let regexp = parse_at(r#"_msg:~"(?i)bootfile""#, TimestampUnit::Microseconds, 0).unwrap();
        assert!(matches!(
            regexp.spec.predicate,
            Some(LogPredicate::Regex {
                field: LogField::Message,
                ..
            })
        ));

        let insensitive = parse_at("_msg:i(BOOTFILE)", TimestampUnit::Microseconds, 0).unwrap();
        assert!(matches!(
            insensitive.spec.predicate,
            Some(LogPredicate::Word {
                field: LogField::Message,
                case_insensitive: true,
                ..
            })
        ));

        let substring = parse_at("_msg:*bootfile*", TimestampUnit::Microseconds, 0).unwrap();
        assert!(matches!(
            substring.spec.predicate,
            Some(LogPredicate::Substring {
                field: LogField::Message,
                ..
            })
        ));

        let prefix = parse_at("_msg:boot*", TimestampUnit::Microseconds, 0).unwrap();
        assert!(matches!(
            prefix.spec.predicate,
            Some(LogPredicate::Prefix {
                field: LogField::Message,
                ..
            })
        ));
    }

    #[test]
    fn session_sixteen_pattern_match_grammar_is_strict_and_composable() {
        for query in [
            r#"pattern_match("x <N> y")"#,
            r#"pattern_match_full("<UUID>")"#,
            r#"pattern_match_prefix("date=<DATE>")"#,
            r#"pattern_match_suffix("word=<W>")"#,
            r#"PaTtErN_MaTcH_FuLl("job-<N>")"#,
            r#"pattern_match_full(job-123)"#,
            r#"code:pattern_match_full("job-<N>")"#,
            r#"code:(pattern_match("job-<N>") OR pattern_match_full("other"))"#,
            r#"pattern_match("alpha") AND NOT pattern_match_suffix("beta")"#,
            r#"* | filter code:pattern_match_full("job-<N>")"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in [
            "pattern_match()",
            r#"pattern_match("x", "y")"#,
            "pattern_match(x y)",
            r#"pattern_match("unterminated)"#,
            r#"pattern_match_full("x")junk"#,
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(
                error.kind,
                LogsqlErrorKind::Malformed,
                "{malformed}: {error}"
            );
        }
    }

    #[test]
    fn session_sixteen_exact_prefix_grammar_is_strict_and_composable() {
        for query in [
            r#"="alpha"*"#,
            r#"case:="pattern-"*"#,
            r#"probe:=""*"#,
            r#"=alpha"#,
            r#"exact(alpha*)"#,
            r#"ExAcT(alpha*)"#,
            r#"exact(*)"#,
            r#"field:exact(alpha*)"#,
            r#"exact(alpha)"#,
            r#"="alpha"* AND NOT ="alphas"*"#,
            r#"* | filter field:="prefix"*"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in ["exact()", "exact(foo, bar)", "exact(foo *)"] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_multi_exact_grammar_is_strict_and_composable() {
        for query in [
            r#"in(alpha, "ssh: login fail")"#,
            r#"in("left|right")"#,
            r#"case:in(word-exact, "phrase-exact")"#,
            r#"case:In(word-exact, word-case)"#,
            r#"probe:in("", 0, false, value)"#,
            r#"case:in()"#,
            r#"missing:in(*)"#,
            r#"case:in(word-exact,)"#,
            r#"missing:in(alpha, *)"#,
            r#"case:in(word-exact, word-case) AND NOT case:in(word-case)"#,
            r#"* | filter case:in(word-exact, word-case)"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in ["in", "in(", "in(,)", "in(alpha beta)", "in(alpha*)"] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_field_noop_grammar_is_strict_and_field_independent() {
        for query in [
            "never_present:contains_any(*)",
            "never_present:contains_all(*)",
            "never_present:CoNtAiNs_AnY(*)",
            "never_present:contains_any(alpha, *)",
            "never_present:contains_all(*, alpha)",
            "service:in(*)",
            "level:contains_all(*)",
            "probe:in(*)",
            "probe:contains_any(*) AND case:in(state-string)",
            "NOT probe:contains_all(*)",
            "* | filter never_present:contains_any(*)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in ["contains_any", "contains_any(* alpha)", "contains_all(,*)"] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_contains_all_static_grammar_is_complete_and_strict() {
        for query in [
            "contains_all(alpha)",
            r#"contains_all(alpha, "before alpha")"#,
            "case:contains_all(word, exact)",
            r#"case:contains_all("", word, exact)"#,
            "case:contains_all(word, word, exact,)",
            "never_present:contains_all()",
            r#"never_present:contains_all("")"#,
            "level:contains_all(info)",
            "case:CoNtAiNs_AlL(word, exact)",
            "contains_all(alpha) AND NOT case:exact(word-inside)",
            "* | filter case:contains_all(word, exact)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in [
            "contains_all",
            "contains_all(",
            "contains_all(,alpha)",
            "contains_all(alpha beta)",
            "contains_all(alpha*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_eighteen_sequence_grammar_preserves_order_and_is_strict() {
        for query in [
            "seq(ssh, login, fail)",
            r#"seq("ssh:", "login fail")"#,
            "case:seq(phrase, exact)",
            r#"never_present:seq()"#,
            r#"never_present:seq("", "")"#,
            r#"seq("", ssh, "", fail,)"#,
            "case:SeQ(word, exact)",
            "seq",
            "* | filter case:seq(pattern, num)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in [
            "seq(",
            "seq(,alpha)",
            "seq(alpha,,beta)",
            "seq(alpha beta)",
            "seq(alpha*)",
            "seq(*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_eighteen_query_backed_list_grammar_is_explicit_and_bounded() {
        for query in [
            "case:in(case:=word-exact | fields case)",
            "case:contains_any(case:=word-exact | fields case)",
            "case:contains_all(case:=word-exact | fields case)",
            "in(case:=word-exact | uniq case)",
            "case:in(case:=word-exact | fields case) AND alpha",
            "* | filter case:in(case:=word-exact | fields case)",
            "* | format if (case:in(case:=word-exact | fields case)) hit as result",
            "case:in(case:in(case:=word-exact | fields case) | fields case)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in [
            "in(case:=word-exact | limit 1)",
            "in(case:=word-exact | fields case,probe)",
            "in(case:=word-exact | fields *)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }

        let mut nested = "case:=word-exact | fields case".to_owned();
        for _ in 0..MAX_QUERY_BACKED_LIST_DEPTH {
            nested = format!("case:in({nested}) | fields case");
        }
        assert!(
            parse_at(&nested, TimestampUnit::Microseconds, 0).is_ok(),
            "the documented nesting limit itself must remain usable"
        );
        let error = parse_at(
            &format!("case:in({nested})"),
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(error.message.contains("nesting exceeds 8"), "{error:?}");

        let list = r#"case:in(case:=word-exact | fields case)"#;
        let accepted = std::iter::repeat_n(list, MAX_QUERY_BACKED_LISTS)
            .collect::<Vec<_>>()
            .join(" OR ");
        assert!(
            parse_at(&accepted, TimestampUnit::Microseconds, 0).is_ok(),
            "the documented list-count limit itself must remain usable"
        );
        let error = parse_at(
            &format!("{accepted} OR {list}"),
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(
            error.message.contains("more than 32 query-backed lists"),
            "{error:?}"
        );
    }

    #[test]
    fn session_eighteen_common_case_grammar_and_unicode_expansion_are_exact() {
        assert_eq!(common_case_phrase_variants("foo").unwrap(), ["FOO", "foo"]);
        assert_eq!(
            common_case_phrase_variants("FooBar").unwrap(),
            ["FOOBAR", "FooBar", "Foobar", "fooBar", "foobar"]
        );
        assert_eq!(
            common_case_phrase_variants("FOO").unwrap(),
            ["FOO", "FOo", "FoO", "Foo", "fOO", "fOo", "foO", "foo"]
        );
        assert_eq!(
            common_case_phrase_variants("İx").unwrap(),
            ["ix", "İX", "İx"]
        );
        assert_eq!(common_case_phrase_variants("ǅx").unwrap(), ["ǄX", "ǅx"]);

        for query in [
            "equals_common_case(Error)",
            "case:equals_common_case(Error, error,)",
            r#"case:equals_common_case("Error,Retry")"#,
            r#"case:equals_common_case("*")"#,
            "case:equals_common_case()",
            "contains_common_case(Error)",
            r#"case:contains_common_case("")"#,
            "case:CoNtAiNs_CoMmOn_CaSe(Error)",
            "case:equals_common_case(Error) AND NOT case:equals_common_case(error)",
            "* | filter case:contains_common_case(Error)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(plan.spec.metadata_exact.is_empty(), "{query}: {plan:?}");
            assert!(
                plan.spec.predicate.is_some() || !plan.pipeline.is_empty(),
                "{query}: {plan:?}"
            );
        }

        for malformed in [
            "equals_common_case",
            "equals_common_case(",
            "equals_common_case(,Error)",
            "equals_common_case(Error Other)",
            "equals_common_case(*)",
            "contains_common_case(Error | fields case)",
            "contains_common_case(Error,,Retry)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }

        let error = parse_at(
            "equals_common_case(ABCDEFGHIJK)",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(
            error.message.contains("more than 10 uppercase"),
            "{error:?}"
        );

        let eight_phrases = (0..8)
            .map(|suffix| format!("ABCDEFGHIJ{suffix}"))
            .collect::<Vec<_>>()
            .join(",");
        parse_at(
            &format!("equals_common_case({eight_phrases})"),
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let error = parse_at(
            &format!("equals_common_case({eight_phrases},ABCDEFGHIJ8)"),
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(error.message.contains("exceeds 8192 values"), "{error:?}");

        let mut context = ParseContext {
            timestamp_unit: TimestampUnit::Microseconds,
            query_now: 0,
            inherited_time_offset_ns: 0,
            inherited_global_filter: None,
            query_backed_depth: 0,
            query_backed_lists: 0,
            common_case_values: 0,
            common_case_state_bytes: 0,
        };
        let oversized_phrase = "a".repeat(MAX_COMMON_CASE_STATE_BYTES / 2 + 1);
        let error = common_case_values(&[oversized_phrase], &mut context).unwrap_err();
        assert!(
            error.message.contains("exceeds 4194304 state bytes"),
            "{error:?}"
        );
    }

    #[test]
    fn session_sixteen_contains_any_static_grammar_is_complete_and_strict() {
        for query in [
            "contains_any(alpha)",
            r#"contains_any(alpha, "before alpha")"#,
            "case:contains_any(word, exact)",
            r#"case:contains_any("", word, exact)"#,
            "case:contains_any(word, word, exact,)",
            "never_present:contains_any()",
            r#"never_present:contains_any("")"#,
            "level:contains_any(info)",
            "case:CoNtAiNs_AnY(word, exact)",
            "contains_any(alpha) AND NOT case:exact(word-inside)",
            "* | filter case:contains_any(word, exact)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0);
            assert!(plan.is_ok(), "{query}: {plan:?}");
        }

        for malformed in [
            "contains_any",
            "contains_any(",
            "contains_any(,alpha)",
            "contains_any(alpha beta)",
            "contains_any(alpha*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_eighteen_sample_grammar_is_positive_unsigned_and_strict() {
        let sample = |query: &str| {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            let values = plan
                .pipeline
                .iter()
                .filter_map(|operation| match operation {
                    PipelineOp::Sample(value) => Some(*value),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let [value] = values.as_slice() else {
                panic!("unexpected sample plan: {plan:?}");
            };
            *value
        };

        assert_eq!(sample("* | sample 1"), 1);
        assert_eq!(sample("* | SaMpLe +2"), 2);
        assert_eq!(sample("* | sample \"2\""), 2);
        assert_eq!(sample("* | sample 0x10"), 16);
        assert_eq!(sample("* | sample 010"), 8);
        assert_eq!(sample("* | sample 1.5KiB"), 1_536);
        assert_eq!(sample("* | sample 1s"), 1_000_000_000);
        assert_eq!(sample("* | sample +Inf"), u64::MAX);
        assert_eq!(
            sample("* | fields case | sample 2 | stats count() as total"),
            2
        );

        for malformed in [
            "* | sample",
            "* | sample 0",
            "* | sample -1",
            "* | sample nope",
            "* | sample 08",
            "* | sample 1.5",
            "* | sample 1 2",
            "* | sample(2)",
            "* | sample \"0\"",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_json_array_contains_any_grammar_is_typed_and_strict() {
        for query in [
            "tags:json_array_contains_any(prod, dev)",
            r#"tags:json_array_contains_any("", 123, true, null)"#,
            r#"tags:json_array_contains_any("*")"#,
            "tags:json_array_contains_any()",
            "tags:json_array_contains_any(prod,)",
            "tags:JsOn_ArRaY_CoNtAiNs_AnY(prod)",
            "tags:json_array_contains_any(prod) OR tags:json_array_contains_any(dev)",
            "* | filter tags:json_array_contains_any(prod)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(plan.spec.metadata_exact.is_empty(), "{query}: {plan:?}");
            assert!(
                plan.spec.predicate.is_some() || !plan.pipeline.is_empty(),
                "{query}: {plan:?}"
            );
        }

        for word_filter in ["json_array_contains_any", "tags:json_array_contains_any"] {
            assert!(
                parse_at(word_filter, TimestampUnit::Microseconds, 0).is_ok(),
                "{word_filter}"
            );
        }

        for malformed in [
            "tags:json_array_contains_any(",
            "tags:json_array_contains_any(,prod)",
            "tags:json_array_contains_any(prod dev)",
            "tags:json_array_contains_any(*)",
            "tags:json_array_contains_any(prod | fields tags)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_ipv4_range_grammar_is_complete_and_strict() {
        assert_eq!(parse_ipv4_address("0.0.0.0"), Some(0));
        assert_eq!(parse_ipv4_address("255.255.255.255"), Some(u32::MAX));
        assert_eq!(parse_ipv4_address("010.000.000.001"), Some(0x0a00_0001));
        assert_eq!(parse_ipv4_address("10.0.0.256"), None);
        assert_eq!(parse_ipv4_address("before 10.0.0.1"), None);
        assert_eq!(
            parse_ipv4_or_cidr("10.0.0.34/24"),
            Some((0x0a00_0000, 0x0a00_00ff))
        );
        assert_eq!(parse_ipv4_or_cidr("10.0.0.34/0"), Some((0, u32::MAX)));
        assert_eq!(parse_ipv4_or_cidr("10.0.0.34/33"), None);

        for query in [
            "ipv4_range(10.0.0.1)",
            "ipv4_range(10.0.0.1, 10.0.0.255)",
            "ip:ipv4_range(10.0.0.0/24)",
            "ip:ipv4_range(10.0.0.34/24)",
            "ip:ipv4_range(10.0.0.1/32)",
            "ip:ipv4_range(10.0.0.1,)",
            r#"ip:ipv4_range("010.000.000.001")"#,
            "service:IpV4_RaNgE(10.0.0.1)",
            "ip:ipv4_range(10.0.0.0/24) AND NOT ip:ipv4_range(10.0.0.128/25)",
            "* | filter nested.ip:ipv4_range(10.0.0.0/24)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(plan.spec.metadata_exact.is_empty(), "{query}: {plan:?}");
            assert!(
                plan.spec.predicate.is_some() || !plan.pipeline.is_empty(),
                "{query}: {plan:?}"
            );
        }

        for word_filter in ["ipv4_range", "ip:ipv4_range"] {
            assert!(
                parse_at(word_filter, TimestampUnit::Microseconds, 0).is_ok(),
                "{word_filter}"
            );
        }

        for malformed in [
            "ipv4_range(",
            "ipv4_range()",
            "ipv4_range(10.0.0.256)",
            "ipv4_range(10.0.0.1/33)",
            "ipv4_range(10.0.0.1, 10.0.0)",
            "ipv4_range(10.0.0.1, 10.0.0.2, 10.0.0.3)",
            "ipv4_range(10.0.0.1 10.0.0.2)",
            "ipv4_range(10.0.0.1*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_ipv6_range_grammar_is_complete_and_strict() {
        assert_eq!(parse_ipv6_address("::"), Some([0; 16]));
        assert_eq!(
            parse_ipv6_address("::ffff:1.2.3.4"),
            parse_ipv6_address("1.2.3.4")
        );
        assert_eq!(
            parse_ipv6_address("2001:DB8::1").unwrap()[..4],
            [0x20, 0x01, 0x0d, 0xb8]
        );
        assert_eq!(parse_ipv6_address("2001:db8:::1"), None);
        assert_eq!(parse_ipv6_address("fe80::1%eth0"), None);
        assert_eq!(parse_ipv6_address("01.2.3.4"), None);
        assert_eq!(
            parse_ipv6_or_cidr("2001:db8::34/112"),
            Some((
                [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff,],
            ))
        );
        assert_eq!(parse_ipv6_or_cidr("::1/0"), Some(([0; 16], [u8::MAX; 16])));
        assert_eq!(parse_ipv6_or_cidr("::1/129"), None);
        let (mapped_minimum, mapped_maximum) = parse_ipv6_or_cidr("1.2.3.99/120").unwrap();
        assert_eq!(&mapped_minimum[10..], &[0xff, 0xff, 1, 2, 3, 0]);
        assert_eq!(&mapped_maximum[10..], &[0xff, 0xff, 1, 2, 3, 0xff]);

        for query in [
            "ipv6_range(::1)",
            "ipv6_range(::1, ::2)",
            "ip:ipv6_range(2001:db8::/112)",
            "ip:ipv6_range(2001:db8::34/112,)",
            r#"ip:ipv6_range("2001:DB8::1")"#,
            "ip:ipv6_range(2001:db8::1/128)",
            "ip:ipv6_range(::/0)",
            "ip:ipv6_range(1.2.3.4, 8.0.0.0)",
            "service:IpV6_RaNgE(2001:db8::1)",
            "ip:ipv6_range(2001:db8::/112) AND NOT ip:ipv6_range(2001:db8::8000/113)",
            "* | filter nested.ip:ipv6_range(2001:db8::/112)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(plan.spec.metadata_exact.is_empty(), "{query}: {plan:?}");
            assert!(
                plan.spec.predicate.is_some() || !plan.pipeline.is_empty(),
                "{query}: {plan:?}"
            );
        }

        for word_filter in ["ipv6_range", "ip:ipv6_range"] {
            assert!(
                parse_at(word_filter, TimestampUnit::Microseconds, 0).is_ok(),
                "{word_filter}"
            );
        }

        for malformed in [
            "ipv6_range(",
            "ipv6_range()",
            "ipv6_range(2001:db8:::1)",
            "ipv6_range(2001:db8::1/129)",
            "ipv6_range(2001:db8::1, 2001:db8::gg)",
            "ipv6_range(::1, ::2, ::3)",
            "ipv6_range(::1 ::2)",
            "ipv6_range(::1*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_string_range_grammar_is_complete_and_strict() {
        for query in [
            "string_range(alpha, beta)",
            r#"probe:string_range("alpha,one", "beta) two")"#,
            r#"probe:string_range("", beta)"#,
            "probe:StRiNg_RaNgE(alpha, beta,)",
            r#"probe:string_range("é", "ê")"#,
            r#"probe:string_range("*", "**")"#,
            "service:string_range(alpha, beta)",
            "probe:string_range(alpha, beta) AND NOT probe:string_range(alphaz, beta)",
            "* | filter nested.probe:string_range(alpha, beta)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(plan.spec.metadata_exact.is_empty(), "{query}: {plan:?}");
            assert!(
                plan.spec.predicate.is_some() || !plan.pipeline.is_empty(),
                "{query}: {plan:?}"
            );
        }

        for word_filter in ["string_range", "probe:string_range"] {
            assert!(
                parse_at(word_filter, TimestampUnit::Microseconds, 0).is_ok(),
                "{word_filter}"
            );
        }

        for malformed in [
            "string_range(",
            "string_range()",
            "string_range(alpha)",
            "string_range(alpha, beta, gamma)",
            "string_range(alpha beta)",
            "string_range(alpha*, beta)",
            "string_range(, beta)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_len_range_grammar_is_complete_and_strict() {
        for query in [
            "len_range(1, 2)",
            r#"probe:LeN_RaNgE("5", 0b110,)"#,
            "probe:len_range(0x5, 1_0)",
            "probe:len_range(5B, 6B)",
            "probe:len_range(5ns, +Inf)",
            "probe:len_range(18446744073709551616, inf)",
            "service:len_range(5, 6)",
            "probe:len_range(5, 6) AND NOT probe:len_range(6, 6)",
            "* | filter nested.probe:len_range(5, 6)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(
                format!("{:?}", plan.spec.predicate).contains("LenRange")
                    || format!("{:?}", plan.pipeline).contains("LenRange"),
                "{query}: {plan:?}"
            );
        }

        for word_filter in ["len_range", "probe:len_range"] {
            assert!(
                parse_at(word_filter, TimestampUnit::Microseconds, 0).is_ok(),
                "{word_filter}"
            );
        }

        for malformed in [
            "len_range(",
            "len_range()",
            "len_range(1)",
            "len_range(1, 2, 3)",
            "len_range(foo, bar)",
            "len_range(1, bar)",
            "len_range(-1, 2)",
            "len_range(1.2, 3.4)",
            "len_range(1, 2",
            "len_range(1 2)",
            "len_range(1,,2)",
            "len_range(08, 9)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }

        let bounds = |query: &str| {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            match plan.spec.predicate.unwrap() {
                LogPredicate::LenRange {
                    minimum, maximum, ..
                } => (minimum, maximum),
                predicate => panic!("{query}: unexpected predicate {predicate:?}"),
            }
        };
        assert_eq!(bounds("len_range(0x10, 0b100101)"), (16, 37));
        assert_eq!(bounds("len_range(010, 010)"), (8, 8));
        assert_eq!(bounds("len_range(1.5KB, 22MB100KB)"), (1_500, 22_100_000));
        assert_eq!(
            bounds("len_range(1h5m35s, +Inf)"),
            (3_935_000_000_000, u64::MAX)
        );
        assert_eq!(
            bounds("len_range(18446744073709551616, inf)"),
            (i64::MAX as u64, u64::MAX),
            "VictoriaLogs saturates a human-readable bound after integer overflow"
        );
        assert_eq!(bounds("len_range(-0s, -0B)"), (0, 0));
    }

    #[test]
    fn session_sixteen_field_comparison_grammar_is_complete_and_strict() {
        for query in [
            "eq_field(peer)",
            r#""left field":Eq_FiElD('right field')"#,
            "left:le_field(right,)",
            "left:Lt_FiElD(right)",
            "service:eq_field(peer)",
            "left:eq_field(right) AND NOT left:lt_field(right)",
            "* | filter nested.left:le_field(nested.right)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(
                format!("{:?}", plan.spec.predicate).contains("FieldCompare")
                    || format!("{:?}", plan.pipeline).contains("FieldCompare"),
                "{query}: {plan:?}"
            );
        }

        for word_filter in [
            "eq_field",
            "left:eq_field",
            "le_field",
            "left:le_field",
            "lt_field",
            "left:lt_field",
        ] {
            assert!(
                parse_at(word_filter, TimestampUnit::Microseconds, 0).is_ok(),
                "{word_filter}"
            );
        }

        for malformed in [
            "eq_field(",
            "eq_field()",
            "eq_field(left, right)",
            "eq_field(left right)",
            "eq_field(*)",
            "eq_field(left*)",
            "le_field(",
            "le_field()",
            "le_field(left, right)",
            "le_field(left right)",
            "lt_field(",
            "lt_field()",
            "lt_field(left, right)",
            "lt_field(left right)",
            "_time:eq_field(_time)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }

        let eq = |left, right| logsql_field_comparison(left, right, FieldCompareOp::Equal);
        let le = |left, right| logsql_field_comparison(left, right, FieldCompareOp::LessOrEqual);
        let lt = |left, right| logsql_field_comparison(left, right, FieldCompareOp::Less);
        assert!(eq("2", "2"));
        assert!(!eq("2", "2.0"));
        assert!(lt("2", "10"), "both numeric projections use numeric order");
        assert!(!le("10", "2"));
        assert!(lt("500ms", "1s"));
        assert!(lt("1000B", "1KiB"));
        assert!(lt("2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z"));
        assert!(lt("10.0.0.2", "10.0.0.10"));
        assert!(
            lt("0b1111", "0x10"),
            "base-zero integers compare numerically"
        );
        assert!(
            lt("10x", "2"),
            "one failed numeric parse selects byte order"
        );
        assert!(
            lt("+Inf", "NaN"),
            "NaN selects byte order instead of float order"
        );
    }

    #[test]
    fn session_sixteen_field_prefix_grammar_is_complete_and_strict() {
        for query in [
            "cmp_*:alpha",
            "\"cmp_\"*:exact(alpha)",
            "*:string_range(alpha, beta)",
            "\"\"*:value_type(uint64)",
            "cmp_*:(bar AND foo)",
            "* | filter nested.*:alpha",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            assert!(
                format!("{plan:?}").contains("FieldPrefix"),
                "{query}: {plan:?}"
            );
        }

        for malformed in [
            "cmp_*:",
            "cmp_*:()",
            "cmp_*:(alpha",
            "cmp_**:alpha",
            "\"cmp_*:alpha",
            "cmp_*:eq_field(cmp_right)",
            "cmp_*:le_field(cmp_right)",
            "cmp_*:lt_field(cmp_right)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed}");
        }
    }

    #[test]
    fn session_sixteen_day_range_grammar_is_complete_and_strict() {
        for query in [
            "_time:day_range[10:00, 12:00] offset 0h",
            "_time:day_range(10:00, 12:00) offset 2h",
            "_time:DAY_RANGE[1000, 1200] offset -2h",
            "_time:day_range[10:60, 12:00] offset 1h30m",
            "_time:day_range[00:00, 24:00]",
            "_time:day_range[10:00, 12:00] offset 0h AND level:=error",
            "* | filter _time:day_range[10:00, 12:00] offset 0h",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error:?}"));
            assert!(
                format!("{plan:?}").contains("DayRange"),
                "{query}: {plan:?}"
            );
        }

        for malformed in [
            "_time:day_range",
            "_time:day_range[foo, 12:00]",
            "_time:day_range[10:00, bar]",
            "_time:day_range[25:00, 26:00]",
            "_time:day_range[10:61, 12:00]",
            "_time:day_range[10:00, 12:00",
            "_time:day_range[10:00, 12:00] offset",
            "_time:day_range[10:00, 12:00] offset nope",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed}"
            );
        }
    }

    #[test]
    fn session_sixteen_week_range_grammar_is_complete_and_strict() {
        for query in [
            "_time:week_range[Mon, Fri] offset 0h",
            "_time:week_range(Sun, Sat) offset 2h",
            "_time:WEEK_RANGE[Monday, Friday] offset -2h",
            "_time:week_range[Sun, Sun) offset 1h30m",
            "_time:week_range[Mon, Fri]",
            "_time:week_range[Mon, Fri] offset 0h AND level:=error",
            "* | filter _time:week_range[Mon, Fri] offset 0h",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error:?}"));
            assert!(
                format!("{plan:?}").contains("WeekRange"),
                "{query}: {plan:?}"
            );
        }

        for malformed in [
            "_time:week_range",
            "_time:week_range[foo, Fri]",
            "_time:week_range[Mon, bar]",
            "_time:week_range[mom, Wed]",
            "_time:week_range[Mon Fri]",
            "_time:week_range[Mon, Fri",
            "_time:week_range[Mon, Fri] offset",
            "_time:week_range[Mon, Fri] offset nope",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed}"
            );
        }
    }

    #[test]
    fn session_sixteen_comments_multiline_semicolons_and_locations_are_strict() {
        for query in [
            "case:=\"word-exact\" # ignored",
            "# leading\ncase:=\"word-exact\"",
            "case:=\"word-exact\"#attached",
            "(case:=\"word-exact\" OR\n case:=\"word-case\")",
            "case:=\"word-exact\" |\n # projected below\n fields case",
            "comment_group:=\"comments\" \"hash#inside\"",
            "comment_group:=\"comments\" 'hash#inside'",
            "comment_group:=\"comments\" `hash#inside`",
            "\"hash#field\":=\"hash#value\"",
            "# windows\r\ncase:=\"word-exact\"",
            "case:=\"word-exact\";",
            "case:=\"word-exact\"; # finished",
            "\"hash;inside\"",
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
        }

        for malformed in [
            "# no query",
            "case:=\"word-exact\" | # no pipe",
            ";",
            "case:=\"word-exact\";;",
            "case:=\"word-exact\"; # first query ended\ncase:=\"word-case\"",
            "case:=\"word-exact\" | fields # missing field",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?}"
            );
        }

        let quote = parse_at(
            "# first line\n  \"hash#inside",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(quote.message.contains("line 2, column 3"), "{quote:?}");

        let semicolon = parse_at(
            "case:=\"word-exact\";\n  case:=\"word-case\"",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(
            semicolon.message.contains("line 1, column 19"),
            "{semicolon:?}"
        );

        assert!(matches!(
            prepare_query_layout("case:=\"word-exact\""),
            Ok(Cow::Borrowed(_))
        ));
    }

    #[test]
    fn session_seventeen_delete_pipe_grammar_is_complete_and_strict() {
        for query in [
            "* | delete foo",
            "* | del foo",
            "* | drop foo",
            "* | rm foo",
            "* | DELETE foo, bar*",
            "* | delete \"foo,bar\", \"foo|bar\", \"foo.\"*",
            "* | delete \"\"",
            "* | delete *",
            "* | fields foo, bar | delete foo | filter bar:*",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        let plan = parse_at(
            r#"* | COALESCE("", nested.value, foo*) DEFAULT "x y" AS "result field""#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Coalesce(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected coalesce plan: {plan:?}");
        };
        assert_eq!(spec.default_value, "x y");
        assert_eq!(
            spec.sources,
            [
                PipelineField::Exact {
                    path: vec!["_msg".into()],
                    name: "_msg".into(),
                },
                PipelineField::Exact {
                    path: vec!["nested".into(), "value".into()],
                    name: "nested.value".into(),
                },
                PipelineField::Prefix {
                    prefix: "foo".into(),
                },
            ]
        );
        assert_eq!(
            spec.destination,
            PipelineField::Exact {
                path: vec!["result field".into()],
                name: "result field".into(),
            }
        );

        for malformed in [
            "* | delete",
            "* | delete foo,",
            "* | delete , foo",
            "* | delete foo,,bar",
            "* | delete foo bar",
            "* | delete foo *",
            "* | delete *foo",
            "* | delete foo*bar",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }

        let nested = format!(
            "* | math {}a{} as result",
            "(".repeat(MAX_MATH_NESTING + 1),
            ")".repeat(MAX_MATH_NESTING + 1)
        );
        let error = parse_at(&nested, TimestampUnit::Microseconds, 0).unwrap_err();
        assert!(
            error.message.contains("math expression nesting"),
            "{error:?}"
        );

        let operands = MAX_MATH_AST_NODES / 2 + 2;
        let oversized = format!("* | math {} as result", vec!["a"; operands].join("+"));
        let error = parse_at(&oversized, TimestampUnit::Microseconds, 0).unwrap_err();
        assert!(error.message.contains("math AST exceeds"), "{error:?}");
    }

    #[test]
    fn session_seventeen_query_stats_grammar_is_complete_and_strict() {
        for query in [
            "* | query_stats",
            "* | QUERY_STATS",
            "* | limit 1 | query_stats | keep RowsFound",
            "* | fields case | query_stats | keep RowsFound, ValuesRead",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert!(
                plan.pipeline
                    .iter()
                    .any(|operation| matches!(operation, PipelineOp::QueryStats)),
                "{query:?}"
            );
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
        }

        for malformed in ["* | query_stats x", "* | query_stats 0"] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
            assert_eq!(error.message, "LogsQL query_stats accepts no arguments");
        }
    }

    #[test]
    fn session_seventeen_first_grammar_is_complete_and_strict() {
        for query in [
            "* | first",
            "* | FIRST 2 (n DeSc, case)",
            "* | first by (n asc, case desc)",
            "* | first by ()",
            "* | first by (case,)",
            "* | first 2 by (n, case) partition by (group, zone) rank as position",
            "* | first partition (group) rank",
            "* | fields case, n | first by (n) | keep case",
            r#"* | first by ("field name") partition by ('group name') rank as `row rank`"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
        }

        let plan = parse_at(
            "* | first 2 by (n desc, case) partition by (group) rank as position",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::First(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected first plan: {plan:?}");
        };
        assert_eq!(spec.limit, 2);
        assert_eq!(spec.by_fields.len(), 2);
        assert!(spec.by_fields[0].descending);
        assert!(!spec.by_fields[1].descending);
        assert_eq!(spec.partition_by.len(), 1);
        assert!(matches!(
            &spec.rank_field,
            Some(PipelineField::Exact { name, .. }) if name == "position"
        ));

        for malformed in [
            "* | first 0",
            "* | first nope",
            "* | first by",
            "* | first by (case*)",
            "* | first by (,case)",
            "* | first partition by",
            "* | first partition by (*)",
            "* | first rank as",
            "* | first by (case) trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_last_grammar_is_complete_and_strict() {
        for query in [
            "* | last",
            "* | LAST 2 (n DeSc, case)",
            "* | last by (n asc, case desc)",
            "* | last by ()",
            "* | last by (case,)",
            "* | last 2 by (n, case) partition by (group, zone) rank as position",
            "* | last partition (group) rank",
            "* | fields case, n | last by (n) | keep case",
            r#"* | last by ("field name") partition by ('group name') rank as `row rank`"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
        }

        let plan = parse_at(
            "* | facets 1.9 max_value_len 5.9 keep_const_fields max_values_per_field 3.9",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Facets(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected facets plan: {plan:?}");
        };
        assert_eq!(spec.limit, 1);
        assert_eq!(spec.max_value_len, 5);
        assert_eq!(spec.max_values_per_field, 3);
        assert!(spec.keep_const_fields);

        for malformed in [
            "* | last 0",
            "* | last nope",
            "* | last by",
            "* | last by (case*)",
            "* | last partition by",
            "* | last partition by (*)",
            "* | last rank as",
            "* | last by (case) trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_top_grammar_is_complete_and_strict() {
        for query in [
            "* | top by (service)",
            "* | TOP 2 BY (service, level) HITS AS total RANK AS position",
            "* | top service",
            "* | top 5 service, level hits total rank",
            "* | top 5 service hits as hits rank as position",
            "* | top by (service,) rank as position hits as total",
            r#"* | top by ("field name", 'other field') hits as `hit count` rank as "row rank""#,
            "* | fields service, level | top 2 by (service) | keep service, hits",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
        }

        let plan = parse_at(
            "* | top 2 by (service, level) hits as total rank as position",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Top(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected top plan: {plan:?}");
        };
        assert_eq!(spec.limit, 2);
        assert_eq!(spec.by_fields.len(), 2);
        assert_eq!(spec.hits_field, "total");
        assert_eq!(spec.rank_field.as_deref(), Some("position"));

        let collisions = parse_at(
            "* | top by (hits, rank) rank",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Top(spec)] = collisions.pipeline.as_slice() else {
            panic!("unexpected collision plan: {collisions:?}");
        };
        assert_eq!(spec.hits_field, "hitss");
        assert_eq!(spec.rank_field.as_deref(), Some("ranks"));

        for malformed in [
            "* | top",
            "* | top 0 by (case)",
            "* | top -1 by (case)",
            "* | top 1.5 by (case)",
            "* | top nope by (case)",
            "* | top by",
            "* | top by ()",
            "* | top by (case*)",
            "* | top case level",
            "* | top case,",
            "* | top by (case) hits",
            "* | top by (case) rank as",
            "* | top by (case) trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_uniq_grammar_is_complete_and_strict() {
        for query in [
            "* | uniq by (service)",
            "* | UNIQ BY (service, level) WITH HITS LIMIT 10",
            "* | uniq service",
            "* | uniq service, level hits",
            "* | uniq (service) filter web with hits limit 2",
            r#"* | uniq by ("field name") filter "two words" hits"#,
            "* | uniq by (service, level) filter \"\"",
            "* | fields service, level | uniq service hits | keep service, hits",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
        }

        let plan = parse_at(
            "* | uniq by (service, level) with hits limit 2",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Uniq(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected uniq plan: {plan:?}");
        };
        assert_eq!(spec.by_fields.len(), 2);
        assert_eq!(spec.filter, None);
        assert_eq!(spec.hits_field.as_deref(), Some("hits"));
        assert_eq!(spec.limit, Some(2));

        let collision = parse_at(
            "* | uniq by (hits) hits limit 0",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Uniq(spec)] = collision.pipeline.as_slice() else {
            panic!("unexpected collision plan: {collision:?}");
        };
        assert_eq!(spec.hits_field.as_deref(), Some("hitss"));
        assert_eq!(spec.limit, Some(0));

        for malformed in [
            "* | uniq",
            "* | uniq hits",
            "* | uniq by",
            "* | uniq by ()",
            "* | uniq by (case*)",
            "* | uniq case level",
            "* | uniq case,",
            "* | uniq by (case) filter",
            "* | uniq by (case, level) filter x",
            "* | uniq by (case) with",
            "* | uniq by (case) limit",
            "* | uniq by (case) limit -1",
            "* | uniq by (case) limit nope",
            "* | uniq by (case) with hits trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_facets_grammar_is_complete_and_strict() {
        for query in [
            "* | facets",
            "* | facets 15",
            "* | facets max_values_per_field 20",
            "* | facets max_value_len 123",
            "* | facets 34 max_values_per_field 20 max_value_len 30",
            "* | facets keep_const_fields",
            "* | FACETS MAX_VALUE_LEN 5 KEEP_CONST_FIELDS MAX_VALUES_PER_FIELD 3",
            "* | facets max_values_per_field 2 max_values_per_field 8",
            "* | facets 1.9",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
        }

        for malformed in [
            "* | facets 0",
            "* | facets -1",
            "* | facets nope",
            "* | facets max_values_per_field",
            "* | facets max_values_per_field 0",
            "* | facets max_values_per_field nope",
            "* | facets max_value_len",
            "* | facets max_value_len 0",
            "* | facets max_value_len nope",
            "* | facets keep_const_fields trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_coalesce_grammar_is_complete_and_strict() {
        for query in [
            "* | coalesce(a)",
            "* | coalesce(a, b) default fallback as result",
            "* | coalesce(foo*, bar, baz*)",
            r#"* | COALESCE("", nested.value, foo*) DEFAULT "x y" AS "result field""#,
            "* | coalesce(a,)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        let plan = parse_at(
            r#"* | CP "" message_copy, "nested."* AS "copied."*"#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::Copy(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected copy plan: {plan:?}");
        };
        assert_eq!(
            spec.pairs,
            [
                (
                    PipelineField::Exact {
                        path: vec!["_msg".into()],
                        name: "_msg".into(),
                    },
                    PipelineField::Exact {
                        path: vec!["message_copy".into()],
                        name: "message_copy".into(),
                    },
                ),
                (
                    PipelineField::Prefix {
                        prefix: "nested.".into(),
                    },
                    PipelineField::Prefix {
                        prefix: "copied.".into(),
                    },
                ),
            ]
        );

        for malformed in [
            "* | coalesce",
            "* | coalesce a, b",
            "* | coalesce()",
            "* | coalesce(,a)",
            "* | coalesce(a,,b)",
            "* | coalesce(a",
            "* | coalesce(a) default",
            "* | coalesce(a) default count() as result",
            "* | coalesce(a) as",
            "* | coalesce(a) as result*",
            "* | coalesce(a) trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_copy_grammar_is_complete_and_strict() {
        for query in [
            "* | copy source as destination",
            "* | cp source destination",
            "* | COPY a AS b, b AS c",
            "* | copy foo* as bar*",
            r#"* | copy "foo."* as "bar."*"#,
            "* | copy * as copied*",
            r#"* | copy "" as message_copy"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | copy",
            "* | copy source",
            "* | copy source as",
            "* | copy , source as destination",
            "* | copy source as destination,",
            "* | copy source as destination trailing",
            "* | copy source * as destination",
            "* | copy source as destination *",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_rename_grammar_is_complete_and_strict() {
        for query in [
            "* | rename source as destination",
            "* | mv source destination",
            "* | RENAME a AS b, b AS c",
            "* | rename foo* as bar*",
            r#"* | rename "foo."* as "bar."*"#,
            "* | rename * as copied*",
            r#"* | rename "" as message_copy"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | rename",
            "* | mv",
            "* | rename source",
            "* | rename source as",
            "* | rename , source as destination",
            "* | rename source as destination,",
            "* | rename source as destination trailing",
            "* | rename source * as destination",
            "* | rename source as destination *",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_format_grammar_is_complete_and_strict() {
        for query in [
            r#"* | format "request from <ip>:<port>""#,
            r#"* | FORMAT IF (ip:* and host:*) "<uc:host> <q:_msg>" AS result"#,
            r#"* | format if () "always" as result"#,
            r#"* | format '<duration_seconds:elapsed>' as seconds keep_original_fields"#,
            r#"* | format '<urlencode:user>' as encoded skip_empty_results"#,
            r#"* | format "" as empty"#,
            "* | format literal as result",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | format",
            "* | format if",
            "* | format if (ip:*)",
            r#"* | format "unterminated"#,
            r#"* | format "<unterminated""#,
            r#"* | format "<field*>""#,
            r#"* | format "value" as"#,
            r#"* | format "value" as result*"#,
            r#"* | format "value" keep_original_fields skip_empty_results"#,
            r#"* | format "value" trailing"#,
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_math_grammar_is_complete_and_strict() {
        for query in [
            "* | math a + b * 4 as result",
            "* | eval (a + b) * 4 result",
            "* | math a ^ b as power, 7 % 4 remainder",
            "* | math 7 & 3 as band, 4 or 1 as bor, 6 xor 3 as bxor",
            "* | math bad default 5 as fallback",
            "* | math abs(-a) as absolute, ceil(a) ceiling, floor(a) floored",
            "* | math exp(a) exponential, ln(a) logarithm, round(a, 0.1) rounded",
            "* | math max(a, b, c) maximum, min(a, b, c) minimum",
            "* | math now() clock, floor(rand()) bucket",
            r#"* | math "abs" + "left field" + nested.value as total"#,
            "* | EVAL ROUND(ABS(-2.5)) AS result",
            "* | math '2024-05-30T01:02:03Z' + 10e9 time, '123.45.67.89' + 1000 ip",
            "* | math -1.5K scaled, -45ms negative_duration",
            "* | math max(a, b,) maximum, round(3.14,) rounded",
            "* | math a + as result",
            "* | math source* as result",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | math",
            "* | eval",
            "* | math * as result",
            "* | math (a + b as result",
            "* | math source as result*",
            "* | math source as",
            "* | math a as x,, b as y",
            "* | math a as x,",
            "* | math abs(a, b) as x",
            "* | math abs() as x",
            "* | math min(a) as x",
            "* | math max() as x",
            "* | math max(a) as x",
            "* | math round() as x",
            "* | math round(a, b, c) as x",
            "* | math rand(1) as x",
            "* | math now(1) as x",
            "* | math 1e-9 as x",
            "* | math abs value as x",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_len_grammar_is_complete_and_strict() {
        for query in [
            "* | len(source)",
            "* | len source result",
            "* | len(source) as result",
            "* | LEN ( source ) AS result",
            "* | len(\"left field\") as \"byte length\"",
            "* | len(nested.value) result",
            "* | len(source) as",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | len",
            "* | len(",
            "* | len()",
            "* | len(source",
            "* | len(source, other)",
            "* | len(*)",
            "* | len(source*)",
            "* | len(source) as result*",
            "* | len(source) result trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_hash_grammar_is_complete_and_strict() {
        for query in [
            "* | hash(source)",
            "* | hash source result",
            "* | hash(source) as result",
            "* | HASH ( source ) AS result",
            "* | hash(\"left field\") as \"hash value\"",
            "* | hash(nested.value) result",
            "* | hash(source) as",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | hash",
            "* | hash(",
            "* | hash()",
            "* | hash(source",
            "* | hash(source, other)",
            "* | hash(*)",
            "* | hash(source*)",
            "* | hash(source) as result*",
            "* | hash(source) result trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_collapse_nums_grammar_is_complete_and_strict() {
        for query in [
            "* | collapse_nums",
            "* | COLLAPSE_NUMS",
            "* | collapse_nums at source",
            r#"* | collapse_nums at "source field""#,
            "* | collapse_nums prettify",
            "* | collapse_nums at source prettify",
            "* | collapse_nums if ()",
            "* | collapse_nums if (kind:=admin) at source prettify",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | collapse_nums foo",
            "* | collapse_nums()",
            "* | collapse_nums at",
            "* | collapse_nums at source*",
            "* | collapse_nums if",
            "* | collapse_nums if (kind:=admin",
            "* | collapse_nums prettify at source",
            "* | collapse_nums prettify if ()",
            "* | collapse_nums at source trailing",
            "* | collapse_nums.at source",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_decolorize_grammar_is_exact_and_strict() {
        for query in [
            "* | decolorize",
            "* | DECOLORIZE",
            "* | decolorize source",
            r#"* | decolorize "source field""#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | decolorize *",
            "* | decolorize source*",
            "* | decolorize (source)",
            "* | decolorize source, other",
            "* | decolorize source trailing",
            "* | decolorize.source",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_split_grammar_is_complete_and_strict() {
        for query in [
            r#"* | split ",""#,
            r#"* | SPLIT "-" AS result"#,
            r#"* | split ";" from source"#,
            r#"* | split ". " from "source field" as nested.result"#,
            r#"* | split "from""#,
            r#"* | split "," source result"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | split",
            "* | split as result",
            r#"* | split " " as *"#,
            r#"* | split " " as"#,
            r#"* | split " " from"#,
            r#"* | split " " from *"#,
            r#"* | split " " from source*"#,
            "* | split separator source, result",
            "* | split separator, result",
            r#"* | split(",")"#,
            r#"* | split.source from input as output"#,
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_json_array_concat_grammar_is_complete_and_strict() {
        for query in [
            "* | json_array_concat",
            r#"* | JSON_ARRAY_CONCAT ",""#,
            "* | json_array_concat from source",
            "* | json_array_concat as destination",
            r#"* | json_array_concat ", " from source as destination"#,
            r#"* | json_array_concat "from" from "source field" as nested.result"#,
            r#"* | json_array_concat "," source destination"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | json_array_concat from",
            "* | json_array_concat as",
            r#"* | json_array_concat "," from *"#,
            r#"* | json_array_concat "," from source*"#,
            r#"* | json_array_concat "," from source as *"#,
            r#"* | json_array_concat "," from source as result*"#,
            r#"* | json_array_concat "," from source result trailing"#,
            r#"* | json_array_concat(",")"#,
            "* | json_array_concat.extra",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_json_array_len_grammar_is_complete_and_strict() {
        for query in [
            "* | json_array_len(source)",
            "* | json_array_len source result",
            "* | json_array_len(source) as result",
            "* | JsOn_ArRaY_LeN ( source ) AS result",
            r#"* | json_array_len("left field") as "item count""#,
            "* | json_array_len(nested.value) result",
            "* | json_array_len(source) as",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | json_array_len",
            "* | json_array_len(",
            "* | json_array_len()",
            "* | json_array_len(source",
            "* | json_array_len(source, other)",
            "* | json_array_len(*)",
            "* | json_array_len(source*)",
            "* | json_array_len(source) as result*",
            "* | json_array_len(source) result trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_unroll_grammar_is_complete_and_strict() {
        for query in [
            "* | unroll source",
            "* | UNROLL by (source)",
            "* | unroll source, other",
            "* | unroll (source, other)",
            r#"* | unroll by ("left field", nested.array)"#,
            "* | unroll if (kind:=expand) by (source, other)",
            "* | unroll if () source",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | unroll",
            "* | unroll by",
            "* | unroll ()",
            "* | unroll by ()",
            "* | unroll *",
            "* | unroll source*",
            "* | unroll (source*)",
            "* | unroll (source,",
            "* | unroll source,",
            "* | unroll (source) trailing",
            "* | unroll (source) if (kind:=expand)",
            "* | unroll.extra",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_join_grammar_is_complete_and_strict() {
        for query in [
            "* | join by (case) (kind:=admin | fields case, value)",
            "* | join on (case, kind) (kind:=admin | fields case, kind, value) inner prefix right.",
            r#"* | join (case) rows({"case":"left","value":"x"})"#,
            r#"* | JoIn By ("left field", nested.key) rows({"left field":"x","nested.key":"y","value":"z"}) prefix "p." inner"#,
            "* | join by (case) rows() inner",
            "* | join by (case) rows({})",
            r#"* | join by (case) rows({ "case" : "a" , } { value : -1.24/sd-f },)"#,
            "* | join by (case) (* | join by (nested) (kind:=admin))",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | join",
            "* | join by",
            "* | join by () (*)",
            "* | join by (*) (*)",
            "* | join by (case, *) (*)",
            "* | join by (case)",
            "* | join by (case) ()",
            "* | join by (case) rows(",
            "* | join by (case) rows({case})",
            "* | join by (case) rows({,})",
            r#"* | join by (case) rows({"case":"a",,})"#,
            r#"* | join by (case) rows({"case":[]})"#,
            r#"* | join by (case) rows({"case":{}})"#,
            "* | join by (case) rows({case: two words})",
            "* | join by (case) (*) prefix",
            "* | join by (case) (*) inner prefix right. inner",
            "* | join.extra by (case) (*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_union_grammar_is_complete_and_strict() {
        for query in [
            "* | union (kind:=admin | fields case, value)",
            "* | union (* | union (kind:=admin | stats count() as rows))",
            r#"* | union rows({"case":"left","value":"x"})"#,
            r#"* | UnIoN RoWs({ "case" = "a" , } { value : -1.24/sd-f },)"#,
            "* | union rows()",
            "* | union rows({})",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | union",
            "* | union()",
            "* | union(foo | count)",
            "* | union (foo) trailing",
            "* | union rows",
            "* | union rows(",
            "* | union rows({case})",
            "* | union rows({,})",
            r#"* | union rows({"case":"a",,})"#,
            r#"* | union rows({"case":[]})"#,
            "* | union.extra (*)",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }

        let mut nested = "*".to_owned();
        for _ in 0..MAX_QUERY_BACKED_LIST_DEPTH {
            nested = format!("* | union ({nested})");
        }
        assert!(
            parse_at(&nested, TimestampUnit::Microseconds, 0).is_ok(),
            "the documented union nesting limit itself must remain usable"
        );
        let error = parse_at(
            &format!("* | union ({nested})"),
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap_err();
        assert!(error.message.contains("nesting exceeds 8"), "{error:?}");
    }

    #[test]
    fn session_eighteen_running_stats_grammar_is_complete_and_strict() {
        for query in [
            "* | running_stats count() as running",
            "* | RUNNING_STATS by (service, level) sum(value) total, count(p*) as seen",
            "* | running_stats (service) first(message) offset 2 as initial, last(message) previous",
            r#"* | running_stats by ("group name") min(value) as "minimum value", max(*)"#,
            "* | running_stats count(), sum(value) as running | filter running:>0",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, Some(100), "{query:?}");
        }

        let plan = parse_at(
            "* | running_stats by (service) count(), first(value) offset 2 as initial, last(value) previous",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::RunningStats(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected running_stats plan: {plan:?}");
        };
        assert_eq!(spec.mode, RunningStatsMode::Running);
        assert_eq!(spec.group_by.len(), 1);
        assert_eq!(spec.expressions.len(), 3);
        assert_eq!(spec.expressions[0].kind, RunningStatsKind::Count);
        assert_eq!(spec.expressions[0].alias_name, "count(*)");
        assert_eq!(
            spec.expressions[0].alias,
            PipelineField::Exact {
                path: vec!["count(*)".into()],
                name: "count(*)".into(),
            }
        );
        assert_eq!(
            spec.expressions[1].kind,
            RunningStatsKind::First { offset: 2 }
        );
        assert_eq!(spec.expressions[1].alias_name, "initial");
        assert_eq!(
            spec.expressions[2].kind,
            RunningStatsKind::Last { offset: 0 }
        );
        assert_eq!(spec.expressions[2].alias_name, "previous");

        for malformed in [
            "* | running_stats",
            "* | running_stats by",
            "* | running_stats foo()",
            "* | running_stats count",
            "* | running_stats by (*) count()",
            "* | running_stats by (host*) count()",
            "* | running_stats count() as x*",
            "* | running_stats sum() x, count() x",
            "* | running_stats first() as x",
            "* | running_stats first(a*) as x",
            "* | running_stats first(a, b) as x",
            "* | running_stats last(a) offset -1 as x",
            "* | running_stats first(a) offset nope as x",
            "* | running_stats count() as x trailing",
            "* | running_stats count() as x,,sum(n) as y",
            "* | running_stats sum(n",
            "* | running_stats.extra count()",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_eighteen_total_stats_grammar_is_complete_and_strict() {
        for query in [
            "* | total_stats count() as total",
            "* | TOTAL_STATS by (service, level) sum(value) total, count(p*) as seen",
            "* | total_stats (service) first(message) offset 2 as initial, last(message) previous",
            r#"* | total_stats by ("group name") min(value) as "minimum value", max(*)"#,
            "* | total_stats count(), sum(value) as total | filter total:>0",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, Some(100), "{query:?}");
        }

        let plan = parse_at(
            "* | total_stats by (service) count(), first(value) offset 2 as initial, last(value) previous",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::RunningStats(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected total_stats plan: {plan:?}");
        };
        assert_eq!(spec.mode, RunningStatsMode::Total);
        assert_eq!(spec.group_by.len(), 1);
        assert_eq!(spec.expressions.len(), 3);
        assert_eq!(spec.expressions[0].alias_name, "count(*)");
        assert_eq!(
            spec.expressions[1].kind,
            RunningStatsKind::First { offset: 2 }
        );
        assert_eq!(
            spec.expressions[2].kind,
            RunningStatsKind::Last { offset: 0 }
        );

        for malformed in [
            "* | total_stats",
            "* | total_stats by",
            "* | total_stats foo()",
            "* | total_stats count",
            "* | total_stats by (*) count()",
            "* | total_stats by (host*) count()",
            "* | total_stats count() as x*",
            "* | total_stats sum() x, count() x",
            "* | total_stats first() as x",
            "* | total_stats first(a*) as x",
            "* | total_stats first(a, b) as x",
            "* | total_stats last(a) offset -1 as x",
            "* | total_stats first(a) offset nope as x",
            "* | total_stats count() as x trailing",
            "* | total_stats count() as x,,sum(n) as y",
            "* | total_stats sum(n",
            "* | total_stats.extra count()",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_drop_empty_fields_grammar_is_complete_and_strict() {
        for query in [
            "* | drop_empty_fields",
            "* | DROP_EMPTY_FIELDS",
            "* | drop_empty_fields;",
            "* | fields case | drop_empty_fields | stats count() as rows",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | drop_empty_fields()",
            "* | drop_empty_fields field",
            "* | drop_empty_fields.extra",
            "* | drop_empty_fields as",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_replace_grammar_is_complete_and_strict() {
        for query in [
            r#"* | replace ("_", "-")"#,
            r#"* | RePlAcE ("_", "-") at host limit 1"#,
            r#"* | replace if (kind:=admin) ("secret", "***") at password"#,
            r#"* | replace if () ('a,b', 'c|d') at "left field" limit 0"#,
            r#"* | replace ("", "ignored") at nested.value"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | replace",
            "* | replace(foo,bar)",
            "* | replace (foo)",
            "* | replace (, bar)",
            "* | replace (foo, )",
            "* | replace (foo, bar, baz)",
            "* | replace (foo, bar) at *",
            "* | replace (foo, bar) at field*",
            "* | replace (foo, bar) at",
            "* | replace (foo, bar) limit",
            "* | replace (foo, bar) limit N",
            "* | replace (foo, bar) limit 01",
            "* | replace (foo, bar) trailing",
            "* | replace if (kind:=admin) (foo, bar",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_replace_regexp_grammar_is_complete_and_strict() {
        for query in [
            r#"* | replace_regexp ("[_/]", "-")"#,
            r#"* | RePlAcE_ReGeXp ("foo(.+?)bar", "q-${1}-x") at host limit 1"#,
            r#"* | replace_regexp if (kind:=admin) ("secret", "***") at password"#,
            r#"* | replace_regexp if () ("(?P<left>a)(?P<right>.+)", "${right}-${left}") at "left field" limit 0"#,
            r#"* | replace_regexp ("", "boundary") at nested.value"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
        }

        for malformed in [
            "* | replace_regexp",
            "* | replace_regexp(foo,bar)",
            "* | replace_regexp (foo)",
            "* | replace_regexp (foo, bar, baz)",
            r#"* | replace_regexp ("foo[", bar)"#,
            r#"* | replace_regexp ("(a)\\1", bar)"#,
            r#"* | replace_regexp ("a(?=b)", bar)"#,
            "* | replace_regexp (foo, bar) at *",
            "* | replace_regexp (foo, bar) at field*",
            "* | replace_regexp (foo, bar) limit",
            "* | replace_regexp (foo, bar) limit N",
            "* | replace_regexp (foo, bar) limit 01",
            "* | replace_regexp (foo, bar) trailing",
        ] {
            let error = parse_at(malformed, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{malformed:?}");
        }
    }

    #[test]
    fn session_seventeen_extract_grammar_is_complete_and_strict() {
        for query in [
            r#"* | extract "kind=<kind> id=<id>""#,
            r#"* | ExTrAcT if (kind:=admin) "kind=<kind> id=<plain:id>" from text keep_original_fields"#,
            r#"* | extract "<left> &lt; <right>" from text skip_empty_results"#,
            r#"* | extract "<head> <> <tail>" from "quoted field""#,
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | extract",
            "* | extract keep_original_fields",
            r#"* | extract "literal-only""#,
            r#"* | extract "<left><right>""#,
            r#"* | extract "<field*>""#,
            r#"* | extract "<field>" from *"#,
            r#"* | extract "foo=<bar>" from x*"#,
            r#"* | extract "<*>foo<_>bar""#,
            "* | extract if (x:y)",
            r#"* | extract "<field>" keep_original_fields skip_empty_results"#,
            r#"* | extract "<field>" trailing"#,
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_seventeen_extract_regexp_grammar_is_complete_and_strict() {
        for query in [
            r#"* | extract_regexp "user=(?P<user>[a-z]+) id=([0-9]+)""#,
            r#"* | ExTrAcT_ReGeXp if (kind:=admin) "(?s:kind=(?<kind>.+))" from text keep_original_fields"#,
            r#"* | extract_regexp "(?P<left>.*) &lt; (?P<right>.*)" from "quoted field" skip_empty_results"#,
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | extract_regexp",
            "* | extract_regexp keep_original_fields",
            r#"* | extract_regexp "(anonymous-only)""#,
            r#"* | extract_regexp "(?P<field>[)""#,
            r#"* | extract_regexp "(?P<field>(a)\\2)""#,
            r#"* | extract_regexp "(?P<field>a(?=b))""#,
            r#"* | extract_regexp "(?P<field>.*)" from *"#,
            r#"* | extract_regexp "(?P<field>.*)" from x*"#,
            "* | extract_regexp if (x:y)",
            r#"* | extract_regexp "(?P<field>.*)" keep_original_fields skip_empty_results"#,
            r#"* | extract_regexp "(?P<field>.*)" trailing"#,
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_seventeen_pack_json_grammar_is_complete_and_strict() {
        for query in [
            "* | pack_json",
            "* | pack_json as packed",
            "* | pack_json packed",
            "* | pack_json fields (case, nested.value, missing) as packed",
            r#"* | PaCk_JsOn FiElDs ("nested."*, flag, *) As "packed field""#,
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | pack_json foo bar",
            "* | pack_json fields",
            "* | pack_json fields case",
            "* | pack_json fields (case probe)",
            "* | pack_json as *",
            "* | pack_json as x*",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_eighteen_pack_logfmt_grammar_is_complete_and_strict() {
        for query in [
            "* | pack_logfmt",
            "* | pack_logfmt as packed",
            "* | pack_logfmt packed",
            "* | pack_logfmt as",
            "* | pack_logfmt fields (case, nested.value, missing) as packed",
            r#"* | PaCk_LoGfMt FiElDs ("nested."*, flag, *,) As "packed field""#,
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | pack_logfmt foo bar",
            "* | pack_logfmt fields",
            "* | pack_logfmt fields case",
            "* | pack_logfmt fields (case probe)",
            "* | pack_logfmt fields (, case)",
            "* | pack_logfmt as *",
            "* | pack_logfmt as x*",
            "* | pack_logfmt.extra",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_seventeen_unpack_json_grammar_is_complete_and_strict() {
        for query in [
            "* | unpack_json",
            "* | unpack_json source",
            "* | unpack_json from source fields (case, nested.*, missing)",
            r#"* | UnPaCk_JsOn if (kind:=admin) FrOm "source field" FiElDs (nested.*, value) PrEsErVe_KeYs (nested) ReSuLt_PrEfIx "decoded." KeEp_OrIgInAl_FiElDs"#,
            "* | unpack_json fields () skip_empty_results",
            "* | unpack_json preserve_keys ()",
            "* | unpack_json fields (case,) preserve_keys (nested,)",
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | unpack_json if",
            "* | unpack_json if (case:=x) from",
            "* | unpack_json from *",
            "* | unpack_json from source trailing",
            "* | unpack_json fields",
            "* | unpack_json fields source",
            "* | unpack_json fields (case missing)",
            "* | unpack_json preserve_keys",
            "* | unpack_json preserve_keys (*)",
            "* | unpack_json result_prefix",
            "* | unpack_json result_prefix decoded trailing",
            "* | unpack_json keep_original_fields skip_empty_results",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_eighteen_unpack_logfmt_grammar_is_complete_and_strict() {
        for query in [
            "* | unpack_logfmt",
            "* | unpack_logfmt source",
            "* | unpack_logfmt from source fields (case, nested.*, missing)",
            r#"* | UnPaCk_LoGfMt if (kind:=admin) FrOm "source field" FiElDs (nested.*, value) ReSuLt_PrEfIx "decoded." KeEp_OrIgInAl_FiElDs"#,
            "* | unpack_logfmt fields () skip_empty_results",
            "* | unpack_logfmt fields (case,)",
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | unpack_logfmt if",
            "* | unpack_logfmt if (case:=x) from",
            "* | unpack_logfmt from *",
            "* | unpack_logfmt from source trailing",
            "* | unpack_logfmt fields",
            "* | unpack_logfmt fields source",
            "* | unpack_logfmt fields (case missing)",
            "* | unpack_logfmt result_prefix",
            "* | unpack_logfmt result_prefix decoded trailing",
            "* | unpack_logfmt keep_original_fields skip_empty_results",
            "* | unpack_logfmt.extra",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_eighteen_unpack_syslog_grammar_is_complete_and_strict() {
        for query in [
            "* | unpack_syslog",
            "* | unpack_syslog source",
            "* | unpack_syslog from source",
            "* | unpack_syslog offset 5h30m",
            r#"* | UnPaCk_SySlOg if (kind:=admin) FrOm "source field" OfFsEt -6h30m ReSuLt_PrEfIx "decoded." KeEp_OrIgInAl_FiElDs"#,
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | unpack_syslog if",
            "* | unpack_syslog from",
            "* | unpack_syslog from *",
            "* | unpack_syslog from source*",
            "* | unpack_syslog offset",
            "* | unpack_syslog offset invalid",
            "* | unpack_syslog result_prefix",
            "* | unpack_syslog from source trailing",
            "* | unpack_syslog keep_original_fields trailing",
            "* | unpack_syslog.extra",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_eighteen_unpack_words_grammar_is_complete_and_strict() {
        for query in [
            "* | unpack_words",
            "* | unpack_words drop_duplicates",
            "* | unpack_words as words",
            "* | unpack_words as words drop_duplicates",
            "* | unpack_words source",
            "* | unpack_words from source",
            "* | unpack_words source words",
            "* | unpack_words from source as words",
            r#"* | UnPaCk_WoRdS FrOm "source field" As "word list" DrOp_DuPlIcAtEs"#,
        ] {
            parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }

        for query in [
            "* | unpack_words as",
            "* | unpack_words as *",
            "* | unpack_words as words*",
            "* | unpack_words from",
            "* | unpack_words from *",
            "* | unpack_words from source*",
            "* | unpack_words source destination trailing",
            "* | unpack_words drop_duplicates source",
            "* | unpack_words source, destination",
            "* | unpack_words.extra",
        ] {
            let error = parse_at(query, TimestampUnit::Microseconds, 0).unwrap_err();
            assert_eq!(error.kind, LogsqlErrorKind::Malformed, "{query:?}");
        }
    }

    #[test]
    fn session_seventeen_first_sort_order_matches_victorialogs_coercions() {
        let less = |left, right| logsql_sort_comparison(left, right) == Ordering::Less;
        assert!(less("-2", "0"));
        assert!(less("2", "10"));
        assert!(less("9007199254740992", "9007199254740993"));
        assert!(less("500ms", "1s"));
        assert!(less("1000B", "1KiB"));
        assert!(less("2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z"));
        assert!(less("file2", "file10"));
        assert!(less("2x", "alpha"));
        assert!(less("é2", "é10"));
        assert_eq!(logsql_sort_comparison("same", "same"), Ordering::Equal);
    }

    #[test]
    fn logs_ql_literals_decode_escapes_and_quoted_field_identifiers() {
        let double = parse_at(
            r#""line one\nline two\t\"quoted\"\\slash""#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(
            double.spec.message_phrase.as_deref(),
            Some("line one\nline two\t\"quoted\"\\slash")
        );

        let single = parse_at(
            r#"'single\'quote \x41 \u03bb'"#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(
            single.spec.message_phrase.as_deref(),
            Some("single'quote A λ")
        );

        let raw = parse_at(
            r#"`raw\n"double"'single\slash`"#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(
            raw.spec.message_phrase.as_deref(),
            Some(r#"raw\n"double"'single\slash"#)
        );

        let pipe = parse_at(r#""left|right""#, TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(pipe.spec.message_phrase.as_deref(), Some("left|right"));

        let field = parse_at(r#""log:level":="error""#, TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(
            field.spec.metadata_exact,
            vec![crate::MetadataExact {
                path: vec!["log:level".into()],
                expected: json!("error"),
            }]
        );

        for malformed in [r#""bad\q""#, r#"'bad\q'"#, r#""bad\uD800""#] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn logs_ql_pagination_sort_and_count_pipes_are_strict() {
        let asc = parse_at(
            "* | sort by (_time) asc | offset 2 | limit 3",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert!(!asc.spec.descending);
        assert_eq!(asc.spec.offset, 2);
        assert_eq!(asc.spec.limit, 3);
        assert_eq!(asc.output, LogsqlOutput::Rows);

        let aliases = parse_at(
            "* | order by (_time) desc | skip 4 | head 5",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert!(aliases.spec.descending);
        assert_eq!(aliases.spec.offset, 4);
        assert_eq!(aliases.spec.limit, 5);

        let default_head = parse_at("* | head", TimestampUnit::Microseconds, 0).unwrap();
        assert_eq!(default_head.spec.limit, 10);

        let count = parse_at(
            "level:error | stats count() as total",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(count.output, LogsqlOutput::Count);

        let custom_count = parse_at(
            "level:error | stats count() as other",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(custom_count.output, LogsqlOutput::Pipeline);

        for invalid in [
            "* | offset -1",
            "* | sort by (*) asc",
            "* | sort by (_time) sideways",
            "* | limit 2 | offset 1",
        ] {
            assert!(
                parse_at(invalid, TimestampUnit::Microseconds, 0).is_err(),
                "{invalid:?} was accepted"
            );
        }
    }

    #[test]
    fn session_eighteen_time_add_grammar_is_complete_and_strict() {
        let plan = parse_at(
            r#"* | TiMe_AdD "1d2h3m4.5s" AT "nested stamp""#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        let [PipelineOp::TimeAdd(spec)] = plan.pipeline.as_slice() else {
            panic!("unexpected time_add plan: {plan:?}");
        };
        assert_eq!(spec.offset_ns, 93_784_500_000_000);
        assert_eq!(
            spec.field,
            PipelineField::Exact {
                path: vec!["nested stamp".into()],
                name: "nested stamp".into(),
            }
        );
        assert_eq!(plan.output, LogsqlOutput::Pipeline);

        let default = parse_at("* | time_add -1.5s", TimestampUnit::Microseconds, 0).unwrap();
        let [PipelineOp::TimeAdd(spec)] = default.pipeline.as_slice() else {
            panic!("unexpected default time_add plan: {default:?}");
        };
        assert_eq!(spec.offset_ns, -1_500_000_000);
        assert_eq!(
            spec.field,
            PipelineField::Exact {
                path: vec!["_time".into()],
                name: "_time".into(),
            }
        );

        for malformed in [
            "* | time_add",
            "* | time_add at stamp",
            "* | time_add 1d at",
            "* | time_add 1hour",
            "* | time_add +1h",
            "* | time_add 0",
            "* | time_add 1h stamp",
            "* | time_add 1h at stamp trailing",
            "* | time_add 1h at stamp*",
            "* | time_add.extra 1h",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn session_eighteen_generate_sequence_grammar_is_numeric_replacing_and_strict() {
        for (query, expected) in [
            ("* | generate_sequence 3", 3),
            (r#"* | GeNeRaTe_SeQuEnCe "3.9""#, 3),
            ("* | generate_sequence 0x3", 3),
            ("* | generate_sequence 1_0", 10),
            ("* | generate_sequence 3ns", 3),
            ("* | generate_sequence 3e0", 3),
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
            let [PipelineOp::GenerateSequence(count)] = plan.pipeline.as_slice() else {
                panic!("unexpected generate_sequence plan: {plan:?}");
            };
            assert_eq!(*count, expected, "{query}");
            assert_eq!(plan.output, LogsqlOutput::Pipeline);
            assert_eq!(plan.implicit_result_limit, None);
            assert!(plan.spec.predicate.is_none());
            assert_eq!(plan.spec.limit, 0);
        }

        let replaced = parse_at(
            r#"case:=ignored | limit 1 | union rows({old:value}) | generate_sequence 2 | generate_sequence 3 | fields _msg"#,
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(replaced.pipeline.len(), 2);
        assert!(matches!(
            replaced.pipeline.first(),
            Some(PipelineOp::GenerateSequence(3))
        ));
        assert!(matches!(
            replaced.pipeline.last(),
            Some(PipelineOp::Project(_))
        ));
        assert!(replaced.spec.predicate.is_none());
        assert!(replaced.spec.metadata_eq.is_empty());

        for malformed in [
            "* | generate_sequence",
            "* | generate_sequence 0",
            "* | generate_sequence 0.9",
            "* | generate_sequence -1",
            "* | generate_sequence +3",
            "* | generate_sequence nope",
            "* | generate_sequence 3 trailing",
            "* | generate_sequence.3",
            "* | generate_sequence(3)",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn session_eighteen_json_values_grammar_is_sorted_bounded_and_strict() {
        for query in [
            "* | stats json_values() as rows",
            "* | stats json_values(a, nested*, missing) sort by (rank desc, a) limit 10 as rows",
            "* | stats JsOn_VaLuEs(a) OrDeR (rank) LiMiT 0 As rows",
            r#"* | JSON_VALUES(a, "nested value") order by (rank desc) limit 1_0 "selected rows""#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
            let [PipelineOp::Stats(StatsSpec { expressions, .. })] = plan.pipeline.as_slice()
            else {
                panic!("unexpected json_values plan: {plan:?}");
            };
            assert_eq!(expressions.len(), 1, "{query:?}");
        }

        for (query, expected_alias) in [
            (
                r#"* | json_values(case) order (case asc) limit "2""#,
                "json_values(case) sort by (case) limit 2",
            ),
            ("* | stats json_values()", "json_values(*)"),
            (
                r#"* | stats json_values(case, case) order by ("nested.value" desc) limit 0"#,
                r#"json_values(case, case) sort by ("nested.value" desc)"#,
            ),
            (
                r#"* | stats json_values("sort", nested.*, "hy-phen", β)"#,
                r#"json_values("sort", "nested."*, "hy-phen", β)"#,
            ),
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            let [PipelineOp::Stats(StatsSpec { expressions, .. })] = plan.pipeline.as_slice()
            else {
                panic!("unexpected json_values plan: {plan:?}");
            };
            assert_eq!(expressions[0].alias, expected_alias, "{query:?}");
        }

        for malformed in [
            "* | stats json_values",
            "* | stats json_values(a b)",
            "* | stats json_values(a) sort rank",
            "* | stats json_values(a) sort by (rank*)",
            "* | stats json_values(a) sort by (,rank)",
            "* | stats json_values(a) limit",
            "* | stats json_values(a) limit 01",
            "* | stats json_values(a) limit -1",
            "* | stats json_values(a) limit 2 sort by (rank)",
            "* | stats json_values(a) as rows trailing",
            "* | json_values.extra(a)",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn session_eighteen_histogram_grammar_is_exact_and_strict() {
        for query in [
            "* | stats histogram(value) as buckets",
            r#"* | stats HiStOgRaM("nested.value") "bucket rows""#,
            "* | histogram(value)",
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 0)
                .unwrap_or_else(|error| panic!("{query:?}: {error:?}"));
            assert_eq!(plan.output, LogsqlOutput::Pipeline, "{query:?}");
            assert_eq!(plan.implicit_result_limit, None, "{query:?}");
            let [PipelineOp::Stats(StatsSpec { expressions, .. })] = plan.pipeline.as_slice()
            else {
                panic!("unexpected histogram plan: {plan:?}");
            };
            assert_eq!(expressions.len(), 1, "{query:?}");
            assert!(
                matches!(
                    expressions[0].fields.as_slice(),
                    [PipelineField::Exact { .. }]
                ),
                "{query:?}: {:?}",
                expressions[0].fields
            );
        }

        let plan = parse_at("* | HiStOgRaM(value)", TimestampUnit::Microseconds, 0).unwrap();
        let [PipelineOp::Stats(StatsSpec { expressions, .. })] = plan.pipeline.as_slice() else {
            panic!("unexpected histogram plan: {plan:?}");
        };
        assert_eq!(expressions[0].alias, "histogram(value)");

        for malformed in [
            "* | stats histogram",
            "* | stats histogram()",
            "* | stats histogram(*)",
            "* | stats histogram(value*)",
            "* | stats histogram(value, other)",
            "* | stats histogram(value) limit 1",
            "* | stats histogram(value) as buckets trailing",
            "* | histogram.extra(value)",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }

    #[test]
    fn session_thirteen_plans_typed_discovery_projection_filters_and_stats() {
        for query in [
            r#"* | field_values probe filter val limit 10"#,
            r#"* | field_names filter pro as field"#,
            r#"* | fields _time, _msg, level, nested.leaf, service*"#,
            r#"* | keep case, probe | where probe:*"#,
            r#"* | stats count(probe) as present, count_empty(probe) as empty"#,
            r#"* | stats count_uniq(probe) limit 10 as exact, count_uniq_hash(probe) as hashed"#,
            r#"* | stats uniq_values(probe) limit 10 as unique, values(probe) as values"#,
            r#"* | stats sum(n) as sum, avg(n) as avg, min(n) as min, max(n) as max, median(n) as median"#,
            r#"* | stats quantile(0.5, n) as p50, stddev(n) as sigma"#,
            r#"* | fields n | stats QuAnTiLe(1) as maximum, StDdEv(*) as sigma"#,
            r#"* | stats SuM_LeN(text, nested*) as bytes"#,
            r#"* | fields text, n | stats sum_len() as bytes"#,
            r#"* | stats AnY(probe) as selected, field_min(rank, payload) as low, field_max(rank, payload) as high"#,
            r#"* | stats RoW_AnY(probe, payload*) as selected, row_min(rank) as low, row_max(rank, payload, nested*) as high"#,
            r#"* | fields probe, payload | stats row_any() as selected"#,
            r#"* | stats row_max(rank, payload) selected"#,
            r#"_time:1h | stats rate() as rate, rate_sum(n) as rate_sum"#,
        ] {
            let plan = parse_at(query, TimestampUnit::Microseconds, 1_800_000_000_000_000);
            assert!(plan.is_ok(), "{query}: {plan:?}");
            assert_eq!(plan.unwrap().output, LogsqlOutput::Pipeline, "{query}");
        }

        for malformed in [
            "* | field_values",
            "* | field_values *",
            "* | field_names filter",
            "* | fields",
            "* | filter",
            "* | stats count_uniq()",
            "* | stats count_uniq(pro*)",
            "* | stats rate(n)",
            "* | stats sum(n) limit 2",
            "* | stats quantile()",
            "* | stats quantile(a, n)",
            "* | stats quantile(-0.1, n)",
            "* | stats quantile(1.1, n)",
            "* | stats quantile(0.5, n) limit 2",
            "* | stats stddev",
            "* | stats sum_len",
            "* | stats sum_len(text n)",
            "* | stats sum_len(text) limit 2",
            "* | stats any()",
            "* | stats any(left, right)",
            "* | stats any(prefix*)",
            "* | stats field_min(left)",
            "* | stats field_min(left, right, extra)",
            "* | stats field_max(left*, right)",
            "* | stats row_any",
            "* | stats row_any(left right)",
            "* | stats row_any(left**)",
            "* | stats row_min()",
            "* | stats row_min(left*, right)",
            "* | stats row_max(*, right)",
            "* | stats row_max(left, right) tail extra",
            "* | stats sum(n) as value, avg(n) as value",
        ] {
            assert!(
                parse_at(malformed, TimestampUnit::Microseconds, 0).is_err(),
                "{malformed:?} was accepted"
            );
        }
    }
    #[test]
    fn count_pagination_preserves_aggregation_boundary() {
        let after = parse_at(
            "* | stats count() as total | limit 1",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(after.output, LogsqlOutput::Pipeline);
        assert_eq!(
            after.spec.limit, 0,
            "result limit must not become a storage input bound"
        );
        assert!(matches!(
            after.pipeline.as_slice(),
            [PipelineOp::Stats(_), PipelineOp::Limit(1)]
        ));
        let before = parse_at(
            "* | limit 2 | stats count() as total | limit 1",
            TimestampUnit::Microseconds,
            0,
        )
        .unwrap();
        assert_eq!(before.spec.limit, 0);
        assert!(matches!(
            before.pipeline.as_slice(),
            [
                PipelineOp::Limit(2),
                PipelineOp::Stats(_),
                PipelineOp::Limit(1)
            ]
        ));
        for query in [
            "* | stats count() | limit -1",
            "* | stats count() | head nope",
        ] {
            assert_eq!(
                parse_at(query, TimestampUnit::Microseconds, 0)
                    .unwrap_err()
                    .kind,
                LogsqlErrorKind::Malformed
            );
        }
    }

    fn filter_matches(query: &str, row: serde_json::Value) -> bool {
        let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
        assert!(
            plan.spec.metadata_eq.is_empty(),
            "{query}: {:?}",
            plan.spec.metadata_eq
        );
        let predicate = plan.spec.predicate.expect("logical predicate");
        crate::pipeline::predicate_matches(
            &predicate,
            &row,
            TimestampUnit::Microseconds,
            &std::sync::atomic::AtomicBool::new(false),
        )
        .unwrap()
    }

    /// Regex, prefix, substring and i() values keep their meaning inside
    /// AND/OR/NOT groups instead of becoming exact matches on the raw text
    /// (#218).
    #[test]
    fn grouped_field_values_keep_their_match_kind() {
        let row = serde_json::json!({"_msg": "error disk", "host": "web-7"});
        for query in [
            r#"host:~"web.*" AND error"#,
            "host:web* AND error",
            "host:*eb* AND error",
            r#"(host:i("WEB-7"))"#,
            "error AND NOT host:db*",
        ] {
            assert!(filter_matches(query, row.clone()), "{query}");
        }
        assert!(!filter_matches("host:db* AND error", row));
    }

    /// Lowercase and/or/not are operators, as in VictoriaLogs (#219).
    #[test]
    fn lowercase_logical_operators_are_operators() {
        let warn = serde_json::json!({"_msg": "warn"});
        assert!(filter_matches("(error or warn)", warn.clone()));
        let debug = serde_json::json!({"_msg": "error debug"});
        assert!(!filter_matches("error and not debug", debug));
        assert!(filter_matches(
            "error And Not debug",
            serde_json::json!({"_msg": "error"})
        ));
    }

    /// `-field:(a OR b)` negates the group (#221).
    #[test]
    fn a_negated_field_group_is_negated() {
        let row = |host: &str| serde_json::json!({"_msg": "error", "host": host});
        assert!(!filter_matches("error -host:(a OR b)", row("a")));
        assert!(filter_matches("error -host:(a OR b)", row("c")));
    }

    /// `offset` shifts any `_time:` filter, in both parsers (#220).
    #[test]
    fn time_filters_accept_an_offset() {
        let hour = 3_600_000_000_i64;
        let now = 100 * hour;
        for query in ["_time:5m offset 1h", "_time:5m offset 1h AND error"] {
            let plan = parse_at(query, TimestampUnit::Microseconds, now).unwrap();
            let (lower, upper) = match &plan.spec.predicate {
                Some(LogPredicate::Timestamp { minimum, maximum }) => (*minimum, *maximum),
                Some(LogPredicate::And(parts)) => parts
                    .iter()
                    .find_map(|part| match part {
                        LogPredicate::Timestamp { minimum, maximum } => Some((*minimum, *maximum)),
                        _ => None,
                    })
                    .expect("time predicate"),
                _ => (plan.spec.ts_min, plan.spec.ts_max),
            };
            assert_eq!(lower, Some(now - hour - 300_000_000), "{query}");
            assert_eq!(upper, Some(now - hour - 1), "{query}");
        }
        let plan = parse_at(
            "_time:[2027-01-15T08:00:00Z, 2027-01-15T09:00:00Z) offset 1h",
            TimestampUnit::Microseconds,
            now,
        )
        .unwrap();
        let expected_min = DateTime::parse_from_rfc3339("2027-01-15T07:00:00Z")
            .unwrap()
            .timestamp_micros();
        assert_eq!(plan.spec.ts_min, Some(expected_min));
        assert_eq!(plan.spec.ts_max, Some(expected_min + hour - 1));
        assert!(parse_at("_time:5m offset", TimestampUnit::Microseconds, now).is_err());
    }

    fn plan_matches(query: &str, row: serde_json::Value) -> bool {
        let plan = parse_at(query, TimestampUnit::Microseconds, 0).unwrap();
        let get = |key: &str| row.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        if plan.spec.level.is_some() && plan.spec.level != get("level") {
            return false;
        }
        if plan.spec.service.is_some() && plan.spec.service != get("service") {
            return false;
        }
        for (key, value) in &plan.spec.metadata_eq {
            if get(key).as_ref() != Some(value) {
                return false;
            }
        }
        plan.spec.predicate.is_none_or(|predicate| {
            crate::pipeline::predicate_matches(
                &predicate,
                &row,
                TimestampUnit::Microseconds,
                &std::sync::atomic::AtomicBool::new(false),
            )
            .unwrap()
        })
    }

    /// `service:` value syntax is a filter, not a literal (#226).
    #[test]
    fn service_shortcut_keeps_value_syntax() {
        let row = serde_json::json!({"_msg": "m", "service": "api-gw"});
        for query in [
            "service:api*",
            r#"service:~"api.*""#,
            r#"service:i("API-GW")"#,
            "service:*pi*",
            "service:exact(api-gw)",
            "service:api-gw",
            r#"service:"api-gw""#,
        ] {
            assert!(plan_matches(query, row.clone()), "{query}");
        }
        assert!(!plan_matches("service:db*", row));
    }

    /// A repeated level/service term is a conjunction, not a replacement
    /// (#227).
    #[test]
    fn repeated_level_and_service_terms_all_apply() {
        let info = serde_json::json!({"_msg": "m", "level": "info", "service": "a"});
        for query in [
            "level:error level:info",
            "level:=error level:info",
            "service:b service:a",
            "service:a service:=b",
            "host:x host:=y",
        ] {
            assert!(!plan_matches(query, info.clone()), "{query}");
        }
        assert!(plan_matches("level:info level:info service:a", info));
    }

    /// Only `range(` / `range[` open a numeric range (#241).
    #[test]
    fn words_starting_with_range_are_words() {
        let row = serde_json::json!({"_msg": "error ranges", "host": "rangeland"});
        for query in [
            "error AND ranges",
            "host:rangeland",
            "ranges",
            "host:rangeland AND error",
        ] {
            assert!(plan_matches(query, row.clone()), "{query}");
        }
        assert!(plan_matches(
            "_msg:range",
            serde_json::json!({"_msg": "range"})
        ));
    }

    /// The same subquery text under a different inherited scope gets its
    /// own cache key (#228).
    #[test]
    fn subquery_cache_keys_include_the_inherited_scope() {
        let plan = parse_at(
            "x:in(_time:5m | fields x) AND y:in(options(time_offset=1d) z:in(_time:5m | fields x) | fields y)",
            TimestampUnit::Microseconds,
            1_000_000_000_000,
        )
        .unwrap();
        let debug = format!("{plan:?}");
        let keys: std::collections::BTreeSet<&str> =
            regex::Regex::new(r#"cache_key: "(_time:5m \| fields x(?:[^"\\]|\\.)*)""#)
                .unwrap()
                .captures_iter(&debug)
                .map(|captures| captures.get(1).unwrap().as_str())
                .collect();
        assert_eq!(keys.len(), 2, "{keys:?}");
    }
}
