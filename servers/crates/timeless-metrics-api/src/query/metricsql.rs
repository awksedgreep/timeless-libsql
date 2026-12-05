//! MetricsQL-only syntax and evaluation.
//!
//! The stable PromQL parser remains unchanged. MetricsQL expressions are
//! accepted only by the explicitly named MetricsQL routes, lowered into the
//! same bounded Rust plan tree, and never sent into SQLite as query syntax.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::AtomicBool;

use rusqlite::Connection;

use super::*;

const MAX_METRICSQL_DEPTH: usize = 64;
const PLACEHOLDER_PREFIX: &str = "__timeless_metricsql_expr_";
const DEFAULT_MAX_SILENCE_INTERVAL_MS: i64 = 300_000;
const PROMETHEUS_STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
const DEFERRED_METRICSQL_CONSTRUCTS: [&str; 12] = [
    "label_keep",
    "label_map",
    "quantiles",
    "distinct",
    "increase_pure",
    "remove_resets",
    "interpolate",
    "keep_last_value",
    "keep_next_value",
    "drop_common_labels",
    "rate_over_sum",
    "with",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BinaryOp {
    Default,
    If,
    IfNot,
}

#[derive(Clone, Debug)]
pub(crate) struct BinaryPlan {
    pub(super) op: BinaryOp,
    pub(super) lhs: Box<PromPlan>,
    pub(super) rhs: Box<PromPlan>,
    pub(super) matching: PromVectorMatching,
}

#[derive(Clone, Debug)]
pub(crate) struct UnionPlan {
    pub(super) inputs: Vec<PromPlan>,
}

#[derive(Clone, Debug)]
pub(crate) struct AliasPlan {
    pub(super) inner: Box<PromPlan>,
    pub(super) name: String,
}

#[derive(Clone, Debug)]
pub(crate) struct LabelPlan {
    pub(super) inner: Box<PromPlan>,
    pub(super) operation: LabelOperation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RangeAggregateOp {
    Avg,
    Min,
    Max,
    Sum,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RangeAggregateOutput {
    Complete,
    Running,
}

#[derive(Clone, Debug)]
pub(crate) struct RangeAggregatePlan {
    pub(super) op: RangeAggregateOp,
    pub(super) output: RangeAggregateOutput,
    pub(super) inner: Box<PromPlan>,
}

#[derive(Clone, Debug)]
pub(crate) struct HistogramQuantilesPlan {
    pub(super) destination: String,
    pub(super) quantiles: Vec<PromPlan>,
    pub(super) inner: Box<PromPlan>,
}

#[derive(Clone, Debug)]
pub(super) enum LabelOperation {
    Set(Vec<(String, String)>),
    Del(Vec<String>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DynamicRollupOp {
    Default,
    Avg,
    Min,
    Max,
    Sum,
    Count,
    Present,
    StdDev,
    StdVar,
    Rate,
    IRate,
    Increase,
    Delta,
    IDelta,
    Deriv,
    Changes,
    Resets,
    First,
    Last,
    Timestamp,
}

impl DynamicRollupOp {
    fn adjusts_window(self) -> bool {
        matches!(
            self,
            Self::Default | Self::Rate | Self::IRate | Self::Deriv | Self::Timestamp
        )
    }

    fn needs_silence_history(self) -> bool {
        matches!(
            self,
            Self::Default
                | Self::Rate
                | Self::IRate
                | Self::Increase
                | Self::Delta
                | Self::IDelta
                | Self::Changes
                | Self::Resets
        )
    }

    fn removes_counter_resets(self) -> bool {
        matches!(self, Self::Rate | Self::IRate | Self::Increase)
    }

    fn retains_metric_name(self) -> bool {
        matches!(
            self,
            Self::Default | Self::Avg | Self::Min | Self::Max | Self::First | Self::Last
        )
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DynamicRollupPlan {
    pub(super) op: DynamicRollupOp,
    pub(super) selector: Selector,
    pub(super) max_lookback: i64,
    /// An explicit `[window]`; `None` for the step-derived window.
    pub(super) window: Option<i64>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DynamicSubqueryRollupPlan {
    pub(super) op: DynamicRollupOp,
    pub(super) max_lookback: i64,
}

struct LowerContext<'a> {
    original: &'a str,
    lookback: i64,
    #[allow(dead_code)]
    step: i64,
    max_lookback: i64,
    zero_duration_marker: i64,
    consumed_zero_duration_markers: usize,
    next_placeholder: usize,
    placeholders: HashMap<String, PromPlan>,
}

#[cfg(test)]
fn lower(input: &str, lookback: i64, step: i64) -> Result<PromPlan, String> {
    lower_with_context(input, lookback, step, 1_000_000, 1_004_000)
}

#[cfg(test)]
fn lower_with_context(
    input: &str,
    lookback: i64,
    step: i64,
    query_start: i64,
    query_end: i64,
) -> Result<PromPlan, String> {
    lower_with_max_lookback(input, lookback, step, lookback, query_start, query_end)
}

pub(super) fn lower_with_max_lookback(
    input: &str,
    lookback: i64,
    step: i64,
    max_lookback: i64,
    query_start: i64,
    query_end: i64,
) -> Result<PromPlan, String> {
    if step <= 0 {
        return Err("MetricsQL request step must be positive".into());
    }
    // Before any of the recursive rewriting passes below (#160).
    crate::promql::check_query_shape(input)?;
    if let Some((start, construct)) = first_deferred_metricsql_construct(input) {
        return Err(format!(
            "{}: MetricsQL construct \"{construct}\" is deferred; it requires an individual compatibility row with pinned VictoriaMetrics semantics",
            promql_source_position(input, start)
        ));
    }
    let context_rewritten = rewrite_query_context_functions(input, query_start, query_end, step)?;
    for attempt in 0..64_i64 {
        let zero_marker = i64::from(u32::MAX) - attempt * 3;
        let max_marker = zero_marker - 1;
        let min_marker = zero_marker - 2;
        let rewritten = rewrite_step_relative_durations(
            &context_rewritten,
            step,
            StepDurationMarkers {
                zero: zero_marker,
                max: max_marker,
                min: min_marker,
            },
        )?;
        let mut context = LowerContext {
            original: input,
            lookback,
            step,
            max_lookback,
            zero_duration_marker: zero_marker,
            consumed_zero_duration_markers: 0,
            next_placeholder: 0,
            placeholders: HashMap::new(),
        };
        let mut plan = lower_expr(&rewritten.query, &mut context, 0)?;
        replace_placeholders(&mut plan, &mut context.placeholders)?;
        if !context.placeholders.is_empty() {
            return Err("internal MetricsQL placeholder was not consumed".into());
        }
        if rewritten.zero_count > 0 || context.consumed_zero_duration_markers > 0 {
            if count_duration_marker(&plan, zero_marker)
                .saturating_add(context.consumed_zero_duration_markers)
                != rewritten.zero_count
            {
                continue;
            }
            replace_duration_marker(&mut plan, zero_marker, 0, step);
        }
        if rewritten.max_count > 0 {
            if count_duration_marker(&plan, max_marker) != rewritten.max_count {
                continue;
            }
            replace_duration_marker(&mut plan, max_marker, i64::MAX, i64::MAX);
        }
        if rewritten.min_count > 0 {
            if count_duration_marker(&plan, -min_marker) != rewritten.min_count {
                continue;
            }
            replace_duration_marker(&mut plan, -min_marker, i64::MIN, i64::MIN);
        }
        apply_implicit_rollups(&mut plan, max_lookback)?;
        return Ok(plan);
    }
    Err("MetricsQL query exhausted collision-free zero-duration markers".into())
}

fn first_deferred_metricsql_construct(input: &str) -> Option<(usize, &'static str)> {
    let bytes = input.as_bytes();
    let mut index = 0_usize;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            _ if is_ident_start(byte) => {
                let start = index;
                index += 1;
                while index < bytes.len() && is_ident_continue(bytes[index]) {
                    index += 1;
                }
                let open = skip_space_and_comments(input, index);
                if bytes.get(open) != Some(&b'(') {
                    continue;
                }
                let name = input[start..index].to_ascii_lowercase();
                if let Some(construct) = DEFERRED_METRICSQL_CONSTRUCTS
                    .iter()
                    .copied()
                    .find(|construct| *construct == name)
                {
                    return Some((start, construct));
                }
            }
            _ => index += 1,
        }
    }
    None
}

fn rewrite_query_context_functions(
    input: &str,
    query_start: i64,
    query_end: i64,
    step: i64,
) -> Result<String, String> {
    let code = CodeEnds::new(input);
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut copied = 0_usize;
    let mut index = 0_usize;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            _ if is_ident_start(byte) => {
                let start = index;
                index += 1;
                while index < bytes.len() && is_ident_continue(bytes[index]) {
                    index += 1;
                }
                let name = &input[start..index];
                let normalized = name.to_ascii_lowercase();
                if !matches!(
                    normalized.as_str(),
                    "start" | "end" | "step" | "start_timestamp" | "range"
                ) {
                    continue;
                }
                let open = skip_space_and_comments(input, index);
                if bytes.get(open) != Some(&b'(') {
                    continue;
                }
                let close = matching_paren(input, open)?;
                if matches!(normalized.as_str(), "start" | "end")
                    && follows_at_modifier(input, &code, start)
                {
                    index = close + 1;
                    continue;
                }
                if matches!(normalized.as_str(), "start_timestamp" | "range") {
                    return Err(format!("unsupported function {name:?}"));
                }
                let arguments = metric_sql_arguments(&input[open + 1..close], &normalized)?;
                if !arguments.is_empty() {
                    return Err(format!(
                        "unexpected number of args; got {}; want 0",
                        arguments.len()
                    ));
                }
                let millis = match normalized.as_str() {
                    "start" => query_start,
                    "end" => query_end,
                    "step" => step,
                    _ => unreachable!("guarded MetricsQL query-context function"),
                };
                let (replacement_start, replacement_end) =
                    if matches!(normalized.as_str(), "start" | "end") {
                        parenthesized_at_modifier(input, &code, start, close + 1)
                            .unwrap_or((start, close + 1))
                    } else {
                        (start, close + 1)
                    };
                output.push_str(&input[copied..replacement_start]);
                output.push_str(&(millis as f64 / 1_000.0).to_string());
                copied = replacement_end;
                index = replacement_end;
            }
            _ => index += 1,
        }
    }
    output.push_str(&input[copied..]);
    Ok(output)
}

fn follows_at_modifier(input: &str, code: &CodeEnds, before: usize) -> bool {
    let bytes = input.as_bytes();
    let before = code.before(before);
    before > 0 && bytes[before - 1] == b'@'
}

fn parenthesized_at_modifier(
    input: &str,
    code: &CodeEnds,
    call_start: usize,
    call_end: usize,
) -> Option<(usize, usize)> {
    let bytes = input.as_bytes();
    let mut replacement_start = call_start;
    let mut replacement_end = call_end;
    loop {
        let before = code.before(replacement_start);
        let Some(open) = before.checked_sub(1).filter(|open| bytes[*open] == b'(') else {
            break;
        };
        if skip_space_and_comments(input, open + 1) != replacement_start {
            break;
        }
        let close = skip_space_and_comments(input, replacement_end);
        if bytes.get(close) != Some(&b')') {
            break;
        }
        replacement_start = open;
        replacement_end = close + 1;
    }
    follows_at_modifier(input, code, replacement_start)
        .then_some((replacement_start, replacement_end))
}

struct StepDurationRewrite {
    query: String,
    zero_count: usize,
    max_count: usize,
    min_count: usize,
}

#[derive(Clone, Copy)]
struct StepDurationMarkers {
    zero: i64,
    max: i64,
    min: i64,
}

fn rewrite_step_relative_durations(
    input: &str,
    step: i64,
    markers: StepDurationMarkers,
) -> Result<StepDurationRewrite, String> {
    let code = CodeEnds::new(input);
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut copied = 0_usize;
    let mut index = 0_usize;
    let mut brackets = 0_i32;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut zero_count = 0_usize;
    let mut max_count = 0_usize;
    let mut min_count = 0_usize;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            b'[' => {
                brackets += 1;
                index += 1;
            }
            b']' => {
                brackets -= 1;
                index += 1;
            }
            byte if byte.is_ascii_digit() => {
                let start = index;
                let offset = follows_offset_keyword(input, &code, start);
                if !offset && !follows_range_duration_delimiter(input, &code, start, brackets) {
                    index += 1;
                    continue;
                }
                let end = duration_token_end(input, start);
                let sign_start = offset
                    .then(|| offset_sign_start(input, &code, start))
                    .flatten();
                let signed_token;
                let token = if sign_start.is_some() {
                    signed_token = format!("-{}", &input[start..end]);
                    signed_token.as_str()
                } else {
                    &input[start..end]
                };
                let Some(millis) = metricsql_step_duration_value(token, step)? else {
                    index = end;
                    continue;
                };
                if !offset && millis < 0 {
                    return Err(format!(
                        "unexpected negative MetricsQL range duration {millis}ms"
                    ));
                }
                let replacement_start = sign_start.unwrap_or(start);
                output.push_str(&input[copied..replacement_start]);
                if millis == 0 {
                    output.push_str(&format!("{}ms", markers.zero));
                    zero_count += 1;
                } else if millis == i64::MAX {
                    output.push_str(&format!("{}ms", markers.max));
                    max_count += 1;
                } else if millis == i64::MIN {
                    output.push_str(&format!("-{}ms", markers.min));
                    min_count += 1;
                } else {
                    output.push_str(&display_metricsql_duration_millis(millis));
                }
                index = end;
                copied = end;
            }
            b'i' | b'I' if is_bare_step_duration(input, &code, index, brackets) => {
                return Err("cannot find WITH template for \"i\"".into());
            }
            _ => index += 1,
        }
    }
    output.push_str(&input[copied..]);
    Ok(StepDurationRewrite {
        query: output,
        zero_count,
        max_count,
        min_count,
    })
}

fn follows_range_duration_delimiter(
    input: &str,
    code: &CodeEnds,
    at: usize,
    brackets: i32,
) -> bool {
    if brackets <= 0 {
        return false;
    }
    let bytes = input.as_bytes();
    let before = code.before(at);
    matches!(
        before.checked_sub(1).and_then(|at| bytes.get(at)),
        Some(b'[' | b':')
    )
}

/// For every byte position, where the code before it ends: the position
/// just past its last byte that is neither whitespace nor comment (a string
/// literal's bytes are code). Built once per input in one pass. Each lookup
/// used to rescan the input from its start, and the rewriting passes look
/// up every digit, so lowering was quadratic in the query's length (#169).
struct CodeEnds(Vec<usize>);

impl CodeEnds {
    fn new(input: &str) -> Self {
        let bytes = input.as_bytes();
        let mut ends = Vec::with_capacity(bytes.len() + 1);
        let mut quote = None;
        let mut escaped = false;
        let mut comment = false;
        let mut last_code_end = 0_usize;
        for (index, byte) in bytes.iter().copied().enumerate() {
            ends.push(last_code_end);
            if comment {
                if byte == b'\n' {
                    comment = false;
                }
                continue;
            }
            if let Some(delimiter) = quote {
                last_code_end = index + 1;
                if delimiter != b'`' && escaped {
                    escaped = false;
                } else if delimiter != b'`' && byte == b'\\' {
                    escaped = true;
                } else if byte == delimiter {
                    quote = None;
                }
                continue;
            }
            match byte {
                b'#' => comment = true,
                b'"' | b'\'' | b'`' => {
                    quote = Some(byte);
                    last_code_end = index + 1;
                }
                _ if byte.is_ascii_whitespace() => {}
                _ => last_code_end = index + 1,
            }
        }
        ends.push(last_code_end);
        Self(ends)
    }

    /// Where the code before byte position `before` ends.
    fn before(&self, before: usize) -> usize {
        self.0[before]
    }
}

fn duration_token_end(input: &str, start: usize) -> usize {
    let bytes = input.as_bytes();
    let mut end = start;
    while bytes.get(end).is_some_and(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'$' | b'-')
    }) {
        end += 1;
    }
    end
}

fn metricsql_step_duration_value(token: &str, step: i64) -> Result<Option<i64>, String> {
    let bytes = token.as_bytes();
    let mut at = 0_usize;
    let mut total = 0.0_f64;
    let mut inherited_minus = false;
    let mut saw_step = false;
    while at < bytes.len() {
        let negative = bytes[at] == b'-';
        if negative {
            at += 1;
        }
        let number_start = at;
        while bytes.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        if at == number_start {
            return if saw_step || token.bytes().any(|byte| matches!(byte, b'i' | b'I')) {
                Err(format!("cannot parse MetricsQL duration {token:?}"))
            } else {
                Ok(None)
            };
        }
        if bytes.get(at) == Some(&b'.') {
            at += 1;
            let fraction_start = at;
            while bytes.get(at).is_some_and(u8::is_ascii_digit) {
                at += 1;
            }
            if at == fraction_start {
                return Err(format!("cannot parse MetricsQL duration {token:?}"));
            }
        }
        let number = token[number_start..at]
            .parse::<f64>()
            .map_err(|_| format!("cannot parse MetricsQL duration {token:?}"))?;
        let unit = *bytes
            .get(at)
            .ok_or_else(|| format!("cannot parse MetricsQL duration {token:?}"))?;
        let (multiplier, width) = match unit {
            b'm' | b'M'
                if bytes
                    .get(at + 1)
                    .is_some_and(|byte| matches!(byte, b's' | b'S')) =>
            {
                (1.0, 2)
            }
            b'm' => (60_000.0, 1),
            b's' | b'S' => (1_000.0, 1),
            b'h' | b'H' => (3_600_000.0, 1),
            b'd' | b'D' => (86_400_000.0, 1),
            b'w' | b'W' => (604_800_000.0, 1),
            b'y' | b'Y' => (31_536_000_000.0, 1),
            b'i' | b'I' => {
                saw_step = true;
                (step as f64, 1)
            }
            _ => {
                return if saw_step || token.bytes().any(|byte| matches!(byte, b'i' | b'I')) {
                    Err(format!("cannot parse MetricsQL duration {token:?}"))
                } else {
                    Ok(None)
                };
            }
        };
        at += width;
        let mut local = number * multiplier;
        if negative {
            local = -local;
        }
        if inherited_minus && local > 0.0 {
            local = -local;
        }
        total += local;
        if local < 0.0 {
            inherited_minus = true;
        }
    }
    if !saw_step {
        return Ok(None);
    }
    Ok(Some(if total >= i64::MAX as f64 {
        i64::MAX
    } else if total <= i64::MIN as f64 {
        i64::MIN
    } else {
        total as i64
    }))
}

fn display_metricsql_duration_millis(millis: i64) -> String {
    let duration = promql_parser::util::display_duration(&std::time::Duration::from_millis(
        millis.unsigned_abs(),
    ));
    if millis < 0 {
        format!("-{duration}")
    } else {
        duration
    }
}

fn follows_offset_keyword(input: &str, code: &CodeEnds, before: usize) -> bool {
    let bytes = input.as_bytes();
    let mut end = code.before(before);
    if end > 0 && bytes[end - 1] == b'-' {
        end = code.before(end - 1);
    }
    let mut start = end;
    while start > 0 && is_ident_continue(bytes[start - 1]) {
        start -= 1;
    }
    start < end && input[start..end].eq_ignore_ascii_case("offset")
}

fn offset_sign_start(input: &str, code: &CodeEnds, before: usize) -> Option<usize> {
    let bytes = input.as_bytes();
    let at = code.before(before);
    (at > 0 && bytes[at - 1] == b'-').then_some(at - 1)
}

fn is_bare_step_duration(input: &str, code: &CodeEnds, at: usize, brackets: i32) -> bool {
    if follows_offset_keyword(input, code, at) {
        return true;
    }
    follows_range_duration_delimiter(input, code, at, brackets)
}

fn count_duration_marker(plan: &PromPlan, marker: i64) -> usize {
    let timing = |timing: SelectorTiming| usize::from(timing.offset_ms == marker);
    match plan {
        PromPlan::Scalar(_) | PromPlan::String(_) | PromPlan::Time => 0,
        PromPlan::KeepMetricNames(inner) | PromPlan::Unary(inner) => {
            count_duration_marker(inner, marker)
        }
        PromPlan::Function(function) => {
            count_duration_marker(&function.inner, marker)
                + function
                    .parameters
                    .iter()
                    .map(|parameter| count_duration_marker(parameter, marker))
                    .sum::<usize>()
        }
        PromPlan::LabelReplace(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::LabelJoin(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::Absent(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::Sort(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::Conversion(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::Timestamp(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::Calendar(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::HistogramQuantile(plan) => {
            count_duration_marker(&plan.quantile, marker)
                + count_duration_marker(&plan.inner, marker)
        }
        PromPlan::HistogramFraction(plan) => {
            count_duration_marker(&plan.lower, marker)
                + count_duration_marker(&plan.upper, marker)
                + count_duration_marker(&plan.inner, marker)
        }
        PromPlan::MetricsHistogramQuantiles(plan) => {
            plan.quantiles
                .iter()
                .map(|quantile| count_duration_marker(quantile, marker))
                .sum::<usize>()
                + count_duration_marker(&plan.inner, marker)
        }
        PromPlan::MetricsUnion(plan) => plan
            .inputs
            .iter()
            .map(|input| count_duration_marker(input, marker))
            .sum(),
        PromPlan::MetricsAlias(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::MetricsLabels(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::MetricsDynamicRollup(plan) => {
            timing(plan.selector.timing) + usize::from(plan.window == Some(marker))
        }
        PromPlan::MetricsRangeAggregate(plan) => count_duration_marker(&plan.inner, marker),
        PromPlan::MetricsBinary(plan) => {
            count_duration_marker(&plan.lhs, marker) + count_duration_marker(&plan.rhs, marker)
        }
        PromPlan::Binary(plan) => {
            count_duration_marker(&plan.lhs, marker) + count_duration_marker(&plan.rhs, marker)
        }
        PromPlan::Aggregate(plan) => {
            count_duration_marker(&plan.inner, marker)
                + plan
                    .param
                    .as_deref()
                    .map_or(0, |parameter| count_duration_marker(parameter, marker))
        }
        PromPlan::Selector { selector, .. } => timing(selector.timing),
        PromPlan::RangeSelector { selector, window } => {
            timing(selector.timing) + usize::from(*window == marker)
        }
        PromPlan::RangeReduction(plan) => {
            let parameter = plan
                .parameter
                .as_deref()
                .map_or(0, |parameter| count_duration_marker(parameter, marker));
            parameter + count_range_input_duration_markers(&plan.input, marker)
        }
        PromPlan::Subquery(plan) => count_subquery_duration_markers(plan, marker),
    }
}

fn count_range_input_duration_markers(input: &PromRangeInput, marker: i64) -> usize {
    match input {
        PromRangeInput::Selector { selector, window } => {
            usize::from(selector.timing.offset_ms == marker) + usize::from(*window == marker)
        }
        PromRangeInput::Subquery(plan) => count_subquery_duration_markers(plan, marker),
    }
}

fn count_subquery_duration_markers(plan: &SubqueryPlan, marker: i64) -> usize {
    count_duration_marker(&plan.inner, marker)
        + usize::from(plan.window == marker)
        + usize::from(plan.resolution == Some(marker))
        + usize::from(plan.timing.offset_ms == marker)
}

fn replace_duration_marker(
    plan: &mut PromPlan,
    marker: i64,
    offset_replacement: i64,
    duration_replacement: i64,
) {
    let replace_timing = |timing: &mut SelectorTiming| {
        if timing.offset_ms == marker {
            timing.offset_ms = offset_replacement;
        }
    };
    match plan {
        PromPlan::Scalar(_) | PromPlan::String(_) | PromPlan::Time => {}
        PromPlan::KeepMetricNames(inner) | PromPlan::Unary(inner) => {
            replace_duration_marker(inner, marker, offset_replacement, duration_replacement)
        }
        PromPlan::Function(function) => {
            replace_duration_marker(
                &mut function.inner,
                marker,
                offset_replacement,
                duration_replacement,
            );
            for parameter in &mut function.parameters {
                replace_duration_marker(
                    parameter,
                    marker,
                    offset_replacement,
                    duration_replacement,
                );
            }
        }
        PromPlan::LabelReplace(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::LabelJoin(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::Absent(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::Sort(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::Conversion(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::Timestamp(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::Calendar(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::HistogramQuantile(plan) => {
            replace_duration_marker(
                &mut plan.quantile,
                marker,
                offset_replacement,
                duration_replacement,
            );
            replace_duration_marker(
                &mut plan.inner,
                marker,
                offset_replacement,
                duration_replacement,
            );
        }
        PromPlan::HistogramFraction(plan) => {
            replace_duration_marker(
                &mut plan.lower,
                marker,
                offset_replacement,
                duration_replacement,
            );
            replace_duration_marker(
                &mut plan.upper,
                marker,
                offset_replacement,
                duration_replacement,
            );
            replace_duration_marker(
                &mut plan.inner,
                marker,
                offset_replacement,
                duration_replacement,
            );
        }
        PromPlan::MetricsHistogramQuantiles(plan) => {
            for quantile in &mut plan.quantiles {
                replace_duration_marker(quantile, marker, offset_replacement, duration_replacement);
            }
            replace_duration_marker(
                &mut plan.inner,
                marker,
                offset_replacement,
                duration_replacement,
            );
        }
        PromPlan::MetricsUnion(plan) => {
            for input in &mut plan.inputs {
                replace_duration_marker(input, marker, offset_replacement, duration_replacement);
            }
        }
        PromPlan::MetricsAlias(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::MetricsLabels(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::MetricsDynamicRollup(plan) => {
            replace_timing(&mut plan.selector.timing);
            if plan.window == Some(marker) {
                plan.window = Some(duration_replacement);
            }
        }
        PromPlan::MetricsRangeAggregate(plan) => replace_duration_marker(
            &mut plan.inner,
            marker,
            offset_replacement,
            duration_replacement,
        ),
        PromPlan::MetricsBinary(plan) => {
            replace_duration_marker(
                &mut plan.lhs,
                marker,
                offset_replacement,
                duration_replacement,
            );
            replace_duration_marker(
                &mut plan.rhs,
                marker,
                offset_replacement,
                duration_replacement,
            );
        }
        PromPlan::Binary(plan) => {
            replace_duration_marker(
                &mut plan.lhs,
                marker,
                offset_replacement,
                duration_replacement,
            );
            replace_duration_marker(
                &mut plan.rhs,
                marker,
                offset_replacement,
                duration_replacement,
            );
        }
        PromPlan::Aggregate(plan) => {
            replace_duration_marker(
                &mut plan.inner,
                marker,
                offset_replacement,
                duration_replacement,
            );
            if let Some(parameter) = &mut plan.param {
                replace_duration_marker(
                    parameter,
                    marker,
                    offset_replacement,
                    duration_replacement,
                );
            }
        }
        PromPlan::Selector { selector, .. } => replace_timing(&mut selector.timing),
        PromPlan::RangeSelector { selector, window } => {
            replace_timing(&mut selector.timing);
            if *window == marker {
                *window = duration_replacement;
            }
        }
        PromPlan::RangeReduction(plan) => {
            if let Some(parameter) = &mut plan.parameter {
                replace_duration_marker(
                    parameter,
                    marker,
                    offset_replacement,
                    duration_replacement,
                );
            }
            replace_range_input_duration_marker(
                &mut plan.input,
                marker,
                offset_replacement,
                duration_replacement,
            );
        }
        PromPlan::Subquery(plan) => {
            replace_subquery_duration_marker(plan, marker, offset_replacement, duration_replacement)
        }
    }
}

fn replace_range_input_duration_marker(
    input: &mut PromRangeInput,
    marker: i64,
    offset_replacement: i64,
    duration_replacement: i64,
) {
    match input {
        PromRangeInput::Selector { selector, window } => {
            if selector.timing.offset_ms == marker {
                selector.timing.offset_ms = offset_replacement;
            }
            if *window == marker {
                *window = duration_replacement;
            }
        }
        PromRangeInput::Subquery(plan) => {
            replace_subquery_duration_marker(plan, marker, offset_replacement, duration_replacement)
        }
    }
}

fn replace_subquery_duration_marker(
    plan: &mut SubqueryPlan,
    marker: i64,
    offset_replacement: i64,
    duration_replacement: i64,
) {
    replace_duration_marker(
        &mut plan.inner,
        marker,
        offset_replacement,
        duration_replacement,
    );
    if plan.window == marker {
        plan.window = duration_replacement;
    }
    if plan.resolution == Some(marker) {
        plan.resolution = Some(duration_replacement);
    }
    if plan.timing.offset_ms == marker {
        plan.timing.offset_ms = offset_replacement;
    }
}

pub(super) fn vectorize_scalar(plan: PromPlan) -> PromPlan {
    if plan.value_type() == PromValueType::Scalar {
        PromPlan::Conversion(PromConversionPlan {
            inner: Box::new(plan),
            kind: PromConversionKind::Vector,
        })
    } else {
        plan
    }
}

fn lower_expr(
    input: &str,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    if depth > MAX_METRICSQL_DEPTH {
        return Err(format!(
            "MetricsQL expression nesting exceeds {MAX_METRICSQL_DEPTH} levels"
        ));
    }
    let input = input.trim();
    if input.is_empty() {
        return Err("no expression found in input".into());
    }
    if let Some(inner) = trailing_keep_metric_names(input)? {
        let plan = lower_expr(inner, context, depth + 1)?;
        if !supports_keep_metric_names(&plan, inner) {
            return Err(
                "MetricsQL keep_metric_names can be applied only to a function or binary operator"
                    .into(),
            );
        }
        return Ok(PromPlan::KeepMetricNames(Box::new(plan)));
    }
    if let Some(binary) = root_binary(input)? {
        let lhs = input[..binary.start].trim();
        let (matching, rhs) = parse_matching_prefix(&input[binary.end..])?;
        if lhs.is_empty() || rhs.trim().is_empty() {
            return Err(format!(
                "MetricsQL {} operator requires two operands",
                binary.op.name()
            ));
        }
        return Ok(PromPlan::MetricsBinary(BinaryPlan {
            op: binary.op,
            lhs: Box::new(lower_expr(lhs, context, depth + 1)?),
            rhs: Box::new(lower_expr(rhs, context, depth + 1)?),
            matching,
        }));
    }
    if let Some(plan) = lower_union_or_alias(input, context, depth + 1)? {
        return Ok(plan);
    }

    let rewritten = rewrite_nested(input, context, depth + 1)?;
    let mut plan = lower_promql(&rewritten, context.lookback)?;
    replace_placeholders(&mut plan, &mut context.placeholders)?;
    Ok(plan)
}

fn supports_keep_metric_names(plan: &PromPlan, input: &str) -> bool {
    match plan {
        PromPlan::Function(_)
        | PromPlan::LabelReplace(_)
        | PromPlan::LabelJoin(_)
        | PromPlan::Absent(_)
        | PromPlan::Sort(_)
        | PromPlan::Conversion(_)
        | PromPlan::Time
        | PromPlan::Timestamp(_)
        | PromPlan::Calendar(_)
        | PromPlan::HistogramQuantile(_)
        | PromPlan::HistogramFraction(_)
        | PromPlan::MetricsHistogramQuantiles(_)
        | PromPlan::MetricsUnion(_)
        | PromPlan::MetricsLabels(_)
        | PromPlan::MetricsDynamicRollup(_)
        | PromPlan::MetricsRangeAggregate(_)
        | PromPlan::MetricsBinary(_)
        | PromPlan::Binary(_)
        | PromPlan::RangeReduction(_) => true,
        // pi() lowers to a scalar, but it remains a function expression in
        // MetricsQL. Numeric literals must not acquire the modifier.
        PromPlan::Scalar(_) => looks_like_function_call(input),
        PromPlan::String(_)
        | PromPlan::KeepMetricNames(_)
        | PromPlan::MetricsAlias(_)
        | PromPlan::Unary(_)
        | PromPlan::Aggregate(_)
        | PromPlan::Selector { .. }
        | PromPlan::RangeSelector { .. }
        | PromPlan::Subquery(_) => false,
    }
}

fn lower_union_or_alias(
    input: &str,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<Option<PromPlan>, String> {
    let start = skip_space_and_comments(input, 0);
    if input.as_bytes().get(start) == Some(&b'(') {
        let close = matching_paren(input, start)?;
        if !has_code(&input[close + 1..]) {
            let had_comma = split_arguments(&input[start + 1..close])?.len() > 1;
            let arguments = metric_sql_arguments(&input[start + 1..close], "union")?;
            if arguments.len() > 1 {
                return lower_union_arguments(arguments, context, depth).map(Some);
            }
            if had_comma && arguments.len() == 1 {
                return lower_expr(arguments[0], context, depth + 1).map(Some);
            }
        }
    }

    let Some((name, name_end)) = read_identifier(input, start) else {
        return Ok(None);
    };
    let open = skip_space_and_comments(input, name_end);
    if input.as_bytes().get(open) != Some(&b'(') {
        return Ok(None);
    }
    let close = matching_paren(input, open)?;
    if has_code(&input[close + 1..]) {
        return Ok(None);
    }
    let normalized = name.to_ascii_lowercase();
    if normalized == "default_rollup" {
        let arguments = metric_sql_arguments(&input[open + 1..close], "default_rollup")?;
        return lower_default_rollup(arguments, context, depth).map(Some);
    }
    if normalized == "histogram_quantiles" {
        let arguments = metric_sql_arguments(&input[open + 1..close], "histogram_quantiles")?;
        return lower_histogram_quantiles(arguments, context, depth).map(Some);
    }
    if let Some(op) = range_aggregate_op(&normalized) {
        let arguments = metric_sql_arguments(&input[open + 1..close], &normalized)?;
        return lower_range_aggregate(
            &normalized,
            op,
            RangeAggregateOutput::Complete,
            arguments,
            context,
            depth,
        )
        .map(Some);
    }
    if let Some(op) = running_aggregate_op(&normalized) {
        let arguments = metric_sql_arguments(&input[open + 1..close], &normalized)?;
        return lower_range_aggregate(
            &normalized,
            op,
            RangeAggregateOutput::Running,
            arguments,
            context,
            depth,
        )
        .map(Some);
    }
    if let Some((dynamic, op)) = windowless_rollup_op(&normalized) {
        let arguments = metric_sql_arguments(&input[open + 1..close], &normalized)?;
        return lower_metricsql_rollup(&normalized, dynamic, op, arguments, context, depth)
            .map(Some);
    }
    let function = if normalized == "union" {
        "union"
    } else if name == "alias" {
        "alias"
    } else if name.eq_ignore_ascii_case("label_set") {
        "label_set"
    } else if name.eq_ignore_ascii_case("label_del") {
        "label_del"
    } else {
        return Ok(None);
    };
    let arguments = metric_sql_arguments(&input[open + 1..close], function)?;
    match function {
        "union" => lower_union_arguments(arguments, context, depth).map(Some),
        "alias" => {
            let [inner, name] = arguments.as_slice() else {
                return Err("MetricsQL alias requires an expression and a string name".into());
            };
            let inner = lower_expr(inner, context, depth + 1)?;
            if !matches!(
                inner.value_type(),
                PromValueType::Scalar | PromValueType::Vector
            ) {
                return Err("MetricsQL alias requires a scalar or instant vector".into());
            }
            let alias = lower_promql(name, context.lookback)?;
            let PromPlan::String(name) = alias else {
                return Err("MetricsQL alias name must be a string literal".into());
            };
            Ok(Some(PromPlan::MetricsAlias(AliasPlan {
                inner: Box::new(inner),
                name,
            })))
        }
        "label_set" => lower_label_set(arguments, context, depth).map(Some),
        "label_del" => lower_label_del(arguments, context, depth).map(Some),
        _ => unreachable!("guarded MetricsQL function"),
    }
}

fn lower_histogram_quantiles(
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    if arguments.len() < 3 {
        return Err(format!(
            "unexpected number of args: {}; expecting at least 3 args",
            arguments.len()
        ));
    }
    let destination = match lower_promql(arguments[0], context.lookback)? {
        PromPlan::String(value) => value,
        _ => return Err("cannot obtain dstLabel: expecting a string literal".into()),
    };
    let bucket_index = arguments.len() - 1;
    let mut quantiles = Vec::with_capacity(arguments.len() - 2);
    for argument in &arguments[1..bucket_index] {
        let quantile = lower_expr(argument, context, depth + 1)?;
        if quantile.value_type() != PromValueType::Scalar {
            return Err("cannot parse phi: expecting a scalar expression".into());
        }
        quantiles.push(quantile);
    }
    let inner = lower_expr(arguments[bucket_index], context, depth + 1)?;
    if !matches!(
        inner.value_type(),
        PromValueType::Scalar | PromValueType::Vector
    ) {
        return Err(
            "MetricsQL histogram_quantiles buckets must be a scalar or instant vector".into(),
        );
    }
    Ok(PromPlan::MetricsHistogramQuantiles(
        HistogramQuantilesPlan {
            destination,
            quantiles,
            inner: Box::new(inner),
        },
    ))
}

fn windowless_rollup_op(name: &str) -> Option<(DynamicRollupOp, PromRangeOp)> {
    Some(match name {
        "avg_over_time" => (DynamicRollupOp::Avg, PromRangeOp::Avg),
        "min_over_time" => (DynamicRollupOp::Min, PromRangeOp::Min),
        "max_over_time" => (DynamicRollupOp::Max, PromRangeOp::Max),
        "sum_over_time" => (DynamicRollupOp::Sum, PromRangeOp::Sum),
        "count_over_time" => (DynamicRollupOp::Count, PromRangeOp::Count),
        "present_over_time" => (DynamicRollupOp::Present, PromRangeOp::Present),
        "stddev_over_time" => (DynamicRollupOp::StdDev, PromRangeOp::StdDev),
        "stdvar_over_time" => (DynamicRollupOp::StdVar, PromRangeOp::StdVar),
        "rate" => (DynamicRollupOp::Rate, PromRangeOp::Rate),
        "irate" => (DynamicRollupOp::IRate, PromRangeOp::IRate),
        "increase" => (DynamicRollupOp::Increase, PromRangeOp::Increase),
        "delta" => (DynamicRollupOp::Delta, PromRangeOp::Delta),
        "idelta" => (DynamicRollupOp::IDelta, PromRangeOp::IDelta),
        "deriv" => (DynamicRollupOp::Deriv, PromRangeOp::Deriv),
        "changes" => (DynamicRollupOp::Changes, PromRangeOp::Changes),
        "resets" => (DynamicRollupOp::Resets, PromRangeOp::Resets),
        "first_over_time" => (DynamicRollupOp::First, PromRangeOp::First),
        "last_over_time" => (DynamicRollupOp::Last, PromRangeOp::Last),
        _ => return None,
    })
}

fn range_aggregate_op(name: &str) -> Option<RangeAggregateOp> {
    Some(match name {
        "range_avg" => RangeAggregateOp::Avg,
        "range_min" => RangeAggregateOp::Min,
        "range_max" => RangeAggregateOp::Max,
        "range_sum" => RangeAggregateOp::Sum,
        _ => return None,
    })
}

fn running_aggregate_op(name: &str) -> Option<RangeAggregateOp> {
    Some(match name {
        "running_avg" => RangeAggregateOp::Avg,
        "running_min" => RangeAggregateOp::Min,
        "running_max" => RangeAggregateOp::Max,
        "running_sum" => RangeAggregateOp::Sum,
        _ => return None,
    })
}

fn lower_range_aggregate(
    function: &str,
    op: RangeAggregateOp,
    output: RangeAggregateOutput,
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let [argument] = arguments.as_slice() else {
        return Err(format!(
            "MetricsQL {function} requires exactly one argument; got {}",
            arguments.len()
        ));
    };
    let inner = lower_expr(argument, context, depth + 1)?;
    if !matches!(
        inner.value_type(),
        PromValueType::Scalar | PromValueType::Vector
    ) {
        return Err(format!(
            "MetricsQL {function} requires a scalar or instant-vector expression"
        ));
    }
    Ok(PromPlan::MetricsRangeAggregate(RangeAggregatePlan {
        op,
        output,
        inner: Box::new(inner),
    }))
}

fn lower_default_rollup(
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let [argument] = arguments.as_slice() else {
        return Err(format!(
            "MetricsQL default_rollup requires exactly one argument; got {}",
            arguments.len()
        ));
    };
    let input = lower_expr(argument, context, depth + 1)?;
    match input {
        PromPlan::Selector { selector, .. } => {
            Ok(PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Default,
                selector,
                max_lookback: context.max_lookback,
                window: None,
            }))
        }
        PromPlan::RangeSelector { selector, window } => {
            if window == context.zero_duration_marker {
                context.consumed_zero_duration_markers += 1;
                Ok(PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                    op: DynamicRollupOp::Default,
                    selector,
                    max_lookback: context.max_lookback,
                    window: None,
                }))
            } else {
                Ok(PromPlan::RangeReduction(PromRangePlan {
                    op: PromRangeOp::Last,
                    input: PromRangeInput::Selector { selector, window },
                    parameter: None,
                    source: None,
                    metricsql_dynamic: None,
                }))
            }
        }
        PromPlan::Subquery(mut subquery) => {
            let metricsql_dynamic = if subquery.window == context.zero_duration_marker {
                context.consumed_zero_duration_markers += 1;
                subquery.window = 0;
                Some(DynamicSubqueryRollupPlan {
                    op: DynamicRollupOp::Default,
                    max_lookback: context.max_lookback,
                })
            } else {
                None
            };
            Ok(PromPlan::RangeReduction(PromRangePlan {
                op: PromRangeOp::Last,
                input: PromRangeInput::Subquery(subquery),
                parameter: None,
                source: None,
                metricsql_dynamic,
            }))
        }
        plan if matches!(
            plan.value_type(),
            PromValueType::Scalar | PromValueType::Vector
        ) =>
        {
            Ok(vectorize_scalar(plan))
        }
        _ => {
            Err("MetricsQL default_rollup requires a scalar, selector, or vector expression".into())
        }
    }
}

fn lower_metricsql_rollup(
    function: &str,
    dynamic: DynamicRollupOp,
    op: PromRangeOp,
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let [argument] = arguments.as_slice() else {
        return Err(format!(
            "MetricsQL {function} requires exactly one argument; got {}",
            arguments.len()
        ));
    };
    let input = lower_expr(argument, context, depth + 1)?;
    let plan = match input {
        PromPlan::Selector { selector, .. } => PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
            op: dynamic,
            selector,
            max_lookback: context.max_lookback,
            window: None,
        }),
        PromPlan::RangeSelector { selector, window } => {
            if window == context.zero_duration_marker {
                context.consumed_zero_duration_markers += 1;
                PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                    op: dynamic,
                    selector,
                    max_lookback: context.max_lookback,
                    window: None,
                })
            } else {
                // An explicit window takes MetricsQL's rollup semantics too
                // (the previous sample, no extrapolation): it went to the
                // PromQL kernel, so `rate(x[5m])` disagreed with `rate(x)`
                // over the same five minutes (#195).
                PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                    op: dynamic,
                    selector,
                    max_lookback: context.max_lookback,
                    window: Some(window),
                })
            }
        }
        PromPlan::Subquery(mut subquery) => {
            let metricsql_dynamic = if subquery.window == context.zero_duration_marker {
                context.consumed_zero_duration_markers += 1;
                subquery.window = 0;
                Some(DynamicSubqueryRollupPlan {
                    op: dynamic,
                    max_lookback: context.max_lookback,
                })
            } else {
                None
            };
            PromPlan::RangeReduction(PromRangePlan {
                op,
                input: PromRangeInput::Subquery(subquery),
                parameter: None,
                source: None,
                metricsql_dynamic,
            })
        }
        plan if matches!(
            plan.value_type(),
            PromValueType::Scalar | PromValueType::Vector
        ) =>
        {
            PromPlan::RangeReduction(PromRangePlan {
                op,
                input: PromRangeInput::Subquery(SubqueryPlan {
                    inner: Box::new(vectorize_scalar(plan)),
                    window: context.step,
                    resolution: Some(context.step),
                    timing: SelectorTiming::default(),
                }),
                parameter: None,
                source: None,
                metricsql_dynamic: None,
            })
        }
        _ => {
            return Err(format!(
                "MetricsQL {function} requires a scalar, selector, or vector expression"
            ))
        }
    };
    Ok(
        if matches!(op, PromRangeOp::Avg | PromRangeOp::Min | PromRangeOp::Max) {
            PromPlan::KeepMetricNames(Box::new(plan))
        } else {
            plan
        },
    )
}

fn lower_label_set(
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let Some((inner, labels)) = arguments.split_first() else {
        return Err("MetricsQL label_set requires an expression".into());
    };
    if labels.len() % 2 != 0 {
        return Err(format!(
            "MetricsQL label_set requires label/value pairs; got {} string arguments",
            labels.len()
        ));
    }
    let inner = lower_label_input(inner, "label_set", context, depth)?;
    let mut pairs = Vec::with_capacity(labels.len() / 2);
    for pair in labels.as_chunks::<2>().0 {
        pairs.push((
            lower_string_argument(pair[0], "label_set", context.lookback)?,
            lower_string_argument(pair[1], "label_set", context.lookback)?,
        ));
    }
    Ok(PromPlan::MetricsLabels(LabelPlan {
        inner: Box::new(inner),
        operation: LabelOperation::Set(pairs),
    }))
}

fn lower_label_del(
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let Some((inner, labels)) = arguments.split_first() else {
        return Err("MetricsQL label_del requires an expression".into());
    };
    let inner = lower_label_input(inner, "label_del", context, depth)?;
    let labels = labels
        .iter()
        .map(|label| lower_string_argument(label, "label_del", context.lookback))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PromPlan::MetricsLabels(LabelPlan {
        inner: Box::new(inner),
        operation: LabelOperation::Del(labels),
    }))
}

fn lower_label_input(
    input: &str,
    function: &str,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let plan = lower_expr(input, context, depth + 1)?;
    if !matches!(
        plan.value_type(),
        PromValueType::Scalar | PromValueType::Vector
    ) {
        return Err(format!(
            "MetricsQL {function} requires a scalar or instant vector"
        ));
    }
    Ok(plan)
}

fn lower_string_argument(input: &str, function: &str, lookback: i64) -> Result<String, String> {
    match lower_promql(input, lookback)? {
        PromPlan::String(value) => Ok(value),
        _ => Err(format!(
            "MetricsQL {function} label names and values must be string literals"
        )),
    }
}

fn lower_union_arguments(
    arguments: Vec<&str>,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<PromPlan, String> {
    let inputs = arguments
        .into_iter()
        .map(|argument| {
            let plan = lower_expr(argument, context, depth + 1)?;
            if !matches!(
                plan.value_type(),
                PromValueType::Scalar | PromValueType::Vector
            ) {
                return Err("MetricsQL union requires scalar or instant-vector expressions".into());
            }
            Ok(plan)
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(PromPlan::MetricsUnion(UnionPlan { inputs }))
}

fn metric_sql_arguments<'a>(input: &'a str, name: &str) -> Result<Vec<&'a str>, String> {
    let mut arguments = split_arguments(input)?;
    if arguments.len() == 1 && !has_code(arguments[0]) {
        arguments.clear();
    } else if arguments.last().is_some_and(|argument| !has_code(argument)) {
        arguments.pop();
    }
    if arguments.iter().any(|argument| !has_code(argument)) {
        return Err(format!("MetricsQL {name} contains an empty argument"));
    }
    Ok(arguments)
}

fn looks_like_function_call(input: &str) -> bool {
    let at = skip_space_and_comments(input, 0);
    let Some((_, end)) = read_identifier(input, at) else {
        return false;
    };
    let open = skip_space_and_comments(input, end);
    input.as_bytes().get(open) == Some(&b'(')
        && matching_paren(input, open)
            .ok()
            .is_some_and(|close| !has_code(&input[close + 1..]))
}

fn is_metricsql_special_call(name: &str) -> bool {
    name.eq_ignore_ascii_case("union")
        || name == "alias"
        || name.eq_ignore_ascii_case("label_set")
        || name.eq_ignore_ascii_case("label_del")
        || name.eq_ignore_ascii_case("default_rollup")
        || name.eq_ignore_ascii_case("histogram_quantiles")
        || windowless_rollup_op(&name.to_ascii_lowercase()).is_some()
        // So they compose as operands: `range_sum(x) + 1` was "unknown
        // function range_sum" (#196).
        || range_aggregate_op(&name.to_ascii_lowercase()).is_some()
        || running_aggregate_op(&name.to_ascii_lowercase()).is_some()
}

/// Where a `keep_metric_names` that directly follows `at` (after
/// whitespace) ends, if one does.
fn keep_metric_names_after(input: &str, at: usize) -> Option<usize> {
    const WORD: &str = "keep_metric_names";
    let rest = &input[at..];
    let start = at + (rest.len() - rest.trim_start().len());
    let end = start + WORD.len();
    (input.get(start..end)?.eq_ignore_ascii_case(WORD)
        && !input
            .as_bytes()
            .get(end)
            .is_some_and(|byte| is_ident_continue(*byte)))
    .then_some(end)
}

fn trailing_keep_metric_names(input: &str) -> Result<Option<&str>, String> {
    let bytes = input.as_bytes();
    let mut parens = 0_i32;
    let mut brackets = 0_i32;
    let mut braces = 0_i32;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut candidate = None;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            b'(' => {
                parens += 1;
                index += 1;
            }
            b')' => {
                parens -= 1;
                if parens < 0 {
                    return Err("unexpected closing parenthesis in MetricsQL expression".into());
                }
                index += 1;
            }
            b'[' => {
                brackets += 1;
                index += 1;
            }
            b']' => {
                brackets -= 1;
                if brackets < 0 {
                    return Err("unexpected closing bracket in MetricsQL expression".into());
                }
                index += 1;
            }
            b'{' => {
                braces += 1;
                index += 1;
            }
            b'}' => {
                braces -= 1;
                if braces < 0 {
                    return Err("unexpected closing brace in MetricsQL expression".into());
                }
                index += 1;
            }
            _ if parens == 0 && brackets == 0 && braces == 0 && is_ident_start(byte) => {
                let start = index;
                index += 1;
                while index < bytes.len() && is_ident_continue(bytes[index]) {
                    index += 1;
                }
                if input[start..index].eq_ignore_ascii_case("keep_metric_names") {
                    candidate = Some((start, index));
                }
            }
            _ => index += 1,
        }
    }
    if quote.is_some() {
        return Err("unterminated string in MetricsQL expression".into());
    }
    if parens != 0 || brackets != 0 || braces != 0 {
        return Err("unbalanced delimiter in MetricsQL expression".into());
    }
    Ok(candidate
        .and_then(|(start, end)| (!has_code(&input[end..])).then(|| input[..start].trim_end())))
}

#[derive(Clone, Copy)]
struct RootBinary {
    op: BinaryOp,
    start: usize,
    end: usize,
    priority: i8,
}

impl BinaryOp {
    fn parse(word: &str) -> Option<(Self, i8)> {
        match word {
            "default" => Some((Self::Default, -1)),
            "if" => Some((Self::If, 0)),
            "ifnot" => Some((Self::IfNot, 0)),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::If => "if",
            Self::IfNot => "ifnot",
        }
    }
}

fn root_binary(input: &str) -> Result<Option<RootBinary>, String> {
    let bytes = input.as_bytes();
    let mut parens = 0_i32;
    let mut brackets = 0_i32;
    let mut braces = 0_i32;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut candidate: Option<RootBinary> = None;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            b'(' => {
                parens += 1;
                index += 1;
            }
            b')' => {
                parens -= 1;
                if parens < 0 {
                    return Err("unexpected closing parenthesis in MetricsQL expression".into());
                }
                index += 1;
            }
            b'[' => {
                brackets += 1;
                index += 1;
            }
            b']' => {
                brackets -= 1;
                if brackets < 0 {
                    return Err("unexpected closing bracket in MetricsQL expression".into());
                }
                index += 1;
            }
            b'{' => {
                braces += 1;
                index += 1;
            }
            b'}' => {
                braces -= 1;
                if braces < 0 {
                    return Err("unexpected closing brace in MetricsQL expression".into());
                }
                index += 1;
            }
            _ if parens == 0 && brackets == 0 && braces == 0 && is_ident_start(byte) => {
                let start = index;
                index += 1;
                while index < bytes.len() && is_ident_continue(bytes[index]) {
                    index += 1;
                }
                let word = input[start..index].to_ascii_lowercase();
                let Some((op, priority)) = BinaryOp::parse(&word) else {
                    continue;
                };
                if !has_code(&input[..start]) || !has_code(&input[index..]) {
                    continue;
                }
                let current = RootBinary {
                    op,
                    start,
                    end: index,
                    priority,
                };
                if candidate.is_none_or(|existing| {
                    priority < existing.priority
                        || priority == existing.priority && start > existing.start
                }) {
                    candidate = Some(current);
                }
            }
            _ => index += 1,
        }
    }
    if quote.is_some() {
        return Err("unterminated string in MetricsQL expression".into());
    }
    if parens != 0 || brackets != 0 || braces != 0 {
        return Err("unbalanced delimiter in MetricsQL expression".into());
    }
    Ok(candidate)
}

fn has_code(input: &str) -> bool {
    let mut comment = false;
    for byte in input.bytes() {
        if comment {
            if byte == b'\n' {
                comment = false;
            }
        } else if byte == b'#' {
            comment = true;
        } else if !byte.is_ascii_whitespace() {
            return true;
        }
    }
    false
}

fn parse_matching_prefix(input: &str) -> Result<(PromVectorMatching, &str), String> {
    let mut at = skip_space_and_comments(input, 0);
    let Some((word, word_end)) = read_identifier(input, at) else {
        return Ok((PromVectorMatching::Default, &input[at..]));
    };
    let matching_kind = match word.to_ascii_lowercase().as_str() {
        "on" => true,
        "ignoring" => false,
        _ => return Ok((PromVectorMatching::Default, &input[at..])),
    };
    at = skip_space_and_comments(input, word_end);
    if input.as_bytes().get(at) != Some(&b'(') {
        return Ok((PromVectorMatching::Default, input));
    }
    let close = matching_paren(input, at)?;
    let labels = parse_modifier_labels(&input[at + 1..close])?;
    at = skip_space_and_comments(input, close + 1);

    if let Some((join, join_end)) = read_identifier(input, at) {
        if matches!(
            join.to_ascii_lowercase().as_str(),
            "group_left" | "group_right"
        ) {
            at = skip_space_and_comments(input, join_end);
            if input.as_bytes().get(at) == Some(&b'(') {
                at = matching_paren(input, at)? + 1;
            }
            at = skip_space_and_comments(input, at);
        }
    }

    let matching = if matching_kind {
        PromVectorMatching::On(labels.into_iter().collect())
    } else {
        PromVectorMatching::Ignoring(labels.into_iter().collect())
    };
    Ok((matching, &input[at..]))
}

fn parse_modifier_labels(input: &str) -> Result<Vec<String>, String> {
    if input.trim().is_empty() {
        return Ok(Vec::new());
    }
    input
        .split(',')
        .map(|label| {
            let label = label.trim();
            if label.is_empty()
                || !label
                    .as_bytes()
                    .first()
                    .is_some_and(|byte| is_ident_start(*byte))
                || !label.bytes().all(is_ident_continue)
            {
                Err(format!("invalid MetricsQL matching label {label:?}"))
            } else {
                Ok(label.to_owned())
            }
        })
        .collect()
}

fn rewrite_nested(
    input: &str,
    context: &mut LowerContext<'_>,
    depth: usize,
) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut copied = 0;
    let mut index = 0;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    // Where the last `by (...)` / `without (...)` group closed: an
    // anonymous paren right after one is an aggregation's argument list.
    let mut grouping_close = None;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            b'(' => {
                let close = matching_paren(input, index)?;
                let inner = &input[index + 1..close];
                let identifier = previous_identifier(input, index);
                let identifier_name = identifier.map(|(_, value)| value.to_ascii_lowercase());
                let aggregation_arguments = identifier.is_none()
                    && grouping_close
                        .is_some_and(|after: usize| input[after..index].trim().is_empty());
                if matches!(identifier_name.as_deref(), Some("by" | "without")) {
                    grouping_close = Some(close + 1);
                }
                // `f(...) keep_metric_names` followed by more expression
                // (`rate(x) keep_metric_names + 1`) is lowered as a unit:
                // only a trailing modifier was recognized (#197).
                let grouping = identifier_name.as_deref().is_some_and(|name| {
                    matches!(
                        name,
                        "on" | "ignoring" | "group_left" | "group_right" | "by" | "without"
                    )
                });
                if let Some(end) = keep_metric_names_after(input, close + 1).filter(|_| !grouping) {
                    let start = identifier.map_or(index, |(start, _)| start);
                    output.push_str(&input[copied..start]);
                    let plan = lower_expr(&input[start..end], context, depth + 1)?;
                    output.push_str(&store_placeholder(context, plan));
                    copied = end;
                    index = end;
                    continue;
                }
                let special_call =
                    identifier.is_some_and(|(_, name)| is_metricsql_special_call(name));
                if special_call || contains_custom_syntax(inner) {
                    let modifier = identifier_name.as_deref().is_some_and(|name| {
                        matches!(
                            name,
                            "on" | "ignoring" | "group_left" | "group_right" | "by" | "without"
                        )
                    });
                    if special_call {
                        let (identifier_start, _) = identifier.expect("special call identifier");
                        output.push_str(&input[copied..identifier_start]);
                        let plan =
                            lower_expr(&input[identifier_start..close + 1], context, depth + 1)?;
                        output.push_str(&store_placeholder(context, plan));
                    } else {
                        output.push_str(&input[copied..index]);
                    }
                    if special_call {
                        // The complete function call was replaced above.
                    } else if modifier {
                        output.push('(');
                        output.push_str(inner);
                        output.push(')');
                    } else if identifier_name.is_some() || aggregation_arguments {
                        // A call's arguments, or a prefix aggregation's
                        // (`topk by (job) (1, rate(x))`, #170): each
                        // argument is lowered on its own.
                        output.push('(');
                        for (argument_index, argument) in split_arguments(inner)?.iter().enumerate()
                        {
                            if argument_index > 0 {
                                output.push(',');
                            }
                            if contains_custom_syntax(argument) {
                                let plan = lower_expr(argument, context, depth + 1)?;
                                output.push_str(&store_placeholder(context, plan));
                            } else {
                                output.push_str(argument);
                            }
                        }
                        output.push(')');
                    } else {
                        // Keep the parentheses: in `sum by (job) (expr)` the
                        // aggregation needs its argument parenthesized, and
                        // a bare placeholder there was a syntax error (#170).
                        let plan = lower_expr(inner, context, depth + 1)?;
                        output.push('(');
                        output.push_str(&store_placeholder(context, plan));
                        output.push(')');
                    }
                    copied = close + 1;
                }
                index = close + 1;
            }
            _ => index += 1,
        }
    }
    output.push_str(&input[copied..]);
    Ok(output)
}

fn contains_custom_syntax(input: &str) -> bool {
    contains_custom_word(input) || contains_parenthesized_union(input)
}

fn contains_parenthesized_union(input: &str) -> bool {
    let bytes = input.as_bytes();
    // (closing byte, anonymous paren, comma directly inside)
    let mut open: Vec<(u8, bool, bool)> = Vec::new();
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        // One pass with a bracket stack: each open bracket records whether
        // it is an anonymous `(` and whether a comma has been seen directly
        // inside it. Scanning ahead to each paren's match and splitting its
        // contents was quadratic in nesting depth (#169).
        match byte {
            b'#' => comment = true,
            b'"' | b'\'' | b'`' => quote = Some(byte),
            b'(' => open.push((b')', previous_identifier(input, index).is_none(), false)),
            b'[' => open.push((b']', false, false)),
            b'{' => open.push((b'}', false, false)),
            b',' => {
                if let Some(top) = open.last_mut() {
                    top.2 = true;
                }
            }
            b')' | b']' | b'}' => match open.pop() {
                Some((closer, anonymous, comma)) if closer == byte => {
                    if anonymous && comma {
                        return true;
                    }
                }
                _ => return false,
            },
            _ => {}
        }
        index += 1;
    }
    false
}

fn contains_custom_word(input: &str) -> bool {
    let bytes = input.as_bytes();
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            index += 1;
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'#' => {
                comment = true;
                index += 1;
            }
            b'"' | b'\'' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            _ if is_ident_start(byte) => {
                let start = index;
                index += 1;
                while index < bytes.len() && is_ident_continue(bytes[index]) {
                    index += 1;
                }
                let word = &input[start..index];
                if BinaryOp::parse(&word.to_ascii_lowercase()).is_some()
                    || word.eq_ignore_ascii_case("keep_metric_names")
                    || word.eq_ignore_ascii_case("union")
                    || word == "alias"
                    || word.eq_ignore_ascii_case("label_set")
                    || word.eq_ignore_ascii_case("label_del")
                    || word.eq_ignore_ascii_case("default_rollup")
                    || word.eq_ignore_ascii_case("histogram_quantiles")
                    || range_aggregate_op(&word.to_ascii_lowercase()).is_some()
                    || running_aggregate_op(&word.to_ascii_lowercase()).is_some()
                    || windowless_rollup_op(&word.to_ascii_lowercase()).is_some()
                {
                    return true;
                }
            }
            _ => index += 1,
        }
    }
    false
}

fn apply_implicit_rollups(plan: &mut PromPlan, max_lookback: i64) -> Result<(), String> {
    if let PromPlan::Selector { selector, .. } = plan {
        *plan = PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
            op: DynamicRollupOp::Default,
            selector: selector.clone(),
            max_lookback,
            window: None,
        });
        return Ok(());
    }
    if let PromPlan::Timestamp(timestamp) = plan {
        if let PromPlan::Selector { selector, .. } = timestamp.inner.as_ref() {
            *plan = PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Timestamp,
                selector: selector.clone(),
                max_lookback,
                window: None,
            });
            return Ok(());
        }
    }
    match plan {
        PromPlan::Scalar(_)
        | PromPlan::String(_)
        | PromPlan::Time
        | PromPlan::MetricsDynamicRollup(_)
        | PromPlan::RangeSelector { .. } => {}
        PromPlan::KeepMetricNames(inner) | PromPlan::Unary(inner) => {
            apply_implicit_rollups(inner, max_lookback)?
        }
        PromPlan::Function(function) => {
            apply_implicit_rollups(&mut function.inner, max_lookback)?;
            for parameter in &mut function.parameters {
                apply_implicit_rollups(parameter, max_lookback)?;
            }
        }
        PromPlan::LabelReplace(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::LabelJoin(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::Absent(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::Sort(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::Conversion(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::Timestamp(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::Calendar(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::HistogramQuantile(plan) => {
            apply_implicit_rollups(&mut plan.quantile, max_lookback)?;
            apply_implicit_rollups(&mut plan.inner, max_lookback)?;
        }
        PromPlan::HistogramFraction(plan) => {
            apply_implicit_rollups(&mut plan.lower, max_lookback)?;
            apply_implicit_rollups(&mut plan.upper, max_lookback)?;
            apply_implicit_rollups(&mut plan.inner, max_lookback)?;
        }
        PromPlan::MetricsHistogramQuantiles(plan) => {
            for quantile in &mut plan.quantiles {
                apply_implicit_rollups(quantile, max_lookback)?;
            }
            apply_implicit_rollups(&mut plan.inner, max_lookback)?;
        }
        PromPlan::MetricsUnion(plan) => {
            for input in &mut plan.inputs {
                apply_implicit_rollups(input, max_lookback)?;
            }
        }
        PromPlan::MetricsAlias(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::MetricsLabels(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::MetricsRangeAggregate(plan) => {
            apply_implicit_rollups(&mut plan.inner, max_lookback)?
        }
        PromPlan::MetricsBinary(plan) => {
            apply_implicit_rollups(&mut plan.lhs, max_lookback)?;
            apply_implicit_rollups(&mut plan.rhs, max_lookback)?;
        }
        PromPlan::Binary(plan) => {
            apply_implicit_rollups(&mut plan.lhs, max_lookback)?;
            apply_implicit_rollups(&mut plan.rhs, max_lookback)?;
        }
        PromPlan::Aggregate(plan) => {
            apply_implicit_rollups(&mut plan.inner, max_lookback)?;
            if let Some(parameter) = &mut plan.param {
                apply_implicit_rollups(parameter, max_lookback)?;
            }
        }
        PromPlan::RangeReduction(plan) => {
            if let Some(parameter) = &mut plan.parameter {
                apply_implicit_rollups(parameter, max_lookback)?;
            }
            if let PromRangeInput::Subquery(subquery) = &mut plan.input {
                apply_implicit_rollups(&mut subquery.inner, max_lookback)?;
            }
        }
        PromPlan::Subquery(plan) => apply_implicit_rollups(&mut plan.inner, max_lookback)?,
        PromPlan::Selector { .. } => unreachable!("selector handled before traversal"),
    }
    Ok(())
}

fn split_arguments(input: &str) -> Result<Vec<&str>, String> {
    let bytes = input.as_bytes();
    let mut parens = 0_i32;
    let mut brackets = 0_i32;
    let mut braces = 0_i32;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    let mut start = 0;
    let mut output = Vec::new();
    for (index, byte) in bytes.iter().copied().enumerate() {
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            continue;
        }
        match byte {
            b'#' => comment = true,
            b'"' | b'\'' | b'`' => quote = Some(byte),
            b'(' => parens += 1,
            b')' => parens -= 1,
            b'[' => brackets += 1,
            b']' => brackets -= 1,
            b'{' => braces += 1,
            b'}' => braces -= 1,
            b',' if parens == 0 && brackets == 0 && braces == 0 => {
                output.push(&input[start..index]);
                start = index + 1;
            }
            _ => {}
        }
        if parens < 0 || brackets < 0 || braces < 0 {
            return Err("unbalanced MetricsQL function argument".into());
        }
    }
    if quote.is_some() || parens != 0 || brackets != 0 || braces != 0 {
        return Err("unbalanced MetricsQL function argument".into());
    }
    output.push(&input[start..]);
    Ok(output)
}

fn store_placeholder(context: &mut LowerContext<'_>, plan: PromPlan) -> String {
    loop {
        let name = format!("{PLACEHOLDER_PREFIX}{:08x}", context.next_placeholder);
        context.next_placeholder += 1;
        if context.original.contains(&name) || context.placeholders.contains_key(&name) {
            continue;
        }
        context.placeholders.insert(name.clone(), plan);
        return name;
    }
}

fn replace_placeholders(
    plan: &mut PromPlan,
    placeholders: &mut HashMap<String, PromPlan>,
) -> Result<(), String> {
    if let PromPlan::Selector { selector, .. } = plan {
        if let MetricSelection::Exact(metric) = &selector.metric {
            if let Some(replacement) = placeholders.remove(metric) {
                // The placeholder stands for a whole MetricsQL expression:
                // an offset, `@` or label filter written after it would be
                // dropped here, and the query silently answered for the
                // wrong time or series (#171). Refuse it instead.
                if selector.timing != SelectorTiming::default() {
                    return Err("offset and @ apply only to a selector or subquery here; \
                         move them inside the MetricsQL function's argument"
                        .into());
                }
                if !selector.filter.matchers.is_empty() {
                    return Err("a label filter cannot follow a MetricsQL function call; \
                         filter its argument instead"
                        .into());
                }
                *plan = replacement;
                return Ok(());
            }
        }
    }
    match plan {
        PromPlan::Scalar(_) | PromPlan::String(_) | PromPlan::Time => {}
        PromPlan::KeepMetricNames(inner) | PromPlan::Unary(inner) => {
            replace_placeholders(inner, placeholders)?
        }
        PromPlan::Function(function) => {
            replace_placeholders(&mut function.inner, placeholders)?;
            for parameter in &mut function.parameters {
                replace_placeholders(parameter, placeholders)?;
            }
        }
        PromPlan::LabelReplace(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::LabelJoin(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::Absent(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::Sort(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::Conversion(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::Timestamp(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::Calendar(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::HistogramQuantile(plan) => {
            replace_placeholders(&mut plan.quantile, placeholders)?;
            replace_placeholders(&mut plan.inner, placeholders)?;
        }
        PromPlan::HistogramFraction(plan) => {
            replace_placeholders(&mut plan.lower, placeholders)?;
            replace_placeholders(&mut plan.upper, placeholders)?;
            replace_placeholders(&mut plan.inner, placeholders)?;
        }
        PromPlan::MetricsHistogramQuantiles(plan) => {
            for quantile in &mut plan.quantiles {
                replace_placeholders(quantile, placeholders)?;
            }
            replace_placeholders(&mut plan.inner, placeholders)?;
        }
        PromPlan::MetricsUnion(plan) => {
            for input in &mut plan.inputs {
                replace_placeholders(input, placeholders)?;
            }
        }
        PromPlan::MetricsAlias(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::MetricsLabels(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
        PromPlan::MetricsDynamicRollup(_) => {}
        PromPlan::MetricsRangeAggregate(plan) => {
            replace_placeholders(&mut plan.inner, placeholders)?
        }
        PromPlan::MetricsBinary(plan) => {
            replace_placeholders(&mut plan.lhs, placeholders)?;
            replace_placeholders(&mut plan.rhs, placeholders)?;
        }
        PromPlan::Binary(plan) => {
            replace_placeholders(&mut plan.lhs, placeholders)?;
            replace_placeholders(&mut plan.rhs, placeholders)?;
        }
        PromPlan::Aggregate(plan) => {
            replace_placeholders(&mut plan.inner, placeholders)?;
            if let Some(parameter) = &mut plan.param {
                replace_placeholders(parameter, placeholders)?;
            }
        }
        PromPlan::Selector { .. }
        | PromPlan::RangeSelector { .. }
        | PromPlan::RangeReduction(_) => {}
        PromPlan::Subquery(plan) => replace_placeholders(&mut plan.inner, placeholders)?,
    }
    Ok(())
}

fn previous_identifier(input: &str, before: usize) -> Option<(usize, &str)> {
    let bytes = input.as_bytes();
    let mut end = before;
    while end > 0 && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    let mut start = end;
    while start > 0 && is_ident_continue(bytes[start - 1]) {
        start -= 1;
    }
    (start < end).then_some((start, &input[start..end]))
}

fn read_identifier(input: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = input.as_bytes();
    if !bytes.get(start).is_some_and(|byte| is_ident_start(*byte)) {
        return None;
    }
    let mut end = start + 1;
    while end < bytes.len() && is_ident_continue(bytes[end]) {
        end += 1;
    }
    Some((&input[start..end], end))
}

fn is_ident_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_ident_continue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b':' | b'.')
}

fn skip_space_and_comments(input: &str, mut at: usize) -> usize {
    let bytes = input.as_bytes();
    loop {
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        if bytes.get(at) != Some(&b'#') {
            return at;
        }
        while at < bytes.len() && bytes[at] != b'\n' {
            at += 1;
        }
    }
}

fn matching_paren(input: &str, open: usize) -> Result<usize, String> {
    let bytes = input.as_bytes();
    if bytes.get(open) != Some(&b'(') {
        return Err("internal MetricsQL parenthesis scan did not start at '('".into());
    }
    let mut depth = 0_i32;
    let mut quote = None;
    let mut escaped = false;
    let mut comment = false;
    for (index, byte) in bytes.iter().copied().enumerate().skip(open) {
        if comment {
            if byte == b'\n' {
                comment = false;
            }
            continue;
        }
        if let Some(delimiter) = quote {
            if delimiter != b'`' && escaped {
                escaped = false;
            } else if delimiter != b'`' && byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            continue;
        }
        match byte {
            b'#' => comment = true,
            b'"' | b'\'' | b'`' => quote = Some(byte),
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Ok(index);
                }
            }
            _ => {}
        }
    }
    Err("unclosed parenthesis in MetricsQL expression".into())
}

fn metricsql_scrape_interval(timestamps: &[i64], default_interval: i64) -> i64 {
    if timestamps.len() < 2 {
        return default_interval;
    }
    let first = timestamps.len().saturating_sub(21);
    let mut intervals = timestamps[first..]
        .windows(2)
        .map(|pair| (pair[1] - pair[0]) as f64)
        .collect::<Vec<_>>();
    intervals.sort_by(|left, right| left.total_cmp(right));
    let rank = 0.6 * (intervals.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = (lower + 1).min(intervals.len() - 1);
    let weight = rank - rank.floor();
    let interval = (intervals[lower] * (1.0 - weight) + intervals[upper] * weight) as i64;
    if interval > 0 {
        interval
    } else {
        default_interval
    }
}

fn metricsql_max_previous_interval(scrape_interval: i64) -> i64 {
    if scrape_interval <= 2_000 {
        scrape_interval.saturating_mul(5)
    } else if scrape_interval <= 4_000 {
        scrape_interval.saturating_mul(3)
    } else if scrape_interval <= 8_000 {
        scrape_interval.saturating_mul(2)
    } else if scrape_interval <= 16_000 {
        scrape_interval.saturating_add(scrape_interval / 2)
    } else if scrape_interval <= 32_000 {
        scrape_interval.saturating_add(scrape_interval / 4)
    } else {
        scrape_interval.saturating_add(scrape_interval / 8)
    }
}

fn dynamic_rollup_window(
    op: DynamicRollupOp,
    timestamps: &[i64],
    step: i64,
    instant: bool,
    max_lookback: i64,
) -> (i64, i64) {
    let mut max_previous = if instant {
        step
    } else {
        metricsql_max_previous_interval(metricsql_scrape_interval(timestamps, step))
    };
    if max_lookback > 0 {
        max_previous = max_previous.min(max_lookback);
    }
    let mut window = if op.adjusts_window() {
        step.max(max_previous)
    } else {
        step
    };
    if op == DynamicRollupOp::Default && max_lookback > 0 {
        window = window.min(max_lookback);
    }
    (window, max_previous)
}

fn is_prometheus_stale_nan(value: f64) -> bool {
    value.to_bits() == PROMETHEUS_STALE_NAN_BITS
}

fn correct_metricsql_counter_resets(samples: &mut [(i64, f64)], max_staleness: i64) {
    let Some((_, first)) = samples.first().copied() else {
        return;
    };
    let mut correction = 0.0;
    let mut previous_timestamp = samples[0].0;
    let mut previous_value = first;
    let mut previous_adjusted = first;
    for (index, (timestamp, value)) in samples.iter_mut().enumerate() {
        if value.is_nan() {
            correction = 0.0;
            previous_timestamp = *timestamp;
            previous_value = *value;
            previous_adjusted = *value;
            continue;
        }
        let raw = *value;
        let delta = raw - previous_value;
        if delta < 0.0 {
            correction += if (-delta * 8.0) < previous_value {
                previous_value - raw
            } else {
                previous_value
            };
        }
        if index > 0 && max_staleness > 0 && *timestamp - previous_timestamp > max_staleness {
            correction = 0.0;
            previous_timestamp = *timestamp;
            previous_value = raw;
            previous_adjusted = raw;
            continue;
        }
        previous_timestamp = *timestamp;
        previous_value = raw;
        *value = raw + correction;
        if index > 0 && !previous_adjusted.is_nan() && *value < previous_adjusted {
            *value = previous_adjusted;
        }
        previous_adjusted = *value;
    }
}

fn previous_numeric_sample(
    samples: &[(i64, f64)],
    before: usize,
    lower: i64,
) -> Option<(i64, f64)> {
    let &(timestamp, value) = samples[..before].last()?;
    (timestamp > lower && !value.is_nan()).then_some((timestamp, value))
}

fn real_previous_numeric_sample(
    samples: &[(i64, f64)],
    before: usize,
    current: i64,
    max_lookback: i64,
) -> Option<(i64, f64)> {
    let &(timestamp, value) = samples[..before].last()?;
    if value.is_nan() || max_lookback > 0 && current.saturating_sub(timestamp) >= max_lookback {
        None
    } else {
        Some((timestamp, value))
    }
}

fn real_next_numeric_sample(samples: &[(i64, f64)], after: usize) -> Option<(i64, f64)> {
    let &(timestamp, value) = samples.get(after)?;
    (!value.is_nan()).then_some((timestamp, value))
}

fn metricsql_numeric_window(samples: &[(i64, f64)]) -> Vec<(i64, f64)> {
    let start = samples
        .iter()
        .rposition(|(_, value)| is_prometheus_stale_nan(*value))
        .map_or(0, |index| index + 1);
    samples[start..]
        .iter()
        .copied()
        .filter(|(_, value)| !value.is_nan())
        .collect()
}

fn metricsql_aggregate(
    op: PromAggregateOp,
    samples: &[(i64, f64)],
    cancelled: &AtomicBool,
) -> Result<Option<f64>, String> {
    let Some((_, first)) = samples.first().copied() else {
        return Ok(None);
    };
    let mut reduction = PromAggregateState::new(op, first);
    for &(_, value) in &samples[1..] {
        check_cancelled(cancelled)?;
        reduction.add(op, value);
    }
    Ok(Some(reduction.finish(op)))
}

fn metricsql_delta(
    samples: &[(i64, f64)],
    previous: Option<(i64, f64)>,
    real_previous: Option<(i64, f64)>,
    real_next: Option<(i64, f64)>,
) -> Option<f64> {
    let Some((_, last)) = samples.last().copied() else {
        return previous.map(|_| 0.0);
    };
    let mut values = samples;
    let baseline = if let Some((_, previous)) = previous {
        previous
    } else if let Some((_, previous)) = real_previous {
        return Some(last - previous);
    } else {
        let first = samples[0].1;
        let delta = samples
            .get(1)
            .map(|(_, value)| *value - first)
            .or_else(|| real_next.map(|(_, value)| value - first))
            .unwrap_or(0.0);
        if first.abs() < 10.0 * (delta.abs() + 1.0) {
            0.0
        } else {
            values = &samples[1..];
            first
        }
    };
    Some(values.last().map_or(0.0, |(_, value)| *value - baseline))
}

fn metricsql_changed(previous: f64, current: f64) -> bool {
    current != previous && (current - previous).abs() >= 1e-12 * current.abs()
}

#[derive(Clone, Copy)]
struct DynamicWindow {
    lo: usize,
    hi: usize,
    lower: i64,
    max_previous: i64,
    max_lookback: i64,
}

fn metricsql_dynamic_value(
    op: DynamicRollupOp,
    samples: &[(i64, f64)],
    window: DynamicWindow,
    cancelled: &AtomicBool,
) -> Result<Option<f64>, String> {
    let values = &samples[window.lo..window.hi];
    if op == DynamicRollupOp::Default {
        return Ok(values
            .last()
            .filter(|(_, value)| !is_prometheus_stale_nan(*value))
            .map(|(_, value)| *value));
    }
    if op == DynamicRollupOp::Timestamp {
        return Ok(values
            .last()
            .filter(|(_, value)| !is_prometheus_stale_nan(*value))
            .map(|(timestamp, _)| *timestamp as f64 / 1_000.0));
    }
    if op == DynamicRollupOp::First {
        return Ok(values
            .first()
            .filter(|(_, value)| !is_prometheus_stale_nan(*value))
            .map(|(_, value)| *value));
    }
    if op == DynamicRollupOp::Last {
        return Ok(values
            .last()
            .filter(|(_, value)| !is_prometheus_stale_nan(*value))
            .map(|(_, value)| *value));
    }

    let numeric = metricsql_numeric_window(values);
    let previous = previous_numeric_sample(
        samples,
        window.lo,
        window.lower.saturating_sub(window.max_previous),
    );
    let current = numeric
        .first()
        .map_or(window.lower, |(timestamp, _)| *timestamp);
    let real_previous =
        real_previous_numeric_sample(samples, window.lo, current, window.max_lookback);
    let real_next = real_next_numeric_sample(samples, window.hi);
    match op {
        DynamicRollupOp::Avg => metricsql_aggregate(PromAggregateOp::Avg, &numeric, cancelled),
        DynamicRollupOp::Min => metricsql_aggregate(PromAggregateOp::Min, &numeric, cancelled),
        DynamicRollupOp::Max => metricsql_aggregate(PromAggregateOp::Max, &numeric, cancelled),
        DynamicRollupOp::Sum => metricsql_aggregate(PromAggregateOp::Sum, &numeric, cancelled),
        DynamicRollupOp::Count => Ok((!numeric.is_empty()).then_some(numeric.len() as f64)),
        DynamicRollupOp::Present => Ok((!numeric.is_empty()).then_some(1.0)),
        DynamicRollupOp::StdDev => {
            metricsql_aggregate(PromAggregateOp::StdDev, &numeric, cancelled)
        }
        DynamicRollupOp::StdVar => {
            metricsql_aggregate(PromAggregateOp::StdVar, &numeric, cancelled)
        }
        DynamicRollupOp::Deriv => {
            if numeric.len() == 1 {
                Ok(Some(0.0))
            } else if numeric.len() < 2 {
                Ok(None)
            } else {
                prometheus_linear_regression(&numeric, numeric[0].0, cancelled)
                    .map(|value| value.map(|(slope, _)| slope))
            }
        }
        DynamicRollupOp::Rate | DynamicRollupOp::IRate => {
            if op == DynamicRollupOp::IRate {
                let (start, end) = if numeric.len() >= 2 {
                    (numeric[numeric.len() - 2], numeric[numeric.len() - 1])
                } else if numeric.len() == 1 {
                    let Some(previous) = previous else {
                        return Ok(None);
                    };
                    (previous, numeric[0])
                } else {
                    return Ok(None);
                };
                let elapsed = end.0 - start.0;
                return Ok((elapsed > 0).then(|| (end.1 - start.1) / (elapsed as f64 / 1_000.0)));
            }
            let Some(end) = numeric.last().copied() else {
                return Ok(previous.map(|_| 0.0));
            };
            let start = previous.or_else(|| (numeric.len() >= 2).then_some(numeric[0]));
            let Some(start) = start else {
                return Ok(None);
            };
            let elapsed = end.0 - start.0;
            Ok((elapsed > 0).then(|| (end.1 - start.1) / (elapsed as f64 / 1_000.0)))
        }
        DynamicRollupOp::Increase | DynamicRollupOp::Delta => Ok(metricsql_delta(
            &numeric,
            previous,
            real_previous,
            real_next,
        )),
        DynamicRollupOp::IDelta => {
            let Some((_, last)) = numeric.last().copied() else {
                return Ok(previous.map(|_| 0.0));
            };
            let prior = numeric
                .get(numeric.len().saturating_sub(2))
                .filter(|_| numeric.len() >= 2)
                .copied()
                .or(previous);
            Ok(Some(prior.map_or(last, |(_, value)| last - value)))
        }
        DynamicRollupOp::Changes => {
            if numeric.is_empty() {
                return Ok(previous.map(|_| 0.0));
            }
            let mut count = 0_u64;
            let mut index = 0_usize;
            let mut prior = if let Some((_, value)) = previous.or(real_previous) {
                value
            } else {
                count = 1;
                index = 1;
                numeric[0].1
            };
            for &(_, value) in &numeric[index..] {
                check_cancelled(cancelled)?;
                if metricsql_changed(prior, value) {
                    count += 1;
                    prior = value;
                }
            }
            Ok(Some(count as f64))
        }
        DynamicRollupOp::Resets => {
            if numeric.is_empty() {
                return Ok(previous.map(|_| 0.0));
            }
            let (mut prior, start) = previous.map_or((numeric[0].1, 1), |(_, value)| (value, 0));
            let mut count = 0_u64;
            for &(_, value) in &numeric[start..] {
                check_cancelled(cancelled)?;
                if value < prior && metricsql_changed(prior, value) {
                    count += 1;
                }
                prior = value;
            }
            Ok(Some(count as f64))
        }
        DynamicRollupOp::Default
        | DynamicRollupOp::First
        | DynamicRollupOp::Last
        | DynamicRollupOp::Timestamp => unreachable!("handled before numeric rollup"),
    }
}

pub(super) fn dynamic_subquery_history(plan: &DynamicSubqueryRollupPlan, step: i64) -> i64 {
    DEFAULT_MAX_SILENCE_INTERVAL_MS
        .max(plan.max_lookback)
        .saturating_add(step)
}

pub(super) fn prepare_dynamic_subquery_samples(
    plan: &DynamicSubqueryRollupPlan,
    samples: &mut [(i64, f64)],
) {
    if plan.op.removes_counter_resets() {
        correct_metricsql_counter_resets(samples, plan.max_lookback);
    }
}

pub(super) fn dynamic_subquery_window(
    plan: &DynamicSubqueryRollupPlan,
    timestamps: &[i64],
    step: i64,
    instant: bool,
) -> (i64, i64) {
    dynamic_rollup_window(plan.op, timestamps, step, instant, plan.max_lookback)
}

pub(super) fn dynamic_subquery_retains_metric_name(plan: &DynamicSubqueryRollupPlan) -> bool {
    plan.op.retains_metric_name()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dynamic_subquery_value(
    plan: &DynamicSubqueryRollupPlan,
    samples: &[(i64, f64)],
    lo: usize,
    hi: usize,
    lower: i64,
    max_previous: i64,
    cancelled: &AtomicBool,
) -> Result<Option<f64>, String> {
    metricsql_dynamic_value(
        plan.op,
        samples,
        DynamicWindow {
            lo,
            hi,
            lower,
            max_previous,
            max_lookback: plan.max_lookback,
        },
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_dynamic_rollup(
    conn: &Connection,
    features: QueryFeatures,
    plan: &DynamicRollupPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let selection_start = plan
        .selector
        .timing
        .selection_time(start, query_start, query_end)?;
    let selection_stop = plan
        .selector
        .timing
        .selection_time(stop, query_start, query_end)?;
    let read_start = selection_start.min(selection_stop);
    let read_stop = selection_start.max(selection_stop);
    let history = if plan.op.needs_silence_history() {
        DEFAULT_MAX_SILENCE_INTERVAL_MS
            .max(plan.max_lookback)
            .saturating_add(step)
    } else {
        step
    }
    .saturating_add(plan.window.unwrap_or(0));
    let catalogs = prometheus_catalogs(conn, features.table, &plan.selector, limits, cancelled)?;
    let mut body = Vec::new();
    write_prometheus_prefix(&mut body, instant);
    enforce_prometheus_output(&body, 0, limits)?;
    let mut emitted = 0_usize;
    let mut points = 0_u64;
    let mut frame_bytes = 0_usize;
    let mut remaining_work = limits.max_work_points;
    let mut storage_used = 0_usize;
    for (metric, catalog) in catalogs {
        check_cancelled(cancelled)?;
        if remaining_work == 0 {
            return Err(format!(
                "query exceeded the maximum storage-work limit of {} points",
                limits.max_work_points
            ));
        }
        let raw = raw_query(
            conn,
            features,
            &metric,
            &plan.selector.filter,
            storage_seconds_floor(read_start.saturating_sub(history)),
            storage_seconds_floor(read_stop),
            // One storage allowance for the request, not one per
            // matched metric (#193).
            Some(storage_allowance(storage_used, limits)?),
        )?;
        storage_used = storage_used.saturating_add(raw.series.iter().map(RawSeries::len).sum());
        let work_points = raw.series.iter().map(RawSeries::len).sum();
        consume_prometheus_work(&mut remaining_work, work_points, limits)?;
        frame_bytes = frame_bytes.saturating_add(raw.frame_bytes);
        let by_id: HashMap<_, _> = raw
            .series
            .iter()
            .map(|series| (series.id, series))
            .collect();
        for meta in &catalog {
            check_cancelled(cancelled)?;
            let Some(series) = by_id.get(&meta.id) else {
                continue;
            };
            let mut samples = Vec::with_capacity(series.len());
            for index in 0..series.len() {
                check_cancelled(cancelled)?;
                samples.push((
                    seconds_to_millis(series.timestamp(raw.frame.as_deref(), index)?),
                    series.value(raw.frame.as_deref(), index)?,
                ));
            }
            let timestamps = samples
                .iter()
                .map(|(timestamp, _)| *timestamp)
                .collect::<Vec<_>>();
            let (window, max_previous) =
                dynamic_rollup_window(plan.op, &timestamps, step, instant, plan.max_lookback);
            // An explicit window is used as given, never adjusted.
            let window = plan.window.unwrap_or(window);
            if plan.op.removes_counter_resets() {
                correct_metricsql_counter_resets(&mut samples, plan.max_lookback);
            }
            let item_start = body.len();
            comma(&mut body, emitted);
            let retain_name = keep_metric_names || plan.op.retains_metric_name();
            write_prometheus_item_prefix(
                &mut body,
                retain_name.then_some(metric.as_str()),
                &meta.labels,
                instant,
                limits,
            )?;
            enforce_prometheus_output(&body, points, limits)?;
            let mut lo = 0_usize;
            let mut hi = 0_usize;
            let mut item_points = 0_u64;
            let mut outer = start;
            loop {
                check_cancelled(cancelled)?;
                let selection_time =
                    plan.selector
                        .timing
                        .selection_time(outer, query_start, query_end)?;
                while hi < samples.len() && samples[hi].0 <= selection_time {
                    hi += 1;
                }
                let lower = selection_time.saturating_sub(window);
                while lo < hi && samples[lo].0 <= lower {
                    lo += 1;
                }
                if let Some(value) = metricsql_dynamic_value(
                    plan.op,
                    &samples,
                    DynamicWindow {
                        lo,
                        hi,
                        lower,
                        max_previous,
                        max_lookback: plan.max_lookback,
                    },
                    cancelled,
                )? {
                    admit_prometheus_point(points.saturating_add(item_points), limits)?;
                    if !instant {
                        comma(&mut body, item_points as usize);
                    }
                    write_prometheus_sample(&mut body, outer, value)?;
                    item_points += 1;
                    enforce_prometheus_output(&body, points.saturating_add(item_points), limits)?;
                }
                if outer >= stop {
                    break;
                }
                let Some(next) = outer.checked_add(step).filter(|next| *next <= stop) else {
                    break;
                };
                outer = next;
            }
            if item_points == 0 {
                body.truncate(item_start);
            } else {
                write_prometheus_item_suffix(&mut body, instant);
                emitted += 1;
                points = points.saturating_add(item_points);
            }
        }
    }
    write_prometheus_suffix(&mut body);
    enforce_prometheus_output(&body, points, limits)?;
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes,
        series: emitted as u64,
        points,
        intermediate_points: 0,
        rows: points,
    })
}

fn apply_range_aggregate(
    op: RangeAggregateOp,
    previous: f64,
    value: f64,
    slots_since_first: u64,
) -> f64 {
    match op {
        RangeAggregateOp::Avg => previous + (value - previous) / (slots_since_first as f64 + 1.0),
        RangeAggregateOp::Min => {
            if previous < value {
                previous
            } else {
                value
            }
        }
        RangeAggregateOp::Max => {
            if previous > value {
                previous
            } else {
                value
            }
        }
        RangeAggregateOp::Sum => previous + value,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_range_aggregate(
    conn: &Connection,
    features: QueryFeatures,
    plan: &RangeAggregatePlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    let input_type = plan.inner.value_type();
    let child = execute_prometheus(
        conn,
        features,
        &plan.inner,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    let mut intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let series = into_series(decode_prometheus_intermediate(
        &child.body,
        input_type,
        instant,
        limits,
        cancelled,
    )?);
    let grid_points = ((i128::from(stop) - i128::from(start)) / i128::from(step) + 1)
        .try_into()
        .map_err(|_| "MetricsQL range aggregate grid size overflow".to_string())?;
    let mut timestamps = Vec::with_capacity(grid_points);
    let mut timestamp = start;
    loop {
        check_cancelled(cancelled)?;
        timestamps.push(timestamp);
        if timestamp >= stop {
            break;
        }
        let Some(next) = timestamp.checked_add(step).filter(|next| *next <= stop) else {
            break;
        };
        timestamp = next;
    }

    let mut output = Vec::with_capacity(series.len());
    let mut labels_seen = BTreeSet::new();
    let mut retained_label_bytes = 0_usize;
    let mut result_points = 0_u64;
    for mut item in series {
        check_cancelled(cancelled)?;
        item.points.sort_unstable_by_key(|sample| sample.0);
        let mut input = item.points.into_iter().peekable();
        let mut previous: Option<f64> = None;
        let mut last_non_nan: Option<f64> = None;
        let mut slots_since_first = 0_u64;
        let mut running_points = Vec::with_capacity(timestamps.len());
        for timestamp in &timestamps {
            check_cancelled(cancelled)?;
            intermediate_points = intermediate_points.saturating_add(1);
            enforce_intermediate_work(intermediate_points, limits)?;
            while input
                .peek()
                .is_some_and(|(sample_timestamp, _)| sample_timestamp < timestamp)
            {
                input.next();
            }
            let value = input
                .peek()
                .filter(|(sample_timestamp, _)| sample_timestamp == timestamp)
                .map(|(_, value)| *value);
            if value.is_some() {
                input.next();
            }
            let Some(value) = value.filter(|value| !value.is_nan()) else {
                if let Some(previous) = previous {
                    slots_since_first = slots_since_first.saturating_add(1);
                    if plan.output == RangeAggregateOutput::Running && !previous.is_nan() {
                        admit_prometheus_point(result_points, limits)?;
                        result_points = result_points.saturating_add(1);
                        intermediate_points = intermediate_points.saturating_add(1);
                        enforce_intermediate_work(intermediate_points, limits)?;
                        running_points.push((*timestamp, previous));
                    }
                }
                continue;
            };
            let next = if let Some(previous) = previous {
                slots_since_first = slots_since_first.saturating_add(1);
                apply_range_aggregate(plan.op, previous, value, slots_since_first)
            } else {
                slots_since_first = 0;
                value
            };
            previous = Some(next);
            if !next.is_nan() {
                last_non_nan = Some(next);
                if plan.output == RangeAggregateOutput::Running {
                    admit_prometheus_point(result_points, limits)?;
                    result_points = result_points.saturating_add(1);
                    intermediate_points = intermediate_points.saturating_add(1);
                    enforce_intermediate_work(intermediate_points, limits)?;
                    running_points.push((*timestamp, next));
                }
            }
        }
        let points = match plan.output {
            RangeAggregateOutput::Complete => {
                let Some(value) = last_non_nan else {
                    continue;
                };
                let mut points = Vec::with_capacity(timestamps.len());
                for timestamp in &timestamps {
                    check_cancelled(cancelled)?;
                    admit_prometheus_point(result_points, limits)?;
                    result_points = result_points.saturating_add(1);
                    intermediate_points = intermediate_points.saturating_add(1);
                    enforce_intermediate_work(intermediate_points, limits)?;
                    points.push((*timestamp, value));
                }
                points
            }
            RangeAggregateOutput::Running => {
                if running_points.is_empty() {
                    continue;
                }
                running_points
            }
        };
        item.labels.remove("__name__");
        if !labels_seen.insert(item.labels.clone()) {
            let kind = match plan.output {
                RangeAggregateOutput::Complete => "range",
                RangeAggregateOutput::Running => "running",
            };
            return Err(format!("duplicate output timeseries: {kind} aggregate"));
        }
        charge_metricsql_labels(&mut retained_label_bytes, &item.labels, limits)?;
        output.push(IntermediateSeries {
            labels: item.labels,
            points,
        });
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(output),
        instant,
        child.frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[derive(Clone)]
struct MetricsHistogramBucket {
    upper_bound: f64,
    count: f64,
}

struct VmRangeSeries {
    start_label: String,
    end_label: String,
    start: f64,
    end: f64,
    points: BTreeMap<i64, f64>,
}

struct VmLeSeries {
    upper_label: String,
    points: BTreeMap<i64, f64>,
}

fn metricsql_phi_label(value: f64) -> String {
    if !value.is_finite() {
        return format_prometheus_value(value);
    }
    let absolute = value.abs();
    if absolute != 0.0 && !(1e-4..1e6).contains(&absolute) {
        let rendered = format!("{value:e}");
        let (mantissa, exponent) = rendered
            .split_once('e')
            .expect("Rust scientific float formatting includes an exponent");
        let exponent: i32 = exponent
            .parse()
            .expect("Rust scientific float formatting emits a decimal exponent");
        return format!("{mantissa}e{exponent:+03}");
    }
    format_prometheus_label_value(value)
}

fn metricsql_vmrange_buckets_to_le(
    series: Vec<IntermediateSeries>,
    intermediate_points: &mut u64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let mut output = Vec::new();
    let mut groups: BTreeMap<BTreeMap<String, String>, Vec<VmRangeSeries>> = BTreeMap::new();
    for mut item in series {
        check_cancelled(cancelled)?;
        let vmrange = item.labels.get("vmrange").cloned().unwrap_or_default();
        if vmrange.is_empty() {
            if item.labels.get("le").is_some_and(|value| !value.is_empty()) {
                output.push(item);
            }
            continue;
        }
        let Some((start_label, end_label)) = vmrange.split_once("...") else {
            continue;
        };
        let Ok(start) = start_label.parse::<f64>() else {
            continue;
        };
        let Ok(end) = end_label.parse::<f64>() else {
            continue;
        };
        item.labels.remove("le");
        item.labels.remove("vmrange");
        groups.entry(item.labels).or_default().push(VmRangeSeries {
            start_label: start_label.to_owned(),
            end_label: end_label.to_owned(),
            start,
            end,
            points: item.points.into_iter().collect(),
        });
    }

    for (labels, mut ranges) in groups {
        check_cancelled(cancelled)?;
        ranges.sort_by(|lhs, rhs| lhs.end.total_cmp(&rhs.end));
        let mut converted: Vec<VmLeSeries> = Vec::with_capacity(ranges.len() + 2);
        let mut positions: BTreeMap<String, usize> = BTreeMap::new();
        let mut previous_end = 0.0;
        let mut previous: Option<(f64, BTreeMap<i64, f64>)> = None;
        for range in ranges {
            check_cancelled(cancelled)?;
            if !range.points.values().any(|value| *value > 0.0) {
                continue;
            }
            if range.start != previous_end && !positions.contains_key(&range.start_label) {
                positions.insert(range.start_label.clone(), converted.len());
                converted.push(VmLeSeries {
                    upper_label: range.start_label.clone(),
                    points: range
                        .points
                        .keys()
                        .copied()
                        .map(|timestamp| (timestamp, 0.0))
                        .collect(),
                });
            }
            if let Some(position) = positions.get(&range.end_label).copied() {
                let destination = &mut converted[position].points;
                for (timestamp, value) in &range.points {
                    *destination.entry(*timestamp).or_insert(0.0) += *value;
                }
            } else {
                positions.insert(range.end_label.clone(), converted.len());
                converted.push(VmLeSeries {
                    upper_label: range.end_label,
                    points: range.points.clone(),
                });
            }
            previous_end = range.end;
            previous = Some((range.end, range.points));
        }
        if let Some((last_end, points)) = previous {
            if last_end != f64::INFINITY && !positions.contains_key("+Inf") {
                converted.push(VmLeSeries {
                    upper_label: "+Inf".into(),
                    points: points
                        .keys()
                        .copied()
                        .map(|timestamp| (timestamp, 0.0))
                        .collect(),
                });
            }
        }
        if converted.is_empty() {
            continue;
        }
        let timestamps: BTreeSet<i64> = converted
            .iter()
            .flat_map(|bucket| bucket.points.keys().copied())
            .collect();
        let mut cumulative = BTreeMap::new();
        for bucket in converted {
            check_cancelled(cancelled)?;
            let mut points = Vec::with_capacity(timestamps.len());
            for timestamp in &timestamps {
                check_cancelled(cancelled)?;
                *intermediate_points = intermediate_points.saturating_add(1);
                enforce_intermediate_work(*intermediate_points, limits)?;
                let count = cumulative.entry(*timestamp).or_insert(0.0);
                if let Some(value) = bucket.points.get(timestamp) {
                    if !value.is_nan() && *value > 0.0 {
                        *count += *value;
                    }
                }
                points.push((*timestamp, *count));
            }
            let mut bucket_labels = labels.clone();
            bucket_labels.insert("le".into(), bucket.upper_label);
            output.push(IntermediateSeries {
                labels: bucket_labels,
                points,
            });
        }
    }
    Ok(output)
}

fn metricsql_bucket_quantile(
    quantile: f64,
    mut buckets: Vec<MetricsHistogramBucket>,
    intermediate_points: &mut u64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<f64, String> {
    if quantile.is_nan() {
        return Ok(f64::NAN);
    }
    // A NaN bound orders against nothing: the histogram is invalid, and a
    // comparator that is not a total order panics the sort (#161).
    if buckets.iter().any(|bucket| bucket.upper_bound.is_nan()) {
        return Ok(f64::NAN);
    }
    buckets.sort_by(|lhs, rhs| lhs.upper_bound.total_cmp(&rhs.upper_bound));
    let mut coalesced: Vec<MetricsHistogramBucket> = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        check_cancelled(cancelled)?;
        *intermediate_points = intermediate_points.saturating_add(1);
        enforce_intermediate_work(*intermediate_points, limits)?;
        if let Some(previous) = coalesced
            .last_mut()
            .filter(|previous| previous.upper_bound == bucket.upper_bound)
        {
            previous.count += bucket.count;
        } else {
            coalesced.push(bucket);
        }
    }
    if coalesced.is_empty() {
        return Ok(f64::NAN);
    }
    if coalesced[0].count.is_nan() {
        coalesced[0].count = 0.0;
    }
    let mut previous = coalesced[0].count;
    for bucket in coalesced.iter_mut().skip(1) {
        check_cancelled(cancelled)?;
        if bucket.count.is_nan() || previous > bucket.count {
            bucket.count = previous;
        } else {
            previous = bucket.count;
        }
    }
    let total = coalesced.last().expect("nonempty buckets").count;
    if total == 0.0 {
        return Ok(f64::NAN);
    }
    if quantile < 0.0 {
        return Ok(f64::NEG_INFINITY);
    }
    if quantile > 1.0 {
        return Ok(f64::INFINITY);
    }
    let requested = total * quantile;
    let mut previous_count = 0.0;
    let mut previous_bound = 0.0;
    for bucket in &coalesced {
        check_cancelled(cancelled)?;
        if bucket.count <= 0.0 {
            previous_bound = bucket.upper_bound;
            continue;
        }
        if bucket.count < requested {
            previous_count = bucket.count;
            previous_bound = bucket.upper_bound;
            continue;
        }
        if bucket.upper_bound.is_infinite() {
            break;
        }
        if bucket.count == previous_count {
            return Ok(previous_bound);
        }
        return Ok(previous_bound
            + (bucket.upper_bound - previous_bound) * (requested - previous_count)
                / (bucket.count - previous_count));
    }
    Ok(coalesced
        .iter()
        .rev()
        .find(|bucket| !bucket.upper_bound.is_infinite())
        .map_or(f64::NAN, |bucket| bucket.upper_bound))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_histogram_quantiles(
    conn: &Connection,
    features: QueryFeatures,
    histogram: &HistogramQuantilesPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    let mut frame_bytes = 0_usize;
    let mut intermediate_points = 0_u64;
    let mut quantiles = Vec::with_capacity(histogram.quantiles.len());
    for plan in &histogram.quantiles {
        let result = execute_prometheus(
            conn,
            features,
            plan,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        )?;
        frame_bytes = frame_bytes.saturating_add(result.frame_bytes);
        intermediate_points = intermediate_points
            .saturating_add(result.intermediate_points)
            .saturating_add(result.points);
        enforce_intermediate_work(intermediate_points, limits)?;
        let IntermediateValue::Scalar(points) = decode_prometheus_intermediate(
            &result.body,
            PromValueType::Scalar,
            instant,
            limits,
            cancelled,
        )?
        else {
            unreachable!("histogram_quantiles phi type was checked while lowering")
        };
        let label = metricsql_phi_label(points.first().map_or(f64::NAN, |point| point.1));
        quantiles.push((label, points.into_iter().collect::<BTreeMap<_, _>>()));
    }

    let bucket_type = histogram.inner.value_type();
    let buckets = execute_prometheus(
        conn,
        features,
        &histogram.inner,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    frame_bytes = frame_bytes.saturating_add(buckets.frame_bytes);
    intermediate_points = intermediate_points
        .saturating_add(buckets.intermediate_points)
        .saturating_add(buckets.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let series = match decode_prometheus_intermediate(
        &buckets.body,
        bucket_type,
        instant,
        limits,
        cancelled,
    )? {
        IntermediateValue::Scalar(points) => vec![IntermediateSeries {
            labels: BTreeMap::new(),
            points,
        }],
        IntermediateValue::Vector(series) => series,
    };
    let series =
        metricsql_vmrange_buckets_to_le(series, &mut intermediate_points, limits, cancelled)?;
    let mut groups: BTreeMap<BTreeMap<String, String>, BTreeMap<i64, Vec<MetricsHistogramBucket>>> =
        BTreeMap::new();
    for mut item in series {
        check_cancelled(cancelled)?;
        let Some(label) = item.labels.get("le") else {
            continue;
        };
        let Ok(upper_bound) = label.parse::<f64>() else {
            continue;
        };
        item.labels.remove("__name__");
        item.labels.remove("le");
        let group = groups.entry(item.labels).or_default();
        for (timestamp, count) in item.points {
            group
                .entry(timestamp)
                .or_default()
                .push(MetricsHistogramBucket { upper_bound, count });
        }
    }

    let mut output = Vec::with_capacity(groups.len().saturating_mul(quantiles.len()));
    let mut result_points = 0_u64;
    let mut retained_label_bytes = 0_usize;
    for (label, values) in quantiles {
        for (labels, steps) in &groups {
            check_cancelled(cancelled)?;
            let mut result_labels = labels.clone();
            result_labels.remove(&histogram.destination);
            result_labels.insert(histogram.destination.clone(), label.clone());
            let mut points = Vec::with_capacity(steps.len());
            for (timestamp, buckets) in steps {
                check_cancelled(cancelled)?;
                let quantile = values.get(timestamp).copied().ok_or_else(|| {
                    "histogram_quantiles phi is missing an evaluation timestamp".to_string()
                })?;
                let value = metricsql_bucket_quantile(
                    quantile,
                    buckets.clone(),
                    &mut intermediate_points,
                    limits,
                    cancelled,
                )?;
                if !value.is_nan() {
                    admit_prometheus_point(result_points, limits)?;
                    result_points = result_points.saturating_add(1);
                    intermediate_points = intermediate_points.saturating_add(1);
                    enforce_intermediate_work(intermediate_points, limits)?;
                    points.push((*timestamp, value));
                }
            }
            if !points.is_empty() {
                charge_metricsql_labels(&mut retained_label_bytes, &result_labels, limits)?;
                output.push(IntermediateSeries {
                    labels: result_labels,
                    points,
                });
            }
        }
    }
    let output = normalize_prometheus_vector(output, cancelled).map_err(|error| {
        if error.contains("same labelset") {
            "duplicate output timeseries: histogram_quantiles label transformation".to_string()
        } else {
            error
        }
    })?;
    encode_prometheus_intermediate(
        IntermediateValue::Vector(output),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_union(
    conn: &Connection,
    features: QueryFeatures,
    union: &UnionPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    let mut frame_bytes = 0_usize;
    let mut intermediate_points = 0_u64;
    let mut output = Vec::new();
    let mut labels_seen = BTreeSet::new();
    let mut retained_label_bytes = 0_usize;
    for input in &union.inputs {
        check_cancelled(cancelled)?;
        let input_type = input.value_type();
        let child = execute_prometheus(
            conn,
            features,
            input,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        )?;
        frame_bytes = frame_bytes.saturating_add(child.frame_bytes);
        intermediate_points = intermediate_points
            .saturating_add(child.intermediate_points)
            .saturating_add(child.points);
        enforce_intermediate_work(intermediate_points, limits)?;
        let series = into_series(decode_prometheus_intermediate(
            &child.body,
            input_type,
            instant,
            limits,
            cancelled,
        )?);
        for series in series {
            check_cancelled(cancelled)?;
            if labels_seen.insert(series.labels.clone()) {
                charge_metricsql_labels(&mut retained_label_bytes, &series.labels, limits)?;
                output.push(series);
            } else if input_type == PromValueType::Scalar {
                return Err("duplicate output timeseries: {}".into());
            }
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(output),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_alias(
    conn: &Connection,
    features: QueryFeatures,
    alias: &AliasPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    if alias.name.len() > limits.max_response_bytes {
        return Err(prometheus_response_limit_error(limits));
    }
    let input_type = alias.inner.value_type();
    let child = execute_prometheus(
        conn,
        features,
        &alias.inner,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    let intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let mut series = into_series(decode_prometheus_intermediate(
        &child.body,
        input_type,
        instant,
        limits,
        cancelled,
    )?);
    let mut labels_seen = BTreeSet::new();
    let mut generated_label_bytes = 0_usize;
    for item in &mut series {
        check_cancelled(cancelled)?;
        if alias.name.is_empty() {
            item.labels.remove("__name__");
        } else {
            generated_label_bytes = generated_label_bytes
                .checked_add("__name__".len())
                .and_then(|bytes| bytes.checked_add(alias.name.len()))
                .filter(|bytes| *bytes <= limits.max_response_bytes)
                .ok_or_else(|| prometheus_response_limit_error(limits))?;
            item.labels.insert("__name__".into(), alias.name.clone());
        }
        if !labels_seen.insert(item.labels.clone()) {
            return Err("duplicate output timeseries: aliased labelset".into());
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        child.frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_labels(
    conn: &Connection,
    features: QueryFeatures,
    plan: &LabelPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    if let LabelOperation::Set(pairs) = &plan.operation {
        let minimum_generated_bytes = pairs
            .iter()
            .filter(|(_, value)| !value.is_empty())
            .try_fold(0_usize, |bytes, (name, value)| {
                bytes
                    .checked_add(name.len())
                    .and_then(|bytes| bytes.checked_add(value.len()))
            })
            .filter(|bytes| *bytes <= limits.max_response_bytes)
            .ok_or_else(|| prometheus_response_limit_error(limits))?;
        debug_assert!(minimum_generated_bytes <= limits.max_response_bytes);
    }
    let input_type = plan.inner.value_type();
    let child = execute_prometheus(
        conn,
        features,
        &plan.inner,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    let intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let mut series = into_series(decode_prometheus_intermediate(
        &child.body,
        input_type,
        instant,
        limits,
        cancelled,
    )?);
    let mut labels_seen = BTreeSet::new();
    let mut generated_label_bytes = 0_usize;
    for item in &mut series {
        check_cancelled(cancelled)?;
        match &plan.operation {
            LabelOperation::Set(pairs) => {
                for (name, value) in pairs {
                    check_cancelled(cancelled)?;
                    if value.is_empty() {
                        item.labels.remove(name);
                    } else {
                        generated_label_bytes = generated_label_bytes
                            .checked_add(name.len())
                            .and_then(|bytes| bytes.checked_add(value.len()))
                            .filter(|bytes| *bytes <= limits.max_response_bytes)
                            .ok_or_else(|| prometheus_response_limit_error(limits))?;
                        item.labels.insert(name.clone(), value.clone());
                    }
                }
            }
            LabelOperation::Del(labels) => {
                for name in labels {
                    check_cancelled(cancelled)?;
                    item.labels.remove(name);
                }
            }
        }
        if !labels_seen.insert(item.labels.clone()) {
            return Err("duplicate output timeseries: label transformation".into());
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        child.frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

fn charge_metricsql_labels(
    total: &mut usize,
    labels: &BTreeMap<String, String>,
    limits: PromQueryLimits,
) -> Result<(), String> {
    for (name, value) in labels {
        *total = total
            .checked_add(name.len())
            .and_then(|bytes| bytes.checked_add(value.len()))
            .filter(|bytes| *bytes <= limits.max_response_bytes)
            .ok_or_else(|| prometheus_response_limit_error(limits))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_binary(
    conn: &Connection,
    features: QueryFeatures,
    binary: &BinaryPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    let lhs_type = binary.lhs.value_type();
    let rhs_type = binary.rhs.value_type();
    let mut candidates = None;
    let lhs = if binary.op == BinaryOp::Default {
        match execute_comparison_with_candidates(
            conn,
            features,
            &binary.lhs,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        )? {
            Some((output, comparison_candidates)) => {
                candidates = Some(comparison_candidates);
                output
            }
            None => execute_prometheus(
                conn,
                features,
                &binary.lhs,
                start,
                stop,
                step,
                instant,
                query_start,
                query_end,
                limits,
                annotations,
                cancelled,
            )?,
        }
    } else {
        execute_prometheus(
            conn,
            features,
            &binary.lhs,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        )?
    };
    check_cancelled(cancelled)?;
    let rhs = execute_prometheus(
        conn,
        features,
        &binary.rhs,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    let mut intermediate_points = lhs
        .intermediate_points
        .saturating_add(lhs.points)
        .saturating_add(rhs.intermediate_points)
        .saturating_add(rhs.points);
    let frame_bytes = lhs.frame_bytes.saturating_add(rhs.frame_bytes);
    let mut lhs = into_series(decode_prometheus_intermediate(
        &lhs.body, lhs_type, instant, limits, cancelled,
    )?);
    let rhs = into_series(decode_prometheus_intermediate(
        &rhs.body, rhs_type, instant, limits, cancelled,
    )?);
    if let Some(candidates) = candidates {
        intermediate_points = intermediate_points.saturating_add(candidates.work_points);
        lhs = merge_comparison_candidates(lhs, candidates.series, cancelled)?;
    }
    enforce_intermediate_work(intermediate_points, limits)?;
    let output = apply_binary(binary, lhs, rhs, keep_metric_names, cancelled)?;
    encode_prometheus_intermediate(
        IntermediateValue::Vector(output),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

struct CandidateSeries {
    series: Vec<IntermediateSeries>,
    work_points: u64,
}

#[allow(clippy::too_many_arguments)]
fn execute_comparison_with_candidates(
    conn: &Connection,
    features: QueryFeatures,
    plan: &PromPlan,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<Option<(ReadOutput, CandidateSeries)>, String> {
    let PromPlan::Binary(comparison) = plan else {
        return Ok(None);
    };
    if comparison.return_bool || comparison.op.is_arithmetic() || comparison.op.is_set() {
        return Ok(None);
    }
    let lhs_type = comparison.lhs.value_type();
    let rhs_type = comparison.rhs.value_type();
    let lhs_output = execute_prometheus(
        conn,
        features,
        &comparison.lhs,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    check_cancelled(cancelled)?;
    let rhs_output = execute_prometheus(
        conn,
        features,
        &comparison.rhs,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    let intermediate_points = lhs_output
        .intermediate_points
        .saturating_add(lhs_output.points)
        .saturating_add(rhs_output.intermediate_points)
        .saturating_add(rhs_output.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let frame_bytes = lhs_output
        .frame_bytes
        .saturating_add(rhs_output.frame_bytes);
    let lhs =
        decode_prometheus_intermediate(&lhs_output.body, lhs_type, instant, limits, cancelled)?;
    let rhs =
        decode_prometheus_intermediate(&rhs_output.body, rhs_type, instant, limits, cancelled)?;
    let series = match (&lhs, &rhs) {
        (IntermediateValue::Vector(series), IntermediateValue::Scalar(_))
        | (IntermediateValue::Scalar(_), IntermediateValue::Vector(series)) => series
            .iter()
            .map(|series| IntermediateSeries {
                labels: series.labels.clone(),
                points: Vec::new(),
            })
            .collect(),
        (IntermediateValue::Vector(lhs), IntermediateValue::Vector(rhs)) => {
            vector_comparison_candidates(comparison, lhs, rhs, cancelled)?
        }
        _ => Vec::new(),
    };
    let work_points = series
        .iter()
        .map(|series| series.points.len().max(1) as u64)
        .sum();
    let value = apply_prometheus_binary(
        comparison.op,
        comparison.return_bool,
        &comparison.matching,
        &comparison.cardinality,
        lhs,
        rhs,
        false,
        cancelled,
    )?;
    let output = encode_prometheus_intermediate(
        value,
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )?;
    Ok(Some((
        output,
        CandidateSeries {
            series,
            work_points,
        },
    )))
}

fn vector_comparison_candidates(
    comparison: &PromBinaryPlan,
    lhs: &[IntermediateSeries],
    rhs: &[IntermediateSeries],
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let lhs_keys: Vec<_> = lhs
        .iter()
        .map(|series| comparison.matching.key(&series.labels, false))
        .collect();
    let rhs_keys: Vec<_> = rhs
        .iter()
        .map(|series| comparison.matching.key(&series.labels, false))
        .collect();
    let mut lhs_groups: BTreeMap<&PromMatchingKey, Vec<usize>> = BTreeMap::new();
    for (index, key) in lhs_keys.iter().enumerate() {
        check_cancelled(cancelled)?;
        lhs_groups.entry(key).or_default().push(index);
    }
    let mut rhs_groups: BTreeMap<&PromMatchingKey, Vec<usize>> = BTreeMap::new();
    for (index, key) in rhs_keys.iter().enumerate() {
        check_cancelled(cancelled)?;
        rhs_groups.entry(key).or_default().push(index);
    }
    let mut output = BTreeMap::new();
    for (key, lhs_group) in lhs_groups {
        check_cancelled(cancelled)?;
        let Some(rhs_group) = rhs_groups.get(key) else {
            continue;
        };
        let matches: Vec<(usize, usize)> = match &comparison.cardinality {
            PromVectorCardinality::OneToOne => {
                if lhs_group.len() != 1 || rhs_group.len() != 1 {
                    return Err(duplicate_matching_error(key));
                }
                vec![(lhs_group[0], rhs_group[0])]
            }
            PromVectorCardinality::ManyToOne(_) => {
                if rhs_group.len() != 1 {
                    return Err(duplicate_matching_error(key));
                }
                lhs_group
                    .iter()
                    .map(|lhs_index| (*lhs_index, rhs_group[0]))
                    .collect()
            }
            PromVectorCardinality::OneToMany(_) => {
                if lhs_group.len() != 1 {
                    return Err(duplicate_matching_error(key));
                }
                rhs_group
                    .iter()
                    .map(|rhs_index| (lhs_group[0], *rhs_index))
                    .collect()
            }
            PromVectorCardinality::ManyToMany => {
                return Err("comparison operators do not allow many-to-many matching".into())
            }
        };
        for (lhs_index, rhs_index) in matches {
            let (base_labels, one_labels) = match comparison.cardinality {
                PromVectorCardinality::OneToMany(_) => {
                    (&rhs[rhs_index].labels, &lhs[lhs_index].labels)
                }
                _ => (&lhs[lhs_index].labels, &rhs[rhs_index].labels),
            };
            let labels = vector_result_labels(
                base_labels,
                one_labels,
                comparison.op,
                false,
                &comparison.matching,
                &comparison.cardinality,
                false,
            );
            output.entry(labels).or_insert_with(Vec::new);
        }
    }
    Ok(output
        .into_iter()
        .map(|(labels, points)| IntermediateSeries { labels, points })
        .collect())
}

fn merge_comparison_candidates(
    filtered: Vec<IntermediateSeries>,
    candidates: Vec<IntermediateSeries>,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let mut filtered: BTreeMap<_, _> = filtered
        .into_iter()
        .map(|series| (series.labels.clone(), series.points))
        .collect();
    let mut output = Vec::with_capacity(candidates.len().saturating_add(filtered.len()));
    for mut candidate in candidates {
        check_cancelled(cancelled)?;
        candidate.points = filtered.remove(&candidate.labels).unwrap_or_default();
        output.push(candidate);
    }
    output.extend(
        filtered
            .into_iter()
            .map(|(labels, points)| IntermediateSeries { labels, points }),
    );
    Ok(output)
}

fn into_series(value: IntermediateValue) -> Vec<IntermediateSeries> {
    match value {
        IntermediateValue::Scalar(points) => vec![IntermediateSeries {
            labels: BTreeMap::new(),
            points,
        }],
        IntermediateValue::Vector(series) => series,
    }
}

fn apply_binary(
    binary: &BinaryPlan,
    lhs: Vec<IntermediateSeries>,
    rhs: Vec<IntermediateSeries>,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    if binary.op == BinaryOp::Default && lhs.is_empty() {
        return normalize_prometheus_vector(strip_nan_points(rhs), cancelled);
    }

    let scalar_rhs = (rhs.len() == 1 && rhs[0].labels.is_empty()).then(|| {
        rhs[0]
            .points
            .iter()
            .filter(|(_, value)| !value.is_nan())
            .copied()
            .collect::<BTreeMap<_, _>>()
    });
    let mut right_by_key: BTreeMap<PromMatchingKey, BTreeMap<i64, f64>> = BTreeMap::new();
    for series in &rhs {
        check_cancelled(cancelled)?;
        let key = metricsql_matching_key(&binary.matching, &series.labels, keep_metric_names);
        let values = right_by_key.entry(key).or_default();
        for (timestamp, value) in &series.points {
            if !value.is_nan() {
                values.entry(*timestamp).or_insert(*value);
            }
        }
    }

    let mut output = Vec::with_capacity(lhs.len());
    for mut series in lhs {
        check_cancelled(cancelled)?;
        let key = metricsql_matching_key(&binary.matching, &series.labels, keep_metric_names);
        let right = right_by_key.get(&key).or(scalar_rhs.as_ref());
        let mut points: BTreeMap<i64, f64> = series
            .points
            .drain(..)
            .filter(|(_, value)| !value.is_nan())
            .collect();
        match binary.op {
            BinaryOp::Default => {
                if let Some(right) = right {
                    for (timestamp, value) in right {
                        points.entry(*timestamp).or_insert(*value);
                    }
                }
            }
            BinaryOp::If => {
                let Some(right) = right else {
                    continue;
                };
                points.retain(|timestamp, _| right.contains_key(timestamp));
            }
            BinaryOp::IfNot => {
                if let Some(right) = right {
                    points.retain(|timestamp, _| !right.contains_key(timestamp));
                }
            }
        }
        if !points.is_empty() {
            series.points = points.into_iter().collect();
            output.push(series);
        }
    }
    normalize_prometheus_vector(output, cancelled)
}

fn metricsql_matching_key(
    matching: &PromVectorMatching,
    labels: &BTreeMap<String, String>,
    keep_metric_names: bool,
) -> PromMatchingKey {
    matching.key(labels, keep_metric_names)
}

fn strip_nan_points(mut series: Vec<IntermediateSeries>) -> Vec<IntermediateSeries> {
    for item in &mut series {
        item.points.retain(|(_, value)| !value.is_nan());
    }
    series
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Offset, `@` and label filters after a MetricsQL call were dropped and
    /// the query answered for now and every series (#171). They are refused;
    /// inside the argument they still work.
    #[test]
    fn modifiers_after_a_metricsql_call_are_refused_not_dropped() {
        for query in [
            "rate(req_total[5m]) @ 1000",
            "rate(req_total) offset 5m",
            r#"label_set(gauge, "a", "b"){x="y"}"#,
        ] {
            let error = lower(query, 300_000, 60_000).unwrap_err();
            assert!(error.contains("MetricsQL function"), "{query}: {error}");
        }
        for query in ["rate(req_total[5m] @ 1000)", "rate(req_total offset 5m)"] {
            if let Err(error) = lower(query, 300_000, 60_000) {
                panic!("{query}: {error}");
            }
        }
    }

    /// The prefix aggregation form takes a parenthesized MetricsQL argument;
    /// these all failed with "invalid promql query" (#170).
    #[test]
    fn prefix_aggregations_take_metricsql_arguments() {
        for query in [
            "sum by (job) (rate(req_total[5m]))",
            "histogram_quantile(0.9, sum by (le) (rate(x[5m])))",
            "sum without (instance) (increase(x[1h]))",
            "topk by (job) (1, rate(x[5m]))",
            "sum by (job) (rate(req_total))",
            "sum by (job) ((a, b))",
        ] {
            if let Err(error) = lower(query, 300_000, 60_000) {
                panic!("{query}: {error}");
            }
        }
    }

    /// See the PromQL test: a NaN bound is an invalid histogram (#161).
    #[test]
    fn a_nan_bucket_bound_is_an_invalid_histogram_not_a_panic() {
        let mut buckets: Vec<MetricsHistogramBucket> = (0..30)
            .map(|index| MetricsHistogramBucket {
                upper_bound: f64::from(index),
                count: f64::from(index),
            })
            .collect();
        buckets.push(MetricsHistogramBucket {
            upper_bound: f64::NAN,
            count: 30.0,
        });
        buckets.reverse();
        let mut work = 0;
        let value = metricsql_bucket_quantile(
            0.5,
            buckets,
            &mut work,
            PromQueryLimits::default(),
            &AtomicBool::new(false),
        )
        .unwrap();
        assert!(value.is_nan());
    }

    #[test]
    fn keep_metric_names_applies_before_an_operator_and_raw_strings_take_no_escapes() {
        // #197: the modifier anywhere after a call, not only at the end;
        // backtick strings without escape processing.
        for query in [
            "rate(req_total) keep_metric_names + 1",
            "abs(x) keep_metric_names * 2",
            "1 + abs(x) keep_metric_names",
            "(abs(x)) keep_metric_names > 0",
            "gauge{instance=~`a\\d*`}",
            "rate(gauge{instance=~`a\\d*`}[1m]) keep_metric_names + 1",
        ] {
            assert!(lower(query, 300_000, 60_000).is_ok(), "{query}");
        }
    }

    #[test]
    fn custom_binary_precedence_and_matching_are_separate_from_promql() {
        let plan = lower("(cpu > 2) default on(host) sparse + 1", 300_000, 10_000)
            .expect("MetricsQL plan");
        let PromPlan::MetricsBinary(binary) = plan else {
            panic!("MetricsQL binary plan expected")
        };
        assert_eq!(binary.op, BinaryOp::Default);
        assert!(matches!(binary.matching, PromVectorMatching::On(_)));
        assert!(matches!(*binary.lhs, PromPlan::Binary(_)));
        assert!(matches!(*binary.rhs, PromPlan::Binary(_)));
    }

    #[test]
    fn custom_binary_can_be_nested_in_standard_promql() {
        let plan =
            lower("sum((cpu > 2) default 0)", 300_000, 10_000).expect("nested MetricsQL plan");
        let PromPlan::Aggregate(aggregate) = plan else {
            panic!("aggregate expected")
        };
        assert!(matches!(*aggregate.inner, PromPlan::MetricsBinary(_)));
    }

    #[test]
    fn keywords_in_labels_strings_and_metric_names_are_not_operators() {
        assert!(matches!(
            lower(r#"default_metric{word="ifnot default"}"#, 300_000, 10_000).unwrap(),
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Default,
                ..
            })
        ));
        assert!(lower("if + 1", 300_000, 10_000).is_ok());
    }

    #[test]
    fn keep_metric_names_wraps_functions_and_binary_operators() {
        let transform = lower("abs(cpu) keep_metric_names", 300_000, 10_000).unwrap();
        assert!(matches!(
            transform,
            PromPlan::KeepMetricNames(inner) if matches!(*inner, PromPlan::Function(_))
        ));

        let binary = lower("(cpu / 10) keep_metric_names", 300_000, 10_000).unwrap();
        assert!(matches!(
            binary,
            PromPlan::KeepMetricNames(inner) if matches!(*inner, PromPlan::Binary(_))
        ));

        let nested = lower(
            "sum(abs({__name__=~\"cpu|memory\"}) keep_metric_names)",
            300_000,
            10_000,
        )
        .unwrap();
        let PromPlan::Aggregate(aggregate) = nested else {
            panic!("aggregate expected")
        };
        assert!(matches!(*aggregate.inner, PromPlan::KeepMetricNames(_)));
    }

    #[test]
    fn keep_metric_names_rejects_non_function_targets_and_repetition() {
        for query in [
            "cpu keep_metric_names",
            "sum(cpu) keep_metric_names",
            "-cpu keep_metric_names",
            "abs(cpu) keep_metric_names keep_metric_names",
        ] {
            let error = lower(query, 300_000, 10_000).unwrap_err();
            assert!(
                error.contains("function or binary operator"),
                "{query}: {error}"
            );
        }
        assert!(matches!(
            lower(
                r#"abs(keep_metric_names_total{note="keep_metric_names"})"#,
                300_000,
                10_000,
            )
            .unwrap(),
            PromPlan::Function(_)
        ));
    }

    #[test]
    fn union_named_shorthand_nested_and_trailing_forms_lower_separately() {
        for query in [
            "union(cpu, memory)",
            "(cpu, memory)",
            "union(cpu, memory,)",
            "(cpu, memory,)",
            "UNION(cpu, memory)",
        ] {
            assert!(matches!(
                lower(query, 300_000, 10_000).unwrap(),
                PromPlan::MetricsUnion(UnionPlan { inputs }) if inputs.len() == 2
            ));
        }
        assert!(matches!(
            lower("union()", 300_000, 10_000).unwrap(),
            PromPlan::MetricsUnion(UnionPlan { inputs }) if inputs.is_empty()
        ));
        assert!(matches!(
            lower("union(cpu)", 300_000, 10_000).unwrap(),
            PromPlan::MetricsUnion(UnionPlan { inputs }) if inputs.len() == 1
        ));
        assert!(matches!(
            lower("(cpu,)", 300_000, 10_000).unwrap(),
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Default,
                ..
            })
        ));
        let nested = lower(
            "sum(union(alias(cpu, \"renamed_cpu\"), alias(memory, \"renamed_memory\")))",
            300_000,
            10_000,
        )
        .unwrap();
        let PromPlan::Aggregate(aggregate) = nested else {
            panic!("aggregate expected")
        };
        let PromPlan::MetricsUnion(UnionPlan { inputs }) = *aggregate.inner else {
            panic!("nested union expected")
        };
        assert!(inputs
            .iter()
            .all(|input| matches!(input, PromPlan::MetricsAlias(_))));
    }

    #[test]
    fn alias_lowers_name_and_rejects_invalid_arguments() {
        let plan = lower("alias(cpu, \"renamed\")", 300_000, 10_000).unwrap();
        assert!(matches!(
            plan,
            PromPlan::MetricsAlias(AliasPlan { name, .. }) if name == "renamed"
        ));
        assert!(matches!(
            lower("alias(cpu, \"renamed\",)", 300_000, 10_000).unwrap(),
            PromPlan::MetricsAlias(AliasPlan { name, .. }) if name == "renamed"
        ));
        for query in [
            "alias(cpu)",
            "alias(cpu, 1)",
            "alias(cpu, \"a\", \"b\")",
            "(cpu,,memory)",
            "ALIAS(cpu, \"renamed\")",
        ] {
            assert!(lower(query, 300_000, 10_000).is_err(), "{query}");
        }
    }

    #[test]
    fn label_manipulation_grammar_matches_metricsql_transform_rules() {
        for query in [
            "label_set(cpu, \"environment\", \"production\", \"host\", \"rewritten\")",
            "label_set(cpu)",
            "label_set(1, \"kind\", \"scalar\")",
            "label_set(cpu, \"host\", \"rewritten\",)",
            "label_del(cpu, \"host\", \"missing\")",
            "label_del(cpu)",
            "LABEL_DEL(LABEL_SET(cpu, \"host\", \"rewritten\"), \"job\")",
            "label_del(label_set(cpu, \"host\", \"rewritten\"), \"job\") keep_metric_names",
            "sum(label_del(label_set(cpu, \"host\", \"rewritten\"), \"job\"))",
        ] {
            assert!(lower(query, 300_000, 10_000).is_ok(), "{query}");
        }
        for query in [
            "label_set(cpu, \"host\")",
            "label_set(cpu, \"host\", 1)",
            "label_del(cpu, 1)",
            "label_set()",
            "label_del()",
        ] {
            assert!(lower(query, 300_000, 10_000).is_err(), "{query}");
        }
    }

    #[test]
    fn default_rollup_and_windowless_rollups_match_metricsql_grammar() {
        for query in [
            "default_rollup(cpu)",
            "default_rollup(cpu[2s])",
            "default_rollup(1)",
            "DEFAULT_ROLLUP(cpu,)",
            "avg_over_time(cpu)",
            "min_over_time(cpu)",
            "max_over_time(cpu)",
            "sum_over_time(cpu)",
            "count_over_time(cpu)",
            "present_over_time(cpu)",
            "stddev_over_time(cpu)",
            "stdvar_over_time(cpu)",
            "FIRST_OVER_TIME(cpu,)",
            "last_over_time(cpu)",
            "rate(cpu)",
            "irate(cpu)",
            "increase(cpu)",
            "delta(cpu)",
            "idelta(cpu)",
            "deriv(cpu)",
            "changes(cpu)",
            "resets(cpu)",
            "timestamp(cpu)",
            "sum(default_rollup(cpu))",
        ] {
            assert!(lower(query, 300_000, 10_000).is_ok(), "{query}");
        }
        for query in [
            "default_rollup()",
            "default_rollup(cpu, 1)",
            "first_over_time()",
            "first_over_time(cpu, 1)",
            "avg_over_time()",
            "avg_over_time(cpu, 1)",
        ] {
            assert!(lower(query, 300_000, 10_000).is_err(), "{query}");
        }
    }

    #[test]
    fn range_aggregates_match_metricsql_grammar() {
        for query in [
            "range_avg(cpu)",
            "range_min(cpu)",
            "range_max(cpu)",
            "range_sum(cpu)",
            "range_avg(1)",
            "range_sum(cpu * 2)",
            "RANGE_MAX(cpu,)",
            "range_avg(cpu) keep_metric_names",
            "sum(range_sum(cpu))",
        ] {
            assert!(lower(query, 300_000, 10_000).is_ok(), "{query}");
        }
        for query in [
            "range_avg()",
            "range_avg(cpu, 1)",
            "range_sum()",
            "range_sum(cpu, 1)",
        ] {
            assert!(lower(query, 300_000, 10_000).is_err(), "{query}");
        }
    }

    #[test]
    fn running_aggregates_match_metricsql_grammar() {
        for query in [
            "running_avg(cpu)",
            "running_min(cpu)",
            "running_max(cpu)",
            "running_sum(cpu)",
            "running_avg(1)",
            "running_sum(cpu * 2)",
            "RUNNING_MAX(cpu,)",
            "running_avg(cpu) keep_metric_names",
            "sum(running_sum(cpu))",
        ] {
            assert!(lower(query, 300_000, 10_000).is_ok(), "{query}");
        }
        for query in [
            "running_avg()",
            "running_avg(cpu, 1)",
            "running_sum()",
            "running_sum(cpu, 1)",
        ] {
            assert!(lower(query, 300_000, 10_000).is_err(), "{query}");
        }
    }

    #[test]
    fn histogram_quantiles_grammar_is_metricsql_only_and_composable() {
        let PromPlan::MetricsHistogramQuantiles(plan) = lower(
            "histogram_quantiles(\"phi\", 0.25, 0.75, cpu)",
            300_000,
            10_000,
        )
        .unwrap() else {
            panic!("MetricsQL histogram-quantiles plan expected")
        };
        assert_eq!(plan.destination, "phi");
        assert_eq!(plan.quantiles.len(), 2);
        assert!(matches!(
            *plan.inner,
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Default,
                ..
            })
        ));
        for query in [
            "HISTOGRAM_QUANTILES(\"phi\", 0.5, cpu,)",
            "sum(histogram_quantiles(\"phi\", 0.5, cpu))",
            "histogram_quantiles(\"phi\", step(), cpu) keep_metric_names",
            "histogram_quantiles(\"phi\", 0.5, 1)",
        ] {
            assert!(lower(query, 300_000, 10_000).is_ok(), "{query}");
        }
        for (query, diagnostic) in [
            (
                "histogram_quantiles(\"phi\", cpu)",
                "unexpected number of args: 2; expecting at least 3 args",
            ),
            ("histogram_quantiles(1, 0.5, cpu)", "cannot obtain dstLabel"),
            ("histogram_quantiles(\"phi\", cpu, cpu)", "cannot parse phi"),
        ] {
            assert!(
                lower(query, 300_000, 10_000)
                    .unwrap_err()
                    .contains(diagnostic),
                "{query}"
            );
        }
    }

    #[test]
    fn histogram_quantiles_pin_victoriametrics_float_and_bucket_rules() {
        for (value, expected) in [
            (0.0, "0"),
            (-0.0, "-0"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (999_999.0, "999999"),
            (1_000_000.0, "1e+06"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "+Inf"),
        ] {
            assert_eq!(metricsql_phi_label(value), expected);
        }

        let cancelled = AtomicBool::new(false);
        let limits = PromQueryLimits::default();
        let evaluate = |quantile, buckets: &[(f64, f64)]| {
            let mut work = 0;
            metricsql_bucket_quantile(
                quantile,
                buckets
                    .iter()
                    .map(|(upper_bound, count)| MetricsHistogramBucket {
                        upper_bound: *upper_bound,
                        count: *count,
                    })
                    .collect(),
                &mut work,
                limits,
                &cancelled,
            )
            .unwrap()
        };
        assert_eq!(evaluate(0.5, &[(1.0, 10.0), (2.0, 20.0)]), 1.0);
        assert_eq!(
            evaluate(0.25, &[(-5.0, 2.0), (-1.0, 4.0), (f64::INFINITY, 4.0)]),
            -2.5
        );
        assert_eq!(
            evaluate(0.25, &[(1.0, f64::NAN), (2.0, 10.0), (f64::INFINITY, 20.0)]),
            1.5
        );
        assert_eq!(
            evaluate(
                0.5,
                &[(1.0, 3.0), (1.0, 4.0), (2.0, 10.0), (f64::INFINITY, 10.0)]
            ),
            5.0 / 7.0
        );
        assert!(evaluate(f64::NAN, &[(1.0, 1.0)]).is_nan());
    }

    #[test]
    fn query_context_functions_use_only_the_metricsql_request_context() {
        assert!(matches!(
            lower_with_context("start()", 300_000, 1_500, -500, 4_000).unwrap(),
            PromPlan::Scalar(value) if value == -0.5
        ));
        assert!(matches!(
            lower_with_context("end()", 300_000, 1_500, -500, 4_000).unwrap(),
            PromPlan::Scalar(value) if value == 4.0
        ));
        assert!(matches!(
            lower_with_context("step()", 300_000, 1_500, -500, 4_000).unwrap(),
            PromPlan::Scalar(value) if value == 1.5
        ));
        assert!(matches!(
            lower_with_context("START() - start()", 300_000, 1_500, -500, 4_000).unwrap(),
            PromPlan::Binary(_)
        ));

        assert_eq!(
            rewrite_query_context_functions(
                "time() @ start() + START() + step() # end()\n + end() + label_set(vector(0), \"note\", \"start()\")",
                1_000_000,
                1_004_000,
                2_000,
            )
            .unwrap(),
            "time() @ start() + 1000 + 2 # end()\n + 1004 + label_set(vector(0), \"note\", \"start()\")"
        );
        assert_eq!(
            rewrite_query_context_functions("start # request boundary\n ()", 1_500, 4_000, 2_000)
                .unwrap(),
            "1.5"
        );

        let PromPlan::MetricsDynamicRollup(at_start) =
            lower("cpu @ start()", 300_000, 2_000).unwrap()
        else {
            panic!("implicit selector rollup expected")
        };
        assert_eq!(at_start.selector.timing.at, Some(SelectorAt::Start));
        let PromPlan::MetricsDynamicRollup(parenthesized_at) =
            lower_with_context("cpu @ (start())", 300_000, 2_000, 1_000, 4_000).unwrap()
        else {
            panic!("parenthesized anchor rollup expected")
        };
        assert_eq!(
            parenthesized_at.selector.timing.at,
            Some(SelectorAt::Timestamp(1_000))
        );

        assert_eq!(
            lower("start(1)", 300_000, 2_000).unwrap_err(),
            "unexpected number of args; got 1; want 0"
        );
        assert_eq!(
            lower("end(1)", 300_000, 2_000).unwrap_err(),
            "unexpected number of args; got 1; want 0"
        );
        assert_eq!(
            lower("step(1)", 300_000, 2_000).unwrap_err(),
            "unexpected number of args; got 1; want 0"
        );
        assert_eq!(
            lower("start_timestamp()", 300_000, 2_000).unwrap_err(),
            "unsupported function \"start_timestamp\""
        );
        assert_eq!(
            lower("range()", 300_000, 2_000).unwrap_err(),
            "unsupported function \"range\""
        );
    }

    #[test]
    fn remaining_metricsql_catalog_fails_with_stable_explicit_diagnostics() {
        for (query, construct) in [
            (r#"label_keep(cpu, "host")"#, "label_keep"),
            (r#"label_map(cpu, "zone", "east", "primary")"#, "label_map"),
            (r#"quantiles("phi", 0.5, 0.9, cpu)"#, "quantiles"),
            ("distinct(cpu)", "distinct"),
            ("increase_pure(cpu[5m])", "increase_pure"),
            ("remove_resets(cpu)", "remove_resets"),
            ("interpolate(cpu)", "interpolate"),
            ("keep_last_value(cpu)", "keep_last_value"),
            ("keep_next_value(cpu)", "keep_next_value"),
            ("drop_common_labels(cpu)", "drop_common_labels"),
            ("rate_over_sum(cpu[5m])", "rate_over_sum"),
            ("with (x = cpu) x", "with"),
        ] {
            assert_eq!(
                lower(query, 300_000, 2_000).unwrap_err(),
                format!(
                    "1:1: MetricsQL construct \"{construct}\" is deferred; it requires an individual compatibility row with pinned VictoriaMetrics semantics"
                ),
                "{query}"
            );
        }

        assert_eq!(
            lower("sum(cpu) +\n  LABEL_KEEP(cpu, \"host\")", 300_000, 2_000).unwrap_err(),
            "2:3: MetricsQL construct \"label_keep\" is deferred; it requires an individual compatibility row with pinned VictoriaMetrics semantics"
        );
        assert!(lower(
            r#"label_set(vector(1), "note", "label_keep(cpu) and with (x=1) x") # interpolate(cpu)"#,
            300_000,
            2_000,
        )
        .is_ok());
        assert_eq!(
            first_deferred_metricsql_construct(
                r#""label_keep(cpu)" 'with (x=1) x' `interpolate(cpu)` # rate_over_sum(cpu[5m])"#,
            ),
            None
        );
    }

    #[test]
    fn step_relative_durations_use_the_request_step_only_in_metricsql() {
        for (query, step) in [
            ("count_over_time(cpu[5i])", 1_000),
            (
                "max_over_time(vector(time())[5i:1i]) - min_over_time(vector(time())[5i:1i])",
                2_000,
            ),
            ("count_over_time(vector(time())[0i:1i])", 1_000),
            ("cpu offset 5i", 1_500),
            ("cpu offset -1i", 2_000),
            ("cpu offset -1i-1s", 2_000),
            ("cpu offset -0i", 2_000),
            ("count_over_time(cpu[1.5i])", 2_000),
            ("count_over_time(cpu[2i-500ms])", 1_000),
            ("count_over_time(cpu[5I])", 1_000),
            ("cpu offset 1i1s", 2_000),
        ] {
            if let Err(error) = lower(query, 300_000, step) {
                panic!("{query}: {error}");
            }
        }

        // An explicit window is a MetricsQL rollup with that window (#195).
        let PromPlan::MetricsDynamicRollup(direct) =
            lower("count_over_time(cpu[5i])", 300_000, 2_000).unwrap()
        else {
            panic!("fixed-window rollup expected")
        };
        assert_eq!(direct.window, Some(10_000));

        let PromPlan::RangeReduction(zero) =
            lower("count_over_time(vector(time())[0i:1i])", 300_000, 1_500).unwrap()
        else {
            panic!("subquery range reduction expected")
        };
        assert!(matches!(
            zero.input,
            PromRangeInput::Subquery(SubqueryPlan {
                window: 0,
                resolution: Some(1_500),
                ..
            })
        ));
        assert!(matches!(
            zero.metricsql_dynamic,
            Some(DynamicSubqueryRollupPlan {
                op: DynamicRollupOp::Count,
                ..
            })
        ));

        assert!(matches!(
            lower("rate(cpu[0i])", 300_000, 2_000).unwrap(),
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Rate,
                ..
            })
        ));
        assert!(matches!(
            lower("default_rollup(cpu[0i])", 300_000, 2_000).unwrap(),
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Default,
                ..
            })
        ));
        let PromPlan::RangeReduction(adaptive_subquery) =
            lower("rate(cpu[0i:1i])", 300_000, 2_000).unwrap()
        else {
            panic!("adaptive subquery range reduction expected")
        };
        assert!(matches!(
            adaptive_subquery.input,
            PromRangeInput::Subquery(SubqueryPlan {
                window: 0,
                resolution: Some(2_000),
                ..
            })
        ));
        assert!(matches!(
            adaptive_subquery.metricsql_dynamic,
            Some(DynamicSubqueryRollupPlan {
                op: DynamicRollupOp::Rate,
                ..
            })
        ));

        let PromPlan::MetricsDynamicRollup(offset) =
            lower("cpu offset 5i", 300_000, 1_500).unwrap()
        else {
            panic!("implicit MetricsQL rollup expected")
        };
        assert_eq!(offset.selector.timing.offset_ms, 7_500);
        let PromPlan::MetricsDynamicRollup(negative) =
            lower("cpu offset -1i", 300_000, 2_000).unwrap()
        else {
            panic!("negative-offset rollup expected")
        };
        assert_eq!(negative.selector.timing.offset_ms, -2_000);
        let PromPlan::MetricsDynamicRollup(compound_negative) =
            lower("cpu offset -1i-1s", 300_000, 2_000).unwrap()
        else {
            panic!("compound negative-offset rollup expected")
        };
        assert_eq!(compound_negative.selector.timing.offset_ms, -3_000);
        let PromPlan::MetricsDynamicRollup(zero_offset) =
            lower("cpu offset -0i", 300_000, 2_000).unwrap()
        else {
            panic!("zero-offset rollup expected")
        };
        assert_eq!(zero_offset.selector.timing.offset_ms, 0);

        let collision = lower(
            "count_over_time(cpu[0i]) + count_over_time(cpu[4294967295ms])",
            300_000,
            2_000,
        )
        .unwrap();
        let PromPlan::Binary(collision) = collision else {
            panic!("collision-check binary expected")
        };
        assert!(matches!(
            *collision.lhs,
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                op: DynamicRollupOp::Count,
                ..
            })
        ));
        assert!(matches!(
            *collision.rhs,
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                window: Some(4_294_967_295),
                ..
            })
        ));

        assert_eq!(
            metricsql_step_duration_value("0.5i500ms", 1_001).unwrap(),
            Some(1_000)
        );
        assert_eq!(
            metricsql_step_duration_value("2i-500ms", 1_000).unwrap(),
            Some(1_500)
        );
        assert_eq!(
            metricsql_step_duration_value("-1i-1s", 2_000).unwrap(),
            Some(-3_000)
        );
        assert_eq!(
            metricsql_step_duration_value("999999999999999999999999999999i", 2_000).unwrap(),
            Some(i64::MAX)
        );
        assert_eq!(
            metricsql_step_duration_value("-999999999999999999999999999999i", 2_000).unwrap(),
            Some(i64::MIN)
        );
        let PromPlan::MetricsDynamicRollup(saturated_positive) = lower(
            "count_over_time(cpu[999999999999999999999999999999i])",
            300_000,
            2_000,
        )
        .unwrap() else {
            panic!("saturated positive-window rollup expected")
        };
        assert_eq!(saturated_positive.window, Some(i64::MAX));
        let PromPlan::MetricsDynamicRollup(saturated_negative) = lower(
            "cpu offset -999999999999999999999999999999i",
            300_000,
            2_000,
        )
        .unwrap() else {
            panic!("saturated negative-offset rollup expected")
        };
        assert_eq!(saturated_negative.selector.timing.offset_ms, i64::MIN);
        let PromPlan::Binary(saturation_collision) = lower(
            "count_over_time(cpu[999999999999999999999999999999i]) + count_over_time(cpu[4294967294ms])",
            300_000,
            2_000,
        )
        .unwrap()
        else {
            panic!("saturation collision-check binary expected")
        };
        assert!(matches!(
            *saturation_collision.lhs,
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                window: Some(i64::MAX),
                ..
            })
        ));
        assert!(matches!(
            *saturation_collision.rhs,
            PromPlan::MetricsDynamicRollup(DynamicRollupPlan {
                window: Some(4_294_967_294),
                ..
            })
        ));
        let markers = StepDurationMarkers {
            zero: i64::from(u32::MAX),
            max: i64::from(u32::MAX) - 1,
            min: i64::from(u32::MAX) - 2,
        };
        assert_eq!(
            rewrite_step_relative_durations(r#"cpu{note="5i"}[1.5i] # offset 9i"#, 2_000, markers,)
                .unwrap()
                .query,
            r#"cpu{note="5i"}[3s] # offset 9i"#
        );
        assert_eq!(
            rewrite_step_relative_durations(
                "count_over_time(cpu[ # range comment\n 2i]) + cpu offset # offset comment\n -1i",
                2_000,
                markers,
            )
            .unwrap()
            .query,
            "count_over_time(cpu[ # range comment\n 4s]) + cpu offset # offset comment\n -2s"
        );
        assert_eq!(
            rewrite_step_relative_durations(
                r#"cpu{note="literal#hash"} offset 1i"#,
                2_000,
                markers,
            )
            .unwrap()
            .query,
            r#"cpu{note="literal#hash"} offset 2s"#
        );
        assert_eq!(
            metricsql_step_duration_value("1i1Ms", 2_000).unwrap(),
            Some(2_001)
        );
        assert!(metricsql_step_duration_value("1i1M", 2_000).is_err());
        assert!(lower("count_over_time(vector(time())[5i:i])", 300_000, 1_000).is_err());
    }
}
