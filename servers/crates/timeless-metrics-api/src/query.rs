use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use regex::{Regex, RegexBuilder};
use rusqlite::{params, Connection, OptionalExtension};

use crate::PromQueryLimits;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_json::{json, Map, Value};

use crate::promql;
use crate::storage::MetricsTable;

mod metricsql;
mod native;
use native::{NativeRequest, RangeSource};

const RESERVED_PARAMS: &[&str] = &[
    "metric",
    "metrics",
    "from",
    "to",
    "start",
    "end",
    "step",
    "aggregate",
    "width",
    "height",
    "label_key",
    "theme",
    "transform",
    "token",
    "forecast",
    "anomalies",
    "sensitivity",
    "horizon",
    "group_by",
    "cross_aggregate",
    "threshold_gt",
    "threshold_lt",
    "limit",
    "query",
    "time",
    "match[]",
    "match",
];

#[derive(Clone, Debug, Default)]
pub struct Params {
    pairs: Vec<(String, String)>,
}

impl Params {
    pub fn parse(query: Option<&str>, body: &[u8]) -> Self {
        let mut pairs = Vec::new();
        if let Some(query) = query {
            pairs.extend(
                form_urlencoded::parse(query.as_bytes())
                    .map(|(key, value)| (key.into_owned(), value.into_owned())),
            );
        }
        if !body.is_empty() {
            pairs.extend(
                form_urlencoded::parse(body)
                    .map(|(key, value)| (key.into_owned(), value.into_owned())),
            );
        }
        Self { pairs }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.pairs
            .iter()
            .rev()
            .find_map(|(candidate, value)| (candidate == key).then_some(value.as_str()))
    }

    pub fn all(&self, keys: &[&str]) -> Vec<String> {
        self.pairs
            .iter()
            .filter(|(key, _)| keys.contains(&key.as_str()))
            .map(|(_, value)| value.clone())
            .collect()
    }

    fn ensure_only(&self, allowed: &[&str]) -> Result<(), String> {
        let unknown = self
            .pairs
            .iter()
            .map(|(key, _)| key.as_str())
            .find(|key| !allowed.contains(key));
        match unknown {
            Some(key) => Err(format!("unsupported query parameter: {key}")),
            None => Ok(()),
        }
    }

    /// The query routes also take, and do not act on, the parameters
    /// Prometheus and VictoriaMetrics clients send: `timeout` (the server's
    /// own deadline applies), `nocache` (nothing is cached), and `limit`
    /// when it is 0 (no limit). A positive `limit` is refused, since
    /// returning more series than asked would mislead (#194).
    fn ensure_prometheus_only(&self, allowed: &[&str]) -> Result<(), String> {
        if let Some(limit) = self.get("limit") {
            if limit.trim() != "0" {
                return Err(format!(
                    "invalid parameter \"limit\": a series limit is not supported on query routes (got {limit:?}; pass 0 or omit it)"
                ));
            }
        }
        let unknown = self
            .pairs
            .iter()
            .map(|(key, _)| key.as_str())
            .filter(|key| !matches!(*key, "timeout" | "nocache" | "limit"))
            .find(|key| !allowed.contains(key));
        match unknown {
            Some(key) => Err(format!(
                "invalid parameter \"{key}\": unsupported query parameter"
            )),
            None => Ok(()),
        }
    }

    fn label_matchers(
        &self,
        extended: bool,
        extra_reserved: &[&str],
    ) -> Result<Vec<Matcher>, String> {
        let mut labels = BTreeMap::new();
        for (key, value) in &self.pairs {
            if RESERVED_PARAMS.contains(&key.as_str()) || extra_reserved.contains(&key.as_str()) {
                continue;
            }
            labels.insert(key.clone(), value.clone());
        }
        labels
            .into_iter()
            .map(|(key, value)| {
                if extended && value.starts_with("=~") {
                    Matcher::new(key, MatcherOp::Regex, value[2..].to_string())
                } else {
                    Matcher::new(key, MatcherOp::Eq, value)
                }
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MatcherOp {
    Eq,
    NotEq,
    Regex,
    NotRegex,
}

#[derive(Clone, Debug)]
pub(crate) struct Matcher {
    key: String,
    op: MatcherOp,
    value: String,
    regex: Option<Regex>,
}

/// Upper bound on user-supplied regular-expression patterns. The regex
/// crate is linear-time (no catastrophic backtracking) and bounds the
/// compiled program, but compile cost itself scales with the pattern;
/// a megabyte-length matcher expression is never a legitimate label
/// filter. Mirrors the LogsQL side's posture.
const MAX_REGEX_PATTERN_BYTES: usize = 1024;

/// Compile a user-supplied pattern, anchored, with the shared budget:
/// a length cap plus a 1 MiB compiled-program limit (the regex crate's
/// default is 10 MiB — generous for an unauthenticated request path).
fn compile_user_regex(pattern: &str, context: &str) -> Result<Regex, String> {
    if pattern.len() > MAX_REGEX_PATTERN_BYTES {
        return Err(format!(
            "{context}: pattern is {} bytes, exceeds the {}-byte limit",
            pattern.len(),
            MAX_REGEX_PATTERN_BYTES
        ));
    }
    RegexBuilder::new(pattern)
        .size_limit(1 << 20)
        .build()
        .map_err(|error| format!("{context}: {error}"))
}

impl Matcher {
    fn new(key: String, op: MatcherOp, value: String) -> Result<Self, String> {
        let regex = if matches!(op, MatcherOp::Regex | MatcherOp::NotRegex) {
            // The pattern must stand on its own before it is anchored:
            // `a)|(b` wrapped is "starts with a or ends with b" (#175).
            compile_user_regex(&value, &format!("invalid regex for {key}"))?;
            Some(compile_user_regex(
                &format!("^(?:{value})$"),
                &format!("invalid regex for {key}"),
            )?)
        } else {
            None
        };
        Ok(Self {
            key,
            op,
            value,
            regex,
        })
    }

    fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        let actual = labels.get(&self.key).map(String::as_str).unwrap_or("");
        self.matches_value(actual)
    }

    fn matches_value(&self, actual: &str) -> bool {
        match self.op {
            MatcherOp::Eq => actual == self.value,
            MatcherOp::NotEq => actual != self.value,
            MatcherOp::Regex => self
                .regex
                .as_ref()
                .is_some_and(|regex| regex.is_match(actual)),
            MatcherOp::NotRegex => self
                .regex
                .as_ref()
                .is_some_and(|regex| !regex.is_match(actual)),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct FilterPlan {
    matchers: Vec<Matcher>,
    pushdown_json: String,
}

impl FilterPlan {
    /// The pushdown JSON: the same filter the catalog and raw readers
    /// push into the extension — safe to reuse for a delete of the same
    /// scope.
    pub(crate) fn pushdown_json(&self) -> &str {
        &self.pushdown_json
    }
}

impl FilterPlan {
    fn new(matchers: Vec<Matcher>) -> Self {
        let mut pushed = HashSet::new();
        let mut object = Map::new();
        for matcher in &matchers {
            if matcher.key == "__name__" || !pushed.insert(matcher.key.clone()) {
                continue;
            }
            let value = match matcher.op {
                MatcherOp::Eq if matcher.value.is_empty() => json!({"re": ""}),
                MatcherOp::Eq => Value::String(matcher.value.clone()),
                MatcherOp::NotEq => json!({"neq": matcher.value}),
                MatcherOp::Regex => json!({"re": matcher.value}),
                MatcherOp::NotRegex => json!({"nre": matcher.value}),
            };
            object.insert(matcher.key.clone(), value);
        }
        Self {
            matchers,
            pushdown_json: Value::Object(object).to_string(),
        }
    }

    fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        self.matchers.iter().all(|matcher| matcher.matches(labels))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Aggregate {
    Avg,
    Min,
    Max,
    Count,
    Sum,
    Last,
    First,
    Rate,
}

impl Aggregate {
    fn parse(value: Option<&str>) -> Result<Self, String> {
        match value {
            None | Some("avg") => Ok(Self::Avg),
            Some("min") => Ok(Self::Min),
            Some("max") => Ok(Self::Max),
            Some("sum") => Ok(Self::Sum),
            Some("count") => Ok(Self::Count),
            Some("last") => Ok(Self::Last),
            Some("first") => Ok(Self::First),
            Some("rate") => Ok(Self::Rate),
            Some(value) => Err(format!("unsupported native aggregate: {value}")),
        }
    }

    fn native_name(self) -> Option<&'static str> {
        match self {
            Self::Avg => Some("avg"),
            Self::Min => Some("min"),
            Self::Max => Some("max"),
            Self::Sum => Some("sum"),
            Self::Count => Some("count"),
            Self::Last | Self::First | Self::Rate => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Selector {
    pub(crate) metric: MetricSelection,
    pub(crate) filter: FilterPlan,
    timing: SelectorTiming,
}

#[derive(Clone, Debug)]
pub(crate) enum MetricSelection {
    Exact(String),
    Regex(Regex),
    Matchers(Vec<Matcher>),
    All,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct SelectorTiming {
    offset_ms: i64,
    at: Option<SelectorAt>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SelectorAt {
    Start,
    End,
    Timestamp(i64),
}

impl SelectorTiming {
    fn lower(
        offset: Option<promql::Offset>,
        at: Option<promql::AtModifier>,
    ) -> Result<Self, String> {
        let offset_ms = match offset {
            None => 0,
            Some(promql::Offset::Pos(duration)) => duration_millis_i64(duration, "offset")?,
            Some(promql::Offset::Neg(duration)) => duration_millis_i64(duration, "offset")?
                .checked_neg()
                .ok_or_else(|| "PromQL negative offset overflow".to_string())?,
        };
        let at = match at {
            None => None,
            Some(promql::AtModifier::Start) => Some(SelectorAt::Start),
            Some(promql::AtModifier::End) => Some(SelectorAt::End),
            Some(promql::AtModifier::At(timestamp)) => {
                Some(SelectorAt::Timestamp(system_time_millis(timestamp)?))
            }
        };
        Ok(Self { offset_ms, at })
    }

    fn is_default(self) -> bool {
        self == Self::default()
    }

    fn selection_time(self, outer: i64, query_start: i64, query_end: i64) -> Result<i64, String> {
        let anchor = match self.at {
            None => outer,
            Some(SelectorAt::Start) => query_start,
            Some(SelectorAt::End) => query_end,
            Some(SelectorAt::Timestamp(timestamp)) => timestamp,
        };
        anchor
            .checked_sub(self.offset_ms)
            .ok_or_else(|| "PromQL timestamp overflow while applying offset".to_string())
    }
}

fn duration_millis_i64(duration: std::time::Duration, name: &str) -> Result<i64, String> {
    i64::try_from(duration.as_millis()).map_err(|_| format!("PromQL {name} duration overflow"))
}

fn system_time_millis(timestamp: SystemTime) -> Result<i64, String> {
    match timestamp.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration_millis_i64(duration, "@ timestamp"),
        Err(error) => duration_millis_i64(error.duration(), "@ timestamp")?
            .checked_neg()
            .ok_or_else(|| "PromQL negative @ timestamp overflow".to_string()),
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ReadRequest {
    Native {
        request: NativeRequest,
        limits: PromQueryLimits,
    },
    Prometheus {
        query: String,
        plan: PromPlan,
        start: i64,
        stop: i64,
        step: i64,
        instant: bool,
        limits: PromQueryLimits,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum PromPlan {
    Scalar(f64),
    String(String),
    KeepMetricNames(Box<PromPlan>),
    Unary(Box<PromPlan>),
    Function(PromFunctionPlan),
    LabelReplace(PromLabelReplacePlan),
    LabelJoin(PromLabelJoinPlan),
    Absent(PromAbsentPlan),
    Sort(PromSortPlan),
    Conversion(PromConversionPlan),
    Time,
    Timestamp(PromTimestampPlan),
    Calendar(PromCalendarPlan),
    HistogramQuantile(PromHistogramQuantilePlan),
    HistogramFraction(PromHistogramFractionPlan),
    MetricsHistogramQuantiles(metricsql::HistogramQuantilesPlan),
    MetricsUnion(metricsql::UnionPlan),
    MetricsAlias(metricsql::AliasPlan),
    MetricsLabels(metricsql::LabelPlan),
    MetricsDynamicRollup(metricsql::DynamicRollupPlan),
    MetricsRangeAggregate(metricsql::RangeAggregatePlan),
    MetricsBinary(metricsql::BinaryPlan),
    Binary(PromBinaryPlan),
    Aggregate(PromAggregatePlan),
    Selector { selector: Selector, lookback: i64 },
    RangeReduction(PromRangePlan),
    RangeSelector { selector: Selector, window: i64 },
    Subquery(SubqueryPlan),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromFunctionOp {
    Abs,
    Acos,
    Acosh,
    Asin,
    Asinh,
    Atan,
    Atanh,
    Ceil,
    Clamp,
    ClampMax,
    ClampMin,
    Cos,
    Cosh,
    Deg,
    Exp,
    Floor,
    HistogramAvg,
    HistogramCount,
    HistogramStddev,
    HistogramStdvar,
    HistogramSum,
    Ln,
    Log2,
    Log10,
    Rad,
    Round,
    Sgn,
    Sin,
    Sinh,
    Sqrt,
    Tan,
    Tanh,
}

impl PromFunctionOp {
    fn apply(self, value: f64, parameters: &[f64]) -> Option<f64> {
        match self {
            Self::Abs => Some(value.abs()),
            Self::Acos => Some(value.acos()),
            Self::Acosh => Some(value.acosh()),
            Self::Asin => Some(value.asin()),
            Self::Asinh => Some(value.asinh()),
            Self::Atan => Some(value.atan()),
            Self::Atanh => Some(value.atanh()),
            Self::Ceil => Some(value.ceil()),
            Self::Clamp => {
                let minimum = parameters[0];
                let maximum = parameters[1];
                (minimum <= maximum)
                    .then(|| prometheus_math_max(minimum, prometheus_math_min(maximum, value)))
            }
            Self::ClampMax => Some(prometheus_math_min(parameters[0], value)),
            Self::ClampMin => Some(prometheus_math_max(parameters[0], value)),
            Self::Cos => Some(value.cos()),
            Self::Cosh => Some(value.cosh()),
            Self::Deg => Some(value * 180.0 / std::f64::consts::PI),
            Self::Exp => Some(value.exp()),
            Self::Floor => Some(value.floor()),
            // Timeless' declared metrics sample type is float64. Prometheus'
            // native-histogram scalar functions ignore float samples rather
            // than coercing classic bucket/sum/count series into histograms.
            // Typed native-histogram results require a future sample model.
            Self::HistogramAvg
            | Self::HistogramCount
            | Self::HistogramStddev
            | Self::HistogramStdvar
            | Self::HistogramSum => None,
            Self::Ln => Some(value.ln()),
            Self::Log2 => Some(value.log2()),
            Self::Log10 => Some(value.log10()),
            Self::Rad => Some(value * std::f64::consts::PI / 180.0),
            Self::Round => {
                let inverse = 1.0 / parameters.first().copied().unwrap_or(1.0);
                Some((value * inverse + 0.5).floor() / inverse)
            }
            Self::Sgn => Some(if value > 0.0 {
                1.0
            } else if value < 0.0 {
                -1.0
            } else {
                value
            }),
            Self::Sin => Some(value.sin()),
            Self::Sinh => Some(value.sinh()),
            Self::Sqrt => Some(value.sqrt()),
            Self::Tan => Some(value.tan()),
            Self::Tanh => Some(value.tanh()),
        }
    }
}

fn prometheus_math_min(lhs: f64, rhs: f64) -> f64 {
    if lhs.is_nan() || rhs.is_nan() {
        f64::NAN
    } else if lhs == 0.0 && rhs == 0.0 {
        if lhs.is_sign_negative() || rhs.is_sign_negative() {
            -0.0
        } else {
            0.0
        }
    } else if lhs < rhs {
        lhs
    } else {
        rhs
    }
}

fn prometheus_math_max(lhs: f64, rhs: f64) -> f64 {
    if lhs.is_nan() || rhs.is_nan() {
        f64::NAN
    } else if lhs == 0.0 && rhs == 0.0 {
        if lhs.is_sign_positive() || rhs.is_sign_positive() {
            0.0
        } else {
            -0.0
        }
    } else if lhs > rhs {
        lhs
    } else {
        rhs
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PromFunctionPlan {
    op: PromFunctionOp,
    inner: Box<PromPlan>,
    parameters: Vec<PromPlan>,
}

#[derive(Clone, Debug)]
pub(crate) struct PromLabelReplacePlan {
    inner: Box<PromPlan>,
    destination: String,
    replacement: String,
    source: String,
    pattern: String,
}

#[derive(Clone, Debug)]
pub(crate) struct PromLabelJoinPlan {
    inner: Box<PromPlan>,
    destination: String,
    separator: String,
    sources: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct PromAbsentPlan {
    inner: Box<PromPlan>,
    labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub(crate) struct PromSortPlan {
    inner: Box<PromPlan>,
    descending: bool,
    source: Option<PromSourceCall>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromConversionKind {
    Scalar,
    Vector,
}

#[derive(Clone, Debug)]
pub(crate) struct PromConversionPlan {
    inner: Box<PromPlan>,
    kind: PromConversionKind,
}

#[derive(Clone, Debug)]
pub(crate) struct PromTimestampPlan {
    inner: Box<PromPlan>,
}

#[derive(Clone, Debug)]
pub(crate) struct PromHistogramQuantilePlan {
    quantile: Box<PromPlan>,
    inner: Box<PromPlan>,
    source: Option<PromSourceCall>,
}

#[derive(Clone, Debug)]
pub(crate) struct PromHistogramFractionPlan {
    lower: Box<PromPlan>,
    upper: Box<PromPlan>,
    inner: Box<PromPlan>,
    source: Option<PromSourceCall>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromCalendarOp {
    Minute,
    Hour,
    DayOfWeek,
    DayOfMonth,
    DayOfYear,
    DaysInMonth,
    Month,
    Year,
}

impl PromCalendarOp {
    fn apply(self, value: f64) -> f64 {
        // Prometheus converts every non-finite or out-of-i64-range input to
        // the same maximum Unix second before extracting a UTC calendar
        // component. In-range finite values are truncated toward zero.
        let seconds = if value.is_finite() && value > i64::MIN as f64 && value < -(i64::MIN as f64)
        {
            value as i64
        } else {
            i64::MAX
        };
        let second_of_day = seconds.rem_euclid(86_400);
        match self {
            Self::Minute => ((second_of_day / 60) % 60) as f64,
            Self::Hour => (second_of_day / 3_600) as f64,
            Self::DayOfWeek => (seconds.div_euclid(86_400) + 4).rem_euclid(7) as f64,
            Self::DayOfMonth => {
                let (_, _, day) = prometheus_utc_civil_date(seconds);
                day as f64
            }
            Self::DayOfYear => {
                let (year, month, day) = prometheus_utc_civil_date(seconds);
                prometheus_day_of_year(year, month, day) as f64
            }
            Self::DaysInMonth => {
                let (year, month, _) = prometheus_utc_civil_date(seconds);
                prometheus_days_in_month(year, month) as f64
            }
            Self::Month => {
                let (_, month, _) = prometheus_utc_civil_date(seconds);
                month as f64
            }
            Self::Year => {
                let (year, _, _) = prometheus_utc_civil_date(seconds);
                year as f64
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PromCalendarPlan {
    inner: Box<PromPlan>,
    op: PromCalendarOp,
}

fn prometheus_utc_civil_date(seconds: i64) -> (i128, u8, u8) {
    // Howard Hinnant's civil-from-days algorithm, evaluated with i128 so the
    // entire i64 Unix-second domain remains defined (including Prometheus's
    // non-finite sentinel at i64::MAX).
    let z = i128::from(seconds.div_euclid(86_400)) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    (year, month as u8, day as u8)
}

fn prometheus_is_leap_year(year: i128) -> bool {
    year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0)
}

fn prometheus_days_in_month(year: i128, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if prometheus_is_leap_year(year) => 29,
        2 => 28,
        _ => unreachable!("civil-date month is always 1 through 12"),
    }
}

fn prometheus_day_of_year(year: i128, month: u8, day: u8) -> u16 {
    const DAYS_BEFORE_MONTH: [u16; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    DAYS_BEFORE_MONTH[usize::from(month - 1)]
        + u16::from(day)
        + u16::from(month > 2 && prometheus_is_leap_year(year))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromRangeOp {
    Avg,
    Min,
    Max,
    Sum,
    Count,
    Present,
    Quantile,
    StdDev,
    StdVar,
    Rate,
    IRate,
    Increase,
    Delta,
    IDelta,
    Deriv,
    PredictLinear,
    Changes,
    Resets,
    First,
    Last,
}

impl PromRangeOp {
    fn name(self) -> &'static str {
        match self {
            Self::Avg => "avg_over_time",
            Self::Min => "min_over_time",
            Self::Max => "max_over_time",
            Self::Sum => "sum_over_time",
            Self::Count => "count_over_time",
            Self::Present => "present_over_time",
            Self::Quantile => "quantile_over_time",
            Self::StdDev => "stddev_over_time",
            Self::StdVar => "stdvar_over_time",
            Self::Rate => "rate",
            Self::IRate => "irate",
            Self::Increase => "increase",
            Self::Delta => "delta",
            Self::IDelta => "idelta",
            Self::Deriv => "deriv",
            Self::PredictLinear => "predict_linear",
            Self::Changes => "changes",
            Self::Resets => "resets",
            Self::First => "first_over_time",
            Self::Last => "last_over_time",
        }
    }

    fn native_name(self) -> Option<&'static str> {
        match self {
            Self::Avg => Some("avg"),
            Self::Min => Some("min"),
            Self::Max => Some("max"),
            Self::Sum => Some("sum"),
            Self::Count => Some("count"),
            Self::Present => Some("count"),
            Self::Quantile
            | Self::StdDev
            | Self::StdVar
            | Self::Rate
            | Self::IRate
            | Self::Increase
            | Self::Delta
            | Self::IDelta
            | Self::Deriv
            | Self::PredictLinear
            | Self::Changes
            | Self::Resets
            | Self::First
            | Self::Last => None,
        }
    }

    fn aggregate_op(self) -> Option<PromAggregateOp> {
        match self {
            Self::Avg => Some(PromAggregateOp::Avg),
            Self::Min => Some(PromAggregateOp::Min),
            Self::Max => Some(PromAggregateOp::Max),
            Self::Sum => Some(PromAggregateOp::Sum),
            Self::Count => Some(PromAggregateOp::Count),
            Self::StdDev => Some(PromAggregateOp::StdDev),
            Self::StdVar => Some(PromAggregateOp::StdVar),
            Self::Present
            | Self::Quantile
            | Self::Rate
            | Self::IRate
            | Self::Increase
            | Self::Delta
            | Self::IDelta
            | Self::Deriv
            | Self::PredictLinear
            | Self::Changes
            | Self::Resets
            | Self::First
            | Self::Last => None,
        }
    }

    fn retains_metric_name(self) -> bool {
        matches!(self, Self::First | Self::Last)
    }
}

#[derive(Clone, Debug)]
enum PromRangeInput {
    Selector { selector: Selector, window: i64 },
    Subquery(SubqueryPlan),
}

#[derive(Clone, Debug)]
pub(crate) struct PromRangePlan {
    op: PromRangeOp,
    input: PromRangeInput,
    parameter: Option<Box<PromPlan>>,
    source: Option<PromSourceCall>,
    metricsql_dynamic: Option<metricsql::DynamicSubqueryRollupPlan>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromValueType {
    Scalar,
    String,
    Vector,
    Matrix,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromAggregateOp {
    Sum,
    Avg,
    Min,
    Max,
    Count,
    Group,
    StdDev,
    StdVar,
    TopK,
    BottomK,
    Quantile,
    CountValues,
}

#[derive(Clone, Debug, Default)]
enum PromAggregateGrouping {
    #[default]
    All,
    By(BTreeSet<String>),
    Without(BTreeSet<String>),
}

#[derive(Clone, Debug)]
pub(crate) struct PromAggregatePlan {
    op: PromAggregateOp,
    inner: Box<PromPlan>,
    param: Option<Box<PromPlan>>,
    value_label: Option<String>,
    grouping: PromAggregateGrouping,
    source: Option<PromSourceCall>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct PromSourceCall {
    start: usize,
    arguments: Vec<usize>,
}

impl PromSourceCall {
    fn argument(&self, index: usize) -> usize {
        self.arguments.get(index).copied().unwrap_or(self.start)
    }
}

#[derive(Debug)]
enum PromAnnotation {
    Generic {
        raw: String,
        position: usize,
    },
    HistogramMonotonicity {
        raw: String,
        position: usize,
        min_timestamp_ms: i64,
        max_timestamp_ms: i64,
        min_bucket: f64,
        max_bucket: f64,
        max_diff: f64,
        samples: u64,
    },
}

impl PromAnnotation {
    fn render(&self, query: &str) -> String {
        match self {
            Self::Generic { raw, position } => {
                format!("{raw} ({})", promql_source_position(query, *position))
            }
            Self::HistogramMonotonicity {
                raw,
                position,
                min_timestamp_ms,
                max_timestamp_ms,
                min_bucket,
                max_bucket,
                max_diff,
                samples,
            } => format!(
                "{raw}, from buckets {} to {}, with a max diff of {}, over {samples} samples from {} to {} ({})",
                format_prometheus_annotation_float(*min_bucket),
                format_prometheus_annotation_float(*max_bucket),
                format_prometheus_annotation_float_precision_2(*max_diff),
                format_prometheus_annotation_timestamp(*min_timestamp_ms),
                format_prometheus_annotation_timestamp(*max_timestamp_ms),
                promql_source_position(query, *position),
            ),
        }
    }
}

#[derive(Default)]
struct PromAnnotations {
    warnings: BTreeMap<String, PromAnnotation>,
    infos: BTreeMap<String, PromAnnotation>,
}

impl PromAnnotations {
    fn warning(&mut self, raw: String, position: usize) {
        self.warnings
            .insert(raw.clone(), PromAnnotation::Generic { raw, position });
    }

    fn info(&mut self, raw: String, position: usize) {
        self.infos
            .insert(raw.clone(), PromAnnotation::Generic { raw, position });
    }

    fn invalid_quantile(&mut self, quantile: f64, position: usize) {
        self.warning(
            format!(
                "PromQL warning: quantile value should be between 0 and 1, got {}",
                format_prometheus_annotation_float(quantile)
            ),
            position,
        );
    }

    fn bad_bucket_label(&mut self, label: &str, position: usize) {
        self.warning(
            format!(
                "PromQL warning: bucket label \"le\" is missing or has a malformed value of {}",
                prometheus_annotation_quote(label)
            ),
            position,
        );
    }

    fn possible_non_counter(&mut self, metric: &str, position: usize) {
        self.info(
            format!(
                "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: {}",
                prometheus_annotation_quote(metric)
            ),
            position,
        );
    }

    fn histogram_monotonicity(
        &mut self,
        position: usize,
        timestamp_ms: i64,
        min_bucket: f64,
        max_bucket: f64,
        max_diff: f64,
    ) {
        let raw = "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile)".to_string();
        match self.infos.get_mut(&raw) {
            Some(PromAnnotation::HistogramMonotonicity {
                position: existing_position,
                min_timestamp_ms,
                max_timestamp_ms,
                min_bucket: existing_min_bucket,
                max_bucket: existing_max_bucket,
                max_diff: existing_max_diff,
                samples,
                ..
            }) => {
                *existing_position = position;
                *min_timestamp_ms = (*min_timestamp_ms).min(timestamp_ms);
                *max_timestamp_ms = (*max_timestamp_ms).max(timestamp_ms);
                *existing_min_bucket = existing_min_bucket.min(min_bucket);
                *existing_max_bucket = existing_max_bucket.max(max_bucket);
                *existing_max_diff = existing_max_diff.max(max_diff);
                *samples = samples.saturating_add(1);
            }
            _ => {
                self.infos.insert(
                    raw.clone(),
                    PromAnnotation::HistogramMonotonicity {
                        raw,
                        position,
                        min_timestamp_ms: timestamp_ms,
                        max_timestamp_ms: timestamp_ms,
                        min_bucket,
                        max_bucket,
                        max_diff,
                        samples: 1,
                    },
                );
            }
        }
    }

    fn append_to_success(
        &self,
        query: &str,
        output: &mut ReadOutput,
        limits: PromQueryLimits,
    ) -> Result<(), String> {
        if self.warnings.is_empty() && self.infos.is_empty() {
            return Ok(());
        }
        if output.body.pop() != Some(b'}') {
            return Err("Prometheus success envelope is missing its final object delimiter".into());
        }
        if !self.warnings.is_empty() {
            output.body.extend_from_slice(b",\"warnings\":");
            write_json(
                &mut output.body,
                &render_prometheus_annotations(&self.warnings, query, "warning"),
            )?;
        }
        if !self.infos.is_empty() {
            output.body.extend_from_slice(b",\"infos\":");
            write_json(
                &mut output.body,
                &render_prometheus_annotations(&self.infos, query, "info"),
            )?;
        }
        output.body.push(b'}');
        enforce_prometheus_output(&output.body, output.points, limits)
    }
}

fn render_prometheus_annotations(
    annotations: &BTreeMap<String, PromAnnotation>,
    query: &str,
    level: &str,
) -> Vec<String> {
    const MAX_ANNOTATIONS: usize = 10;
    let mut rendered: Vec<String> = annotations
        .values()
        .take(MAX_ANNOTATIONS)
        .map(|annotation| annotation.render(query))
        .collect();
    if annotations.len() > MAX_ANNOTATIONS {
        rendered.push(format!(
            "{} more {level} annotations omitted",
            annotations.len() - MAX_ANNOTATIONS
        ));
    }
    rendered
}

fn promql_source_position(query: &str, position: usize) -> String {
    if query.is_empty() {
        return "unknown position".into();
    }
    if position > query.len() || !query.is_char_boundary(position) {
        return "invalid position".into();
    }
    let prefix = &query[..position];
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let line_start = prefix.rfind('\n').map_or(0, |index| index + 1);
    format!("{line}:{}", position - line_start + 1)
}

fn prometheus_annotation_quote(value: &str) -> String {
    let mut output = String::with_capacity(value.len() + 2);
    output.push('"');
    for character in value.chars() {
        match character {
            '\u{0007}' => output.push_str("\\a"),
            '\u{0008}' => output.push_str("\\b"),
            '\u{000c}' => output.push_str("\\f"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '\u{000b}' => output.push_str("\\v"),
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            character if character <= '\u{001f}' || character == '\u{007f}' => {
                output.push_str(&format!("\\x{:02x}", character as u32));
            }
            character if character.is_control() => {
                let value = character as u32;
                if value <= u16::MAX as u32 {
                    output.push_str(&format!("\\u{value:04x}"));
                } else {
                    output.push_str(&format!("\\U{value:08x}"));
                }
            }
            character => output.push(character),
        }
    }
    output.push('"');
    output
}

fn format_prometheus_annotation_float(value: f64) -> String {
    format_prometheus_value(value)
}

fn format_prometheus_annotation_float_precision_2(value: f64) -> String {
    if !value.is_finite() || value == 0.0 {
        return format_prometheus_annotation_float(value);
    }
    let exponent = value.abs().log10().floor() as i32;
    if !(-4..2).contains(&exponent) {
        let rendered = format!("{value:.1e}");
        let (mantissa, exponent) = rendered
            .split_once('e')
            .expect("scientific format includes exponent");
        let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
        let exponent: i32 = exponent.parse().expect("scientific exponent is decimal");
        format!("{mantissa}e{exponent:+03}")
    } else {
        let decimals = (1 - exponent).max(0) as usize;
        let rendered = format!("{value:.decimals$}");
        if rendered.contains('.') {
            rendered
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_string()
        } else {
            rendered
        }
    }
}

fn format_prometheus_annotation_timestamp(timestamp_ms: i64) -> String {
    let seconds = timestamp_ms / 1_000;
    let (year, month, day) = prometheus_utc_civil_date(seconds);
    let second_of_day = seconds.rem_euclid(86_400);
    let hour = second_of_day / 3_600;
    let minute = second_of_day / 60 % 60;
    let second = second_of_day % 60;
    if year >= 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        format!(
            "-{:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z",
            -year
        )
    }
}

fn prometheus_counter_name(metric: &str) -> bool {
    ["_total", "_sum", "_count", "_bucket"]
        .iter()
        .any(|suffix| metric.ends_with(suffix))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PromBinaryOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Power,
    Atan2,
    Equal,
    NotEqual,
    Greater,
    Less,
    GreaterOrEqual,
    LessOrEqual,
    And,
    Or,
    Unless,
}

#[derive(Clone, Debug, Default)]
enum PromVectorMatching {
    #[default]
    Default,
    On(BTreeSet<String>),
    Ignoring(BTreeSet<String>),
}

#[derive(Clone, Debug, Default)]
enum PromVectorCardinality {
    #[default]
    OneToOne,
    ManyToOne(BTreeSet<String>),
    OneToMany(BTreeSet<String>),
    ManyToMany,
}

impl PromVectorMatching {
    fn key(&self, labels: &BTreeMap<String, String>, keep_metric_names: bool) -> PromMatchingKey {
        match self {
            Self::Default => labels
                .iter()
                .filter(|(name, _)| keep_metric_names || name.as_str() != "__name__")
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
            // `on(...)` remains an explicit matching projection in
            // VictoriaMetrics; keep_metric_names affects the result labels,
            // not the labels selected by the modifier.
            Self::On(names) => names
                .iter()
                .map(|name| (name.clone(), labels.get(name).cloned().unwrap_or_default()))
                .collect(),
            Self::Ignoring(names) => labels
                .iter()
                .filter(|(name, _)| {
                    (keep_metric_names || name.as_str() != "__name__") && !names.contains(*name)
                })
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        }
    }

    fn project_one_to_one_result(
        &self,
        labels: &mut BTreeMap<String, String>,
        keep_metric_names: bool,
    ) {
        match self {
            Self::Default => {}
            Self::On(names) => labels
                .retain(|name, _| names.contains(name) || keep_metric_names && name == "__name__"),
            Self::Ignoring(names) => labels.retain(|name, _| !names.contains(name)),
        }
    }
}

impl PromBinaryOp {
    fn is_arithmetic(self) -> bool {
        matches!(
            self,
            Self::Add
                | Self::Subtract
                | Self::Multiply
                | Self::Divide
                | Self::Modulo
                | Self::Power
                | Self::Atan2
        )
    }

    fn is_set(self) -> bool {
        matches!(self, Self::And | Self::Or | Self::Unless)
    }

    fn evaluate(self, lhs: f64, rhs: f64, filter_value: f64, return_bool: bool) -> Option<f64> {
        match self {
            Self::Add => Some(lhs + rhs),
            Self::Subtract => Some(lhs - rhs),
            Self::Multiply => Some(lhs * rhs),
            Self::Divide => Some(lhs / rhs),
            Self::Modulo => Some(lhs % rhs),
            Self::Power => Some(lhs.powf(rhs)),
            Self::Atan2 => Some(prometheus_atan2(lhs, rhs)),
            comparison => {
                let matches = match comparison {
                    Self::Equal => lhs == rhs,
                    Self::NotEqual => lhs != rhs,
                    Self::Greater => lhs > rhs,
                    Self::Less => lhs < rhs,
                    Self::GreaterOrEqual => lhs >= rhs,
                    Self::LessOrEqual => lhs <= rhs,
                    Self::And | Self::Or | Self::Unless => {
                        unreachable!("set operators are evaluated over vectors")
                    }
                    _ => unreachable!("arithmetic handled above"),
                };
                if return_bool {
                    Some(f64::from(matches))
                } else {
                    matches.then_some(filter_value)
                }
            }
        }
    }
}

// Go's math.Atan2 and the host C libm do not always round the last bit the
// same way. Prometheus evaluates this operator with Go's Cephes-derived
// implementation, so keep the arithmetic local and deterministic.
fn prometheus_atan2(y: f64, x: f64) -> f64 {
    use std::f64::consts::{FRAC_PI_2, FRAC_PI_4, PI};

    if y.is_nan() || x.is_nan() {
        return f64::NAN;
    }
    if y == 0.0 {
        if x >= 0.0 && !x.is_sign_negative() {
            return 0.0_f64.copysign(y);
        }
        return PI.copysign(y);
    }
    if x == 0.0 {
        return FRAC_PI_2.copysign(y);
    }
    if x.is_infinite() {
        if x.is_sign_positive() {
            return if y.is_infinite() {
                FRAC_PI_4.copysign(y)
            } else {
                0.0_f64.copysign(y)
            };
        }
        return if y.is_infinite() {
            (3.0 * FRAC_PI_4).copysign(y)
        } else {
            PI.copysign(y)
        };
    }
    if y.is_infinite() {
        return FRAC_PI_2.copysign(y);
    }

    let quotient = prometheus_atan(y / x);
    if x < 0.0 {
        if quotient <= 0.0 {
            quotient + PI
        } else {
            quotient - PI
        }
    } else {
        quotient
    }
}

fn prometheus_atan(value: f64) -> f64 {
    fn reduced(value: f64) -> f64 {
        const MORE_BITS: f64 = 6.123_233_995_736_766e-17;
        const TAN_3_PI_8: f64 = 2.414_213_562_373_095;
        if value <= 0.66 {
            return series(value);
        }
        if value > TAN_3_PI_8 {
            return std::f64::consts::FRAC_PI_2 - series(1.0 / value) + MORE_BITS;
        }
        std::f64::consts::FRAC_PI_4 + series((value - 1.0) / (value + 1.0)) + 0.5 * MORE_BITS
    }

    fn series(value: f64) -> f64 {
        // These are the exact f64-rounded forms of Go's longer Cephes
        // coefficient spellings. Keeping only significant binary64 digits
        // avoids implying precision that is not present in either runtime.
        const P0: f64 = -8.750_608_600_031_904e-1;
        const P1: f64 = -1.615_753_718_733_365_2e1;
        const P2: f64 = -7.500_855_792_314_705e1;
        const P3: f64 = -1.228_866_684_490_136_1e2;
        const P4: f64 = -6.485_021_904_942_025e1;
        const Q0: f64 = 2.485_846_490_142_306_2e1;
        const Q1: f64 = 1.650_270_098_316_988_5e2;
        const Q2: f64 = 4.328_810_604_912_902_7e2;
        const Q3: f64 = 4.853_903_996_359_137e2;
        const Q4: f64 = 1.945_506_571_482_614e2;
        let square = value * value;
        let correction = square
            * ((((P0 * square + P1) * square + P2) * square + P3) * square + P4)
            / (((((square + Q0) * square + Q1) * square + Q2) * square + Q3) * square + Q4);
        value * correction + value
    }

    if value == 0.0 {
        value
    } else if value > 0.0 {
        reduced(value)
    } else {
        -reduced(-value)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PromBinaryPlan {
    op: PromBinaryOp,
    lhs: Box<PromPlan>,
    rhs: Box<PromPlan>,
    return_bool: bool,
    matching: PromVectorMatching,
    cardinality: PromVectorCardinality,
}

impl PromPlan {
    fn value_type(&self) -> PromValueType {
        match self {
            Self::Scalar(_) => PromValueType::Scalar,
            Self::String(_) => PromValueType::String,
            Self::RangeSelector { .. } | Self::Subquery(_) => PromValueType::Matrix,
            Self::KeepMetricNames(inner) | Self::Unary(inner) => inner.value_type(),
            Self::Function(_) => PromValueType::Vector,
            Self::LabelReplace(_) => PromValueType::Vector,
            Self::LabelJoin(_) => PromValueType::Vector,
            Self::Absent(_) => PromValueType::Vector,
            Self::Sort(_) => PromValueType::Vector,
            Self::Conversion(conversion) => match conversion.kind {
                PromConversionKind::Scalar => PromValueType::Scalar,
                PromConversionKind::Vector => PromValueType::Vector,
            },
            Self::Time => PromValueType::Scalar,
            Self::Timestamp(_) => PromValueType::Vector,
            Self::Calendar(_) => PromValueType::Vector,
            Self::HistogramQuantile(_) => PromValueType::Vector,
            Self::HistogramFraction(_) => PromValueType::Vector,
            Self::MetricsHistogramQuantiles(_) => PromValueType::Vector,
            Self::MetricsUnion(_)
            | Self::MetricsAlias(_)
            | Self::MetricsLabels(_)
            | Self::MetricsDynamicRollup(_)
            | Self::MetricsRangeAggregate(_) => PromValueType::Vector,
            Self::MetricsBinary(_) => PromValueType::Vector,
            Self::Aggregate(_) => PromValueType::Vector,
            Self::Binary(binary) => {
                if binary.lhs.value_type() == PromValueType::Scalar
                    && binary.rhs.value_type() == PromValueType::Scalar
                {
                    PromValueType::Scalar
                } else {
                    PromValueType::Vector
                }
            }
            Self::Selector { .. } | Self::RangeReduction(_) => PromValueType::Vector,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SubqueryPlan {
    inner: Box<PromPlan>,
    window: i64,
    resolution: Option<i64>,
    timing: SelectorTiming,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadKind {
    Latest,
    Export,
    Range,
    Discovery,
    Promql,
}

impl ReadRequest {
    fn native(request: NativeRequest) -> Self {
        Self::Native {
            request,
            limits: PromQueryLimits::default(),
        }
    }

    pub(crate) fn kind(&self) -> ReadKind {
        match self {
            Self::Native { request, .. } => request.kind(),
            Self::Prometheus { .. } => ReadKind::Promql,
        }
    }

    pub(crate) fn with_limits(mut self, limits: PromQueryLimits) -> Result<Self, String> {
        limits.validate()?;
        if let Self::Prometheus {
            start,
            stop,
            step,
            instant,
            limits: request_limits,
            ..
        } = &mut self
        {
            if !*instant {
                enforce_prometheus_grid(*start, *stop, *step, limits.max_points_per_series)?;
            }
            *request_limits = limits;
        }
        if let Self::Native {
            request,
            limits: request_limits,
        } = &mut self
        {
            request.validate(limits)?;
            *request_limits = limits;
        }
        Ok(self)
    }
}

pub(crate) fn latest_request(params: &Params) -> Result<ReadRequest, String> {
    let metric = required_metric(params)?;
    Ok(ReadRequest::native(NativeRequest::Latest {
        metric,
        filter: FilterPlan::new(params.label_matchers(false, &[])?),
        stop: now_seconds(),
    }))
}

pub(crate) fn export_request(params: &Params) -> Result<ReadRequest, String> {
    let selectors = parse_selectors(params)?;
    let metric = params.get("metric").map(ToOwned::to_owned);
    if selectors.is_empty() && metric.is_none() {
        return Err("missing required parameter: metric or match[]".into());
    }
    let now = now_seconds();
    let start = parse_time(
        "start",
        params.get("start"),
        parse_time("from", params.get("from"), now.saturating_sub(3_600))?,
    )?;
    let stop = parse_time(
        "end",
        params.get("end"),
        parse_time("to", params.get("to"), now)?,
    )?;
    Ok(ReadRequest::native(NativeRequest::Export {
        metric,
        filter: FilterPlan::new(params.label_matchers(false, &[])?),
        selectors,
        start,
        stop,
    }))
}

pub(crate) fn range_request(params: &Params) -> Result<ReadRequest, String> {
    for unsupported in [
        "metrics",
        "group_by",
        "cross_aggregate",
        "transform",
        "threshold_gt",
        "threshold_lt",
        "limit",
    ] {
        if params.get(unsupported).is_some() {
            return Err(format!(
                "{unsupported} is not supported by the native range route; for a bounded per-label-value aggregate pass that label as a plain parameter (e.g. cm_mac=aa) with the same aggregate, or use the PromQL route's by-grouping (e.g. sum by (cm_mac) (metric[1h]))"
            ));
        }
    }
    let metric = required_metric(params)?;
    let now = now_seconds();
    let start = parse_time(
        "start",
        params.get("start"),
        parse_time("from", params.get("from"), now.saturating_sub(3_600))?,
    )?;
    let stop = parse_time(
        "end",
        params.get("end"),
        parse_time("to", params.get("to"), now)?,
    )?;
    let step = match params.get("step") {
        Some(value) => value
            .parse::<i64>()
            .map_err(|_| "step must be a positive whole number of seconds".to_string())?,
        None => 60,
    };
    if step <= 0 {
        return Err("step must be positive".into());
    }
    Ok(ReadRequest::native(NativeRequest::Range {
        metric,
        // `source` and `resolution` stay label names, as on every other
        // native route; the range controls are namespaced.
        filter: FilterPlan::new(
            params.label_matchers(true, &["range_source", "rollup_resolution"])?,
        ),
        start,
        stop,
        step,
        step_explicit: params.get("step").is_some(),
        aggregate: Aggregate::parse(params.get("aggregate"))?,
        source: RangeSource::parse(params.get("range_source"), params.get("rollup_resolution"))?,
    }))
}

pub(crate) fn prometheus_instant_request(params: &Params) -> Result<ReadRequest, String> {
    params.ensure_prometheus_only(&["query", "time", "lookback_delta"])?;
    let query = params.get("query").unwrap_or("");
    let time = match params.get("time") {
        Some(value) => parse_prom_time(Some(value), 0).map_err(|_| {
            format!(
                "invalid parameter \"time\": invalid time value for 'time': cannot parse \"{value}\" to a valid timestamp"
            )
        })?,
        None => now_millis(),
    };
    let lookback = parse_prom_request_lookback(params.get("lookback_delta"), 300_000)?;
    Ok(ReadRequest::Prometheus {
        query: query.to_owned(),
        plan: lower_promql(query, lookback)
            .map_err(|error| format!("invalid parameter \"query\": {error}"))?,
        start: time,
        stop: time,
        step: 1_000,
        instant: true,
        limits: PromQueryLimits::default(),
    })
}

pub(crate) fn prometheus_range_request(params: &Params) -> Result<ReadRequest, String> {
    params.ensure_prometheus_only(&["query", "start", "end", "step", "lookback_delta"])?;
    let query = params.get("query").unwrap_or("");
    let start_input = params.get("start").unwrap_or("");
    let start = parse_prom_time(Some(start_input), 0).map_err(|_| {
        format!("invalid parameter \"start\": cannot parse \"{start_input}\" to a valid timestamp")
    })?;
    let stop_input = params.get("end").unwrap_or("");
    let stop = parse_prom_time(Some(stop_input), 0).map_err(|_| {
        format!("invalid parameter \"end\": cannot parse \"{stop_input}\" to a valid timestamp")
    })?;
    let step_input = params.get("step").unwrap_or("");
    let step = parse_prom_step(Some(step_input), 0).map_err(|_| {
        format!("invalid parameter \"step\": cannot parse \"{step_input}\" to a valid duration")
    })?;
    let lookback = parse_prom_request_lookback(params.get("lookback_delta"), 300_000)?;
    if stop < start {
        return Err(
            "invalid parameter \"end\": end timestamp must not be before start time".into(),
        );
    }
    if step <= 0 {
        return Err("step must be positive".into());
    }
    enforce_prometheus_grid(
        start,
        stop,
        step,
        PromQueryLimits::default().max_points_per_series,
    )?;
    let plan = lower_promql(query, lookback)
        .map_err(|error| format!("invalid parameter \"query\": {error}"))?;
    match plan.value_type() {
        PromValueType::Matrix => {
            return Err("invalid parameter \"query\": invalid expression type \"range vector\" for range query, must be Scalar or instant Vector".into());
        }
        PromValueType::String => {
            return Err("invalid parameter \"query\": invalid expression type \"string\" for range query, must be Scalar or instant Vector".into());
        }
        _ => {}
    }
    Ok(ReadRequest::Prometheus {
        query: query.to_owned(),
        plan,
        start,
        stop,
        step,
        instant: false,
        limits: PromQueryLimits::default(),
    })
}

pub(crate) fn metricsql_instant_request(params: &Params) -> Result<ReadRequest, String> {
    params.ensure_prometheus_only(&["query", "time", "step", "lookback_delta", "max_lookback"])?;
    let query = params.get("query").unwrap_or("");
    let time = match params.get("time") {
        Some(value) => parse_prom_time(Some(value), 0).map_err(|_| {
            format!(
                "invalid parameter \"time\": invalid time value for 'time': cannot parse \"{value}\" to a valid timestamp"
            )
        })?,
        None => now_millis(),
    };
    let step = match params.get("step") {
        Some(value) => parse_prom_step(Some(value), 0).map_err(|_| {
            format!("invalid parameter \"step\": cannot parse \"{value}\" to a valid duration")
        })?,
        None => 300_000,
    };
    if step <= 0 {
        return Err("step must be positive".into());
    }
    let (lookback, max_lookback) = metricsql_lookbacks(params)?;
    let plan = metricsql::lower_with_max_lookback(query, lookback, step, max_lookback, time, time)
        .map_err(|error| format!("invalid parameter \"query\": {error}"))?;
    Ok(ReadRequest::Prometheus {
        query: query.to_owned(),
        plan: metricsql::vectorize_scalar(plan),
        start: time,
        stop: time,
        step,
        instant: true,
        limits: PromQueryLimits::default(),
    })
}

pub(crate) fn metricsql_range_request(params: &Params) -> Result<ReadRequest, String> {
    params.ensure_prometheus_only(&[
        "query",
        "start",
        "end",
        "step",
        "lookback_delta",
        "max_lookback",
    ])?;
    let query = params.get("query").unwrap_or("");
    let start_input = params.get("start").unwrap_or("");
    let start = parse_prom_time(Some(start_input), 0).map_err(|_| {
        format!("invalid parameter \"start\": cannot parse \"{start_input}\" to a valid timestamp")
    })?;
    let stop_input = params.get("end").unwrap_or("");
    let stop = parse_prom_time(Some(stop_input), 0).map_err(|_| {
        format!("invalid parameter \"end\": cannot parse \"{stop_input}\" to a valid timestamp")
    })?;
    let step_input = params.get("step").unwrap_or("");
    let step = parse_prom_step(Some(step_input), 0).map_err(|_| {
        format!("invalid parameter \"step\": cannot parse \"{step_input}\" to a valid duration")
    })?;
    let (lookback, max_lookback) = metricsql_lookbacks(params)?;
    if stop < start {
        return Err(
            "invalid parameter \"end\": end timestamp must not be before start time".into(),
        );
    }
    if step <= 0 {
        return Err("step must be positive".into());
    }
    enforce_prometheus_grid(
        start,
        stop,
        step,
        PromQueryLimits::default().max_points_per_series,
    )?;
    let plan = metricsql::lower_with_max_lookback(query, lookback, step, max_lookback, start, stop)
        .map_err(|error| format!("invalid parameter \"query\": {error}"))?;
    match plan.value_type() {
        PromValueType::Matrix => {
            return Err("invalid parameter \"query\": invalid expression type \"range vector\" for range query, must be Scalar or instant Vector".into());
        }
        PromValueType::String => {
            return Err("invalid parameter \"query\": invalid expression type \"string\" for range query, must be Scalar or instant Vector".into());
        }
        _ => {}
    }
    Ok(ReadRequest::Prometheus {
        query: query.to_owned(),
        plan,
        start,
        stop,
        step,
        instant: false,
        limits: PromQueryLimits::default(),
    })
}

fn enforce_prometheus_grid(
    start: i64,
    stop: i64,
    step: i64,
    max_points_per_series: usize,
) -> Result<(), String> {
    let grid_points = (i128::from(stop) - i128::from(start)) / i128::from(step) + 1;
    if grid_points > max_points_per_series as i128 {
        return Err(format!(
            "exceeded maximum resolution of {max_points_per_series} points per timeseries — decrease the query resolution (increase step)"
        ));
    }
    Ok(())
}

fn lower_promql(input: &str, lookback: i64) -> Result<PromPlan, String> {
    promql::check_query_shape(input)?;
    if let Some(error) = prometheus_preparse_function_error(input) {
        return Err(error);
    }
    if let Some((start, operator)) = prometheus_native_histogram_trim_operator(input) {
        let position = promql_source_position(input, start);
        return Err(format!(
            "{position}: parse error: native histogram trim operator \"{operator}\" requires typed native-histogram storage"
        ));
    }
    let parsed = promql::parse(input).map_err(|error| {
        if error == "no expression found in input" {
            "unknown position: parse error: no expression found in input".to_string()
        } else if error
            == "expected 2 argument(s) in call to 'quantile_over_time', got 1"
        {
            "1:1: parse error: expected 2 argument(s) in call to \"quantile_over_time\", got 1"
                .to_string()
        } else if error
            == "expected type scalar in call to function 'quantile_over_time', got vector"
        {
            "1:20: parse error: expected type scalar in call to function \"quantile_over_time\", got instant vector"
                .to_string()
        } else if let Some(error) = prometheus_step_relative_parse_error(input, &error) {
            error
        } else if let Some(name) = prometheus_unknown_function_name(&error) {
            if prometheus_disabled_stable_function(name) {
                prometheus_disabled_function_error(input, name)
            } else {
                let position = scan_promql_source_calls(input)
                    .get(name)
                    .and_then(|calls| calls.front())
                    .map_or_else(|| "unknown position".to_string(), |call| {
                        promql_source_position(input, call.start)
                    });
                format!("{position}: parse error: unknown function with name \"{name}\"")
            }
        } else {
            format!("parse error: {error}")
        }
    })?;
    if promql_expr_contains_binop_fill(&parsed) {
        let start = skip_promql_whitespace(input.as_bytes(), 0);
        let position = promql_source_position(input, start);
        return Err(format!(
            "{position}: parse error: binop fill modifiers are experimental and not enabled"
        ));
    }
    let mut plan = lower_promql_expr(parsed, lookback, 0).map_err(|error| {
        error
            .strip_prefix(PROMQL_DISABLED_FUNCTION)
            .map_or(error.clone(), |name| {
                prometheus_disabled_function_error(input, name)
            })
    })?;
    attach_promql_source_positions(&mut plan, input)?;
    Ok(plan)
}

fn prometheus_native_histogram_trim_operator(input: &str) -> Option<(usize, &'static str)> {
    let bytes = input.as_bytes();
    let mut index = 0_usize;
    let mut quote = None;
    while index < bytes.len() {
        if let Some(delimiter) = quote {
            if matches!(delimiter, b'\'' | b'"') && bytes[index] == b'\\' {
                index = (index + 2).min(bytes.len());
                continue;
            }
            if bytes[index] == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match bytes[index] {
            b'#' => index = skip_promql_line_comment(bytes, index),
            delimiter @ (b'\'' | b'"' | b'`') => {
                quote = Some(delimiter);
                index += 1;
            }
            b'<' if bytes.get(index + 1) == Some(&b'/') => return Some((index, "</")),
            b'>' if bytes.get(index + 1) == Some(&b'/') => return Some((index, ">/")),
            _ => index += 1,
        }
    }
    None
}

fn promql_expr_contains_binop_fill(expr: &promql_parser::parser::Expr) -> bool {
    use promql_parser::parser::Expr;

    match expr {
        Expr::Aggregate(aggregate) => {
            aggregate
                .param
                .as_deref()
                .is_some_and(promql_expr_contains_binop_fill)
                || promql_expr_contains_binop_fill(&aggregate.expr)
        }
        Expr::Unary(unary) => promql_expr_contains_binop_fill(&unary.expr),
        Expr::Binary(binary) => {
            binary.modifier.as_ref().is_some_and(|modifier| {
                modifier.fill_values.lhs.is_some() || modifier.fill_values.rhs.is_some()
            }) || promql_expr_contains_binop_fill(&binary.lhs)
                || promql_expr_contains_binop_fill(&binary.rhs)
        }
        Expr::Paren(paren) => promql_expr_contains_binop_fill(&paren.expr),
        Expr::Subquery(subquery) => promql_expr_contains_binop_fill(&subquery.expr),
        Expr::Call(call) => call
            .args
            .args
            .iter()
            .any(|argument| promql_expr_contains_binop_fill(argument)),
        Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::VectorSelector(_)
        | Expr::MatrixSelector(_)
        | Expr::Extension(_) => false,
    }
}

const PROMQL_DISABLED_FUNCTION: &str = "disabled stable PromQL function: ";

fn prometheus_disabled_stable_function(name: &str) -> bool {
    matches!(
        name,
        "start"
            | "end"
            | "step"
            | "range"
            | "min_of"
            | "max_of"
            | "histogram_quantiles"
            | "mad_over_time"
            | "ts_of_first_over_time"
            | "ts_of_last_over_time"
            | "ts_of_min_over_time"
            | "ts_of_max_over_time"
            | "sort_by_label"
            | "sort_by_label_desc"
            | "info"
    )
}

fn prometheus_disabled_function_error(input: &str, name: &str) -> String {
    let position = scan_promql_source_calls(input)
        .get(name)
        .and_then(|calls| calls.front())
        .map_or_else(
            || "unknown position".to_string(),
            |call| promql_source_position(input, call.start),
        );
    format!("{position}: parse error: function \"{name}\" is not enabled")
}

fn prometheus_preparse_function_error(input: &str) -> Option<String> {
    let calls = scan_promql_source_calls(input);
    let mut first: Option<(&str, usize, bool, bool)> = None;
    for (name, calls) in &calls {
        let known_unknown = name == "start_timestamp";
        let experimental_aggregate = matches!(name.as_str(), "limitk" | "limit_ratio");
        if !known_unknown && !experimental_aggregate && !prometheus_disabled_stable_function(name) {
            continue;
        }
        for call in calls {
            if matches!(name.as_str(), "start" | "end")
                && prometheus_previous_code_byte(input, call.start) == Some(b'@')
            {
                continue;
            }
            if first.is_none_or(|(_, start, _, _)| call.start < start) {
                first = Some((name, call.start, known_unknown, experimental_aggregate));
            }
        }
    }
    first.map(|(name, start, known_unknown, experimental_aggregate)| {
        let position = promql_source_position(input, start);
        if known_unknown {
            format!("{position}: parse error: unknown function with name \"{name}\"")
        } else if experimental_aggregate {
            format!(
                "{position}: parse error: {name}() is experimental and must be enabled with --enable-feature=promql-experimental-functions"
            )
        } else {
            format!("{position}: parse error: function \"{name}\" is not enabled")
        }
    })
}

fn prometheus_previous_code_byte(input: &str, limit: usize) -> Option<u8> {
    let bytes = input.as_bytes();
    let mut index = 0_usize;
    let mut quote = None;
    let mut previous = None;
    while index < limit {
        if let Some(delimiter) = quote {
            if delimiter == b'"' && bytes[index] == b'\\' {
                index = (index + 2).min(limit);
                continue;
            }
            if bytes[index] == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match bytes[index] {
            b'#' => index = skip_promql_line_comment(bytes, index).min(limit),
            delimiter @ (b'"' | b'`') => {
                quote = Some(delimiter);
                previous = Some(delimiter);
                index += 1;
            }
            byte if byte.is_ascii_whitespace() => index += 1,
            byte => {
                previous = Some(byte);
                index += 1;
            }
        }
    }
    previous
}

fn prometheus_unknown_function_name(error: &str) -> Option<&str> {
    error
        .strip_prefix("unknown function with name '")
        .and_then(|name| name.strip_suffix('\''))
        .or_else(|| {
            error
                .strip_prefix("unknown function with name \"")
                .and_then(|name| name.strip_suffix('"'))
        })
}

fn prometheus_step_relative_parse_error(input: &str, error: &str) -> Option<String> {
    let token = error.strip_prefix("bad number or duration syntax: ")?;
    let number = token.strip_suffix('i')?;
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let offset = input.match_indices(token).find_map(|(offset, _)| {
        let before = input[..offset]
            .bytes()
            .rev()
            .find(|byte| !byte.is_ascii_whitespace());
        matches!(before, Some(b'[' | b':')).then_some(offset)
    })?;
    let prefix = &input[..offset];
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = prefix
        .rsplit_once('\n')
        .map_or(prefix.len() + 1, |(_, tail)| tail.len() + 1);
    Some(format!(
        "{line}:{column}: parse error: bad number or duration syntax: \"{number}\""
    ))
}

fn attach_promql_source_positions(plan: &mut PromPlan, input: &str) -> Result<(), String> {
    let mut calls = scan_promql_source_calls(input);
    attach_promql_plan_source_positions(plan, &mut calls)
}

fn attach_promql_plan_source_positions(
    plan: &mut PromPlan,
    calls: &mut BTreeMap<String, VecDeque<PromSourceCall>>,
) -> Result<(), String> {
    let take = |calls: &mut BTreeMap<String, VecDeque<PromSourceCall>>, name: &str| {
        calls.get_mut(name).and_then(VecDeque::pop_front)
    };
    match plan {
        PromPlan::Scalar(_) | PromPlan::String(_) | PromPlan::Time => {}
        PromPlan::KeepMetricNames(inner) | PromPlan::Unary(inner) => {
            attach_promql_plan_source_positions(inner, calls)?
        }
        PromPlan::Function(function) => {
            attach_promql_plan_source_positions(&mut function.inner, calls)?;
            for parameter in &mut function.parameters {
                attach_promql_plan_source_positions(parameter, calls)?;
            }
        }
        PromPlan::LabelReplace(label_replace) => {
            attach_promql_plan_source_positions(&mut label_replace.inner, calls)?;
        }
        PromPlan::LabelJoin(label_join) => {
            attach_promql_plan_source_positions(&mut label_join.inner, calls)?;
        }
        PromPlan::Absent(absent) => {
            attach_promql_plan_source_positions(&mut absent.inner, calls)?;
        }
        PromPlan::Sort(sort) => {
            let name = if sort.descending { "sort_desc" } else { "sort" };
            sort.source = Some(
                take(calls, name)
                    .ok_or_else(|| format!("PromQL source locator could not find {name} call"))?,
            );
            attach_promql_plan_source_positions(&mut sort.inner, calls)?;
        }
        PromPlan::Conversion(conversion) => {
            attach_promql_plan_source_positions(&mut conversion.inner, calls)?;
        }
        PromPlan::Timestamp(timestamp) => {
            attach_promql_plan_source_positions(&mut timestamp.inner, calls)?;
        }
        PromPlan::Calendar(calendar) => {
            attach_promql_plan_source_positions(&mut calendar.inner, calls)?;
        }
        PromPlan::HistogramQuantile(histogram) => {
            histogram.source = Some(take(calls, "histogram_quantile").ok_or_else(|| {
                "PromQL source locator could not find histogram_quantile call".to_string()
            })?);
            attach_promql_plan_source_positions(&mut histogram.quantile, calls)?;
            attach_promql_plan_source_positions(&mut histogram.inner, calls)?;
        }
        PromPlan::HistogramFraction(histogram) => {
            histogram.source = Some(take(calls, "histogram_fraction").ok_or_else(|| {
                "PromQL source locator could not find histogram_fraction call".to_string()
            })?);
            attach_promql_plan_source_positions(&mut histogram.lower, calls)?;
            attach_promql_plan_source_positions(&mut histogram.upper, calls)?;
            attach_promql_plan_source_positions(&mut histogram.inner, calls)?;
        }
        PromPlan::MetricsHistogramQuantiles(histogram) => {
            for quantile in &mut histogram.quantiles {
                attach_promql_plan_source_positions(quantile, calls)?;
            }
            attach_promql_plan_source_positions(&mut histogram.inner, calls)?;
        }
        PromPlan::MetricsUnion(union) => {
            for input in &mut union.inputs {
                attach_promql_plan_source_positions(input, calls)?;
            }
        }
        PromPlan::MetricsAlias(alias) => {
            attach_promql_plan_source_positions(&mut alias.inner, calls)?;
        }
        PromPlan::MetricsLabels(labels) => {
            attach_promql_plan_source_positions(&mut labels.inner, calls)?;
        }
        PromPlan::MetricsDynamicRollup(_) => {}
        PromPlan::MetricsRangeAggregate(range) => {
            attach_promql_plan_source_positions(&mut range.inner, calls)?;
        }
        PromPlan::MetricsBinary(binary) => {
            attach_promql_plan_source_positions(&mut binary.lhs, calls)?;
            attach_promql_plan_source_positions(&mut binary.rhs, calls)?;
        }
        PromPlan::Binary(binary) => {
            attach_promql_plan_source_positions(&mut binary.lhs, calls)?;
            attach_promql_plan_source_positions(&mut binary.rhs, calls)?;
        }
        PromPlan::Aggregate(aggregate) => {
            if aggregate.op == PromAggregateOp::Quantile {
                aggregate.source = Some(take(calls, "quantile").ok_or_else(|| {
                    "PromQL source locator could not find quantile aggregation".to_string()
                })?);
            }
            if let Some(parameter) = &mut aggregate.param {
                attach_promql_plan_source_positions(parameter, calls)?;
            }
            attach_promql_plan_source_positions(&mut aggregate.inner, calls)?;
        }
        PromPlan::Selector { .. } | PromPlan::RangeSelector { .. } => {}
        PromPlan::RangeReduction(range) => {
            if matches!(
                range.op,
                PromRangeOp::Quantile | PromRangeOp::Rate | PromRangeOp::Increase
            ) {
                let name = range.op.name();
                range.source =
                    Some(take(calls, name).ok_or_else(|| {
                        format!("PromQL source locator could not find {name} call")
                    })?);
            }
            if let Some(parameter) = &mut range.parameter {
                attach_promql_plan_source_positions(parameter, calls)?;
            }
            if let PromRangeInput::Subquery(subquery) = &mut range.input {
                attach_promql_plan_source_positions(&mut subquery.inner, calls)?;
            }
        }
        PromPlan::Subquery(subquery) => {
            attach_promql_plan_source_positions(&mut subquery.inner, calls)?;
        }
    }
    Ok(())
}

fn scan_promql_source_calls(input: &str) -> BTreeMap<String, VecDeque<PromSourceCall>> {
    let bytes = input.as_bytes();
    let mut calls: BTreeMap<String, VecDeque<PromSourceCall>> = BTreeMap::new();
    let mut index = 0_usize;
    let mut quote = None;
    while index < bytes.len() {
        if let Some(delimiter) = quote {
            if delimiter == b'"' && bytes[index] == b'\\' {
                index = (index + 2).min(bytes.len());
                continue;
            }
            if bytes[index] == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        if bytes[index] == b'#' {
            index = skip_promql_line_comment(bytes, index);
            continue;
        }
        if matches!(bytes[index], b'"' | b'`') {
            quote = Some(bytes[index]);
            index += 1;
            continue;
        }
        if !is_promql_identifier_start(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        index += 1;
        while index < bytes.len() && is_promql_identifier_continue(bytes[index]) {
            index += 1;
        }
        let name = &input[start..index];
        let mut next = skip_promql_whitespace(bytes, index);
        if matches!(name, "quantile" | "limitk" | "limit_ratio") {
            if let Some((modifier, after_modifier)) = promql_identifier_at(input, next) {
                if matches!(modifier, "by" | "without") {
                    next = skip_promql_whitespace(bytes, after_modifier);
                    if bytes.get(next) == Some(&b'(') {
                        if let Some(close) = matching_promql_delimiter(bytes, next, b'(', b')') {
                            next = skip_promql_whitespace(bytes, close + 1);
                        }
                    }
                }
            }
        }
        if bytes.get(next) != Some(&b'(') {
            continue;
        }
        if let Some(arguments) = promql_direct_argument_offsets(bytes, next) {
            calls
                .entry(name.to_owned())
                .or_default()
                .push_back(PromSourceCall { start, arguments });
        }
    }
    calls
}

fn is_promql_identifier_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || matches!(byte, b'_' | b':')
}

fn is_promql_identifier_continue(byte: u8) -> bool {
    is_promql_identifier_start(byte) || byte.is_ascii_digit()
}

fn skip_promql_whitespace(bytes: &[u8], mut index: usize) -> usize {
    loop {
        while bytes
            .get(index)
            .is_some_and(|byte| byte.is_ascii_whitespace())
        {
            index += 1;
        }
        if bytes.get(index) == Some(&b'#') {
            index = skip_promql_line_comment(bytes, index);
            continue;
        }
        return index;
    }
}

fn skip_promql_line_comment(bytes: &[u8], mut index: usize) -> usize {
    while bytes.get(index).is_some_and(|byte| *byte != b'\n') {
        index += 1;
    }
    index
}

fn promql_identifier_at(input: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = input.as_bytes();
    if !bytes
        .get(start)
        .copied()
        .is_some_and(is_promql_identifier_start)
    {
        return None;
    }
    let mut end = start + 1;
    while bytes
        .get(end)
        .copied()
        .is_some_and(is_promql_identifier_continue)
    {
        end += 1;
    }
    Some((&input[start..end], end))
}

fn matching_promql_delimiter(bytes: &[u8], start: usize, open: u8, close: u8) -> Option<usize> {
    let mut depth = 0_usize;
    let mut quote = None;
    let mut index = start;
    while index < bytes.len() {
        if let Some(delimiter) = quote {
            if delimiter == b'"' && bytes[index] == b'\\' {
                index = (index + 2).min(bytes.len());
                continue;
            }
            if bytes[index] == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        if bytes[index] == b'#' {
            index = skip_promql_line_comment(bytes, index);
            continue;
        } else if matches!(bytes[index], b'"' | b'`') {
            quote = Some(bytes[index]);
        } else if bytes[index] == open {
            depth += 1;
        } else if bytes[index] == close {
            depth = depth.checked_sub(1)?;
            if depth == 0 {
                return Some(index);
            }
        }
        index += 1;
    }
    None
}

fn promql_direct_argument_offsets(bytes: &[u8], open: usize) -> Option<Vec<usize>> {
    let close = matching_promql_delimiter(bytes, open, b'(', b')')?;
    let first = skip_promql_whitespace(bytes, open + 1);
    if first == close {
        return Some(Vec::new());
    }
    let mut arguments = vec![first];
    let mut parens = 1_usize;
    let mut brackets = 0_usize;
    let mut braces = 0_usize;
    let mut quote = None;
    let mut index = open + 1;
    while index < close {
        if let Some(delimiter) = quote {
            if delimiter == b'"' && bytes[index] == b'\\' {
                index = (index + 2).min(close);
                continue;
            }
            if bytes[index] == delimiter {
                quote = None;
            }
            index += 1;
            continue;
        }
        match bytes[index] {
            b'"' | b'`' => quote = Some(bytes[index]),
            b'#' => {
                index = skip_promql_line_comment(bytes, index);
                continue;
            }
            b'(' => parens += 1,
            b')' => parens -= 1,
            b'[' => brackets += 1,
            b']' => brackets = brackets.saturating_sub(1),
            b'{' => braces += 1,
            b'}' => braces = braces.saturating_sub(1),
            b',' if parens == 1 && brackets == 0 && braces == 0 => {
                let argument = skip_promql_whitespace(bytes, index + 1);
                if argument < close {
                    arguments.push(argument);
                }
            }
            _ => {}
        }
        index += 1;
    }
    Some(arguments)
}

const MAX_PROMQL_NESTING: usize = 16;

fn lower_promql_expr(
    parsed: promql::Expr,
    lookback: i64,
    depth: usize,
) -> Result<PromPlan, String> {
    if depth >= MAX_PROMQL_NESTING {
        return Err(format!(
            "PromQL expression exceeds the maximum nesting depth of {MAX_PROMQL_NESTING}"
        ));
    }
    match parsed {
        promql::Expr::NumberLiteral(number) => Ok(PromPlan::Scalar(number.val)),
        promql::Expr::StringLiteral(string) => Ok(PromPlan::String(string.val)),
        promql::Expr::VectorSelector(selector) => {
            let selector = lower_promql_selector(selector)?;
            Ok(PromPlan::Selector { selector, lookback })
        }
        promql::Expr::MatrixSelector(selector) => {
            let window = i64::try_from(selector.range.as_millis())
                .map_err(|_| "PromQL range duration overflow".to_string())?;
            if window == 0 {
                return Err("PromQL range duration must be at least 1ms".into());
            }
            let selector = lower_promql_selector(selector.vs)?;
            Ok(PromPlan::RangeSelector { selector, window })
        }
        promql::Expr::Paren(paren) => lower_promql_expr(*paren.expr, lookback, depth + 1),
        promql::Expr::Unary(unary) => {
            let inner = lower_promql_expr(*unary.expr, lookback, depth + 1)?;
            if !matches!(
                inner.value_type(),
                PromValueType::Scalar | PromValueType::Vector
            ) {
                return Err("PromQL unary minus requires a scalar or instant vector".into());
            }
            Ok(PromPlan::Unary(Box::new(inner)))
        }
        promql::Expr::Binary(binary) => lower_promql_binary(binary, lookback, depth + 1),
        promql::Expr::Aggregate(aggregate) => {
            lower_promql_aggregate(aggregate, lookback, depth + 1)
        }
        promql::Expr::Subquery(subquery) => Ok(PromPlan::Subquery(lower_promql_subquery(
            subquery,
            lookback,
            depth + 1,
        )?)),
        promql::Expr::Call(call) if call.func.name == "abs" => {
            let [argument] = call.args.args.as_slice() else {
                return Err("abs requires exactly one instant vector".into());
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("abs requires an instant vector".into());
            }
            Ok(PromPlan::Function(PromFunctionPlan {
                op: PromFunctionOp::Abs,
                inner: Box::new(inner),
                parameters: Vec::new(),
            }))
        }
        promql::Expr::Call(call) if call.func.name == "pi" => {
            if !call.args.args.is_empty() {
                return Err("pi does not accept arguments".into());
            }
            Ok(PromPlan::Scalar(std::f64::consts::PI))
        }
        promql::Expr::Call(call)
            if matches!(
                call.func.name,
                "acos"
                    | "acosh"
                    | "asin"
                    | "asinh"
                    | "atan"
                    | "atanh"
                    | "ceil"
                    | "cos"
                    | "cosh"
                    | "deg"
                    | "exp"
                    | "floor"
                    | "ln"
                    | "log2"
                    | "log10"
                    | "rad"
                    | "round"
                    | "sgn"
                    | "sin"
                    | "sinh"
                    | "sqrt"
                    | "tan"
                    | "tanh"
            ) =>
        {
            let op = match call.func.name {
                "acos" => PromFunctionOp::Acos,
                "acosh" => PromFunctionOp::Acosh,
                "asin" => PromFunctionOp::Asin,
                "asinh" => PromFunctionOp::Asinh,
                "atan" => PromFunctionOp::Atan,
                "atanh" => PromFunctionOp::Atanh,
                "ceil" => PromFunctionOp::Ceil,
                "cos" => PromFunctionOp::Cos,
                "cosh" => PromFunctionOp::Cosh,
                "deg" => PromFunctionOp::Deg,
                "exp" => PromFunctionOp::Exp,
                "floor" => PromFunctionOp::Floor,
                "ln" => PromFunctionOp::Ln,
                "log2" => PromFunctionOp::Log2,
                "log10" => PromFunctionOp::Log10,
                "rad" => PromFunctionOp::Rad,
                "round" => PromFunctionOp::Round,
                "sgn" => PromFunctionOp::Sgn,
                "sin" => PromFunctionOp::Sin,
                "sinh" => PromFunctionOp::Sinh,
                "sqrt" => PromFunctionOp::Sqrt,
                "tan" => PromFunctionOp::Tan,
                "tanh" => PromFunctionOp::Tanh,
                _ => unreachable!("guarded numeric transform"),
            };
            let (argument, parameter) = match call.args.args.as_slice() {
                [argument] => (argument, None),
                [argument, parameter] if op == PromFunctionOp::Round => {
                    (argument, Some(parameter))
                }
                _ => {
                    return Err(format!(
                        "{} requires an instant vector{}",
                        call.func.name,
                        if op == PromFunctionOp::Round {
                            " and an optional scalar step"
                        } else {
                            ""
                        }
                    ));
                }
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err(format!("{} requires an instant vector", call.func.name));
            }
            let parameter = parameter
                .map(|parameter| {
                    let parameter =
                        lower_promql_expr((**parameter).clone(), lookback, depth + 1)?;
                    if parameter.value_type() != PromValueType::Scalar {
                        return Err("round step must be a scalar".to_string());
                    }
                    Ok(parameter)
                })
                .transpose()?;
            Ok(PromPlan::Function(PromFunctionPlan {
                op,
                inner: Box::new(inner),
                parameters: parameter.into_iter().collect(),
            }))
        }
        promql::Expr::Call(call)
            if matches!(call.func.name, "clamp" | "clamp_min" | "clamp_max") =>
        {
            let (op, argument, parameters) = match call.args.args.as_slice() {
                [argument, minimum, maximum] if call.func.name == "clamp" => (
                    PromFunctionOp::Clamp,
                    argument,
                    vec![minimum, maximum],
                ),
                [argument, maximum] if call.func.name == "clamp_max" => {
                    (PromFunctionOp::ClampMax, argument, vec![maximum])
                }
                [argument, minimum] if call.func.name == "clamp_min" => {
                    (PromFunctionOp::ClampMin, argument, vec![minimum])
                }
                _ => {
                    return Err(format!(
                        "{} requires an instant vector and {} scalar parameter{}",
                        call.func.name,
                        if call.func.name == "clamp" { "two" } else { "one" },
                        if call.func.name == "clamp" { "s" } else { "" }
                    ));
                }
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err(format!("{} requires an instant vector", call.func.name));
            }
            let parameters = parameters
                .into_iter()
                .map(|parameter| {
                    let parameter =
                        lower_promql_expr((**parameter).clone(), lookback, depth + 1)?;
                    if parameter.value_type() != PromValueType::Scalar {
                        return Err(format!("{} bounds must be scalars", call.func.name));
                    }
                    Ok(parameter)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(PromPlan::Function(PromFunctionPlan {
                op,
                inner: Box::new(inner),
                parameters,
            }))
        }
        promql::Expr::Call(call)
            if matches!(
                call.func.name,
                "histogram_avg"
                    | "histogram_count"
                    | "histogram_sum"
                    | "histogram_stddev"
                    | "histogram_stdvar"
            ) =>
        {
            let [argument] = call.args.args.as_slice() else {
                return Err(format!(
                    "{} requires exactly one instant vector",
                    call.func.name
                ));
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err(format!("{} requires an instant vector", call.func.name));
            }
            let op = match call.func.name {
                "histogram_avg" => PromFunctionOp::HistogramAvg,
                "histogram_count" => PromFunctionOp::HistogramCount,
                "histogram_sum" => PromFunctionOp::HistogramSum,
                "histogram_stddev" => PromFunctionOp::HistogramStddev,
                "histogram_stdvar" => PromFunctionOp::HistogramStdvar,
                _ => unreachable!("guarded native-histogram function"),
            };
            Ok(PromPlan::Function(PromFunctionPlan {
                op,
                inner: Box::new(inner),
                parameters: Vec::new(),
            }))
        }
        promql::Expr::Call(call) if prometheus_disabled_stable_function(call.func.name) => Err(
            format!("{PROMQL_DISABLED_FUNCTION}{}", call.func.name),
        ),
        promql::Expr::Call(call) if call.func.name == "histogram_fraction" => {
            let [lower, upper, argument] = call.args.args.as_slice() else {
                return Err(
                    "histogram_fraction requires two scalar bounds and an instant vector".into(),
                );
            };
            let lower = lower_promql_expr((**lower).clone(), lookback, depth + 1)?;
            let upper = lower_promql_expr((**upper).clone(), lookback, depth + 1)?;
            if lower.value_type() != PromValueType::Scalar
                || upper.value_type() != PromValueType::Scalar
            {
                return Err("histogram_fraction bounds must be scalars".into());
            }
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("histogram_fraction buckets must be an instant vector".into());
            }
            Ok(PromPlan::HistogramFraction(PromHistogramFractionPlan {
                lower: Box::new(lower),
                upper: Box::new(upper),
                inner: Box::new(inner),
                source: None,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "histogram_quantile" => {
            let [quantile, argument] = call.args.args.as_slice() else {
                return Err(
                    "histogram_quantile requires a scalar quantile and an instant vector".into(),
                );
            };
            let quantile = lower_promql_expr((**quantile).clone(), lookback, depth + 1)?;
            if quantile.value_type() != PromValueType::Scalar {
                return Err("histogram_quantile quantile must be a scalar".into());
            }
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("histogram_quantile buckets must be an instant vector".into());
            }
            Ok(PromPlan::HistogramQuantile(PromHistogramQuantilePlan {
                quantile: Box::new(quantile),
                inner: Box::new(inner),
                source: None,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "label_replace" => {
            let [argument, destination, replacement, source, pattern] = call.args.args.as_slice()
            else {
                return Err(
                    "label_replace requires an instant vector and four string arguments".into(),
                );
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("label_replace requires an instant vector".into());
            }
            Ok(PromPlan::LabelReplace(PromLabelReplacePlan {
                inner: Box::new(inner),
                destination: promql_string_argument(
                    destination,
                    "label_replace",
                    "destination label",
                )?,
                replacement: promql_string_argument(replacement, "label_replace", "replacement")?,
                source: promql_string_argument(source, "label_replace", "source label")?,
                pattern: promql_string_argument(
                    pattern,
                    "label_replace",
                    "regular expression",
                )?,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "label_join" => {
            let [argument, destination, separator, sources @ ..] = call.args.args.as_slice()
            else {
                return Err(
                    "label_join requires an instant vector, destination label, separator, and optional source labels"
                        .into(),
                );
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("label_join requires an instant vector".into());
            }
            let sources = sources
                .iter()
                .map(|source| promql_string_argument(source, "label_join", "source label"))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(PromPlan::LabelJoin(PromLabelJoinPlan {
                inner: Box::new(inner),
                destination: promql_string_argument(
                    destination,
                    "label_join",
                    "destination label",
                )?,
                separator: promql_string_argument(separator, "label_join", "separator")?,
                sources,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "absent" => {
            let [argument] = call.args.args.as_slice() else {
                return Err("absent requires one instant vector".into());
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("absent requires an instant vector".into());
            }
            let labels = absent_output_labels(&inner);
            Ok(PromPlan::Absent(PromAbsentPlan {
                inner: Box::new(inner),
                labels,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "absent_over_time" => {
            let [argument] = call.args.args.as_slice() else {
                return Err("absent_over_time requires exactly one range vector".into());
            };
            let (input, labels) = match argument.as_ref() {
                promql::Expr::MatrixSelector(selector) => {
                    let window = duration_millis_i64(selector.range, "range")?;
                    if window == 0 {
                        return Err("PromQL range duration must be at least 1ms".into());
                    }
                    let selector = lower_promql_selector(selector.vs.clone())?;
                    let labels = absent_selector_output_labels(&selector);
                    (PromRangeInput::Selector { selector, window }, labels)
                }
                promql::Expr::Subquery(subquery) => (
                    PromRangeInput::Subquery(lower_promql_subquery(
                        subquery.clone(),
                        lookback,
                        depth + 1,
                    )?),
                    BTreeMap::new(),
                ),
                _ => return Err("absent_over_time requires a range vector".into()),
            };
            let present = PromPlan::RangeReduction(PromRangePlan {
                op: PromRangeOp::Present,
                input,
                parameter: None,
                source: None,
                metricsql_dynamic: None,
            });
            Ok(PromPlan::Absent(PromAbsentPlan {
                inner: Box::new(present),
                labels,
            }))
        }
        promql::Expr::Call(call) if matches!(call.func.name, "sort" | "sort_desc") => {
            let [argument] = call.args.args.as_slice() else {
                return Err(format!("{} requires one instant vector", call.func.name));
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err(format!("{} requires an instant vector", call.func.name));
            }
            Ok(PromPlan::Sort(PromSortPlan {
                inner: Box::new(inner),
                descending: call.func.name == "sort_desc",
                source: None,
            }))
        }
        promql::Expr::Call(call) if matches!(call.func.name, "scalar" | "vector") => {
            let [argument] = call.args.args.as_slice() else {
                return Err(format!("{} requires exactly one argument", call.func.name));
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            let kind = if call.func.name == "scalar" {
                if inner.value_type() != PromValueType::Vector {
                    return Err("scalar requires an instant vector".into());
                }
                PromConversionKind::Scalar
            } else {
                if inner.value_type() != PromValueType::Scalar {
                    return Err("vector requires a scalar".into());
                }
                PromConversionKind::Vector
            };
            Ok(PromPlan::Conversion(PromConversionPlan {
                inner: Box::new(inner),
                kind,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "time" => {
            if !call.args.args.is_empty() {
                return Err("time does not accept arguments".into());
            }
            Ok(PromPlan::Time)
        }
        promql::Expr::Call(call) if call.func.name == "timestamp" => {
            let [argument] = call.args.args.as_slice() else {
                return Err("timestamp requires exactly one instant vector".into());
            };
            let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
            if inner.value_type() != PromValueType::Vector {
                return Err("timestamp requires an instant vector".into());
            }
            Ok(PromPlan::Timestamp(PromTimestampPlan {
                inner: Box::new(inner),
            }))
        }
        promql::Expr::Call(call)
            if matches!(
                call.func.name,
                "minute"
                    | "hour"
                    | "day_of_week"
                    | "day_of_month"
                    | "day_of_year"
                    | "days_in_month"
                    | "month"
                    | "year"
            ) =>
        {
            let inner = match call.args.args.as_slice() {
                [] => PromPlan::Conversion(PromConversionPlan {
                    inner: Box::new(PromPlan::Time),
                    kind: PromConversionKind::Vector,
                }),
                [argument] => {
                    let inner = lower_promql_expr((**argument).clone(), lookback, depth + 1)?;
                    if inner.value_type() != PromValueType::Vector {
                        return Err(format!("{} requires an instant vector", call.func.name));
                    }
                    inner
                }
                _ => {
                    return Err(format!(
                        "{} accepts at most one instant vector",
                        call.func.name
                    ));
                }
            };
            let op = match call.func.name {
                "minute" => PromCalendarOp::Minute,
                "hour" => PromCalendarOp::Hour,
                "day_of_week" => PromCalendarOp::DayOfWeek,
                "day_of_month" => PromCalendarOp::DayOfMonth,
                "day_of_year" => PromCalendarOp::DayOfYear,
                "days_in_month" => PromCalendarOp::DaysInMonth,
                "month" => PromCalendarOp::Month,
                "year" => PromCalendarOp::Year,
                _ => unreachable!("guarded calendar function"),
            };
            Ok(PromPlan::Calendar(PromCalendarPlan {
                inner: Box::new(inner),
                op,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "first_over_time" => Err(
            "first_over_time is experimental and is not enabled in the stable PromQL compatibility tier"
                .into(),
        ),
        promql::Expr::Call(call) if call.func.name == "double_exponential_smoothing" => Err(
            "double_exponential_smoothing is experimental and is not enabled in the stable PromQL compatibility tier"
                .into(),
        ),
        promql::Expr::Call(call) if call.func.name == "quantile_over_time" => {
            let [parameter, argument] = call.args.args.as_slice() else {
                return Err("quantile_over_time requires a scalar and a range vector".into());
            };
            let parameter = lower_promql_expr((**parameter).clone(), lookback, depth + 1)?;
            if parameter.value_type() != PromValueType::Scalar {
                return Err("quantile_over_time requires a scalar parameter".into());
            }
            let input = match argument.as_ref() {
                promql::Expr::MatrixSelector(selector) => {
                    let window = duration_millis_i64(selector.range, "range")?;
                    if window == 0 {
                        return Err("PromQL range duration must be at least 1ms".into());
                    }
                    let selector = lower_promql_selector(selector.vs.clone())?;
                    PromRangeInput::Selector { selector, window }
                }
                promql::Expr::Subquery(subquery) => PromRangeInput::Subquery(
                    lower_promql_subquery(subquery.clone(), lookback, depth + 1)?,
                ),
                _ => return Err("quantile_over_time requires a range vector".into()),
            };
            Ok(PromPlan::RangeReduction(PromRangePlan {
                op: PromRangeOp::Quantile,
                input,
                parameter: Some(Box::new(parameter)),
                source: None,
                metricsql_dynamic: None,
            }))
        }
        promql::Expr::Call(call) if call.func.name == "predict_linear" => {
            let [argument, parameter] = call.args.args.as_slice() else {
                return Err("predict_linear requires a range vector and a scalar horizon".into());
            };
            let parameter = lower_promql_expr((**parameter).clone(), lookback, depth + 1)?;
            if parameter.value_type() != PromValueType::Scalar {
                return Err("predict_linear requires a scalar horizon".into());
            }
            let input = match argument.as_ref() {
                promql::Expr::MatrixSelector(selector) => {
                    let window = duration_millis_i64(selector.range, "range")?;
                    if window == 0 {
                        return Err("PromQL range duration must be at least 1ms".into());
                    }
                    let selector = lower_promql_selector(selector.vs.clone())?;
                    PromRangeInput::Selector { selector, window }
                }
                promql::Expr::Subquery(subquery) => PromRangeInput::Subquery(
                    lower_promql_subquery(subquery.clone(), lookback, depth + 1)?,
                ),
                _ => return Err("predict_linear requires a range vector".into()),
            };
            Ok(PromPlan::RangeReduction(PromRangePlan {
                op: PromRangeOp::PredictLinear,
                input,
                parameter: Some(Box::new(parameter)),
                source: None,
                metricsql_dynamic: None,
            }))
        }
        promql::Expr::Call(call)
            if matches!(
                call.func.name,
                "avg_over_time"
                    | "min_over_time"
                    | "max_over_time"
                    | "sum_over_time"
                    | "count_over_time"
                    | "present_over_time"
                    | "stddev_over_time"
                    | "stdvar_over_time"
                    | "rate"
                    | "irate"
                    | "increase"
                    | "delta"
                    | "idelta"
                    | "deriv"
                    | "changes"
                    | "resets"
                    | "last_over_time"
            ) =>
        {
            let op = match call.func.name {
                "avg_over_time" => PromRangeOp::Avg,
                "min_over_time" => PromRangeOp::Min,
                "max_over_time" => PromRangeOp::Max,
                "sum_over_time" => PromRangeOp::Sum,
                "count_over_time" => PromRangeOp::Count,
                "present_over_time" => PromRangeOp::Present,
                "stddev_over_time" => PromRangeOp::StdDev,
                "stdvar_over_time" => PromRangeOp::StdVar,
                "rate" => PromRangeOp::Rate,
                "irate" => PromRangeOp::IRate,
                "increase" => PromRangeOp::Increase,
                "delta" => PromRangeOp::Delta,
                "idelta" => PromRangeOp::IDelta,
                "deriv" => PromRangeOp::Deriv,
                "changes" => PromRangeOp::Changes,
                "resets" => PromRangeOp::Resets,
                "last_over_time" => PromRangeOp::Last,
                _ => unreachable!("guarded range function"),
            };
            let [argument] = call.args.args.as_slice() else {
                return Err(format!("{} requires exactly one range vector", op.name()));
            };
            let input = match argument.as_ref() {
                promql::Expr::MatrixSelector(selector) => {
                    let window = duration_millis_i64(selector.range, "range")?;
                    if window == 0 {
                        return Err("PromQL range duration must be at least 1ms".into());
                    }
                    let selector = lower_promql_selector(selector.vs.clone())?;
                    PromRangeInput::Selector { selector, window }
                }
                promql::Expr::Subquery(subquery) => PromRangeInput::Subquery(
                    lower_promql_subquery(subquery.clone(), lookback, depth + 1)?,
                ),
                _ => return Err(format!("{} requires a range vector", op.name())),
            };
            Ok(PromPlan::RangeReduction(PromRangePlan {
                op,
                input,
                parameter: None,
                source: None,
                metricsql_dynamic: None,
            }))
        }
        other => Err(format!(
            "unsupported PromQL expression (parsed as {})",
            promql_expression_name(&other)
        )),
    }
}

fn promql_string_argument(
    argument: &promql::Expr,
    function: &str,
    name: &str,
) -> Result<String, String> {
    let promql::Expr::StringLiteral(value) = argument else {
        return Err(format!("{function} {name} must be a string literal"));
    };
    Ok(value.val.clone())
}

fn absent_output_labels(inner: &PromPlan) -> BTreeMap<String, String> {
    let PromPlan::Selector { selector, .. } = inner else {
        return BTreeMap::new();
    };
    absent_selector_output_labels(selector)
}

fn absent_selector_output_labels(selector: &Selector) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    let mut seen = HashSet::new();
    for matcher in &selector.filter.matchers {
        if !seen.insert(matcher.key.as_str()) {
            labels.remove(&matcher.key);
            continue;
        }
        if matcher.op == MatcherOp::Eq && !matcher.value.is_empty() {
            labels.insert(matcher.key.clone(), matcher.value.clone());
        }
    }
    labels
}

fn lower_promql_aggregate(
    aggregate: promql_parser::parser::AggregateExpr,
    lookback: i64,
    depth: usize,
) -> Result<PromPlan, String> {
    use promql_parser::parser::token;
    use promql_parser::parser::LabelModifier;

    let op = match aggregate.op.id() {
        token::T_SUM => PromAggregateOp::Sum,
        token::T_AVG => PromAggregateOp::Avg,
        token::T_MIN => PromAggregateOp::Min,
        token::T_MAX => PromAggregateOp::Max,
        token::T_COUNT => PromAggregateOp::Count,
        token::T_GROUP => PromAggregateOp::Group,
        token::T_STDDEV => PromAggregateOp::StdDev,
        token::T_STDVAR => PromAggregateOp::StdVar,
        token::T_TOPK => PromAggregateOp::TopK,
        token::T_BOTTOMK => PromAggregateOp::BottomK,
        token::T_QUANTILE => PromAggregateOp::Quantile,
        token::T_COUNT_VALUES => PromAggregateOp::CountValues,
        _ => {
            return Err(format!("unsupported PromQL aggregation {}", aggregate.op));
        }
    };
    let (param, value_label) = if op == PromAggregateOp::CountValues {
        let Some(param) = aggregate.param else {
            return Err("PromQL aggregation count_values requires a string parameter".into());
        };
        let promql::Expr::StringLiteral(label) = *param else {
            return Err("PromQL aggregation count_values requires a string parameter".into());
        };
        (None, Some(label.val))
    } else {
        let requires_param = matches!(
            op,
            PromAggregateOp::TopK | PromAggregateOp::BottomK | PromAggregateOp::Quantile
        );
        let param = match (requires_param, aggregate.param) {
            (true, Some(param)) => {
                let param = lower_promql_expr(*param, lookback, depth)?;
                if param.value_type() != PromValueType::Scalar {
                    return Err(format!(
                        "PromQL aggregation {} requires a scalar parameter",
                        aggregate.op
                    ));
                }
                Some(Box::new(param))
            }
            (true, None) => {
                return Err(format!(
                    "PromQL aggregation {} requires a scalar parameter",
                    aggregate.op
                ));
            }
            (false, Some(_)) => {
                return Err(format!(
                    "PromQL aggregation {} does not accept a parameter",
                    aggregate.op
                ));
            }
            (false, None) => None,
        };
        (param, None)
    };
    let grouping = match aggregate.modifier {
        None => PromAggregateGrouping::All,
        Some(LabelModifier::Include(labels)) => {
            PromAggregateGrouping::By(labels.labels.iter().cloned().collect())
        }
        Some(LabelModifier::Exclude(labels)) => {
            PromAggregateGrouping::Without(labels.labels.iter().cloned().collect())
        }
    };
    let inner = lower_promql_expr(*aggregate.expr, lookback, depth)?;
    if inner.value_type() != PromValueType::Vector {
        return Err(format!(
            "PromQL aggregation {} requires an instant vector",
            aggregate.op
        ));
    }
    Ok(PromPlan::Aggregate(PromAggregatePlan {
        op,
        inner: Box::new(inner),
        param,
        value_label,
        grouping,
        source: None,
    }))
}

fn lower_promql_binary(
    binary: promql_parser::parser::BinaryExpr,
    lookback: i64,
    depth: usize,
) -> Result<PromPlan, String> {
    use promql_parser::parser::token;
    use promql_parser::parser::LabelModifier;
    use promql_parser::parser::VectorMatchCardinality;

    let op = match binary.op.id() {
        token::T_ADD => PromBinaryOp::Add,
        token::T_SUB => PromBinaryOp::Subtract,
        token::T_MUL => PromBinaryOp::Multiply,
        token::T_DIV => PromBinaryOp::Divide,
        token::T_MOD => PromBinaryOp::Modulo,
        token::T_POW => PromBinaryOp::Power,
        token::T_ATAN2 => PromBinaryOp::Atan2,
        token::T_EQLC => PromBinaryOp::Equal,
        token::T_NEQ => PromBinaryOp::NotEqual,
        token::T_GTR => PromBinaryOp::Greater,
        token::T_LSS => PromBinaryOp::Less,
        token::T_GTE => PromBinaryOp::GreaterOrEqual,
        token::T_LTE => PromBinaryOp::LessOrEqual,
        token::T_LAND => PromBinaryOp::And,
        token::T_LOR => PromBinaryOp::Or,
        token::T_LUNLESS => PromBinaryOp::Unless,
        _ => {
            return Err(format!("unsupported PromQL binary operator {}", binary.op));
        }
    };
    let return_bool = binary
        .modifier
        .as_ref()
        .is_some_and(|modifier| modifier.return_bool);
    let matching = match binary
        .modifier
        .as_ref()
        .and_then(|modifier| modifier.matching.as_ref())
    {
        None => PromVectorMatching::Default,
        Some(LabelModifier::Include(labels)) => {
            PromVectorMatching::On(labels.labels.iter().cloned().collect())
        }
        Some(LabelModifier::Exclude(labels)) => {
            PromVectorMatching::Ignoring(labels.labels.iter().cloned().collect())
        }
    };
    let cardinality = match binary.modifier.as_ref().map(|modifier| &modifier.card) {
        None | Some(VectorMatchCardinality::OneToOne) => PromVectorCardinality::OneToOne,
        Some(VectorMatchCardinality::ManyToOne(labels)) => {
            PromVectorCardinality::ManyToOne(labels.labels.iter().cloned().collect())
        }
        Some(VectorMatchCardinality::OneToMany(labels)) => {
            PromVectorCardinality::OneToMany(labels.labels.iter().cloned().collect())
        }
        Some(VectorMatchCardinality::ManyToMany) => PromVectorCardinality::ManyToMany,
    };
    if let Some(modifier) = &binary.modifier {
        let expected_cardinality = if op.is_set() {
            matches!(cardinality, PromVectorCardinality::ManyToMany)
        } else {
            !matches!(cardinality, PromVectorCardinality::ManyToMany)
        };
        if !expected_cardinality
            || modifier.fill_values.lhs.is_some()
            || modifier.fill_values.rhs.is_some()
        {
            return Err("PromQL binary matching modifiers are not shipped yet".into());
        }
    }
    let lhs = lower_promql_expr(*binary.lhs, lookback, depth)?;
    let rhs = lower_promql_expr(*binary.rhs, lookback, depth)?;
    if op.is_set()
        && (lhs.value_type() != PromValueType::Vector || rhs.value_type() != PromValueType::Vector)
    {
        return Err("PromQL set operators require instant-vector operands".into());
    }
    for operand in [&lhs, &rhs] {
        if !matches!(
            operand.value_type(),
            PromValueType::Scalar | PromValueType::Vector
        ) {
            return Err(
                "PromQL binary expressions require scalar or instant-vector operands".into(),
            );
        }
    }
    if !op.is_arithmetic()
        && lhs.value_type() == PromValueType::Scalar
        && rhs.value_type() == PromValueType::Scalar
        && !return_bool
    {
        return Err("comparisons between scalars must use BOOL modifier".into());
    }
    Ok(PromPlan::Binary(PromBinaryPlan {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        return_bool,
        matching,
        cardinality,
    }))
}

fn lower_promql_subquery(
    subquery: promql_parser::parser::SubqueryExpr,
    lookback: i64,
    depth: usize,
) -> Result<SubqueryPlan, String> {
    let window = duration_millis_i64(subquery.range, "subquery range")?;
    if window == 0 {
        return Err("PromQL subquery range must be at least 1ms".into());
    }
    let resolution = subquery
        .step
        .map(|step| duration_millis_i64(step, "subquery resolution"))
        .transpose()?;
    if resolution == Some(0) {
        return Err("PromQL subquery resolution must be at least 1ms".into());
    }
    let inner = lower_promql_expr(*subquery.expr, lookback, depth)?;
    if !matches!(
        inner,
        PromPlan::Selector { .. }
            | PromPlan::RangeReduction(_)
            | PromPlan::Unary(_)
            | PromPlan::Function(_)
            | PromPlan::LabelReplace(_)
            | PromPlan::LabelJoin(_)
            | PromPlan::Absent(_)
            | PromPlan::Sort(_)
            | PromPlan::Conversion(_)
            | PromPlan::Timestamp(_)
            | PromPlan::Calendar(_)
            | PromPlan::HistogramQuantile(_)
            | PromPlan::HistogramFraction(_)
            | PromPlan::Binary(_)
    ) {
        return Err("PromQL subquery requires an instant-vector expression".into());
    }
    Ok(SubqueryPlan {
        inner: Box::new(inner),
        window,
        resolution,
        timing: SelectorTiming::lower(subquery.offset, subquery.at)?,
    })
}

fn lower_promql_selector(selector: promql::VectorSelector) -> Result<Selector, String> {
    let timing = SelectorTiming::lower(selector.offset, selector.at)?;
    if !selector.matchers.or_matchers.is_empty() {
        return Err("PromQL OR matcher groups are not shipped yet".into());
    }
    let metric = selector.name;
    let mut name_matchers = Vec::new();
    let mut matchers = Vec::with_capacity(selector.matchers.matchers.len());
    for matcher in selector.matchers.matchers {
        let op = match matcher.op {
            promql::MatchOp::Equal => MatcherOp::Eq,
            promql::MatchOp::NotEqual => MatcherOp::NotEq,
            promql::MatchOp::Re(_) => MatcherOp::Regex,
            promql::MatchOp::NotRe(_) => MatcherOp::NotRegex,
        };
        if matcher.name == "__name__" {
            if metric.is_some() {
                return Err("metric name specified twice".into());
            }
            name_matchers.push(Matcher::new(matcher.name, op, matcher.value)?);
            continue;
        }
        matchers.push(Matcher::new(matcher.name, op, matcher.value)?);
    }
    Ok(Selector {
        metric: match (metric, name_matchers.as_slice()) {
            (Some(metric), []) => MetricSelection::Exact(metric),
            (None, []) => MetricSelection::All,
            (None, [matcher]) if matcher.op == MatcherOp::Eq => {
                MetricSelection::Exact(matcher.value.clone())
            }
            (None, _) => MetricSelection::Matchers(name_matchers),
            (Some(_), _) => return Err("metric name specified twice".into()),
        },
        filter: FilterPlan::new(matchers),
        timing,
    })
}

fn promql_expression_name(expression: &promql::Expr) -> &'static str {
    match expression {
        promql::Expr::Aggregate(_) => "aggregation",
        promql::Expr::Unary(_) => "unary expression",
        promql::Expr::Binary(_) => "binary expression",
        promql::Expr::Paren(_) => "parenthesized expression",
        promql::Expr::Subquery(_) => "subquery",
        promql::Expr::NumberLiteral(_) => "scalar",
        promql::Expr::StringLiteral(_) => "string",
        promql::Expr::VectorSelector(_) => "instant vector",
        promql::Expr::MatrixSelector(_) => "range vector",
        promql::Expr::Call(_) => "function call",
        promql::Expr::Extension(_) => "extension",
    }
}

// The label routes take `start`/`end` (only series with samples in the
// window count, as on the series route) and `limit` (at most that many
// names or values, in order; 0 means none), which Grafana and other
// Prometheus clients send; refusing them failed those clients (#194).
pub(crate) fn labels_request(params: &Params) -> Result<ReadRequest, String> {
    params.ensure_only(&["match[]", "match", "start", "end", "limit"])?;
    Ok(ReadRequest::native(NativeRequest::Labels {
        selectors: parse_selectors(params)?,
        window: series_window(params)?,
        limit: result_limit(params)?,
    }))
}

pub(crate) fn label_values_request(params: &Params, name: String) -> Result<ReadRequest, String> {
    params.ensure_only(&["metric", "match[]", "match", "start", "end", "limit"])?;
    Ok(ReadRequest::native(NativeRequest::LabelValues {
        name,
        metric: params.get("metric").map(ToOwned::to_owned),
        selectors: parse_selectors(params)?,
        window: series_window(params)?,
        limit: result_limit(params)?,
    }))
}

/// A label route's `limit`: `None` when absent or 0.
fn result_limit(params: &Params) -> Result<Option<usize>, String> {
    match params.get("limit") {
        None => Ok(None),
        Some(value) => match value.parse::<usize>() {
            Ok(0) => Ok(None),
            Ok(limit) => Ok(Some(limit)),
            Err(_) => Err(format!(
                "limit: expected a non-negative integer, got {value:?}"
            )),
        },
    }
}

/// The `start`/`end` window of the series and label routes, as inclusive
/// whole storage seconds, or `None` when neither is given.
fn series_window(params: &Params) -> Result<Option<(i64, i64)>, String> {
    if params.get("start").is_none() && params.get("end").is_none() {
        return Ok(None);
    }
    let start = parse_prom_time(params.get("start"), i64::MIN)?;
    let stop = parse_prom_time(params.get("end"), i64::MAX)?;
    if start > stop {
        return Err("end must not be before start".into());
    }
    // Storage timestamps are whole seconds; keep only samples inside the
    // inclusive millisecond window, including negative/fractional bounds.
    Ok(Some((
        if params.get("start").is_none() {
            i64::MIN
        } else {
            start.div_euclid(1000) + i64::from(start.rem_euclid(1000) != 0)
        },
        if params.get("end").is_none() {
            i64::MAX
        } else {
            stop.div_euclid(1000)
        },
    )))
}

pub(crate) fn series_request(
    params: &Params,
    prometheus_alias: bool,
) -> Result<ReadRequest, String> {
    params.ensure_only(&[
        "metric",
        "match[]",
        "match",
        "start",
        "end",
        "after_series_id",
    ])?;
    let window = series_window(params)?;
    let selectors = parse_selectors(params)?;
    let metric = params.get("metric").map(ToOwned::to_owned);
    if prometheus_alias && selectors.is_empty() {
        return Err("missing required parameter: match[]".into());
    }
    if !prometheus_alias && selectors.is_empty() && metric.is_none() {
        return Err("missing required parameter: metric or match[]".into());
    }
    // Keyset pagination: strictly-greater series ids, so a client can page
    // deterministically without materializing anything ahead of its cursor.
    let after_series_id = match params.get("after_series_id") {
        None => None,
        Some(value) => {
            let value: i64 = value
                .parse()
                .map_err(|_| format!("after_series_id: invalid id {value:?}"))?;
            if value < 0 {
                return Err("after_series_id must not be negative".into());
            }
            Some(value)
        }
    };
    Ok(ReadRequest::native(NativeRequest::Series {
        metric,
        selectors,
        window,
        after_series_id,
    }))
}

fn required_metric(params: &Params) -> Result<String, String> {
    params
        .get("metric")
        .map(ToOwned::to_owned)
        .ok_or_else(|| "missing required parameter: metric".into())
}

pub(crate) fn parse_selectors(params: &Params) -> Result<Vec<Selector>, String> {
    params
        .all(&["match[]", "match"])
        .iter()
        .map(|selector| parse_selector(selector))
        .collect()
}

fn parse_selector(input: &str) -> Result<Selector, String> {
    let mut parser = SelectorParser::new(input);
    parser.parse()
}

struct SelectorParser<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> SelectorParser<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, pos: 0 }
    }

    fn parse(&mut self) -> Result<Selector, String> {
        self.skip_ws();
        let metric = if self.peek() == Some(b'{') {
            None
        } else {
            Some(self.identifier(true)?)
        };
        self.skip_ws();
        let mut matchers = if self.peek() == Some(b'{') {
            self.matcher_list()?
        } else {
            Vec::new()
        };
        self.skip_ws();
        if self.pos != self.input.len() {
            return Err(format!("unexpected selector input at byte {}", self.pos));
        }
        if metric.is_none() && matchers.is_empty() {
            return Err("selector must contain a metric or matcher".into());
        }

        let name_positions: Vec<_> = matchers
            .iter()
            .enumerate()
            .filter(|(_, matcher)| matcher.key == "__name__")
            .map(|(index, _)| index)
            .collect();
        if metric.is_some() && !name_positions.is_empty() {
            return Err("metric name specified twice".into());
        }
        if name_positions.len() > 1 {
            return Err("multiple __name__ matchers are not supported".into());
        }

        let metric = if let Some(metric) = metric {
            MetricSelection::Exact(metric)
        } else if let Some(index) = name_positions.first().copied() {
            let matcher = matchers.remove(index);
            match matcher.op {
                MatcherOp::Eq => MetricSelection::Exact(matcher.value),
                MatcherOp::Regex => MetricSelection::Regex(
                    matcher
                        .regex
                        .expect("regex matcher compiled during construction"),
                ),
                MatcherOp::NotEq | MatcherOp::NotRegex => {
                    return Err("negative __name__ matchers are not supported".into());
                }
            }
        } else {
            MetricSelection::All
        };
        Ok(Selector {
            metric,
            filter: FilterPlan::new(matchers),
            timing: SelectorTiming::default(),
        })
    }

    fn matcher_list(&mut self) -> Result<Vec<Matcher>, String> {
        self.expect(b'{')?;
        let mut matchers = Vec::new();
        loop {
            self.skip_ws();
            if self.peek() == Some(b'}') {
                self.pos += 1;
                return Ok(matchers);
            }
            let key = self.identifier(false)?;
            self.skip_ws();
            let op = self.operator()?;
            self.skip_ws();
            let value = self.quoted_string()?;
            matchers.push(Matcher::new(key, op, value)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(matchers);
                }
                _ => return Err(format!("expected ',' or '}}' at byte {}", self.pos)),
            }
        }
    }

    fn identifier(&mut self, metric: bool) -> Result<String, String> {
        let start = self.pos;
        let first = self
            .peek()
            .ok_or_else(|| "expected identifier".to_string())?;
        if !first.is_ascii_alphabetic() && first != b'_' && !(metric && first == b':') {
            return Err(format!("expected identifier at byte {}", self.pos));
        }
        self.pos += 1;
        while let Some(byte) = self.peek() {
            if byte.is_ascii_alphanumeric() || byte == b'_' || (metric && byte == b':') {
                self.pos += 1;
            } else {
                break;
            }
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn operator(&mut self) -> Result<MatcherOp, String> {
        for (text, op) in [
            ("=~", MatcherOp::Regex),
            ("!~", MatcherOp::NotRegex),
            ("!=", MatcherOp::NotEq),
            ("=", MatcherOp::Eq),
        ] {
            if self.input[self.pos..].starts_with(text) {
                self.pos += text.len();
                return Ok(op);
            }
        }
        Err(format!("expected matcher operator at byte {}", self.pos))
    }

    fn quoted_string(&mut self) -> Result<String, String> {
        let quote = self
            .peek()
            .filter(|byte| matches!(byte, b'"' | b'\''))
            .ok_or_else(|| format!("expected quoted string at byte {}", self.pos))?;
        let start = self.pos;
        self.pos += 1;
        let mut escaped = false;
        while let Some(byte) = self.peek() {
            self.pos += 1;
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == quote {
                let encoded = &self.input[start..self.pos];
                if quote == b'"' {
                    return serde_json::from_str(encoded)
                        .map_err(|error| format!("invalid matcher string: {error}"));
                }
                return decode_single_quoted(&encoded[1..encoded.len() - 1]);
            }
        }
        Err("unterminated matcher string".into())
    }

    fn expect(&mut self, expected: u8) -> Result<(), String> {
        if self.peek() == Some(expected) {
            self.pos += 1;
            Ok(())
        } else {
            Err(format!(
                "expected '{}' at byte {}",
                expected as char, self.pos
            ))
        }
    }

    fn skip_ws(&mut self) {
        while self.peek().is_some_and(|byte| byte.is_ascii_whitespace()) {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.pos).copied()
    }
}

fn decode_single_quoted(input: &str) -> Result<String, String> {
    let mut output = String::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            output.push(ch);
            continue;
        }
        match chars.next() {
            Some('n') => output.push('\n'),
            Some('r') => output.push('\r'),
            Some('t') => output.push('\t'),
            Some('\\') => output.push('\\'),
            Some('\'') => output.push('\''),
            Some(other) => output.push(other),
            None => return Err("unterminated matcher escape".into()),
        }
    }
    Ok(output)
}

/// A native route's time bound, in Unix seconds: `now`, `-<duration>`
/// (before now, e.g. `-1h`), whole or fractional Unix seconds (rounded
/// down), or an RFC 3339 timestamp. Absent, `default`.
///
/// Anything else is the request's error. It used to become the default,
/// or whatever its leading digits read as, so an RFC 3339 `start` on
/// admin/delete deleted from the epoch (#162).
pub(crate) fn parse_time(name: &str, value: Option<&str>, default: i64) -> Result<i64, String> {
    let Some(value) = value else {
        return Ok(default);
    };
    let invalid = || {
        format!(
            "invalid {name} {value:?}: expected Unix seconds, an RFC 3339 timestamp, now, or -<duration>"
        )
    };
    if value == "now" {
        return Ok(now_seconds());
    }
    if let Some(relative) = value.strip_prefix('-') {
        if let Some(seconds) = parse_duration(relative) {
            return Ok(now_seconds().saturating_sub(seconds));
        }
    }
    if let Ok(seconds) = value.parse::<i64>() {
        return Ok(seconds);
    }
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(value) {
        return Ok(timestamp.timestamp());
    }
    match value.parse::<f64>() {
        Ok(seconds)
            if seconds.is_finite() && seconds >= i64::MIN as f64 && seconds < i64::MAX as f64 =>
        {
            Ok(seconds.floor() as i64)
        }
        _ => Err(invalid()),
    }
}

fn parse_prom_time(value: Option<&str>, default: i64) -> Result<i64, String> {
    let Some(value) = value else {
        return Ok(default);
    };
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(value) {
        return Ok(timestamp.timestamp_millis());
    }
    let seconds = value
        .parse::<f64>()
        .map_err(|_| format!("invalid timestamp: {value}"))?;
    let millis = seconds * 1_000.0;
    if !millis.is_finite() || millis < i64::MIN as f64 || millis > i64::MAX as f64 {
        return Err(format!("timestamp out of range: {value}"));
    }
    Ok(millis.round() as i64)
}

fn parse_prom_step(value: Option<&str>, default: i64) -> Result<i64, String> {
    let Some(value) = value else {
        return Ok(default);
    };
    let millis = parse_prom_duration_millis(value, "step")?;
    if millis <= 0 {
        return Err("step must be at least 1ms".into());
    }
    Ok(millis)
}

fn parse_prom_lookback(value: Option<&str>, default: i64) -> Result<i64, String> {
    let Some(value) = value else {
        return Ok(default);
    };
    let millis = parse_prom_duration_millis(value, "lookback delta")?;
    Ok(if millis == 0 { default } else { millis })
}

fn parse_prom_request_lookback(value: Option<&str>, default: i64) -> Result<i64, String> {
    parse_prom_lookback(value, default).map_err(|_| {
        format!(
            "error parsing lookback delta duration: cannot parse \"{}\" to a valid duration",
            value.unwrap_or("")
        )
    })
}

fn metricsql_lookbacks(params: &Params) -> Result<(i64, i64), String> {
    if params.get("lookback_delta").is_some() && params.get("max_lookback").is_some() {
        return Err("lookback_delta and max_lookback cannot be used together".into());
    }
    let lookback = parse_prom_request_lookback(params.get("lookback_delta"), 300_000)?;
    let max_lookback = match params.get("max_lookback") {
        Some(value) => parse_prom_duration_millis(value, "max lookback").map_err(|_| {
            format!(
                "error parsing max lookback duration: cannot parse \"{value}\" to a valid duration"
            )
        })?,
        None if params.get("lookback_delta").is_some() => lookback,
        None => 0,
    };
    Ok((lookback, max_lookback))
}

fn parse_prom_duration_millis(value: &str, parameter: &str) -> Result<i64, String> {
    if let Ok(seconds) = value.parse::<f64>() {
        let millis = seconds * 1_000.0;
        if !millis.is_finite() || millis < 0.0 || millis > i64::MAX as f64 {
            return Err(format!("invalid {parameter}: {value}"));
        }
        return Ok(millis.round() as i64);
    }
    let duration = match promql_parser::util::parse_duration(value) {
        Ok(duration) => duration,
        Err(error) if error == "duration must be greater than 0" => return Ok(0),
        Err(error) => return Err(format!("invalid {parameter}: {error}")),
    };
    i64::try_from(duration.as_millis()).map_err(|_| format!("{parameter} overflow"))
}

fn parse_duration(value: &str) -> Option<i64> {
    let digits = value.bytes().take_while(u8::is_ascii_digit).count();
    let number = value.get(..digits)?.parse::<i64>().ok()?;
    let multiplier = match value.get(digits..)? {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        "w" => 604_800,
        _ => return None,
    };
    number.checked_mul(multiplier)
}

pub(crate) fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct QueryFeatures {
    table: MetricsTable,
    latest_frame: bool,
    raw_frame: bool,
    window_batches: bool,
    rollup_batches: bool,
    rollup_plan: bool,
    raw_frame_work_limit: bool,
    window_batch_work_limit: bool,
    latest_frame_work_limit: bool,
    latest_work_limit: bool,
    catalog_work_limit: bool,
    /// The extension answers selector-less label discovery from its label
    /// index (`timeless_label_names`, and `timeless_label_values` without a
    /// metric) instead of a pass over the catalog.
    label_index: bool,
}

impl QueryFeatures {
    pub(crate) fn discover(conn: &Connection, table: MetricsTable) -> Result<Self, String> {
        let mut stmt = conn
            .prepare(
                "SELECT name FROM pragma_module_list
                  WHERE name IN ('timeless_latest_frame', 'timeless_raw_frame',
                                 'timeless_window_batches', 'timeless_rollup_batches', \
                                 'timeless_rollup_plan')",
            )
            .map_err(|error| format!("discover query modules: {error}"))?;
        let modules = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|error| format!("read query modules: {error}"))?
            .collect::<Result<HashSet<_>, _>>()
            .map_err(|error| format!("collect query modules: {error}"))?;
        let capability_document: String = conn
            .query_row("SELECT timeless_capabilities()", [], |row| row.get(0))
            .map_err(|error| format!("read extension query capabilities: {error}"))?;
        let capabilities: serde_json::Value = serde_json::from_str(&capability_document)
            .map_err(|error| format!("decode extension query capabilities: {error}"))?;
        let has_work_limit =
            |surface: &str| capabilities["query_surfaces"][surface]["max_work_points"] == true;
        Ok(Self {
            table,
            latest_frame: modules.contains("timeless_latest_frame"),
            raw_frame: modules.contains("timeless_raw_frame"),
            window_batches: modules.contains("timeless_window_batches"),
            rollup_batches: modules.contains("timeless_rollup_batches"),
            rollup_plan: modules.contains("timeless_rollup_plan"),
            raw_frame_work_limit: has_work_limit("timeless_raw_frame"),
            window_batch_work_limit: has_work_limit("timeless_window_batches"),
            latest_frame_work_limit: has_work_limit("timeless_latest_frame"),
            latest_work_limit: has_work_limit("timeless_latest"),
            catalog_work_limit: has_work_limit("timeless_series")
                && capabilities["query_surfaces"]["timeless_series"]["max_catalog_bytes"] == true,
            label_index: capabilities["query_surfaces"]["timeless_label_names"]["all_series"]
                == true
                && capabilities["query_surfaces"]["timeless_label_values"]["all_series"] == true,
        })
    }
}

/// Successful top-level fused instant sums only; unrelated plans report zero.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct InstantSumProfile {
    pub api_promql_sum_queries: u64,
    pub api_promql_sum_catalog_ns: u64,
    pub api_promql_sum_raw_ns: u64,
    pub api_promql_sum_selection_ns: u64,
    pub api_promql_sum_grouping_ns: u64,
    pub api_promql_sum_budget_ns: u64,
    pub api_promql_sum_encode_ns: u64,
    pub api_promql_sum_input_points: u64,
    pub api_promql_sum_groups: u64,
    pub api_promql_sum_input_json_bytes: u64,
}
impl InstantSumProfile {
    pub(crate) fn add(&mut self, other: Self) {
        self.api_promql_sum_queries = self
            .api_promql_sum_queries
            .saturating_add(other.api_promql_sum_queries);
        self.api_promql_sum_catalog_ns = self
            .api_promql_sum_catalog_ns
            .saturating_add(other.api_promql_sum_catalog_ns);
        self.api_promql_sum_raw_ns = self
            .api_promql_sum_raw_ns
            .saturating_add(other.api_promql_sum_raw_ns);
        self.api_promql_sum_selection_ns = self
            .api_promql_sum_selection_ns
            .saturating_add(other.api_promql_sum_selection_ns);
        self.api_promql_sum_grouping_ns = self
            .api_promql_sum_grouping_ns
            .saturating_add(other.api_promql_sum_grouping_ns);
        self.api_promql_sum_budget_ns = self
            .api_promql_sum_budget_ns
            .saturating_add(other.api_promql_sum_budget_ns);
        self.api_promql_sum_encode_ns = self
            .api_promql_sum_encode_ns
            .saturating_add(other.api_promql_sum_encode_ns);
        self.api_promql_sum_input_points = self
            .api_promql_sum_input_points
            .saturating_add(other.api_promql_sum_input_points);
        self.api_promql_sum_groups = self
            .api_promql_sum_groups
            .saturating_add(other.api_promql_sum_groups);
        self.api_promql_sum_input_json_bytes = self
            .api_promql_sum_input_json_bytes
            .saturating_add(other.api_promql_sum_input_json_bytes);
    }
}
fn profile_elapsed(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

pub(crate) struct ReadOutput {
    pub sum_profile: InstantSumProfile,
    pub body: Vec<u8>,
    pub frame_bytes: usize,
    pub series: u64,
    pub points: u64,
    /// Evaluator points materialized only to feed a parent AST node. Final
    /// result points are reported separately in `points`.
    pub intermediate_points: u64,
    pub rows: u64,
}

pub(crate) fn execute(
    conn: &Connection,
    features: QueryFeatures,
    request: ReadRequest,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    match request {
        ReadRequest::Native { request, limits } => {
            native::execute(conn, features, request, limits, cancelled)
        }
        ReadRequest::Prometheus {
            query,
            plan,
            start,
            stop,
            step,
            instant,
            limits,
        } => {
            let mut annotations = PromAnnotations::default();
            let mut output = execute_prometheus(
                conn,
                features,
                &plan,
                start,
                stop,
                step,
                instant,
                start,
                stop,
                limits,
                &mut annotations,
                cancelled,
            )?;
            annotations.append_to_success(&query, &mut output, limits)?;
            Ok(output)
        }
    }
}

fn check_cancelled(cancelled: &AtomicBool) -> Result<(), String> {
    if cancelled.load(Ordering::Acquire) {
        Err("query cancelled".into())
    } else {
        Ok(())
    }
}

fn admit_prometheus_point(current_points: u64, limits: PromQueryLimits) -> Result<(), String> {
    if current_points >= limits.max_result_points as u64 {
        Err(format!(
            "query exceeded the maximum result-point limit of {}",
            limits.max_result_points
        ))
    } else {
        Ok(())
    }
}

fn enforce_prometheus_output(
    body: &[u8],
    result_points: u64,
    limits: PromQueryLimits,
) -> Result<(), String> {
    if result_points > limits.max_result_points as u64 {
        return Err(format!(
            "query exceeded the maximum result-point limit of {}",
            limits.max_result_points
        ));
    }
    if body.len() > limits.max_response_bytes {
        return Err(format!(
            "query exceeded the maximum response-size limit of {} bytes",
            limits.max_response_bytes
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct SeriesMeta {
    id: i64,
    metric: String,
    labels_json: String,
    labels: BTreeMap<String, String>,
}

/// Attach operator guidance to a catalog-budget rejection. A bare
/// "limit exceeded" does not tell a large deployment which setting to raise,
/// so name the dedicated catalog settings and the escape hatch.
fn catalog_error(context: &str, error: impl std::fmt::Display) -> String {
    let error = error.to_string();
    if error.contains("catalog work point limit") || error.contains("catalog byte limit") {
        format!(
            "{context}: {error}; raise TIMELESS_METRICS_PROMQL_MAX_CATALOG_SERIES / \
             TIMELESS_METRICS_PROMQL_MAX_CATALOG_BYTES (0 disables the ceiling), \
             or narrow the metric selector"
        )
    } else {
        format!("{context}: {error}")
    }
}

fn catalog(
    conn: &Connection,
    table: MetricsTable,
    metric: &str,
    filter: &FilterPlan,
    limits: PromQueryLimits,
) -> Result<Vec<SeriesMeta>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT series_id, labels
               FROM timeless_series('{}', ?1, ?2, ?3, ?4)
              ORDER BY labels, series_id",
            table.name()
        ))
        .map_err(|error| catalog_error("prepare series catalog", error))?;
    let rows = stmt
        .query_map(
            params![
                metric,
                filter.pushdown_json,
                crate::catalog_limit_sql(limits.max_catalog_series),
                crate::catalog_limit_sql(limits.max_catalog_bytes)
            ],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )
        .map_err(|error| catalog_error("query series catalog", error))?;
    let mut output = Vec::new();
    for row in rows {
        let (id, labels_json) = row.map_err(|error| format!("read series catalog: {error}"))?;
        let labels = decode_labels(&labels_json)?;
        if filter.matches(&labels) {
            output.push(SeriesMeta {
                id,
                metric: metric.to_string(),
                labels_json,
                labels,
            });
        }
    }
    Ok(output)
}

fn prometheus_catalogs(
    conn: &Connection,
    table: MetricsTable,
    selector: &Selector,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<Vec<(String, Vec<SeriesMeta>)>, String> {
    if let MetricSelection::Exact(metric) = &selector.metric {
        let catalog = catalog(conn, table, metric, &selector.filter, limits)?;
        return Ok(if catalog.is_empty() {
            Vec::new()
        } else {
            vec![(metric.clone(), catalog)]
        });
    }

    let mut stmt = conn
        .prepare(&format!(
            "SELECT series_id, name, labels
               FROM timeless_series('{}', NULL, NULL, ?1, ?2)
              ORDER BY name, labels, series_id",
            table.name()
        ))
        .map_err(|error| catalog_error("prepare PromQL complete series catalog", error))?;
    let mut rows = stmt
        .query(params![
            crate::catalog_limit_sql(limits.max_catalog_series),
            crate::catalog_limit_sql(limits.max_catalog_bytes)
        ])
        .map_err(|error| catalog_error("query PromQL complete series catalog", error))?;
    let mut considered = 0_usize;
    let mut selected_bytes = 0_usize;
    let mut grouped = BTreeMap::<String, Vec<SeriesMeta>>::new();
    while let Some(row) = rows
        .next()
        .map_err(|error| catalog_error("read PromQL complete series catalog", error))?
    {
        check_cancelled(cancelled)?;
        considered = considered.saturating_add(1);
        if limits.max_catalog_series != 0 && considered > limits.max_catalog_series {
            return Err(format!(
                "query exceeded the maximum catalog-work limit of {} series; \
                 raise TIMELESS_METRICS_PROMQL_MAX_CATALOG_SERIES (0 disables the \
                 ceiling), or narrow the selector",
                limits.max_catalog_series
            ));
        }
        let id = row
            .get::<_, i64>(0)
            .map_err(|error| format!("read PromQL catalog series id: {error}"))?;
        let metric = row
            .get::<_, String>(1)
            .map_err(|error| format!("read PromQL catalog metric: {error}"))?;
        let selected_metric = match &selector.metric {
            MetricSelection::Regex(regex) => regex.is_match(&metric),
            MetricSelection::Matchers(matchers) => matchers
                .iter()
                .all(|matcher| matcher.matches_value(&metric)),
            MetricSelection::All => true,
            MetricSelection::Exact(_) => unreachable!("handled before complete scan"),
        };
        if !selected_metric {
            continue;
        }
        let labels_json = row
            .get::<_, String>(2)
            .map_err(|error| format!("read PromQL catalog labels: {error}"))?;
        let labels = decode_labels(&labels_json)?;
        if !selector.filter.matches(&labels) {
            continue;
        }
        selected_bytes = selected_bytes
            .checked_add(metric.len())
            .and_then(|bytes| bytes.checked_add(labels_json.len()))
            .ok_or_else(|| "PromQL catalog byte accounting overflow".to_string())?;
        if limits.max_catalog_bytes != 0 && selected_bytes > limits.max_catalog_bytes {
            return Err(format!(
                "query exceeded the maximum catalog-size limit of {} bytes; \
                 raise TIMELESS_METRICS_PROMQL_MAX_CATALOG_BYTES (0 disables the \
                 ceiling), or narrow the selector",
                limits.max_catalog_bytes
            ));
        }
        grouped.entry(metric.clone()).or_default().push(SeriesMeta {
            id,
            metric,
            labels_json,
            labels,
        });
    }
    Ok(grouped.into_iter().collect())
}

// The points a query keeps from the windows it reads, against
// `max_work_points`. What it decoded to find them is bounded apart, by
// `max_storage_points`, before any payload is read.
fn consume_prometheus_work(
    remaining: &mut usize,
    work_points: usize,
    limits: PromQueryLimits,
) -> Result<(), String> {
    *remaining = remaining.checked_sub(work_points).ok_or_else(|| {
        let kept = limits
            .max_work_points
            .saturating_sub(*remaining)
            .saturating_add(work_points);
        format!(
            "work point limit {} exceeded ({kept} points kept from storage)",
            limits.max_work_points
        )
    })?;
    Ok(())
}

fn decode_labels(value: &str) -> Result<BTreeMap<String, String>, String> {
    serde_json::from_str(value).map_err(|error| format!("decode canonical labels: {error}"))
}

#[derive(Clone, Copy, Debug)]
struct LatestRow {
    id: i64,
    timestamp: i64,
    value: Option<f64>,
}

struct RawQuery {
    series: Vec<RawSeries>,
    frame: Option<Vec<u8>>,
    frame_bytes: usize,
}

struct RawSeries {
    id: i64,
    data: RawSeriesData,
}

enum RawSeriesData {
    Frame {
        timestamps_start: usize,
        values_start: usize,
        count: usize,
    },
    Owned {
        timestamps: Vec<i64>,
        values: Vec<f64>,
    },
}

impl RawSeries {
    fn len(&self) -> usize {
        match &self.data {
            RawSeriesData::Frame { count, .. } => *count,
            RawSeriesData::Owned { timestamps, .. } => timestamps.len(),
        }
    }

    fn timestamp(&self, frame: Option<&[u8]>, index: usize) -> Result<i64, String> {
        match &self.data {
            RawSeriesData::Frame {
                timestamps_start,
                count,
                ..
            } if index < *count => Ok(i64_at(
                frame.ok_or_else(|| "raw frame storage is missing".to_string())?,
                timestamps_start + index * 8,
            )),
            RawSeriesData::Owned { timestamps, .. } => timestamps
                .get(index)
                .copied()
                .ok_or_else(|| "raw row timestamp index out of bounds".into()),
            RawSeriesData::Frame { .. } => Err("raw frame timestamp index out of bounds".into()),
        }
    }

    fn value(&self, frame: Option<&[u8]>, index: usize) -> Result<f64, String> {
        match &self.data {
            RawSeriesData::Frame {
                values_start,
                count,
                ..
            } if index < *count => Ok(f64::from_bits(u64_at(
                frame.ok_or_else(|| "raw frame storage is missing".to_string())?,
                values_start + index * 8,
            ))),
            RawSeriesData::Owned { values, .. } => values
                .get(index)
                .copied()
                .ok_or_else(|| "raw row value index out of bounds".into()),
            RawSeriesData::Frame { .. } => Err("raw frame value index out of bounds".into()),
        }
    }
}

fn raw_query(
    conn: &Connection,
    features: QueryFeatures,
    metric: &str,
    filter: &FilterPlan,
    start: i64,
    stop: i64,
    max_work_points: Option<usize>,
) -> Result<RawQuery, String> {
    let max_work_points = max_work_points
        .map(i64::try_from)
        .transpose()
        .map_err(|_| "PromQL max_work_points exceeds SQLite INTEGER range".to_string())?;
    if max_work_points.is_some() && (!features.raw_frame || !features.raw_frame_work_limit) {
        return Err(
            "incompatible extension: timeless_raw_frame max_work_points capability is required for bounded PromQL execution"
                .into(),
        );
    }
    if features.raw_frame {
        let frame: Option<Vec<u8>> = match max_work_points {
            Some(limit) => conn.query_row(
                &format!(
                    "SELECT frame FROM timeless_raw_frame('{}', ?1, ?2, ?3, ?4, ?5)",
                    features.table.name()
                ),
                params![metric, filter.pushdown_json, start, stop, limit],
                |row| row.get(0),
            ),
            None => conn.query_row(
                &format!(
                    "SELECT frame FROM timeless_raw_frame('{}', ?1, ?2, ?3, ?4)",
                    features.table.name()
                ),
                params![metric, filter.pushdown_json, start, stop],
                |row| row.get(0),
            ),
        }
        .optional()
        .map_err(|error| format!("query raw frame: {error}"))?;
        return match frame {
            Some(frame) => {
                let frame_bytes = frame.len();
                Ok(RawQuery {
                    series: decode_raw_frame(&frame)?,
                    frame: Some(frame),
                    frame_bytes,
                })
            }
            None => Ok(RawQuery {
                series: Vec::new(),
                frame: None,
                frame_bytes: 0,
            }),
        };
    }

    let mut stmt = conn
        .prepare(&format!(
            "SELECT series_id, ts, value
               FROM timeless_raw('{}', ?1, ?2, ?3, ?4)
              ORDER BY series_id, ts",
            features.table.name()
        ))
        .map_err(|error| format!("prepare raw row fallback: {error}"))?;
    let mut rows = stmt
        .query(params![metric, filter.pushdown_json, start, stop])
        .map_err(|error| format!("query raw row fallback: {error}"))?;
    let mut series = Vec::<RawSeries>::new();
    let mut observed_points = 0_usize;
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("read raw row fallback: {error}"))?
    {
        let id: i64 = row
            .get(0)
            .map_err(|error| format!("read raw series id: {error}"))?;
        if series.last().is_none_or(|current| current.id != id) {
            series.push(RawSeries {
                id,
                data: RawSeriesData::Owned {
                    timestamps: Vec::new(),
                    values: Vec::new(),
                },
            });
        }
        let current = series.last_mut().expect("series inserted above");
        let RawSeriesData::Owned { timestamps, values } = &mut current.data else {
            unreachable!("row fallback always uses owned columns")
        };
        timestamps.push(
            row.get(1)
                .map_err(|error| format!("read raw timestamp: {error}"))?,
        );
        values.push(
            row.get(2)
                .map_err(|error| format!("read raw value: {error}"))?,
        );
        observed_points = observed_points.saturating_add(1);
        if let Some(limit) = max_work_points.filter(|limit| observed_points > *limit as usize) {
            return Err(format!(
                "raw batch work point limit {limit} exceeded (candidate points: {observed_points})"
            ));
        }
    }
    Ok(RawQuery {
        series,
        frame: None,
        frame_bytes: 0,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus(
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
) -> Result<ReadOutput, String> {
    match plan {
        PromPlan::Scalar(value) => {
            execute_prometheus_scalar(*value, start, stop, step, instant, limits, cancelled)
        }
        PromPlan::String(value) => execute_prometheus_string(value, start, instant, limits),
        PromPlan::KeepMetricNames(inner) => execute_prometheus_keep_metric_names(
            conn,
            features,
            inner,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Unary(inner) => execute_prometheus_unary(
            conn,
            features,
            inner,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Function(function) => execute_prometheus_function(
            conn,
            features,
            function,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::LabelReplace(label_replace) => execute_prometheus_label_replace(
            conn,
            features,
            label_replace,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::LabelJoin(label_join) => execute_prometheus_label_join(
            conn,
            features,
            label_join,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Absent(absent) => execute_prometheus_absent(
            conn,
            features,
            absent,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Sort(sort) => execute_prometheus_sort(
            conn,
            features,
            sort,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Conversion(conversion) => execute_prometheus_conversion(
            conn,
            features,
            conversion,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Time => execute_prometheus_time(start, stop, step, instant, limits, cancelled),
        PromPlan::Timestamp(timestamp) => execute_prometheus_timestamp(
            conn,
            features,
            timestamp,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::Calendar(calendar) => execute_prometheus_calendar(
            conn,
            features,
            calendar,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::HistogramQuantile(histogram) => execute_prometheus_histogram_quantile(
            conn,
            features,
            histogram,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::HistogramFraction(histogram) => execute_prometheus_histogram_fraction(
            conn,
            features,
            histogram,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::MetricsHistogramQuantiles(histogram) => metricsql::execute_histogram_quantiles(
            conn,
            features,
            histogram,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::MetricsUnion(union) => metricsql::execute_union(
            conn,
            features,
            union,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::MetricsAlias(alias) => metricsql::execute_alias(
            conn,
            features,
            alias,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::MetricsLabels(labels) => metricsql::execute_labels(
            conn,
            features,
            labels,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::MetricsDynamicRollup(rollup) => metricsql::execute_dynamic_rollup(
            conn,
            features,
            rollup,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            false,
            cancelled,
        ),
        PromPlan::MetricsRangeAggregate(range) => metricsql::execute_range_aggregate(
            conn,
            features,
            range,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::MetricsBinary(binary) => metricsql::execute_binary(
            conn,
            features,
            binary,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::Binary(binary) => execute_prometheus_binary(
            conn,
            features,
            binary,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::Aggregate(aggregate) => execute_prometheus_aggregate(
            conn,
            features,
            aggregate,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Selector { selector, lookback } => execute_prometheus_selector(
            conn,
            features,
            selector,
            start,
            stop,
            step,
            *lookback,
            instant,
            query_start,
            query_end,
            limits,
            cancelled,
        ),
        PromPlan::RangeReduction(range) => execute_prometheus_range_reduction_plan(
            conn,
            features,
            range,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            false,
            cancelled,
        ),
        PromPlan::RangeSelector { selector, window } => execute_prometheus_range_selector(
            conn,
            features,
            selector,
            stop,
            *window,
            query_start,
            query_end,
            limits,
            cancelled,
        ),
        PromPlan::Subquery(subquery) => execute_prometheus_subquery(
            conn,
            features,
            subquery,
            start,
            stop,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_keep_metric_names(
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
) -> Result<ReadOutput, String> {
    match plan {
        PromPlan::Function(function) => execute_prometheus_function(
            conn,
            features,
            function,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::Timestamp(timestamp) => execute_prometheus_timestamp(
            conn,
            features,
            timestamp,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::Calendar(calendar) => execute_prometheus_calendar(
            conn,
            features,
            calendar,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::HistogramQuantile(histogram) => execute_prometheus_histogram_quantile(
            conn,
            features,
            histogram,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::HistogramFraction(histogram) => execute_prometheus_histogram_fraction(
            conn,
            features,
            histogram,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::MetricsHistogramQuantiles(histogram) => metricsql::execute_histogram_quantiles(
            conn,
            features,
            histogram,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::MetricsBinary(binary) => metricsql::execute_binary(
            conn,
            features,
            binary,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::MetricsDynamicRollup(rollup) => metricsql::execute_dynamic_rollup(
            conn,
            features,
            rollup,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            true,
            cancelled,
        ),
        // VictoriaMetrics resets the metric group inside range_* before the
        // outer keep_metric_names modifier is observed, so this path must be
        // identical to ordinary range_* execution.
        PromPlan::MetricsRangeAggregate(range) => metricsql::execute_range_aggregate(
            conn,
            features,
            range,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            cancelled,
        ),
        PromPlan::Binary(binary) => execute_prometheus_binary(
            conn,
            features,
            binary,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        PromPlan::RangeReduction(range) => execute_prometheus_range_reduction_plan(
            conn,
            features,
            range,
            start,
            stop,
            step,
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            true,
            cancelled,
        ),
        // Functions that already retain their input labels, or return a
        // scalar/nameless result, need no alternate storage or execution path.
        _ => execute_prometheus(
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
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_range_reduction_plan(
    conn: &Connection,
    features: QueryFeatures,
    range: &PromRangePlan,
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
    let (parameters, parameter_frame_bytes, parameter_intermediate_points) =
        if let Some(parameter) = &range.parameter {
            let output = execute_prometheus(
                conn,
                features,
                parameter,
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
            let frame_bytes = output.frame_bytes;
            let intermediate_points = output.intermediate_points.saturating_add(output.points);
            let IntermediateValue::Scalar(points) = decode_prometheus_intermediate(
                &output.body,
                PromValueType::Scalar,
                instant,
                limits,
                cancelled,
            )?
            else {
                unreachable!("range parameter type was checked while lowering")
            };
            (Some(points), frame_bytes, intermediate_points)
        } else {
            (None, 0, 0)
        };
    enforce_intermediate_work(parameter_intermediate_points, limits)?;
    let annotation_position = range.source.as_ref().map_or(0, |source| {
        if matches!(&range.input, PromRangeInput::Subquery(_)) {
            source.start
        } else {
            source.argument(0)
        }
    });

    let mut output = match &range.input {
        PromRangeInput::Selector { selector, window }
            if features.window_batches
                && features.window_batch_work_limit
                && range.op.native_name().is_some()
                && matches!(selector.metric, MetricSelection::Exact(_))
                && selector.timing.is_default()
                && [start, stop, step, *window]
                    .into_iter()
                    .all(|value| value % 1_000 == 0) =>
        {
            let MetricSelection::Exact(metric) = &selector.metric else {
                unreachable!("exact metric required by window guard")
            };
            execute_prometheus_window(
                conn,
                features.table,
                metric,
                &selector.filter,
                start / 1_000,
                stop / 1_000,
                step / 1_000,
                *window / 1_000,
                range.op,
                instant,
                limits,
                keep_metric_names,
                cancelled,
            )?
        }
        PromRangeInput::Selector { selector, window } => execute_prometheus_range_raw(
            conn,
            features,
            selector,
            start,
            stop,
            step,
            *window,
            range.op,
            parameters.as_deref(),
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            annotation_position,
            keep_metric_names,
            cancelled,
        )?,
        PromRangeInput::Subquery(subquery) => execute_prometheus_range_subquery(
            conn,
            features,
            subquery,
            range.metricsql_dynamic.as_ref(),
            start,
            stop,
            step,
            range.op,
            parameters.as_deref(),
            instant,
            query_start,
            query_end,
            limits,
            annotations,
            annotation_position,
            keep_metric_names,
            cancelled,
        )?,
    };
    if matches!(range.op, PromRangeOp::Rate | PromRangeOp::Increase)
        && output.points > 0
        && matches!(&range.input, PromRangeInput::Selector { selector, .. } if matches!(&selector.metric, MetricSelection::Exact(metric) if !prometheus_counter_name(metric)))
    {
        let PromRangeInput::Selector { selector, .. } = &range.input else {
            unreachable!("guarded selector")
        };
        let MetricSelection::Exact(metric) = &selector.metric else {
            unreachable!("guarded exact metric")
        };
        annotations.possible_non_counter(metric, annotation_position);
    }
    if range.op == PromRangeOp::Quantile && output.points > 0 {
        for &(_, quantile) in parameters.as_deref().unwrap_or_default() {
            if quantile.is_nan() || !(0.0..=1.0).contains(&quantile) {
                annotations.invalid_quantile(quantile, annotation_position);
            }
        }
    }
    output.frame_bytes = output.frame_bytes.saturating_add(parameter_frame_bytes);
    output.intermediate_points = output
        .intermediate_points
        .saturating_add(parameter_intermediate_points);
    enforce_intermediate_work(output.intermediate_points, limits)?;
    Ok(output)
}

#[derive(Debug)]
struct IntermediateSeries {
    labels: BTreeMap<String, String>,
    points: Vec<(i64, f64)>,
}

#[derive(Debug)]
enum IntermediateValue {
    Scalar(Vec<(i64, f64)>),
    Vector(Vec<IntermediateSeries>),
}

type PromMatchingKey = Vec<(String, String)>;
type PromStepGroups<'a> = BTreeMap<&'a PromMatchingKey, Vec<(usize, f64)>>;
type PromRankGroupKey = (BTreeMap<String, String>, i64);
type PromRankCandidates<'a> = BTreeMap<PromRankGroupKey, Vec<(&'a BTreeMap<String, String>, f64)>>;

impl IntermediateValue {
    fn points(&self) -> u64 {
        match self {
            Self::Scalar(points) => points.len() as u64,
            Self::Vector(series) => series.iter().map(|series| series.points.len() as u64).sum(),
        }
    }
}

impl PromAggregateGrouping {
    fn output_labels(&self, labels: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        match self {
            Self::All => BTreeMap::new(),
            Self::By(names) => labels
                .iter()
                .filter(|(name, value)| names.contains(*name) && !value.is_empty())
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
            Self::Without(names) => labels
                .iter()
                .filter(|(name, value)| {
                    name.as_str() != "__name__" && !names.contains(*name) && !value.is_empty()
                })
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_aggregate(
    conn: &Connection,
    features: QueryFeatures,
    aggregate: &PromAggregatePlan,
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
    if instant && aggregate.op == PromAggregateOp::Sum && aggregate.param.is_none() {
        if let PromPlan::Selector { selector, lookback } = aggregate.inner.as_ref() {
            if let MetricSelection::Exact(metric) = &selector.metric {
                return execute_instant_sum_selector(
                    conn,
                    features,
                    aggregate,
                    selector,
                    metric,
                    start,
                    *lookback,
                    query_start,
                    query_end,
                    limits,
                    cancelled,
                );
            }
        }
    }
    execute_prometheus_aggregate_rows(
        conn,
        features,
        aggregate,
        start,
        stop,
        step,
        instant,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_aggregate_rows(
    conn: &Connection,
    features: QueryFeatures,
    aggregate: &PromAggregatePlan,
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
    let child = execute_prometheus(
        conn,
        features,
        &aggregate.inner,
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
    let mut frame_bytes = child.frame_bytes;
    let value = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?;
    let IntermediateValue::Vector(series) = value else {
        unreachable!("aggregation child type was checked while lowering")
    };
    let params = if let Some(param) = &aggregate.param {
        check_cancelled(cancelled)?;
        let output = execute_prometheus(
            conn,
            features,
            param,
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
        intermediate_points = intermediate_points
            .saturating_add(output.intermediate_points)
            .saturating_add(output.points);
        frame_bytes = frame_bytes.saturating_add(output.frame_bytes);
        let IntermediateValue::Scalar(points) = decode_prometheus_intermediate(
            &output.body,
            PromValueType::Scalar,
            instant,
            limits,
            cancelled,
        )?
        else {
            unreachable!("aggregation parameter type was checked while lowering")
        };
        Some(points)
    } else {
        None
    };
    enforce_intermediate_work(intermediate_points, limits)?;
    if aggregate.op == PromAggregateOp::Quantile {
        let position = aggregate
            .source
            .as_ref()
            .map_or(0, |source| source.argument(0));
        let parameters = params.as_deref().unwrap_or_default();
        if parameters.iter().any(|(_, value)| value.is_nan()) {
            annotations.invalid_quantile(f64::NAN, position);
        } else {
            let maximum = parameters
                .iter()
                .map(|(_, value)| *value)
                .fold(f64::NEG_INFINITY, f64::max);
            let minimum = parameters
                .iter()
                .map(|(_, value)| *value)
                .fold(f64::INFINITY, f64::min);
            if maximum > 1.0 {
                annotations.invalid_quantile(maximum, position);
            }
            if minimum < 0.0 {
                annotations.invalid_quantile(minimum, position);
            }
        }
    }
    let series = if aggregate.op.is_ranked() {
        apply_prometheus_ranked(
            aggregate,
            series,
            params.as_deref().unwrap_or_default(),
            instant,
            cancelled,
        )?
    } else if aggregate.op == PromAggregateOp::Quantile {
        apply_prometheus_quantile(
            aggregate,
            series,
            params.as_deref().unwrap_or_default(),
            cancelled,
        )?
    } else if aggregate.op == PromAggregateOp::CountValues {
        apply_prometheus_count_values(aggregate, series, cancelled)?
    } else {
        apply_prometheus_aggregate(aggregate, series, cancelled)?
    };
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

/// Fuse only the immediate instant-selector/sum boundary. The raw frame keeps
/// the selector's last-in-stable-order duplicate rule and IEEE values. Native
/// latest currently uses first-at-timestamp and cannot substitute for it.
#[allow(clippy::too_many_arguments)]
fn execute_instant_sum_selector(
    conn: &Connection,
    features: QueryFeatures,
    aggregate: &PromAggregatePlan,
    selector: &Selector,
    metric: &str,
    timestamp: i64,
    lookback: i64,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let mut profile = InstantSumProfile {
        api_promql_sum_queries: 1,
        ..Default::default()
    };
    let selection_time = selector
        .timing
        .selection_time(timestamp, query_start, query_end)?;
    let lower = selection_time.saturating_sub(lookback);
    let started = Instant::now();
    let catalog = catalog(conn, features.table, metric, &selector.filter, limits)?;
    profile.api_promql_sum_catalog_ns = profile_elapsed(started);
    let started = Instant::now();
    let raw = if catalog.is_empty() {
        RawQuery {
            series: Vec::new(),
            frame: None,
            frame_bytes: 0,
        }
    } else {
        raw_query(
            conn,
            features,
            metric,
            &selector.filter,
            storage_seconds_floor(lower),
            storage_seconds_floor(selection_time),
            Some(limits.max_storage_points),
        )?
    };
    let mut remaining_work = limits.max_work_points;
    // One point a series: this is an instant read, and the answer is the
    // last sample of each series within the lookback (#90). What is
    // decoded to find it is bounded by max_storage_points above.
    consume_prometheus_work(&mut remaining_work, raw.series.len(), limits)?;
    profile.api_promql_sum_raw_ns = profile_elapsed(started);
    let started = Instant::now();
    let by_id: HashMap<_, _> = raw
        .series
        .iter()
        .map(|series| (series.id, series))
        .collect();
    profile.api_promql_sum_selection_ns = profile_elapsed(started);
    let mut groups = BTreeMap::<BTreeMap<String, String>, PromAggregateState>::new();
    // Preserve the old child-vector response bound without retaining that
    // vector. Reuse one serialized item as an exact byte-budget scratch space.
    let mut scratch = Vec::new();
    write_prometheus_prefix(&mut scratch, true);
    let mut child_bytes = scratch.len();
    enforce_prometheus_output(&scratch, 0, limits)?;
    let mut points = 0_u64;
    for mut meta in catalog {
        check_cancelled(cancelled)?;
        let Some(series) = by_id.get(&meta.id) else {
            continue;
        };
        // The row executor checks a tentative item's prefix before it knows
        // whether lookback will emit a point. Preserve that exact bound too.
        let started = Instant::now();
        scratch.clear();
        if points > 0 {
            scratch.push(b',');
        }
        write_prometheus_item_prefix(&mut scratch, Some(metric), &meta.labels, true, limits)?;
        if child_bytes
            .checked_add(scratch.len())
            .ok_or("PromQL child byte accounting overflow")?
            > limits.max_response_bytes
        {
            return Err(prometheus_response_limit_error(limits));
        }
        profile.api_promql_sum_budget_ns = profile
            .api_promql_sum_budget_ns
            .saturating_add(profile_elapsed(started));
        let started = Instant::now();
        let mut selected = None;
        for index in (0..series.len()).rev() {
            check_cancelled(cancelled)?;
            let time = seconds_to_millis(series.timestamp(raw.frame.as_deref(), index)?);
            if time <= lower {
                break;
            }
            if time <= selection_time {
                selected = Some(series.value(raw.frame.as_deref(), index)?);
                break;
            }
        }
        profile.api_promql_sum_selection_ns = profile
            .api_promql_sum_selection_ns
            .saturating_add(profile_elapsed(started));
        // A series whose newest sample is the stale marker is not in the
        // answer: the marker says the series ended at that sample.
        let Some(value) = selected else { continue };
        if is_prometheus_stale_nan(value) {
            continue;
        };
        admit_prometheus_point(points, limits)?;
        points += 1;
        enforce_intermediate_work(points, limits)?;
        let started = Instant::now();
        write_prometheus_sample(&mut scratch, timestamp, value)?;
        write_prometheus_item_suffix(&mut scratch, true);
        child_bytes = child_bytes
            .checked_add(scratch.len())
            .ok_or("PromQL child byte accounting overflow")?;
        if child_bytes > limits.max_response_bytes {
            return Err(prometheus_response_limit_error(limits));
        }
        profile.api_promql_sum_budget_ns = profile
            .api_promql_sum_budget_ns
            .saturating_add(profile_elapsed(started));
        let started = Instant::now();
        // Match PrometheusLabels' authoritative metric-name override.
        meta.labels.insert("__name__".into(), metric.to_owned());
        let labels = aggregate.grouping.output_labels(&meta.labels);
        match groups.entry(labels) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(PromAggregateState::new(PromAggregateOp::Sum, value));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().add(PromAggregateOp::Sum, value);
            }
        }
        profile.api_promql_sum_grouping_ns = profile
            .api_promql_sum_grouping_ns
            .saturating_add(profile_elapsed(started));
    }
    scratch.clear();
    write_prometheus_suffix(&mut scratch);
    child_bytes = child_bytes
        .checked_add(scratch.len())
        .ok_or("PromQL child byte accounting overflow")?;
    if child_bytes > limits.max_response_bytes {
        return Err(prometheus_response_limit_error(limits));
    }
    profile.api_promql_sum_input_json_bytes = child_bytes as u64;
    profile.api_promql_sum_input_points = points;
    profile.api_promql_sum_groups = groups.len() as u64;
    let started = Instant::now();
    let mut series = Vec::with_capacity(groups.len());
    for (labels, state) in groups {
        check_cancelled(cancelled)?;
        series.push(IntermediateSeries {
            labels,
            points: vec![(timestamp, state.finish(PromAggregateOp::Sum))],
        });
    }
    let mut output = encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        true,
        raw.frame_bytes,
        points,
        limits,
        cancelled,
    )?;
    profile.api_promql_sum_encode_ns = profile_elapsed(started);
    output.sum_profile = profile;
    Ok(output)
}

impl PromAggregateOp {
    fn is_ranked(self) -> bool {
        matches!(self, Self::TopK | Self::BottomK)
    }
}

fn apply_prometheus_ranked(
    aggregate: &PromAggregatePlan,
    series: Vec<IntermediateSeries>,
    params: &[(i64, f64)],
    instant: bool,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    if params.iter().any(|(_, value)| value.is_nan()) {
        return Err("Parameter value is NaN".into());
    }
    let max_param = params
        .iter()
        .map(|(_, value)| *value)
        .fold(f64::NEG_INFINITY, f64::max);
    if max_param < 1.0 {
        return Ok(Vec::new());
    }
    let min_param = params
        .iter()
        .map(|(_, value)| *value)
        .fold(f64::INFINITY, f64::min);
    if min_param <= i64::MIN as f64 {
        return Err(format!(
            "Scalar value {} underflows int64",
            format_prometheus_value(min_param)
        ));
    }
    if max_param >= i64::MAX as f64 {
        return Err(format!(
            "Scalar value {} overflows int64",
            format_prometheus_value(max_param)
        ));
    }
    let params: BTreeMap<i64, f64> = params.iter().copied().collect();
    let mut groups: PromRankCandidates<'_> = BTreeMap::new();
    for item in &series {
        check_cancelled(cancelled)?;
        let group_labels = aggregate.grouping.output_labels(&item.labels);
        for (timestamp, value) in &item.points {
            check_cancelled(cancelled)?;
            groups
                .entry((group_labels.clone(), *timestamp))
                .or_default()
                .push((&item.labels, *value));
        }
    }

    let mut selected = Vec::new();
    for ((_group, timestamp), mut values) in groups {
        check_cancelled(cancelled)?;
        let Some(param) = params.get(&timestamp) else {
            continue;
        };
        let k = (*param as i64).max(0) as usize;
        if k == 0 {
            continue;
        }
        values.sort_by(|(left_labels, left), (right_labels, right)| {
            prometheus_rank_order(aggregate.op, *left, *right)
                .then_with(|| left_labels.cmp(right_labels))
        });
        selected.extend(
            values
                .into_iter()
                .take(k)
                .map(|(labels, value)| (labels.clone(), timestamp, value)),
        );
    }

    if instant {
        return Ok(selected
            .into_iter()
            .map(|(labels, timestamp, value)| IntermediateSeries {
                labels,
                points: vec![(timestamp, value)],
            })
            .collect());
    }
    let mut output: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();
    for (labels, timestamp, value) in selected {
        output.entry(labels).or_default().push((timestamp, value));
    }
    Ok(output
        .into_iter()
        .map(|(labels, points)| IntermediateSeries { labels, points })
        .collect())
}

fn prometheus_rank_order(op: PromAggregateOp, left: f64, right: f64) -> std::cmp::Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) if op == PromAggregateOp::TopK => right.total_cmp(&left),
        (false, false) => left.total_cmp(&right),
    }
}

fn apply_prometheus_quantile(
    aggregate: &PromAggregatePlan,
    series: Vec<IntermediateSeries>,
    params: &[(i64, f64)],
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let params: BTreeMap<i64, f64> = params.iter().copied().collect();
    let mut groups: BTreeMap<BTreeMap<String, String>, BTreeMap<i64, Vec<f64>>> = BTreeMap::new();
    for item in series {
        check_cancelled(cancelled)?;
        let labels = aggregate.grouping.output_labels(&item.labels);
        let group = groups.entry(labels).or_default();
        for (timestamp, value) in item.points {
            check_cancelled(cancelled)?;
            group.entry(timestamp).or_default().push(value);
        }
    }
    Ok(groups
        .into_iter()
        .map(|(labels, points)| IntermediateSeries {
            labels,
            points: points
                .into_iter()
                .filter_map(|(timestamp, mut values)| {
                    let quantile = params.get(&timestamp)?;
                    Some((timestamp, prometheus_quantile(*quantile, &mut values)))
                })
                .collect(),
        })
        .collect())
}

fn prometheus_quantile(quantile: f64, values: &mut [f64]) -> f64 {
    if values.is_empty() || quantile.is_nan() {
        return f64::NAN;
    }
    if quantile < 0.0 {
        return f64::NEG_INFINITY;
    }
    if quantile > 1.0 {
        return f64::INFINITY;
    }
    values.sort_by(|left, right| match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (false, false) => left
            .partial_cmp(right)
            .expect("non-NaN floats have a total numeric order"),
    });
    let rank = quantile * (values.len() as f64 - 1.0);
    let lower = rank.floor().max(0.0) as usize;
    let upper = (lower + 1).min(values.len() - 1);
    let weight = rank - rank.floor();
    values[lower] * (1.0 - weight) + values[upper] * weight
}

fn apply_prometheus_count_values(
    aggregate: &PromAggregatePlan,
    series: Vec<IntermediateSeries>,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let value_label = aggregate
        .value_label
        .as_deref()
        .ok_or_else(|| "count_values is missing its value label".to_string())?;
    if value_label.is_empty() {
        return Err("invalid label name \"\"".into());
    }
    let mut groups: BTreeMap<BTreeMap<String, String>, BTreeMap<i64, u64>> = BTreeMap::new();
    for item in series {
        check_cancelled(cancelled)?;
        for (timestamp, value) in item.points {
            check_cancelled(cancelled)?;
            let formatted = format_prometheus_label_value(value);
            let labels = match &aggregate.grouping {
                PromAggregateGrouping::All => {
                    BTreeMap::from([(value_label.to_string(), formatted)])
                }
                PromAggregateGrouping::By(names) => {
                    let mut labels: BTreeMap<_, _> = item
                        .labels
                        .iter()
                        .filter(|(name, value)| names.contains(*name) && !value.is_empty())
                        .map(|(name, value)| (name.clone(), value.clone()))
                        .collect();
                    labels.insert(value_label.to_string(), formatted);
                    labels
                }
                PromAggregateGrouping::Without(names) => {
                    let mut labels = item.labels.clone();
                    labels.insert(value_label.to_string(), formatted);
                    labels
                        .into_iter()
                        .filter(|(name, value)| {
                            name != "__name__" && !names.contains(name) && !value.is_empty()
                        })
                        .collect()
                }
            };
            *groups
                .entry(labels)
                .or_default()
                .entry(timestamp)
                .or_default() += 1;
        }
    }
    Ok(groups
        .into_iter()
        .map(|(labels, points)| IntermediateSeries {
            labels,
            points: points
                .into_iter()
                .map(|(timestamp, count)| (timestamp, count as f64))
                .collect(),
        })
        .collect())
}

fn format_prometheus_label_value(value: f64) -> String {
    if !value.is_finite() {
        return format_prometheus_value(value);
    }
    let rendered = value.to_string();
    let Some(exponent_at) = rendered.find(['e', 'E']) else {
        return rendered;
    };
    let (mantissa, exponent) = rendered.split_at(exponent_at);
    let exponent: i32 = exponent[1..]
        .parse()
        .expect("Rust float formatting emits a decimal exponent");
    let (sign, mantissa) = mantissa
        .strip_prefix('-')
        .map_or(("", mantissa), |unsigned| ("-", unsigned));
    let decimal_at = mantissa.find('.').unwrap_or(mantissa.len());
    let digits = mantissa.replace('.', "");
    let output_decimal_at = decimal_at as i32 + exponent;
    let expanded = if output_decimal_at <= 0 {
        format!("0.{}{}", "0".repeat((-output_decimal_at) as usize), digits)
    } else if output_decimal_at as usize >= digits.len() {
        format!(
            "{}{}",
            digits,
            "0".repeat(output_decimal_at as usize - digits.len())
        )
    } else {
        let split = output_decimal_at as usize;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    format!("{sign}{expanded}")
}

fn apply_prometheus_aggregate(
    aggregate: &PromAggregatePlan,
    series: Vec<IntermediateSeries>,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let mut groups: BTreeMap<BTreeMap<String, String>, BTreeMap<i64, PromAggregateState>> =
        BTreeMap::new();
    for series in series {
        check_cancelled(cancelled)?;
        let labels = aggregate.grouping.output_labels(&series.labels);
        let group = groups.entry(labels).or_default();
        for (timestamp, value) in series.points {
            check_cancelled(cancelled)?;
            match group.entry(timestamp) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(PromAggregateState::new(aggregate.op, value));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    entry.get_mut().add(aggregate.op, value);
                }
            }
        }
    }
    Ok(groups
        .into_iter()
        .map(|(labels, points)| IntermediateSeries {
            labels,
            points: points
                .into_iter()
                .map(|(timestamp, state)| (timestamp, state.finish(aggregate.op)))
                .collect(),
        })
        .collect())
}

#[derive(Clone, Copy, Debug)]
struct PromAggregateState {
    value: f64,
    compensation: f64,
    mean: f64,
    count: f64,
    incremental_mean: bool,
    variance: f64,
}

impl PromAggregateState {
    fn new(op: PromAggregateOp, value: f64) -> Self {
        Self {
            value,
            compensation: 0.0,
            mean: value,
            count: 1.0,
            incremental_mean: false,
            variance: if matches!(op, PromAggregateOp::StdDev | PromAggregateOp::StdVar)
                && !value.is_finite()
            {
                f64::NAN
            } else {
                0.0
            },
        }
    }

    fn add(&mut self, op: PromAggregateOp, value: f64) {
        match op {
            PromAggregateOp::Sum => {
                (self.value, self.compensation) =
                    prometheus_compensated_add(value, self.value, self.compensation);
            }
            PromAggregateOp::Avg => {
                self.count += 1.0;
                if !self.incremental_mean {
                    let (sum, compensation) =
                        prometheus_compensated_add(value, self.value, self.compensation);
                    if !sum.is_infinite() {
                        self.value = sum;
                        self.compensation = compensation;
                        return;
                    }
                    self.incremental_mean = true;
                    self.mean = self.value / (self.count - 1.0);
                    self.compensation /= self.count - 1.0;
                }
                let previous_weight = (self.count - 1.0) / self.count;
                (self.mean, self.compensation) = prometheus_compensated_add(
                    value / self.count,
                    previous_weight * self.mean,
                    previous_weight * self.compensation,
                );
            }
            PromAggregateOp::Min => {
                if self.value > value || self.value.is_nan() {
                    self.value = value;
                }
            }
            PromAggregateOp::Max => {
                if self.value < value || self.value.is_nan() {
                    self.value = value;
                }
            }
            PromAggregateOp::Count => self.count += 1.0,
            PromAggregateOp::Group => {}
            PromAggregateOp::StdDev | PromAggregateOp::StdVar => {
                self.count += 1.0;
                let delta = value - self.mean;
                self.mean += delta / self.count;
                self.variance += delta * (value - self.mean);
            }
            PromAggregateOp::TopK
            | PromAggregateOp::BottomK
            | PromAggregateOp::Quantile
            | PromAggregateOp::CountValues => {
                unreachable!("ranking aggregations do not use reduction state")
            }
        }
    }

    fn finish(self, op: PromAggregateOp) -> f64 {
        match op {
            PromAggregateOp::Sum => self.value + self.compensation,
            PromAggregateOp::Avg if self.incremental_mean => self.mean + self.compensation,
            PromAggregateOp::Avg => self.value / self.count + self.compensation / self.count,
            PromAggregateOp::Min | PromAggregateOp::Max => self.value,
            PromAggregateOp::Count => self.count,
            PromAggregateOp::Group => 1.0,
            PromAggregateOp::StdDev => (self.variance / self.count).sqrt(),
            PromAggregateOp::StdVar => self.variance / self.count,
            PromAggregateOp::TopK
            | PromAggregateOp::BottomK
            | PromAggregateOp::Quantile
            | PromAggregateOp::CountValues => {
                unreachable!("ranking aggregations do not use reduction state")
            }
        }
    }
}

fn prometheus_compensated_add(increment: f64, sum: f64, compensation: f64) -> (f64, f64) {
    let total = sum + increment;
    let compensation = if total.is_infinite() {
        0.0
    } else if sum.abs() >= increment.abs() {
        compensation + ((sum - total) + increment)
    } else {
        compensation + ((increment - total) + sum)
    };
    (total, compensation)
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_unary(
    conn: &Connection,
    features: QueryFeatures,
    inner: &PromPlan,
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
    let value_type = inner.value_type();
    let child = execute_prometheus(
        conn,
        features,
        inner,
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
    let frame_bytes = child.frame_bytes;
    let mut value =
        decode_prometheus_intermediate(&child.body, value_type, instant, limits, cancelled)?;
    match &mut value {
        IntermediateValue::Scalar(points) => {
            for (_, value) in points {
                check_cancelled(cancelled)?;
                *value = -*value;
            }
        }
        IntermediateValue::Vector(series) => {
            for series in series {
                check_cancelled(cancelled)?;
                // Prometheus removes the metric name for every unary expression,
                // including a double negation. Other labels remain unchanged.
                series.labels.remove("__name__");
                for (_, value) in &mut series.points {
                    check_cancelled(cancelled)?;
                    *value = -*value;
                }
            }
        }
    }
    encode_prometheus_intermediate(
        value,
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_function(
    conn: &Connection,
    features: QueryFeatures,
    function: &PromFunctionPlan,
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
    let child = execute_prometheus(
        conn,
        features,
        &function.inner,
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
    let mut frame_bytes = child.frame_bytes;
    let mut parameters = Vec::with_capacity(function.parameters.len());
    for parameter in &function.parameters {
        check_cancelled(cancelled)?;
        let output = execute_prometheus(
            conn,
            features,
            parameter,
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
        intermediate_points = intermediate_points
            .saturating_add(output.intermediate_points)
            .saturating_add(output.points);
        enforce_intermediate_work(intermediate_points, limits)?;
        frame_bytes = frame_bytes.saturating_add(output.frame_bytes);
        let IntermediateValue::Scalar(points) = decode_prometheus_intermediate(
            &output.body,
            PromValueType::Scalar,
            instant,
            limits,
            cancelled,
        )?
        else {
            unreachable!("function parameter type was checked while lowering")
        };
        parameters.push(points.into_iter().collect::<BTreeMap<_, _>>());
    }
    let IntermediateValue::Vector(mut series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("function input type was checked while lowering")
    };
    for item in &mut series {
        check_cancelled(cancelled)?;
        if !keep_metric_names {
            item.labels.remove("__name__");
        }
        let mut values = Vec::with_capacity(parameters.len());
        let mut write_index = 0;
        for read_index in 0..item.points.len() {
            check_cancelled(cancelled)?;
            let (timestamp, value) = item.points[read_index];
            values.clear();
            for parameter in &parameters {
                values.push(parameter.get(&timestamp).copied().ok_or_else(|| {
                    "PromQL function parameter is missing an evaluation timestamp".to_string()
                })?);
            }
            if let Some(value) = function.op.apply(value, &values) {
                item.points[write_index] = (timestamp, value);
                write_index += 1;
            }
        }
        item.points.truncate(write_index);
    }
    series.retain(|item| !item.points.is_empty());
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[derive(Clone, Copy, Debug)]
struct PromClassicBucket {
    upper_bound: f64,
    count: f64,
}

#[derive(Clone, Copy, Debug)]
struct PromHistogramRepair {
    min_bucket: f64,
    max_bucket: f64,
    max_diff: f64,
}

#[derive(Clone, Copy, Debug)]
struct PromClassicQuantile {
    value: f64,
    repair: Option<PromHistogramRepair>,
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_histogram_quantile(
    conn: &Connection,
    features: QueryFeatures,
    histogram: &PromHistogramQuantilePlan,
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
    let quantile = execute_prometheus(
        conn,
        features,
        &histogram.quantile,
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
    let frame_bytes = quantile.frame_bytes.saturating_add(buckets.frame_bytes);
    let intermediate_points = quantile
        .intermediate_points
        .saturating_add(quantile.points)
        .saturating_add(buckets.intermediate_points)
        .saturating_add(buckets.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let IntermediateValue::Scalar(quantiles) = decode_prometheus_intermediate(
        &quantile.body,
        PromValueType::Scalar,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("histogram quantile type was checked while lowering")
    };
    let IntermediateValue::Vector(series) = decode_prometheus_intermediate(
        &buckets.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("histogram bucket type was checked while lowering")
    };
    let quantile_position = histogram
        .source
        .as_ref()
        .map_or(0, |source| source.argument(0));
    let bucket_position = histogram
        .source
        .as_ref()
        .map_or(0, |source| source.argument(1));
    if !series.is_empty() {
        for &(_, quantile) in &quantiles {
            if quantile.is_nan() || !(0.0..=1.0).contains(&quantile) {
                annotations.invalid_quantile(quantile, quantile_position);
            }
        }
    }
    let quantiles: BTreeMap<i64, f64> = quantiles.into_iter().collect();
    let mut groups: BTreeMap<BTreeMap<String, String>, BTreeMap<i64, Vec<PromClassicBucket>>> =
        BTreeMap::new();
    for item in series {
        check_cancelled(cancelled)?;
        let bucket_label = item.labels.get("le").map_or("", String::as_str);
        let upper_bound = match parse_prometheus_bucket_bound(bucket_label) {
            Ok(upper_bound) => upper_bound,
            Err(()) => {
                annotations.bad_bucket_label(bucket_label, bucket_position);
                continue;
            }
        };
        let mut labels = item.labels;
        labels.remove("le");
        let group = groups.entry(labels).or_default();
        for (timestamp, count) in item.points {
            check_cancelled(cancelled)?;
            group
                .entry(timestamp)
                .or_default()
                .push(PromClassicBucket { upper_bound, count });
        }
    }

    let mut output = Vec::with_capacity(groups.len());
    for (mut labels, steps) in groups {
        check_cancelled(cancelled)?;
        // The metric name separates bucket families while grouping. PromQL
        // drops it; MetricsQL can explicitly retain it.
        if !keep_metric_names {
            labels.remove("__name__");
        }
        let mut points = Vec::with_capacity(steps.len());
        for (timestamp, buckets) in steps {
            check_cancelled(cancelled)?;
            let quantile = quantiles.get(&timestamp).copied().ok_or_else(|| {
                "histogram_quantile scalar is missing an evaluation timestamp".to_string()
            })?;
            let quantile = prometheus_classic_bucket_quantile(quantile, buckets, cancelled)?;
            if let Some(repair) = quantile.repair {
                annotations.histogram_monotonicity(
                    bucket_position,
                    timestamp,
                    repair.min_bucket,
                    repair.max_bucket,
                    repair.max_diff,
                );
            }
            points.push((timestamp, quantile.value));
        }
        if !points.is_empty() {
            output.push(IntermediateSeries { labels, points });
        }
    }
    let output = normalize_prometheus_vector(output, cancelled)?;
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
fn execute_prometheus_histogram_fraction(
    conn: &Connection,
    features: QueryFeatures,
    histogram: &PromHistogramFractionPlan,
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
    let lower = execute_prometheus(
        conn,
        features,
        &histogram.lower,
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
    let upper = execute_prometheus(
        conn,
        features,
        &histogram.upper,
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
    let frame_bytes = lower
        .frame_bytes
        .saturating_add(upper.frame_bytes)
        .saturating_add(buckets.frame_bytes);
    let intermediate_points = lower
        .intermediate_points
        .saturating_add(lower.points)
        .saturating_add(upper.intermediate_points)
        .saturating_add(upper.points)
        .saturating_add(buckets.intermediate_points)
        .saturating_add(buckets.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let IntermediateValue::Scalar(lower) = decode_prometheus_intermediate(
        &lower.body,
        PromValueType::Scalar,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("histogram fraction lower-bound type was checked while lowering")
    };
    let IntermediateValue::Scalar(upper) = decode_prometheus_intermediate(
        &upper.body,
        PromValueType::Scalar,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("histogram fraction upper-bound type was checked while lowering")
    };
    let IntermediateValue::Vector(series) = decode_prometheus_intermediate(
        &buckets.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("histogram fraction bucket type was checked while lowering")
    };
    let bucket_position = histogram
        .source
        .as_ref()
        .map_or(0, |source| source.argument(2));
    let lower: BTreeMap<i64, f64> = lower.into_iter().collect();
    let upper: BTreeMap<i64, f64> = upper.into_iter().collect();
    let mut groups: BTreeMap<BTreeMap<String, String>, BTreeMap<i64, Vec<PromClassicBucket>>> =
        BTreeMap::new();
    for item in series {
        check_cancelled(cancelled)?;
        let bucket_label = item.labels.get("le").map_or("", String::as_str);
        let upper_bound = match parse_prometheus_bucket_bound(bucket_label) {
            Ok(upper_bound) => upper_bound,
            Err(()) => {
                annotations.bad_bucket_label(bucket_label, bucket_position);
                continue;
            }
        };
        let mut labels = item.labels;
        labels.remove("le");
        let group = groups.entry(labels).or_default();
        for (timestamp, count) in item.points {
            check_cancelled(cancelled)?;
            group
                .entry(timestamp)
                .or_default()
                .push(PromClassicBucket { upper_bound, count });
        }
    }

    let mut output = Vec::with_capacity(groups.len());
    for (mut labels, steps) in groups {
        check_cancelled(cancelled)?;
        if !keep_metric_names {
            labels.remove("__name__");
        }
        let mut points = Vec::with_capacity(steps.len());
        for (timestamp, buckets) in steps {
            check_cancelled(cancelled)?;
            let lower = lower.get(&timestamp).copied().ok_or_else(|| {
                "histogram_fraction lower bound is missing an evaluation timestamp".to_string()
            })?;
            let upper = upper.get(&timestamp).copied().ok_or_else(|| {
                "histogram_fraction upper bound is missing an evaluation timestamp".to_string()
            })?;
            points.push((
                timestamp,
                prometheus_classic_bucket_fraction(lower, upper, buckets, cancelled)?,
            ));
        }
        if !points.is_empty() {
            output.push(IntermediateSeries { labels, points });
        }
    }
    let output = normalize_prometheus_vector(output, cancelled)?;
    encode_prometheus_intermediate(
        IntermediateValue::Vector(output),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

fn parse_prometheus_bucket_bound(value: &str) -> Result<f64, ()> {
    match value {
        "NaN" => Ok(f64::NAN),
        "+Inf" | "Inf" | "+Infinity" | "Infinity" => Ok(f64::INFINITY),
        "-Inf" | "-Infinity" => Ok(f64::NEG_INFINITY),
        _ if value
            .bytes()
            .any(|byte| byte.is_ascii_alphabetic() && !matches!(byte, b'e' | b'E')) =>
        {
            Err(())
        }
        _ => value.parse::<f64>().map_err(|_| ()),
    }
}

fn prometheus_almost_equal(lhs: f64, rhs: f64, tolerance: f64) -> bool {
    if lhs == rhs {
        return true;
    }
    let lhs_abs = lhs.abs();
    let rhs_abs = rhs.abs();
    let sum = lhs_abs + rhs_abs;
    let difference = (lhs - rhs).abs();
    if lhs == 0.0 || rhs == 0.0 || sum < f64::MIN_POSITIVE {
        difference < tolerance * f64::MIN_POSITIVE
    } else {
        difference / sum.min(f64::MAX) < tolerance
    }
}

fn prometheus_classic_bucket_quantile(
    quantile: f64,
    mut buckets: Vec<PromClassicBucket>,
    cancelled: &AtomicBool,
) -> Result<PromClassicQuantile, String> {
    let without_repair = |value| PromClassicQuantile {
        value,
        repair: None,
    };
    if quantile.is_nan() {
        return Ok(without_repair(f64::NAN));
    }
    if quantile < 0.0 {
        return Ok(without_repair(f64::NEG_INFINITY));
    }
    if quantile > 1.0 {
        return Ok(without_repair(f64::INFINITY));
    }
    // A NaN bound orders against nothing: the histogram is invalid, and a
    // comparator that is not a total order panics the sort (#161).
    if buckets.iter().any(|bucket| bucket.upper_bound.is_nan()) {
        return Ok(without_repair(f64::NAN));
    }
    buckets.sort_by(|lhs, rhs| lhs.upper_bound.total_cmp(&rhs.upper_bound));
    if !buckets
        .last()
        .is_some_and(|bucket| bucket.upper_bound == f64::INFINITY)
    {
        return Ok(without_repair(f64::NAN));
    }

    let mut coalesced: Vec<PromClassicBucket> = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        check_cancelled(cancelled)?;
        if let Some(previous) = coalesced
            .last_mut()
            .filter(|previous| previous.upper_bound == bucket.upper_bound)
        {
            previous.count += bucket.count;
        } else {
            coalesced.push(bucket);
        }
    }
    let mut previous = coalesced.first().map_or(0.0, |bucket| bucket.count);
    let mut repair: Option<PromHistogramRepair> = None;
    for bucket in coalesced.iter_mut().skip(1) {
        check_cancelled(cancelled)?;
        if bucket.count == previous {
            continue;
        }
        if prometheus_almost_equal(bucket.count, previous, 1e-12) {
            bucket.count = previous;
            continue;
        }
        if bucket.count < previous {
            let difference = previous - bucket.count;
            match &mut repair {
                Some(repair) => {
                    repair.min_bucket = repair.min_bucket.min(bucket.upper_bound);
                    repair.max_bucket = repair.max_bucket.max(bucket.upper_bound);
                    repair.max_diff = repair.max_diff.max(difference);
                }
                None => {
                    repair = Some(PromHistogramRepair {
                        min_bucket: bucket.upper_bound,
                        max_bucket: bucket.upper_bound,
                        max_diff: difference,
                    });
                }
            }
            bucket.count = previous;
            continue;
        }
        previous = bucket.count;
    }
    if coalesced.len() < 2 {
        return Ok(PromClassicQuantile {
            value: f64::NAN,
            repair,
        });
    }
    let observations = coalesced.last().expect("nonempty buckets").count;
    if observations == 0.0 {
        return Ok(PromClassicQuantile {
            value: f64::NAN,
            repair,
        });
    }
    let mut rank = quantile * observations;
    let bucket_index =
        coalesced[..coalesced.len() - 1].partition_point(|bucket| bucket.count < rank);
    if bucket_index == coalesced.len() - 1 {
        return Ok(PromClassicQuantile {
            value: coalesced[bucket_index - 1].upper_bound,
            repair,
        });
    }
    let bucket = coalesced[bucket_index];
    if bucket_index == 0 && bucket.upper_bound <= 0.0 {
        return Ok(PromClassicQuantile {
            value: bucket.upper_bound,
            repair,
        });
    }
    let (lower_bound, lower_count) = if bucket_index == 0 {
        (0.0, 0.0)
    } else {
        let lower = coalesced[bucket_index - 1];
        (lower.upper_bound, lower.count)
    };
    rank -= lower_count;
    let bucket_count = bucket.count - lower_count;
    Ok(PromClassicQuantile {
        value: lower_bound + (bucket.upper_bound - lower_bound) * (rank / bucket_count),
        repair,
    })
}

fn prometheus_classic_bucket_fraction(
    lower: f64,
    upper: f64,
    mut buckets: Vec<PromClassicBucket>,
    cancelled: &AtomicBool,
) -> Result<f64, String> {
    // A NaN bound orders against nothing: the histogram is invalid (#161).
    if buckets.iter().any(|bucket| bucket.upper_bound.is_nan()) {
        return Ok(f64::NAN);
    }
    buckets.sort_by(|lhs, rhs| lhs.upper_bound.total_cmp(&rhs.upper_bound));
    if !buckets
        .last()
        .is_some_and(|bucket| bucket.upper_bound == f64::INFINITY)
    {
        return Ok(f64::NAN);
    }
    let mut coalesced: Vec<PromClassicBucket> = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        check_cancelled(cancelled)?;
        if let Some(previous) = coalesced
            .last_mut()
            .filter(|previous| previous.upper_bound == bucket.upper_bound)
        {
            previous.count += bucket.count;
        } else {
            coalesced.push(bucket);
        }
    }
    let count = coalesced.last().expect("nonempty buckets").count;
    if count == 0.0 || lower.is_nan() || upper.is_nan() {
        return Ok(f64::NAN);
    }
    if lower >= upper {
        return Ok(0.0);
    }

    let mut rank = 0.0;
    let mut lower_rank = 0.0;
    let mut upper_rank = 0.0;
    let mut lower_set = false;
    let mut upper_set = false;
    let mut lower_bound = if coalesced[0].upper_bound <= 0.0 {
        f64::NEG_INFINITY
    } else {
        0.0
    };
    for (index, bucket) in coalesced.iter().copied().enumerate() {
        check_cancelled(cancelled)?;
        if index > 0 {
            lower_bound = coalesced[index - 1].upper_bound;
        }
        let upper_bound = bucket.upper_bound;
        let interpolate = |value: f64| {
            if lower_bound == f64::NEG_INFINITY {
                bucket.count
            } else {
                rank + (bucket.count - rank) * (value - lower_bound) / (upper_bound - lower_bound)
            }
        };
        if !lower_set && lower_bound >= lower {
            lower_rank = rank;
            lower_set = true;
        }
        if !upper_set && lower_bound >= upper {
            upper_rank = rank;
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        if !lower_set && lower_bound < lower && upper_bound > lower {
            lower_rank = interpolate(lower);
            lower_set = true;
        }
        if !upper_set && lower_bound < upper && upper_bound > upper {
            upper_rank = interpolate(upper);
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        rank = bucket.count;
    }
    if !lower_set || lower_rank > count {
        lower_rank = count;
    }
    if !upper_set || upper_rank > count {
        upper_rank = count;
    }
    Ok((upper_rank - lower_rank) / count)
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_label_replace(
    conn: &Connection,
    features: QueryFeatures,
    label_replace: &PromLabelReplacePlan,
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
    if label_replace.destination.is_empty() {
        return Err("invalid destination label name in label_replace(): \"\"".into());
    }
    let pattern = compile_user_regex(
        &format!("^(?s:{})$", label_replace.pattern),
        "invalid regular expression in label_replace()",
    )?;
    let child = execute_prometheus(
        conn,
        features,
        &label_replace.inner,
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
    let frame_bytes = child.frame_bytes;
    let IntermediateValue::Vector(mut series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("label_replace input type was checked while lowering")
    };
    let mut generated_label_bytes = 0_usize;
    for item in &mut series {
        check_cancelled(cancelled)?;
        let source = item
            .labels
            .get(&label_replace.source)
            .cloned()
            .unwrap_or_default();
        let Some(captures) = pattern.captures(&source) else {
            continue;
        };
        let remaining = limits
            .max_response_bytes
            .saturating_sub(generated_label_bytes);
        let replacement = expand_prometheus_replacement_bounded(
            &captures,
            &label_replace.replacement,
            remaining,
            limits,
        )?;
        if replacement.is_empty() {
            item.labels.remove(&label_replace.destination);
        } else {
            generated_label_bytes = generated_label_bytes
                .checked_add(label_replace.destination.len())
                .and_then(|bytes| bytes.checked_add(replacement.len()))
                .filter(|bytes| *bytes <= limits.max_response_bytes)
                .ok_or_else(|| prometheus_response_limit_error(limits))?;
            item.labels
                .insert(label_replace.destination.clone(), replacement);
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_label_join(
    conn: &Connection,
    features: QueryFeatures,
    label_join: &PromLabelJoinPlan,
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
    if label_join.destination.is_empty() {
        return Err("invalid destination label name in label_join(): \"\"".into());
    }
    let child = execute_prometheus(
        conn,
        features,
        &label_join.inner,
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
    let frame_bytes = child.frame_bytes;
    let IntermediateValue::Vector(mut series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("label_join input type was checked while lowering")
    };
    let mut generated_label_bytes = 0_usize;
    for item in &mut series {
        check_cancelled(cancelled)?;
        let mut joined = String::new();
        let remaining = limits
            .max_response_bytes
            .saturating_sub(generated_label_bytes);
        for (index, source) in label_join.sources.iter().enumerate() {
            if index > 0 {
                push_prometheus_label_fragment(
                    &mut joined,
                    &label_join.separator,
                    remaining,
                    limits,
                )?;
            }
            if let Some(value) = item.labels.get(source) {
                push_prometheus_label_fragment(&mut joined, value, remaining, limits)?;
            }
        }
        if joined.is_empty() {
            item.labels.remove(&label_join.destination);
        } else {
            generated_label_bytes = generated_label_bytes
                .checked_add(label_join.destination.len())
                .and_then(|bytes| bytes.checked_add(joined.len()))
                .filter(|bytes| *bytes <= limits.max_response_bytes)
                .ok_or_else(|| prometheus_response_limit_error(limits))?;
            item.labels.insert(label_join.destination.clone(), joined);
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

fn expand_prometheus_replacement_bounded(
    captures: &regex::Captures<'_>,
    replacement: &str,
    limit: usize,
    limits: PromQueryLimits,
) -> Result<String, String> {
    let mut output = String::new();
    let mut remaining = replacement;
    while let Some(dollar) = remaining.find('$') {
        push_prometheus_label_fragment(&mut output, &remaining[..dollar], limit, limits)?;
        remaining = &remaining[dollar + 1..];
        if let Some(rest) = remaining.strip_prefix('$') {
            push_prometheus_label_fragment(&mut output, "$", limit, limits)?;
            remaining = rest;
            continue;
        }
        let (reference, rest) = if let Some(braced) = remaining.strip_prefix('{') {
            let Some(end) = braced.find('}') else {
                push_prometheus_label_fragment(&mut output, "$", limit, limits)?;
                continue;
            };
            (&braced[..end], &braced[end + 1..])
        } else {
            let end = remaining
                .bytes()
                .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
                .count();
            if end == 0 {
                push_prometheus_label_fragment(&mut output, "$", limit, limits)?;
                continue;
            }
            (&remaining[..end], &remaining[end..])
        };
        remaining = rest;
        let captured =
            if !reference.is_empty() && reference.bytes().all(|byte| byte.is_ascii_digit()) {
                reference
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| captures.get(index))
            } else {
                captures.name(reference)
            };
        if let Some(captured) = captured {
            push_prometheus_label_fragment(&mut output, captured.as_str(), limit, limits)?;
        }
    }
    push_prometheus_label_fragment(&mut output, remaining, limit, limits)?;
    Ok(output)
}

fn push_prometheus_label_fragment(
    output: &mut String,
    fragment: &str,
    limit: usize,
    limits: PromQueryLimits,
) -> Result<(), String> {
    if output.len().saturating_add(fragment.len()) > limit {
        return Err(prometheus_response_limit_error(limits));
    }
    output.push_str(fragment);
    Ok(())
}

fn prometheus_response_limit_error(limits: PromQueryLimits) -> String {
    format!(
        "query exceeded the maximum response-size limit of {} bytes",
        limits.max_response_bytes
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_absent(
    conn: &Connection,
    features: QueryFeatures,
    absent: &PromAbsentPlan,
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
    let child = execute_prometheus(
        conn,
        features,
        &absent.inner,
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
    let frame_bytes = child.frame_bytes;
    let child_points = child.points;
    let mut intermediate_points = child.intermediate_points.saturating_add(child_points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let IntermediateValue::Vector(series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("absent input type was checked while lowering")
    };
    let present: HashSet<i64> = series
        .iter()
        .flat_map(|item| item.points.iter().map(|(timestamp, _)| *timestamp))
        .collect();
    let mut points = Vec::new();
    let mut timestamp = start;
    loop {
        check_cancelled(cancelled)?;
        intermediate_points = intermediate_points.saturating_add(1);
        enforce_intermediate_work(intermediate_points, limits)?;
        if !present.contains(&timestamp) {
            points.push((timestamp, 1.0));
        }
        if timestamp >= stop {
            break;
        }
        let Some(next) = timestamp.checked_add(step).filter(|next| *next <= stop) else {
            break;
        };
        timestamp = next;
    }
    let output = if points.is_empty() {
        Vec::new()
    } else {
        vec![IntermediateSeries {
            labels: absent.labels.clone(),
            points,
        }]
    };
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
fn execute_prometheus_sort(
    conn: &Connection,
    features: QueryFeatures,
    sort: &PromSortPlan,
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
    if !instant {
        annotations.warning(
            "PromQL warning: sort is ineffective for range queries since results are always ordered by labels".into(),
            sort.source.as_ref().map_or(0, |source| source.start),
        );
    }
    let child = execute_prometheus(
        conn,
        features,
        &sort.inner,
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
    let frame_bytes = child.frame_bytes;
    let intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let IntermediateValue::Vector(mut series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("sort input type was checked while lowering")
    };
    check_cancelled(cancelled)?;
    if instant {
        series.sort_by(|left, right| {
            let left_value = left.points[0].1;
            let right_value = right.points[0].1;
            prometheus_sort_order(sort.descending, left_value, right_value)
                .then_with(|| left.labels.cmp(&right.labels))
        });
    } else {
        // Prometheus's range-query result is a matrix whose series ordering is
        // always label-based; an instant-vector sort cannot reorder it per step.
        series.sort_by(|left, right| left.labels.cmp(&right.labels));
    }
    check_cancelled(cancelled)?;
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

fn prometheus_sort_order(descending: bool, left: f64, right: f64) -> std::cmp::Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => {
            let order = left
                .partial_cmp(&right)
                .unwrap_or(std::cmp::Ordering::Equal);
            if descending {
                order.reverse()
            } else {
                order
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_conversion(
    conn: &Connection,
    features: QueryFeatures,
    conversion: &PromConversionPlan,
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
    let child_type = conversion.inner.value_type();
    let child = execute_prometheus(
        conn,
        features,
        &conversion.inner,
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
    let frame_bytes = child.frame_bytes;
    let mut intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let child =
        decode_prometheus_intermediate(&child.body, child_type, instant, limits, cancelled)?;
    let value = match (conversion.kind, child) {
        (PromConversionKind::Vector, IntermediateValue::Scalar(points)) => {
            IntermediateValue::Vector(vec![IntermediateSeries {
                labels: BTreeMap::new(),
                points,
            }])
        }
        (PromConversionKind::Scalar, IntermediateValue::Vector(series)) => {
            let mut samples: BTreeMap<i64, (usize, f64)> = BTreeMap::new();
            for item in series {
                check_cancelled(cancelled)?;
                for (timestamp, value) in item.points {
                    check_cancelled(cancelled)?;
                    let entry = samples.entry(timestamp).or_insert((0, value));
                    entry.0 = entry.0.saturating_add(1);
                    entry.1 = value;
                }
            }
            let mut points = Vec::new();
            let mut timestamp = start;
            loop {
                check_cancelled(cancelled)?;
                intermediate_points = intermediate_points.saturating_add(1);
                enforce_intermediate_work(intermediate_points, limits)?;
                let value = match samples.get(&timestamp) {
                    Some((1, value)) => *value,
                    _ => f64::NAN,
                };
                points.push((timestamp, value));
                if timestamp >= stop {
                    break;
                }
                let Some(next) = timestamp.checked_add(step).filter(|next| *next <= stop) else {
                    break;
                };
                timestamp = next;
            }
            IntermediateValue::Scalar(points)
        }
        _ => unreachable!("conversion input type was checked while lowering"),
    };
    encode_prometheus_intermediate(
        value,
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

fn execute_prometheus_time(
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let mut points = Vec::new();
    let mut timestamp = start;
    loop {
        check_cancelled(cancelled)?;
        points.push((timestamp, timestamp as f64 / 1_000.0));
        if timestamp >= stop {
            break;
        }
        let Some(next) = timestamp.checked_add(step).filter(|next| *next <= stop) else {
            break;
        };
        timestamp = next;
    }
    encode_prometheus_intermediate(
        IntermediateValue::Scalar(points),
        instant,
        0,
        0,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_timestamp(
    conn: &Connection,
    features: QueryFeatures,
    timestamp: &PromTimestampPlan,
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
    if let PromPlan::Selector { selector, lookback } = timestamp.inner.as_ref() {
        let mut output = execute_prometheus_selector_value(
            conn,
            features,
            selector,
            start,
            stop,
            step,
            *lookback,
            instant,
            query_start,
            query_end,
            limits,
            cancelled,
            true,
            keep_metric_names,
        )?;
        output.intermediate_points = output.points;
        enforce_intermediate_work(output.intermediate_points, limits)?;
        return Ok(output);
    }

    check_cancelled(cancelled)?;
    let child = execute_prometheus(
        conn,
        features,
        &timestamp.inner,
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
    let frame_bytes = child.frame_bytes;
    let intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let IntermediateValue::Vector(mut series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("timestamp input type was checked while lowering")
    };
    for item in &mut series {
        check_cancelled(cancelled)?;
        if !keep_metric_names {
            item.labels.remove("__name__");
        }
        for (evaluation_time, value) in &mut item.points {
            check_cancelled(cancelled)?;
            *value = *evaluation_time as f64 / 1_000.0;
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_calendar(
    conn: &Connection,
    features: QueryFeatures,
    calendar: &PromCalendarPlan,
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
    let child = execute_prometheus(
        conn,
        features,
        &calendar.inner,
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
    let frame_bytes = child.frame_bytes;
    let intermediate_points = child.intermediate_points.saturating_add(child.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let IntermediateValue::Vector(mut series) = decode_prometheus_intermediate(
        &child.body,
        PromValueType::Vector,
        instant,
        limits,
        cancelled,
    )?
    else {
        unreachable!("calendar input type was checked while lowering")
    };
    for item in &mut series {
        check_cancelled(cancelled)?;
        if !keep_metric_names {
            item.labels.remove("__name__");
        }
        for (_, value) in &mut item.points {
            check_cancelled(cancelled)?;
            *value = calendar.op.apply(*value);
        }
    }
    encode_prometheus_intermediate(
        IntermediateValue::Vector(series),
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_binary(
    conn: &Connection,
    features: QueryFeatures,
    binary: &PromBinaryPlan,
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
    let lhs = execute_prometheus(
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
    )?;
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
    let intermediate_points = lhs
        .intermediate_points
        .saturating_add(lhs.points)
        .saturating_add(rhs.intermediate_points)
        .saturating_add(rhs.points);
    enforce_intermediate_work(intermediate_points, limits)?;
    let frame_bytes = lhs.frame_bytes.saturating_add(rhs.frame_bytes);
    let lhs = decode_prometheus_intermediate(&lhs.body, lhs_type, instant, limits, cancelled)?;
    let rhs = decode_prometheus_intermediate(&rhs.body, rhs_type, instant, limits, cancelled)?;
    let value = apply_prometheus_binary(
        binary.op,
        binary.return_bool,
        &binary.matching,
        &binary.cardinality,
        lhs,
        rhs,
        keep_metric_names,
        cancelled,
    )?;
    encode_prometheus_intermediate(
        value,
        instant,
        frame_bytes,
        intermediate_points,
        limits,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_prometheus_binary(
    op: PromBinaryOp,
    return_bool: bool,
    matching: &PromVectorMatching,
    cardinality: &PromVectorCardinality,
    lhs: IntermediateValue,
    rhs: IntermediateValue,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<IntermediateValue, String> {
    if op.is_set() {
        return match (lhs, rhs) {
            (IntermediateValue::Vector(lhs), IntermediateValue::Vector(rhs)) => {
                Ok(IntermediateValue::Vector(apply_set_vectors(
                    op,
                    matching,
                    lhs,
                    rhs,
                    keep_metric_names,
                    cancelled,
                )?))
            }
            _ => Err("PromQL set operators require instant-vector operands".into()),
        };
    }
    match (lhs, rhs) {
        (IntermediateValue::Scalar(mut lhs), IntermediateValue::Scalar(rhs)) => {
            if lhs.len() != rhs.len() {
                return Err("PromQL scalar operands produced different evaluation grids".into());
            }
            for (lhs, rhs) in lhs.iter_mut().zip(rhs) {
                check_cancelled(cancelled)?;
                if lhs.0 != rhs.0 {
                    return Err("PromQL scalar operands produced different evaluation grids".into());
                }
                let Some(value) = op.evaluate(lhs.1, rhs.1, lhs.1, return_bool) else {
                    return Err("scalar comparison requires the BOOL modifier".into());
                };
                lhs.1 = value;
            }
            Ok(IntermediateValue::Scalar(lhs))
        }
        (IntermediateValue::Vector(vector), IntermediateValue::Scalar(scalar)) => {
            Ok(IntermediateValue::Vector(apply_scalar_to_vector(
                op,
                return_bool,
                vector,
                scalar,
                false,
                keep_metric_names,
                cancelled,
            )?))
        }
        (IntermediateValue::Scalar(scalar), IntermediateValue::Vector(vector)) => {
            Ok(IntermediateValue::Vector(apply_scalar_to_vector(
                op,
                return_bool,
                vector,
                scalar,
                true,
                keep_metric_names,
                cancelled,
            )?))
        }
        (IntermediateValue::Vector(lhs), IntermediateValue::Vector(rhs)) => {
            Ok(IntermediateValue::Vector(apply_vector_vectors(
                op,
                return_bool,
                matching,
                cardinality,
                lhs,
                rhs,
                keep_metric_names,
                cancelled,
            )?))
        }
    }
}

fn apply_set_vectors(
    op: PromBinaryOp,
    matching: &PromVectorMatching,
    lhs: Vec<IntermediateSeries>,
    rhs: Vec<IntermediateSeries>,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    debug_assert!(op.is_set());
    let lhs_keys: Vec<_> = lhs
        .iter()
        .map(|series| matching.key(&series.labels, keep_metric_names))
        .collect();
    let rhs_keys: Vec<_> = rhs
        .iter()
        .map(|series| matching.key(&series.labels, keep_metric_names))
        .collect();
    let lhs_by_timestamp = samples_by_timestamp(&lhs, cancelled)?;
    let rhs_by_timestamp = samples_by_timestamp(&rhs, cancelled)?;
    let timestamps: BTreeSet<_> = lhs_by_timestamp
        .keys()
        .chain(rhs_by_timestamp.keys())
        .copied()
        .collect();
    let mut lhs_output = vec![Vec::new(); lhs.len()];
    let mut rhs_output = vec![Vec::new(); rhs.len()];

    for timestamp in timestamps {
        check_cancelled(cancelled)?;
        let lhs_samples = lhs_by_timestamp
            .get(&timestamp)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let rhs_samples = rhs_by_timestamp
            .get(&timestamp)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let lhs_step_keys: BTreeSet<_> = lhs_samples
            .iter()
            .map(|(index, _)| &lhs_keys[*index])
            .collect();
        let rhs_step_keys: BTreeSet<_> = rhs_samples
            .iter()
            .map(|(index, _)| &rhs_keys[*index])
            .collect();

        match op {
            PromBinaryOp::And => {
                for (index, value) in lhs_samples {
                    check_cancelled(cancelled)?;
                    if rhs_step_keys.contains(&lhs_keys[*index]) {
                        lhs_output[*index].push((timestamp, *value));
                    }
                }
            }
            PromBinaryOp::Unless => {
                for (index, value) in lhs_samples {
                    check_cancelled(cancelled)?;
                    if !rhs_step_keys.contains(&lhs_keys[*index]) {
                        lhs_output[*index].push((timestamp, *value));
                    }
                }
            }
            PromBinaryOp::Or => {
                for (index, value) in lhs_samples {
                    check_cancelled(cancelled)?;
                    lhs_output[*index].push((timestamp, *value));
                }
                for (index, value) in rhs_samples {
                    check_cancelled(cancelled)?;
                    if !lhs_step_keys.contains(&rhs_keys[*index]) {
                        rhs_output[*index].push((timestamp, *value));
                    }
                }
            }
            _ => unreachable!("set operator checked above"),
        }
    }

    let output = lhs
        .into_iter()
        .zip(lhs_output)
        .chain(rhs.into_iter().zip(rhs_output))
        .filter_map(|(mut series, points)| {
            if points.is_empty() {
                None
            } else {
                series.points = points;
                Some(series)
            }
        })
        .collect();
    normalize_prometheus_vector(output, cancelled)
}

fn apply_scalar_to_vector(
    op: PromBinaryOp,
    return_bool: bool,
    mut vector: Vec<IntermediateSeries>,
    scalar: Vec<(i64, f64)>,
    scalar_is_lhs: bool,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let scalar: BTreeMap<_, _> = scalar.into_iter().collect();
    for series in &mut vector {
        check_cancelled(cancelled)?;
        if !keep_metric_names && (op.is_arithmetic() || return_bool) {
            series.labels.remove("__name__");
        }
        let mut output = Vec::with_capacity(series.points.len());
        for (timestamp, value) in series.points.drain(..) {
            check_cancelled(cancelled)?;
            let Some(scalar) = scalar.get(&timestamp) else {
                continue;
            };
            let value = if scalar_is_lhs {
                op.evaluate(*scalar, value, value, return_bool)
            } else {
                op.evaluate(value, *scalar, value, return_bool)
            };
            if let Some(value) = value {
                output.push((timestamp, value));
            }
        }
        series.points = output;
    }
    normalize_prometheus_vector(vector, cancelled)
}

fn samples_by_timestamp(
    series: &[IntermediateSeries],
    cancelled: &AtomicBool,
) -> Result<BTreeMap<i64, Vec<(usize, f64)>>, String> {
    let mut output: BTreeMap<i64, Vec<(usize, f64)>> = BTreeMap::new();
    for (index, series) in series.iter().enumerate() {
        for (timestamp, value) in &series.points {
            check_cancelled(cancelled)?;
            output.entry(*timestamp).or_default().push((index, *value));
        }
    }
    Ok(output)
}

fn duplicate_matching_error(key: &[(String, String)]) -> String {
    let labels: BTreeMap<_, _> = key.iter().cloned().collect();
    let labels = serde_json::to_string(&labels).unwrap_or_else(|_| "{}".into());
    format!(
        "found duplicate series for the match group {labels}; many-to-many matching not allowed: matching labels must be unique on one side"
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_vector_vectors(
    op: PromBinaryOp,
    return_bool: bool,
    matching: &PromVectorMatching,
    cardinality: &PromVectorCardinality,
    lhs: Vec<IntermediateSeries>,
    rhs: Vec<IntermediateSeries>,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let lhs_keys: Vec<_> = lhs
        .iter()
        .map(|series| matching.key(&series.labels, keep_metric_names))
        .collect();
    let rhs_keys: Vec<_> = rhs
        .iter()
        .map(|series| matching.key(&series.labels, keep_metric_names))
        .collect();
    let lhs_by_timestamp = samples_by_timestamp(&lhs, cancelled)?;
    let rhs_by_timestamp = samples_by_timestamp(&rhs, cancelled)?;
    let mut output: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();

    for (timestamp, lhs_samples) in lhs_by_timestamp {
        check_cancelled(cancelled)?;
        let Some(rhs_samples) = rhs_by_timestamp.get(&timestamp) else {
            continue;
        };
        let mut lhs_groups: PromStepGroups<'_> = BTreeMap::new();
        for (index, value) in lhs_samples {
            check_cancelled(cancelled)?;
            lhs_groups
                .entry(&lhs_keys[index])
                .or_default()
                .push((index, value));
        }
        let mut rhs_groups: PromStepGroups<'_> = BTreeMap::new();
        for (index, value) in rhs_samples {
            check_cancelled(cancelled)?;
            rhs_groups
                .entry(&rhs_keys[*index])
                .or_default()
                .push((*index, *value));
        }
        for (key, lhs_group) in lhs_groups {
            check_cancelled(cancelled)?;
            let Some(rhs_group) = rhs_groups.get(key) else {
                continue;
            };
            let matches: Vec<(usize, usize, f64, f64)> = match cardinality {
                PromVectorCardinality::OneToOne => {
                    if lhs_group.len() != 1 || rhs_group.len() != 1 {
                        return Err(duplicate_matching_error(key));
                    }
                    vec![(
                        lhs_group[0].0,
                        rhs_group[0].0,
                        lhs_group[0].1,
                        rhs_group[0].1,
                    )]
                }
                PromVectorCardinality::ManyToOne(_) => {
                    if rhs_group.len() != 1 {
                        return Err(duplicate_matching_error(key));
                    }
                    lhs_group
                        .iter()
                        .map(|(lhs_index, lhs_value)| {
                            (*lhs_index, rhs_group[0].0, *lhs_value, rhs_group[0].1)
                        })
                        .collect()
                }
                PromVectorCardinality::OneToMany(_) => {
                    if lhs_group.len() != 1 {
                        return Err(duplicate_matching_error(key));
                    }
                    rhs_group
                        .iter()
                        .map(|(rhs_index, rhs_value)| {
                            (lhs_group[0].0, *rhs_index, lhs_group[0].1, *rhs_value)
                        })
                        .collect()
                }
                PromVectorCardinality::ManyToMany => {
                    unreachable!("set operators use their dedicated evaluator")
                }
            };
            let mut step_output_labels = BTreeSet::new();
            for (lhs_index, rhs_index, lhs_value, rhs_value) in matches {
                check_cancelled(cancelled)?;
                let Some(value) = op.evaluate(lhs_value, rhs_value, lhs_value, return_bool) else {
                    continue;
                };
                let (base_labels, one_labels) = match cardinality {
                    PromVectorCardinality::OneToMany(_) => {
                        (&rhs[rhs_index].labels, &lhs[lhs_index].labels)
                    }
                    _ => (&lhs[lhs_index].labels, &rhs[rhs_index].labels),
                };
                let labels = vector_result_labels(
                    base_labels,
                    one_labels,
                    op,
                    return_bool,
                    matching,
                    cardinality,
                    keep_metric_names,
                );
                if !step_output_labels.insert(labels.clone()) {
                    return Err(
                        "multiple matches for labels: grouping labels must ensure unique matches"
                            .into(),
                    );
                }
                output.entry(labels).or_default().push((timestamp, value));
            }
        }
    }

    let output = output
        .into_iter()
        .map(|(labels, points)| IntermediateSeries { labels, points })
        .collect();
    normalize_prometheus_vector(output, cancelled)
}

fn vector_result_labels(
    base_labels: &BTreeMap<String, String>,
    one_labels: &BTreeMap<String, String>,
    op: PromBinaryOp,
    return_bool: bool,
    matching: &PromVectorMatching,
    cardinality: &PromVectorCardinality,
    keep_metric_names: bool,
) -> BTreeMap<String, String> {
    let mut labels = base_labels.clone();
    if !keep_metric_names && op.is_arithmetic() {
        labels.remove("__name__");
    }
    match cardinality {
        PromVectorCardinality::OneToOne => {
            matching.project_one_to_one_result(&mut labels, keep_metric_names)
        }
        PromVectorCardinality::ManyToOne(include) | PromVectorCardinality::OneToMany(include) => {
            for name in include {
                match one_labels.get(name).filter(|value| !value.is_empty()) {
                    Some(value) => {
                        labels.insert(name.clone(), value.clone());
                    }
                    None => {
                        labels.remove(name);
                    }
                }
            }
        }
        PromVectorCardinality::ManyToMany => {
            unreachable!("set operators retain contributing labels")
        }
    }
    if !keep_metric_names && return_bool {
        labels.remove("__name__");
    }
    labels
}

/// The duplicate-labelset check for streamed outputs, which write each
/// series as they go and cannot merge two that come out with one labelset
/// (after `__name__` is dropped, say). Two such series sharing a timestamp
/// are the error Prometheus reports; series that never share one stay
/// apart. Tracks nothing when the output cannot repeat a labelset (#192).
struct LabelsetGuard {
    enabled: bool,
    seen: HashMap<Vec<u8>, Vec<i64>>,
    key: Vec<u8>,
    current: Vec<i64>,
}

impl LabelsetGuard {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            seen: HashMap::new(),
            key: Vec::new(),
            current: Vec::new(),
        }
    }

    /// Start a series: `prefix` is what its item prefix wrote.
    fn begin(&mut self, prefix: &[u8]) {
        if self.enabled {
            self.key.clear();
            self.key.extend_from_slice(prefix);
            self.current.clear();
        }
    }

    fn point(&mut self, timestamp: i64) {
        if self.enabled {
            self.current.push(timestamp);
        }
    }

    /// End a series that emitted its points (in ascending time).
    fn finish(&mut self, cancelled: &AtomicBool) -> Result<(), String> {
        if !self.enabled || self.current.is_empty() {
            return Ok(());
        }
        let current = std::mem::take(&mut self.current);
        match self.seen.get_mut(&self.key) {
            None => {
                self.seen.insert(std::mem::take(&mut self.key), current);
            }
            Some(existing) => {
                let mut merged = Vec::with_capacity(existing.len() + current.len());
                let (mut i, mut j) = (0, 0);
                while i < existing.len() || j < current.len() {
                    check_cancelled(cancelled)?;
                    match (existing.get(i), current.get(j)) {
                        (Some(a), Some(b)) if a == b => {
                            return Err(
                                "vector cannot contain metrics with the same labelset".into()
                            );
                        }
                        (Some(a), Some(b)) if a < b => {
                            merged.push(*a);
                            i += 1;
                        }
                        (_, Some(b)) => {
                            merged.push(*b);
                            j += 1;
                        }
                        (Some(a), None) => {
                            merged.push(*a);
                            i += 1;
                        }
                        (None, None) => break,
                    }
                }
                *existing = merged;
            }
        }
        Ok(())
    }
}

fn normalize_prometheus_vector(
    series: Vec<IntermediateSeries>,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let mut output: Vec<IntermediateSeries> = Vec::new();
    let mut positions: BTreeMap<BTreeMap<String, String>, usize> = BTreeMap::new();
    for mut series in series {
        check_cancelled(cancelled)?;
        if series.points.is_empty() {
            continue;
        }
        series.points.sort_unstable_by_key(|sample| sample.0);
        if let Some(index) = positions.get(&series.labels).copied() {
            let existing = &mut output[index];
            merge_prometheus_points(&mut existing.points, series.points, cancelled)?;
        } else {
            positions.insert(series.labels.clone(), output.len());
            output.push(series);
        }
    }
    Ok(output)
}

fn merge_prometheus_points(
    existing: &mut Vec<(i64, f64)>,
    incoming: Vec<(i64, f64)>,
    cancelled: &AtomicBool,
) -> Result<(), String> {
    let left = std::mem::take(existing);
    let mut merged = Vec::with_capacity(left.len().saturating_add(incoming.len()));
    let mut lhs = left.into_iter().peekable();
    let mut rhs = incoming.into_iter().peekable();
    while lhs.peek().is_some() || rhs.peek().is_some() {
        check_cancelled(cancelled)?;
        match (lhs.peek(), rhs.peek()) {
            (Some(left), Some(right)) if left.0 == right.0 => {
                return Err("vector cannot contain metrics with the same labelset".into());
            }
            (Some(left), Some(right)) if left.0 < right.0 => {
                merged.push(lhs.next().expect("peeked left point"));
            }
            (Some(_), Some(_)) => merged.push(rhs.next().expect("peeked right point")),
            (Some(_), None) => merged.push(lhs.next().expect("peeked left point")),
            (None, Some(_)) => merged.push(rhs.next().expect("peeked right point")),
            (None, None) => break,
        }
    }
    *existing = merged;
    Ok(())
}

/// What is left of a request's storage-point allowance once `used` points
/// have been read for earlier metrics.
fn storage_allowance(used: usize, limits: PromQueryLimits) -> Result<usize, String> {
    match limits.max_storage_points.saturating_sub(used) {
        0 => Err(format!(
            "query exceeded the maximum storage-point limit of {} points",
            limits.max_storage_points
        )),
        remaining => Ok(remaining),
    }
}

fn enforce_intermediate_work(points: u64, limits: PromQueryLimits) -> Result<(), String> {
    if points > limits.max_work_points as u64 {
        return Err(format!(
            "query exceeded the maximum intermediate-work limit of {} points",
            limits.max_work_points
        ));
    }
    Ok(())
}

fn decode_prometheus_intermediate(
    body: &[u8],
    value_type: PromValueType,
    instant: bool,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<IntermediateValue, String> {
    match (value_type, instant) {
        (PromValueType::Scalar, true) => {
            let document = decode_prometheus_document(body)?;
            if document["data"]["resultType"] != "scalar" {
                return Err("PromQL child expression did not produce a scalar".into());
            }
            Ok(IntermediateValue::Scalar(vec![decode_prometheus_sample(
                &document["data"]["result"],
                "scalar",
            )?]))
        }
        (PromValueType::Scalar, false) => {
            let mut matrix = decode_prometheus_matrix(body, limits, cancelled)?;
            if matrix.len() != 1 || !matrix[0].labels.is_empty() {
                return Err("PromQL scalar range child produced an invalid matrix".into());
            }
            Ok(IntermediateValue::Scalar(matrix.remove(0).points))
        }
        (PromValueType::Vector, true) => Ok(IntermediateValue::Vector(
            decode_prometheus_instant_vector(body, limits, cancelled)?,
        )),
        (PromValueType::Vector, false) => Ok(IntermediateValue::Vector(decode_prometheus_matrix(
            body, limits, cancelled,
        )?)),
        (PromValueType::String, _) => {
            Err("PromQL unary minus cannot evaluate a string expression".into())
        }
        (PromValueType::Matrix, _) => {
            Err("PromQL unary minus cannot evaluate a range-vector expression".into())
        }
    }
}

fn decode_prometheus_document(body: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(body)
        .map_err(|error| format!("decode bounded PromQL child result: {error}"))
}

fn decode_prometheus_instant_vector(
    body: &[u8],
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let document = decode_prometheus_document(body)?;
    if document["data"]["resultType"] != "vector" {
        return Err("PromQL child expression did not produce an instant vector".into());
    }
    let rows = document["data"]["result"]
        .as_array()
        .ok_or_else(|| "PromQL child vector result is not an array".to_string())?;
    let mut output = Vec::with_capacity(rows.len());
    for row in rows {
        check_cancelled(cancelled)?;
        if output.len() >= limits.max_work_points {
            return Err(format!(
                "query exceeded the maximum intermediate-work limit of {} points",
                limits.max_work_points
            ));
        }
        let labels = serde_json::from_value::<BTreeMap<String, String>>(row["metric"].clone())
            .map_err(|error| format!("decode PromQL child labels: {error}"))?;
        let sample = decode_prometheus_sample(&row["value"], "instant vector")?;
        output.push(IntermediateSeries {
            labels,
            points: vec![sample],
        });
    }
    Ok(output)
}

fn decode_prometheus_sample(sample: &Value, context: &str) -> Result<(i64, f64), String> {
    let pair = sample
        .as_array()
        .filter(|pair| pair.len() == 2)
        .ok_or_else(|| format!("PromQL {context} sample is not a timestamp/value pair"))?;
    let timestamp_text = pair[0].to_string();
    let timestamp = parse_prom_time(Some(&timestamp_text), 0)
        .map_err(|error| format!("decode PromQL {context} timestamp: {error}"))?;
    let value = pair[1]
        .as_str()
        .ok_or_else(|| format!("PromQL {context} sample value is not a string"))?;
    Ok((timestamp, parse_prometheus_value(value)?))
}

fn encode_prometheus_intermediate(
    value: IntermediateValue,
    instant: bool,
    frame_bytes: usize,
    intermediate_points: u64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let expected_points = value.points();
    let mut body = Vec::new();
    let (series, points) = match value {
        IntermediateValue::Scalar(points) if instant => {
            let [sample] = points.as_slice() else {
                return Err("PromQL scalar child did not produce exactly one sample".into());
            };
            body.extend_from_slice(
                br#"{"status":"success","data":{"resultType":"scalar","result":"#,
            );
            enforce_prometheus_output(&body, 0, limits)?;
            admit_prometheus_point(0, limits)?;
            write_prometheus_scalar_sample(&mut body, sample.0, sample.1)?;
            body.extend_from_slice(b"}}");
            (0, 1)
        }
        IntermediateValue::Scalar(points) => {
            body.extend_from_slice(
                br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":["#,
            );
            for (index, (timestamp, value)) in points.iter().enumerate() {
                check_cancelled(cancelled)?;
                admit_prometheus_point(index as u64, limits)?;
                comma(&mut body, index);
                write_prometheus_sample(&mut body, *timestamp, *value)?;
                enforce_prometheus_output(&body, index as u64 + 1, limits)?;
            }
            body.extend_from_slice(b"]}]}}");
            (1, points.len() as u64)
        }
        IntermediateValue::Vector(series) => {
            // Functions, unary minus and label rewrites can leave two
            // series with one labelset; they merge, or are the error
            // Prometheus reports when they share a timestamp (#192).
            let series = normalize_prometheus_vector(series, cancelled)?;
            write_prometheus_prefix(&mut body, instant);
            let mut emitted = 0_u64;
            let mut points = 0_u64;
            for item in series {
                check_cancelled(cancelled)?;
                if instant && item.points.len() != 1 {
                    return Err(
                        "PromQL instant-vector child did not produce exactly one sample per series"
                            .into(),
                    );
                }
                if item.points.is_empty() {
                    continue;
                }
                comma(&mut body, emitted as usize);
                write_prometheus_item_prefix(&mut body, None, &item.labels, instant, limits)?;
                for (index, (timestamp, value)) in item.points.iter().enumerate() {
                    check_cancelled(cancelled)?;
                    admit_prometheus_point(points, limits)?;
                    if !instant {
                        comma(&mut body, index);
                    }
                    write_prometheus_sample(&mut body, *timestamp, *value)?;
                    points += 1;
                    enforce_prometheus_output(&body, points, limits)?;
                }
                write_prometheus_item_suffix(&mut body, instant);
                emitted += 1;
            }
            write_prometheus_suffix(&mut body);
            (emitted, points)
        }
    };
    debug_assert_eq!(points, expected_points);
    enforce_prometheus_output(&body, points, limits)?;
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes,
        series,
        points,
        intermediate_points,
        rows: points,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_subquery(
    conn: &Connection,
    features: QueryFeatures,
    subquery: &SubqueryPlan,
    start: i64,
    stop: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    if !instant {
        return Err("invalid expression type \"range vector\" for range query, must be Scalar or instant Vector".into());
    }
    let effective_start = subquery
        .timing
        .selection_time(start, query_start, query_end)?;
    let effective_stop = subquery
        .timing
        .selection_time(stop, query_start, query_end)?;
    let resolution = subquery_resolution(subquery, limits)?;
    let Some((inner_start, inner_stop, points_per_series)) = aligned_subquery_grid(
        effective_start.min(effective_stop),
        effective_start.max(effective_stop),
        subquery.window,
        resolution,
    )?
    else {
        return empty_prometheus_matrix(limits);
    };
    enforce_intermediate_grid(points_per_series, limits)?;
    check_cancelled(cancelled)?;
    execute_prometheus(
        conn,
        features,
        &subquery.inner,
        inner_start,
        inner_stop,
        resolution,
        false,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_range_subquery(
    conn: &Connection,
    features: QueryFeatures,
    subquery: &SubqueryPlan,
    metricsql_dynamic: Option<&metricsql::DynamicSubqueryRollupPlan>,
    start: i64,
    stop: i64,
    step: i64,
    op: PromRangeOp,
    parameters: Option<&[(i64, f64)]>,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    annotation_position: usize,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let effective_start = subquery
        .timing
        .selection_time(start, query_start, query_end)?;
    let effective_stop = subquery
        .timing
        .selection_time(stop, query_start, query_end)?;
    let resolution = subquery_resolution(subquery, limits)?;
    let source_window = metricsql_dynamic.map_or(subquery.window, |plan| {
        metricsql::dynamic_subquery_history(plan, step)
    });
    let Some((inner_start, inner_stop, points_per_series)) = aligned_subquery_grid(
        effective_start.min(effective_stop),
        effective_start.max(effective_stop),
        source_window,
        resolution,
    )?
    else {
        return empty_prometheus_vector_or_matrix(instant, limits);
    };
    enforce_intermediate_grid(points_per_series, limits)?;
    let inner = execute_prometheus(
        conn,
        features,
        &subquery.inner,
        inner_start,
        inner_stop,
        resolution,
        false,
        query_start,
        query_end,
        limits,
        annotations,
        cancelled,
    )?;
    let frame_bytes = inner.frame_bytes;
    let intermediate_points = inner.intermediate_points.saturating_add(inner.points);
    if intermediate_points > limits.max_work_points as u64 {
        return Err(format!(
            "query exceeded the maximum intermediate-work limit of {} points",
            limits.max_work_points
        ));
    }
    let intermediate = decode_prometheus_matrix(&inner.body, limits, cancelled)?;
    let parameters: BTreeMap<i64, f64> = parameters.unwrap_or_default().iter().copied().collect();
    let mut body = Vec::new();
    write_prometheus_prefix(&mut body, instant);
    enforce_prometheus_output(&body, 0, limits)?;
    let mut emitted = 0_usize;
    let mut labelsets = LabelsetGuard::new(true);
    let mut result_points = 0_u64;

    for mut series in intermediate {
        check_cancelled(cancelled)?;
        let metric = series.labels.get("__name__").cloned();
        let retains_metric_name = metricsql_dynamic.map_or_else(
            || op.retains_metric_name(),
            metricsql::dynamic_subquery_retains_metric_name,
        );
        if !keep_metric_names && !retains_metric_name {
            series.labels.remove("__name__");
        }
        let (window, max_previous) = if let Some(plan) = metricsql_dynamic {
            metricsql::prepare_dynamic_subquery_samples(plan, &mut series.points);
            let timestamps = series
                .points
                .iter()
                .map(|(timestamp, _)| *timestamp)
                .collect::<Vec<_>>();
            metricsql::dynamic_subquery_window(plan, &timestamps, step, instant)
        } else {
            (subquery.window, 0)
        };
        let item_start = body.len();
        comma(&mut body, emitted);
        let prefix_start = body.len();
        write_prometheus_item_prefix(&mut body, None, &series.labels, instant, limits)?;
        labelsets.begin(&body[prefix_start..]);
        let mut lo = 0_usize;
        let mut hi = 0_usize;
        let mut item_points = 0_u64;
        let mut outer = start;
        loop {
            check_cancelled(cancelled)?;
            let effective = subquery
                .timing
                .selection_time(outer, query_start, query_end)?;
            while hi < series.points.len() && series.points[hi].0 <= effective {
                hi += 1;
            }
            let lower = checked_timestamp_sub(effective, window, "subquery range")?;
            while lo < hi && series.points[lo].0 <= lower {
                lo += 1;
            }
            let value = if let Some(plan) = metricsql_dynamic {
                metricsql::dynamic_subquery_value(
                    plan,
                    &series.points,
                    lo,
                    hi,
                    lower,
                    max_previous,
                    cancelled,
                )?
            } else if hi > lo {
                prometheus_range_reduction(
                    &series.points[lo..hi],
                    op,
                    parameters.get(&outer).copied(),
                    lower,
                    effective,
                    outer,
                    cancelled,
                )?
            } else {
                None
            };
            if let Some(value) = value {
                admit_prometheus_point(result_points.saturating_add(item_points), limits)?;
                if !instant {
                    comma(&mut body, item_points as usize);
                }
                write_prometheus_sample(&mut body, outer, value)?;
                labelsets.point(outer);
                item_points += 1;
                enforce_prometheus_output(
                    &body,
                    result_points.saturating_add(item_points),
                    limits,
                )?;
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
            if metricsql_dynamic.is_none()
                && matches!(op, PromRangeOp::Rate | PromRangeOp::Increase)
            {
                if let Some(metric) = metric
                    .as_deref()
                    .filter(|metric| !metric.is_empty() && !prometheus_counter_name(metric))
                {
                    annotations.possible_non_counter(metric, annotation_position);
                }
            }
            labelsets.finish(cancelled)?;
            write_prometheus_item_suffix(&mut body, instant);
            emitted += 1;
            result_points = result_points.saturating_add(item_points);
        }
    }
    write_prometheus_suffix(&mut body);
    enforce_prometheus_output(&body, result_points, limits)?;
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes,
        series: emitted as u64,
        points: result_points,
        intermediate_points,
        rows: result_points,
    })
}

fn subquery_resolution(subquery: &SubqueryPlan, limits: PromQueryLimits) -> Result<i64, String> {
    match subquery.resolution {
        Some(resolution) => Ok(resolution),
        None => i64::try_from(limits.default_subquery_step.as_millis())
            .map_err(|_| "PromQL default subquery resolution overflow".to_string()),
    }
}

fn aligned_subquery_grid(
    effective_start: i64,
    effective_stop: i64,
    window: i64,
    resolution: i64,
) -> Result<Option<(i64, i64, usize)>, String> {
    if resolution <= 0 {
        return Err("PromQL subquery resolution must be positive".into());
    }
    let resolution = i128::from(resolution);
    let lower = i128::from(effective_start) - i128::from(window);
    // Range vectors are open on the left, so the first point is the first
    // globally aligned timestamp strictly greater than effective_start-range.
    let first = (lower.div_euclid(resolution) + 1) * resolution;
    let last = i128::from(effective_stop).div_euclid(resolution) * resolution;
    if first > last {
        return Ok(None);
    }
    let count = (last - first) / resolution + 1;
    let first =
        i64::try_from(first).map_err(|_| "PromQL subquery start timestamp overflow".to_string())?;
    let last =
        i64::try_from(last).map_err(|_| "PromQL subquery end timestamp overflow".to_string())?;
    let count =
        usize::try_from(count).map_err(|_| "PromQL subquery point count overflow".to_string())?;
    Ok(Some((first, last, count)))
}

fn enforce_intermediate_grid(
    points_per_series: usize,
    limits: PromQueryLimits,
) -> Result<(), String> {
    if points_per_series > limits.max_work_points {
        return Err(format!(
            "query exceeded the maximum intermediate-work limit of {} points",
            limits.max_work_points
        ));
    }
    Ok(())
}

fn decode_prometheus_matrix(
    body: &[u8],
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<Vec<IntermediateSeries>, String> {
    let document: Value = serde_json::from_slice(body)
        .map_err(|error| format!("decode bounded subquery result: {error}"))?;
    if document["data"]["resultType"] != "matrix" {
        return Err("PromQL subquery inner expression did not produce an instant vector".into());
    }
    let rows = document["data"]["result"]
        .as_array()
        .ok_or_else(|| "PromQL subquery result is not a matrix array".to_string())?;
    let mut output = Vec::with_capacity(rows.len());
    let mut points = 0_usize;
    for row in rows {
        check_cancelled(cancelled)?;
        let labels = serde_json::from_value::<BTreeMap<String, String>>(row["metric"].clone())
            .map_err(|error| format!("decode PromQL subquery labels: {error}"))?;
        let values = row["values"]
            .as_array()
            .ok_or_else(|| "PromQL subquery series has no values array".to_string())?;
        let mut series_points = Vec::with_capacity(values.len());
        for sample in values {
            check_cancelled(cancelled)?;
            points = points.saturating_add(1);
            if points > limits.max_work_points {
                return Err(format!(
                    "query exceeded the maximum intermediate-work limit of {} points",
                    limits.max_work_points
                ));
            }
            let pair = sample
                .as_array()
                .filter(|pair| pair.len() == 2)
                .ok_or_else(|| {
                    "PromQL subquery sample is not a timestamp/value pair".to_string()
                })?;
            let timestamp_text = pair[0].to_string();
            let timestamp = parse_prom_time(Some(&timestamp_text), 0)
                .map_err(|error| format!("decode PromQL subquery timestamp: {error}"))?;
            let value = pair[1]
                .as_str()
                .ok_or_else(|| "PromQL subquery sample value is not a string".to_string())?;
            series_points.push((timestamp, parse_prometheus_value(value)?));
        }
        output.push(IntermediateSeries {
            labels,
            points: series_points,
        });
    }
    Ok(output)
}

fn parse_prometheus_value(value: &str) -> Result<f64, String> {
    match value {
        "NaN" => Ok(f64::NAN),
        "+Inf" | "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        _ => value
            .parse()
            .map_err(|error| format!("decode PromQL subquery value {value:?}: {error}")),
    }
}

fn checked_timestamp_sub(timestamp: i64, duration: i64, name: &str) -> Result<i64, String> {
    timestamp
        .checked_sub(duration)
        .ok_or_else(|| format!("PromQL timestamp overflow while applying {name}"))
}

fn prometheus_range_reduction(
    points: &[(i64, f64)],
    op: PromRangeOp,
    parameter: Option<f64>,
    range_start: i64,
    range_end: i64,
    evaluation_time: i64,
    cancelled: &AtomicBool,
) -> Result<Option<f64>, String> {
    if matches!(op, PromRangeOp::Present) {
        return Ok(Some(1.0));
    }
    if matches!(op, PromRangeOp::First) {
        return Ok(Some(points[0].1));
    }
    if matches!(op, PromRangeOp::Last) {
        return Ok(Some(points[points.len() - 1].1));
    }
    if matches!(op, PromRangeOp::Rate) {
        return prometheus_extrapolated_rate(points, range_start, range_end, true, true, cancelled);
    }
    if matches!(op, PromRangeOp::IRate) {
        return prometheus_instant_delta(points, true, cancelled);
    }
    if matches!(op, PromRangeOp::IDelta) {
        return prometheus_instant_delta(points, false, cancelled);
    }
    if matches!(op, PromRangeOp::Increase) {
        return prometheus_extrapolated_rate(
            points,
            range_start,
            range_end,
            true,
            false,
            cancelled,
        );
    }
    if matches!(op, PromRangeOp::Delta) {
        return prometheus_extrapolated_rate(
            points,
            range_start,
            range_end,
            false,
            false,
            cancelled,
        );
    }
    if matches!(op, PromRangeOp::Deriv) {
        return prometheus_linear_regression(points, points[0].0, cancelled)
            .map(|result| result.map(|(slope, _)| slope));
    }
    if matches!(op, PromRangeOp::PredictLinear) {
        let horizon =
            parameter.ok_or_else(|| "predict_linear is missing its scalar horizon".to_string())?;
        return prometheus_linear_regression(points, evaluation_time, cancelled)
            .map(|result| result.map(|(slope, intercept)| slope * horizon + intercept));
    }
    if matches!(op, PromRangeOp::Changes) {
        return prometheus_changes(points, cancelled).map(Some);
    }
    if matches!(op, PromRangeOp::Resets) {
        return prometheus_resets(points, cancelled).map(Some);
    }
    if matches!(op, PromRangeOp::Quantile) {
        let quantile = parameter
            .ok_or_else(|| "quantile_over_time is missing its scalar parameter".to_string())?;
        let mut values = Vec::with_capacity(points.len());
        for &(_, value) in points {
            check_cancelled(cancelled)?;
            values.push(value);
        }
        let value = prometheus_quantile(quantile, &mut values);
        check_cancelled(cancelled)?;
        return Ok(Some(value));
    }
    let aggregate = op
        .aggregate_op()
        .expect("non-positional range reduction has an aggregate state");
    let mut reduction = PromAggregateState::new(aggregate, points[0].1);
    for &(_, value) in &points[1..] {
        check_cancelled(cancelled)?;
        reduction.add(aggregate, value);
    }
    Ok(Some(reduction.finish(aggregate)))
}

fn prometheus_extrapolated_rate(
    points: &[(i64, f64)],
    range_start: i64,
    range_end: i64,
    is_counter: bool,
    is_rate: bool,
    cancelled: &AtomicBool,
) -> Result<Option<f64>, String> {
    if points.len() < 2 || range_end <= range_start {
        return Ok(None);
    }
    let first = points[0];
    let last = points[points.len() - 1];
    if last.0 <= first.0 {
        return Ok(None);
    }

    let mut result = last.1 - first.1;
    if is_counter {
        for pair in points.windows(2) {
            check_cancelled(cancelled)?;
            if pair[1].1 < pair[0].1 {
                result += pair[0].1;
            }
        }
    }

    let mut duration_to_start = (first.0 - range_start) as f64 / 1_000.0;
    let mut duration_to_end = (range_end - last.0) as f64 / 1_000.0;
    let sampled_interval = (last.0 - first.0) as f64 / 1_000.0;
    let average_interval = sampled_interval / (points.len() - 1) as f64;
    let extrapolation_threshold = average_interval * 1.1;
    if duration_to_start >= extrapolation_threshold {
        duration_to_start = average_interval / 2.0;
    }
    if is_counter && result > 0.0 && first.1 >= 0.0 {
        let duration_to_zero = sampled_interval * (first.1 / result);
        if duration_to_zero < duration_to_start {
            duration_to_start = duration_to_zero;
        }
    }
    if duration_to_end >= extrapolation_threshold {
        duration_to_end = average_interval / 2.0;
    }

    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= (range_end - range_start) as f64 / 1_000.0;
    }
    check_cancelled(cancelled)?;
    Ok(Some(result * factor))
}

fn prometheus_instant_delta(
    points: &[(i64, f64)],
    is_rate: bool,
    cancelled: &AtomicBool,
) -> Result<Option<f64>, String> {
    if points.len() < 2 {
        return Ok(None);
    }
    let previous = points[points.len() - 2];
    let last = points[points.len() - 1];
    let sampled_interval = last.0 - previous.0;
    if sampled_interval <= 0 {
        return Ok(None);
    }
    check_cancelled(cancelled)?;
    let mut result = if is_rate && last.1 < previous.1 {
        last.1
    } else {
        last.1 - previous.1
    };
    if is_rate {
        result /= sampled_interval as f64 / 1_000.0;
    }
    check_cancelled(cancelled)?;
    Ok(Some(result))
}

fn prometheus_linear_regression(
    points: &[(i64, f64)],
    intercept_time: i64,
    cancelled: &AtomicBool,
) -> Result<Option<(f64, f64)>, String> {
    if points.len() < 2 {
        return Ok(None);
    }

    let initial_y = points[0].1;
    let mut constant_y = true;
    let mut sum_x = 0.0;
    let mut compensation_x = 0.0;
    let mut sum_y = 0.0;
    let mut compensation_y = 0.0;
    let mut sum_xy = 0.0;
    let mut compensation_xy = 0.0;
    let mut sum_x2 = 0.0;
    let mut compensation_x2 = 0.0;

    for &(timestamp, value) in points {
        check_cancelled(cancelled)?;
        if value != initial_y {
            constant_y = false;
        }
        // Prometheus performs this subtraction in signed millisecond space
        // before converting to seconds.
        let x = timestamp.wrapping_sub(intercept_time) as f64 / 1_000.0;
        (sum_x, compensation_x) = prometheus_compensated_add(x, sum_x, compensation_x);
        (sum_y, compensation_y) = prometheus_compensated_add(value, sum_y, compensation_y);
        (sum_xy, compensation_xy) = prometheus_compensated_add(x * value, sum_xy, compensation_xy);
        (sum_x2, compensation_x2) = prometheus_compensated_add(x * x, sum_x2, compensation_x2);
    }

    if constant_y {
        return if initial_y.is_infinite() {
            Ok(Some((f64::NAN, f64::NAN)))
        } else {
            Ok(Some((0.0, initial_y)))
        };
    }

    sum_x += compensation_x;
    sum_y += compensation_y;
    sum_xy += compensation_xy;
    sum_x2 += compensation_x2;
    let count = points.len() as f64;
    let covariance_xy = sum_xy - sum_x * sum_y / count;
    let variance_x = sum_x2 - sum_x * sum_x / count;
    let slope = covariance_xy / variance_x;
    let intercept = sum_y / count - slope * sum_x / count;
    check_cancelled(cancelled)?;
    Ok(Some((slope, intercept)))
}

fn prometheus_changes(points: &[(i64, f64)], cancelled: &AtomicBool) -> Result<f64, String> {
    let mut changes = 0_u64;
    let mut previous = points[0].1;
    for &(_, current) in &points[1..] {
        check_cancelled(cancelled)?;
        if current != previous && !(current.is_nan() && previous.is_nan()) {
            changes += 1;
        }
        previous = current;
    }
    check_cancelled(cancelled)?;
    Ok(changes as f64)
}

fn prometheus_resets(points: &[(i64, f64)], cancelled: &AtomicBool) -> Result<f64, String> {
    let mut resets = 0_u64;
    let mut previous = points[0].1;
    for &(_, current) in &points[1..] {
        check_cancelled(cancelled)?;
        if current < previous {
            resets += 1;
        }
        previous = current;
    }
    check_cancelled(cancelled)?;
    Ok(resets as f64)
}

fn empty_prometheus_matrix(limits: PromQueryLimits) -> Result<ReadOutput, String> {
    let body = br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#.to_vec();
    enforce_prometheus_output(&body, 0, limits)?;
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes: 0,
        series: 0,
        points: 0,
        intermediate_points: 0,
        rows: 0,
    })
}

fn empty_prometheus_vector_or_matrix(
    instant: bool,
    limits: PromQueryLimits,
) -> Result<ReadOutput, String> {
    let mut body = Vec::new();
    write_prometheus_prefix(&mut body, instant);
    write_prometheus_suffix(&mut body);
    enforce_prometheus_output(&body, 0, limits)?;
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes: 0,
        series: 0,
        points: 0,
        intermediate_points: 0,
        rows: 0,
    })
}

fn execute_prometheus_string(
    value: &str,
    timestamp: i64,
    instant: bool,
    limits: PromQueryLimits,
) -> Result<ReadOutput, String> {
    if !instant {
        return Err(
            "invalid expression type \"string\" for range query, must be Scalar or instant Vector"
                .into(),
        );
    }
    let mut body = Vec::new();
    body.extend_from_slice(br#"{"status":"success","data":{"resultType":"string","result":["#);
    enforce_prometheus_output(&body, 0, limits)?;
    write_prometheus_timestamp(&mut body, timestamp);
    body.push(b',');
    enforce_prometheus_output(&body, 0, limits)?;
    write_json_bounded(&mut body, value, limits.max_response_bytes)?;
    body.extend_from_slice(b"]}}");
    enforce_prometheus_output(&body, 1, limits)?;
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes: 0,
        series: 0,
        points: 1,
        intermediate_points: 0,
        rows: 1,
    })
}

fn execute_prometheus_scalar(
    value: f64,
    start: i64,
    stop: i64,
    step: i64,
    instant: bool,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let mut body = Vec::new();
    let mut points = 0_u64;
    if instant {
        body.extend_from_slice(br#"{"status":"success","data":{"resultType":"scalar","result":"#);
        enforce_prometheus_output(&body, points, limits)?;
        admit_prometheus_point(points, limits)?;
        write_prometheus_scalar_sample(&mut body, start, value)?;
        body.extend_from_slice(b"}}");
        points = 1;
        enforce_prometheus_output(&body, points, limits)?;
    } else {
        body.extend_from_slice(
            br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":["#,
        );
        enforce_prometheus_output(&body, points, limits)?;
        let mut timestamp = start;
        loop {
            check_cancelled(cancelled)?;
            admit_prometheus_point(points, limits)?;
            comma(&mut body, points as usize);
            write_prometheus_sample(&mut body, timestamp, value)?;
            points += 1;
            enforce_prometheus_output(&body, points, limits)?;
            if timestamp >= stop {
                break;
            }
            let Some(next) = timestamp.checked_add(step).filter(|next| *next <= stop) else {
                break;
            };
            timestamp = next;
        }
        body.extend_from_slice(b"]}]}}");
        enforce_prometheus_output(&body, points, limits)?;
    }
    Ok(ReadOutput {
        sum_profile: InstantSumProfile::default(),
        body,
        frame_bytes: 0,
        series: u64::from(!instant),
        points,
        intermediate_points: 0,
        rows: points,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_range_selector(
    conn: &Connection,
    features: QueryFeatures,
    selector: &Selector,
    evaluation_time: i64,
    window: i64,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let selection_time = selector
        .timing
        .selection_time(evaluation_time, query_start, query_end)?;
    let lower = selection_time.saturating_sub(window);
    let catalogs = prometheus_catalogs(conn, features.table, selector, limits, cancelled)?;
    let mut body = br#"{"status":"success","data":{"resultType":"matrix","result":["#.to_vec();
    enforce_prometheus_output(&body, 0, limits)?;
    let mut emitted = 0_u64;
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
            &selector.filter,
            storage_seconds_floor(lower),
            storage_seconds_floor(selection_time),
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
            let item_start = body.len();
            comma(&mut body, emitted as usize);
            write_prometheus_item_prefix(&mut body, Some(&metric), &meta.labels, false, limits)?;
            enforce_prometheus_output(&body, points, limits)?;
            let mut item_points = 0_u64;
            for index in 0..series.len() {
                check_cancelled(cancelled)?;
                let timestamp = seconds_to_millis(series.timestamp(raw.frame.as_deref(), index)?);
                if timestamp <= lower || timestamp > selection_time {
                    continue;
                }
                let value = series.value(raw.frame.as_deref(), index)?;
                // A stale marker ends the series; Prometheus never returns
                // it as a sample (#173).
                if is_prometheus_stale_nan(value) {
                    continue;
                }
                admit_prometheus_point(points.saturating_add(item_points), limits)?;
                comma(&mut body, item_points as usize);
                write_prometheus_sample(&mut body, timestamp, value)?;
                item_points += 1;
                enforce_prometheus_output(&body, points.saturating_add(item_points), limits)?;
            }
            if item_points == 0 {
                body.truncate(item_start);
            } else {
                write_prometheus_item_suffix(&mut body, false);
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
        series: emitted,
        points,
        intermediate_points: 0,
        rows: points,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_selector(
    conn: &Connection,
    features: QueryFeatures,
    selector: &Selector,
    start: i64,
    stop: i64,
    step: i64,
    lookback: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    execute_prometheus_selector_value(
        conn,
        features,
        selector,
        start,
        stop,
        step,
        lookback,
        instant,
        query_start,
        query_end,
        limits,
        cancelled,
        false,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_selector_value(
    conn: &Connection,
    features: QueryFeatures,
    selector: &Selector,
    start: i64,
    stop: i64,
    step: i64,
    lookback: i64,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
    source_timestamp: bool,
    keep_metric_name: bool,
) -> Result<ReadOutput, String> {
    let selection_start = selector
        .timing
        .selection_time(start, query_start, query_end)?;
    let selection_stop = selector
        .timing
        .selection_time(stop, query_start, query_end)?;
    let read_start = selection_start.min(selection_stop);
    let read_stop = selection_start.max(selection_stop);
    let catalogs = prometheus_catalogs(conn, features.table, selector, limits, cancelled)?;
    let mut body = Vec::new();
    write_prometheus_prefix(&mut body, instant);
    enforce_prometheus_output(&body, 0, limits)?;
    let mut emitted = 0_usize;
    let mut labelsets = LabelsetGuard::new(source_timestamp && !keep_metric_name);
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
            &selector.filter,
            storage_seconds_floor(read_start.saturating_sub(lookback)),
            storage_seconds_floor(read_stop),
            // One storage allowance for the request, not one per
            // matched metric (#193).
            Some(storage_allowance(storage_used, limits)?),
        )?;
        storage_used = storage_used.saturating_add(raw.series.iter().map(RawSeries::len).sum());
        // An instant selector keeps the last sample of each series within the
        // lookback: one point a series. The storage bound above still covers
        // what is decoded to find it, and `max_work_points` no longer
        // couples the answer to the size of the window (#90).
        let work_points = if instant {
            raw.series.len()
        } else {
            raw.series.iter().map(RawSeries::len).sum()
        };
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
            let item_start = body.len();
            comma(&mut body, emitted);
            let prefix_start = body.len();
            write_prometheus_item_prefix(
                &mut body,
                (!source_timestamp || keep_metric_name).then_some(metric.as_str()),
                &meta.labels,
                instant,
                limits,
            )?;
            labelsets.begin(&body[prefix_start..]);
            enforce_prometheus_output(&body, points, limits)?;
            let mut lo = 0_usize;
            let mut hi = 0_usize;
            let mut item_points = 0_u64;
            let mut t = start;
            loop {
                check_cancelled(cancelled)?;
                let selection_time = selector.timing.selection_time(t, query_start, query_end)?;
                while hi < series.len()
                    && seconds_to_millis(series.timestamp(raw.frame.as_deref(), hi)?)
                        <= selection_time
                {
                    hi += 1;
                }
                let lower = selection_time.saturating_sub(lookback);
                while lo < hi
                    && seconds_to_millis(series.timestamp(raw.frame.as_deref(), lo)?) <= lower
                {
                    lo += 1;
                }
                if hi > lo {
                    let selected = hi - 1;
                    let value = series.value(raw.frame.as_deref(), selected)?;
                    // The stale marker says the series ended at this sample.
                    // It produces no point: instant vectors skip the series,
                    // range vectors show nothing after it until the next
                    // sample arrives (#83).
                    if !is_prometheus_stale_nan(value) {
                        admit_prometheus_point(points.saturating_add(item_points), limits)?;
                        if !instant {
                            comma(&mut body, item_points as usize);
                        }
                        let value = if source_timestamp {
                            series.timestamp(raw.frame.as_deref(), selected)? as f64
                        } else {
                            value
                        };
                        write_prometheus_sample(&mut body, t, value)?;
                        labelsets.point(t);
                        item_points += 1;
                        enforce_prometheus_output(
                            &body,
                            points.saturating_add(item_points),
                            limits,
                        )?;
                    }
                }
                if t >= stop {
                    break;
                }
                let Some(next) = t.checked_add(step).filter(|next| *next <= stop) else {
                    break;
                };
                t = next;
            }
            if item_points == 0 {
                body.truncate(item_start);
            } else {
                labelsets.finish(cancelled)?;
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

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_window(
    conn: &Connection,
    table: MetricsTable,
    metric: &str,
    filter: &FilterPlan,
    start: i64,
    stop: i64,
    step: i64,
    window: i64,
    op: PromRangeOp,
    instant: bool,
    limits: PromQueryLimits,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let native_op = op
        .native_name()
        .ok_or_else(|| format!("{} has no public window kernel", op.name()))?;
    // The kernel's bound is on what it decodes, which is storage work.
    let max_storage_points = i64::try_from(limits.max_storage_points)
        .map_err(|_| "PromQL max_storage_points exceeds SQLite INTEGER range".to_string())?;
    let mut stmt = conn
        .prepare(&format!(
            "SELECT labels, buckets
               FROM timeless_window_batches('{}', ?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8)
              ORDER BY labels, series_id",
            table.name()
        ))
        .map_err(|error| format!("prepare PromQL window batches: {error}"))?;
    let rows = stmt
        .query_map(
            params![
                metric,
                filter.pushdown_json,
                start,
                stop,
                step,
                window,
                native_op,
                max_storage_points
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .map_err(|error| format!("query PromQL window batches: {error}"))?;
    let mut body = Vec::new();
    write_prometheus_prefix(&mut body, instant);
    enforce_prometheus_output(&body, 0, limits)?;
    let mut emitted = 0_usize;
    let mut points = 0_u64;
    let mut frame_bytes = 0_usize;
    for row in rows {
        check_cancelled(cancelled)?;
        let (labels_json, buckets) =
            row.map_err(|error| format!("read PromQL window batch: {error}"))?;
        frame_bytes = frame_bytes.saturating_add(buckets.len());
        let labels = decode_labels(&labels_json)?;
        if !filter.matches(&labels) {
            continue;
        }
        let decoded = decode_window_batch(&buckets)?;
        let item_start = body.len();
        comma(&mut body, emitted);
        write_prometheus_item_prefix(
            &mut body,
            (keep_metric_names || op.retains_metric_name()).then_some(metric),
            &labels,
            instant,
            limits,
        )?;
        enforce_prometheus_output(&body, points, limits)?;
        let mut item_points = 0_u64;
        for index in 0..decoded.len() {
            check_cancelled(cancelled)?;
            let Some(mut value) = decoded.value(index) else {
                continue;
            };
            if matches!(op, PromRangeOp::Present) {
                value = 1.0;
            }
            admit_prometheus_point(points.saturating_add(item_points), limits)?;
            if !instant {
                comma(&mut body, item_points as usize);
            }
            write_prometheus_sample(
                &mut body,
                seconds_to_millis(decoded.timestamp(index)),
                value,
            )?;
            item_points += 1;
            enforce_prometheus_output(&body, points.saturating_add(item_points), limits)?;
        }
        if item_points == 0 {
            body.truncate(item_start);
        } else {
            write_prometheus_item_suffix(&mut body, instant);
            emitted += 1;
            points = points.saturating_add(item_points);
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

#[allow(clippy::too_many_arguments)]
fn execute_prometheus_range_raw(
    conn: &Connection,
    features: QueryFeatures,
    selector: &Selector,
    start: i64,
    stop: i64,
    step: i64,
    window: i64,
    op: PromRangeOp,
    parameters: Option<&[(i64, f64)]>,
    instant: bool,
    query_start: i64,
    query_end: i64,
    limits: PromQueryLimits,
    annotations: &mut PromAnnotations,
    annotation_position: usize,
    keep_metric_names: bool,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    let selection_start = selector
        .timing
        .selection_time(start, query_start, query_end)?;
    let selection_stop = selector
        .timing
        .selection_time(stop, query_start, query_end)?;
    let read_start = selection_start.min(selection_stop);
    let read_stop = selection_start.max(selection_stop);
    let catalogs = prometheus_catalogs(conn, features.table, selector, limits, cancelled)?;
    let mut body = Vec::new();
    write_prometheus_prefix(&mut body, instant);
    enforce_prometheus_output(&body, 0, limits)?;
    let mut emitted = 0_usize;
    let mut labelsets = LabelsetGuard::new(!(keep_metric_names || op.retains_metric_name()));
    let mut points = 0_u64;
    let mut frame_bytes = 0_usize;
    let mut remaining_work = limits.max_work_points;
    let parameters: BTreeMap<i64, f64> = parameters.unwrap_or_default().iter().copied().collect();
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
            &selector.filter,
            storage_seconds_floor(read_start.saturating_sub(window)),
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
            let item_start = body.len();
            comma(&mut body, emitted);
            let prefix_start = body.len();
            write_prometheus_item_prefix(
                &mut body,
                (keep_metric_names || op.retains_metric_name()).then_some(metric.as_str()),
                &meta.labels,
                instant,
                limits,
            )?;
            labelsets.begin(&body[prefix_start..]);
            enforce_prometheus_output(&body, points, limits)?;
            let mut lo = 0_usize;
            let mut hi = 0_usize;
            let mut item_points = 0_u64;
            let mut t = start;
            loop {
                check_cancelled(cancelled)?;
                let selection_time = selector.timing.selection_time(t, query_start, query_end)?;
                while hi < series.len()
                    && seconds_to_millis(series.timestamp(raw.frame.as_deref(), hi)?)
                        <= selection_time
                {
                    hi += 1;
                }
                let lower = selection_time.saturating_sub(window);
                while lo < hi
                    && seconds_to_millis(series.timestamp(raw.frame.as_deref(), lo)?) <= lower
                {
                    lo += 1;
                }
                if hi > lo {
                    // The stale marker is not a sample: it says the series
                    // ended at that point and must not feed any window
                    // computation. A window whose only samples are markers
                    // contributes no point at this step (#83).
                    let mut window: Vec<(i64, f64)> = Vec::with_capacity(hi - lo);
                    for index in lo..hi {
                        check_cancelled(cancelled)?;
                        let value = series.value(raw.frame.as_deref(), index)?;
                        if !is_prometheus_stale_nan(value) {
                            window.push((
                                seconds_to_millis(series.timestamp(raw.frame.as_deref(), index)?),
                                value,
                            ));
                        }
                    }
                    let value = if window.is_empty() {
                        None
                    } else if matches!(op, PromRangeOp::Present) {
                        Some(1.0)
                    } else if matches!(op, PromRangeOp::Quantile) {
                        let quantile = parameters.get(&t).copied().ok_or_else(|| {
                            "quantile_over_time is missing its scalar parameter".to_string()
                        })?;
                        let mut values =
                            window.iter().map(|(_, value)| *value).collect::<Vec<f64>>();
                        check_cancelled(cancelled)?;
                        Some(prometheus_quantile(quantile, &mut values))
                    } else if matches!(
                        op,
                        PromRangeOp::Rate
                            | PromRangeOp::Increase
                            | PromRangeOp::Delta
                            | PromRangeOp::Deriv
                            | PromRangeOp::PredictLinear
                    ) {
                        let value = if matches!(op, PromRangeOp::Deriv) {
                            prometheus_linear_regression(&window, window[0].0, cancelled)?
                                .map(|(slope, _)| slope)
                        } else if matches!(op, PromRangeOp::PredictLinear) {
                            let horizon = parameters.get(&t).copied().ok_or_else(|| {
                                "predict_linear is missing its scalar horizon".to_string()
                            })?;
                            prometheus_linear_regression(&window, t, cancelled)?
                                .map(|(slope, intercept)| slope * horizon + intercept)
                        } else {
                            prometheus_extrapolated_rate(
                                &window,
                                lower,
                                selection_time,
                                !matches!(op, PromRangeOp::Delta),
                                matches!(op, PromRangeOp::Rate),
                                cancelled,
                            )?
                        };
                        check_cancelled(cancelled)?;
                        value
                    } else if matches!(op, PromRangeOp::IRate | PromRangeOp::IDelta) {
                        if window.len() < 2 {
                            None
                        } else {
                            let values = [window[window.len() - 2], window[window.len() - 1]];
                            prometheus_instant_delta(
                                &values,
                                matches!(op, PromRangeOp::IRate),
                                cancelled,
                            )?
                        }
                    } else if matches!(op, PromRangeOp::Changes) {
                        let mut changes = 0_u64;
                        let mut previous = window[0].1;
                        for (_, current) in window.iter().skip(1) {
                            check_cancelled(cancelled)?;
                            let current = *current;
                            if current != previous && !(current.is_nan() && previous.is_nan()) {
                                changes += 1;
                            }
                            previous = current;
                        }
                        Some(changes as f64)
                    } else if matches!(op, PromRangeOp::Resets) {
                        let mut resets = 0_u64;
                        let mut previous = window[0].1;
                        for (_, current) in window.iter().skip(1) {
                            check_cancelled(cancelled)?;
                            let current = *current;
                            if current < previous {
                                resets += 1;
                            }
                            previous = current;
                        }
                        Some(resets as f64)
                    } else if matches!(op, PromRangeOp::First) {
                        Some(window[0].1)
                    } else if matches!(op, PromRangeOp::Last) {
                        Some(window[window.len() - 1].1)
                    } else {
                        let aggregate = op
                            .aggregate_op()
                            .expect("non-positional range reduction has an aggregate state");
                        let mut reduction = PromAggregateState::new(aggregate, window[0].1);
                        for (_, value) in window.iter().skip(1) {
                            check_cancelled(cancelled)?;
                            reduction.add(aggregate, *value);
                        }
                        Some(reduction.finish(aggregate))
                    };
                    if let Some(value) = value {
                        admit_prometheus_point(points.saturating_add(item_points), limits)?;
                        if !instant {
                            comma(&mut body, item_points as usize);
                        }
                        write_prometheus_sample(&mut body, t, value)?;
                        labelsets.point(t);
                        item_points += 1;
                        enforce_prometheus_output(
                            &body,
                            points.saturating_add(item_points),
                            limits,
                        )?;
                    }
                }
                if t >= stop {
                    break;
                }
                let Some(next) = t.checked_add(step).filter(|next| *next <= stop) else {
                    break;
                };
                t = next;
            }
            if item_points == 0 {
                body.truncate(item_start);
            } else {
                if matches!(op, PromRangeOp::Rate | PromRangeOp::Increase)
                    && !prometheus_counter_name(&metric)
                {
                    annotations.possible_non_counter(&metric, annotation_position);
                }
                labelsets.finish(cancelled)?;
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

fn write_prometheus_prefix(output: &mut Vec<u8>, instant: bool) {
    output.extend_from_slice(if instant {
        br#"{"status":"success","data":{"resultType":"vector","result":["#
    } else {
        br#"{"status":"success","data":{"resultType":"matrix","result":["#
    });
}

fn write_prometheus_item_prefix(
    output: &mut Vec<u8>,
    metric: Option<&str>,
    labels: &BTreeMap<String, String>,
    instant: bool,
    limits: PromQueryLimits,
) -> Result<(), String> {
    output.extend_from_slice(b"{\"metric\":");
    enforce_prometheus_output(output, 0, limits)?;
    write_json_bounded(
        output,
        &PrometheusLabels { metric, labels },
        limits.max_response_bytes,
    )?;
    output.extend_from_slice(if instant {
        b",\"value\":"
    } else {
        b",\"values\":["
    });
    enforce_prometheus_output(output, 0, limits)?;
    Ok(())
}

struct PrometheusLabels<'a> {
    metric: Option<&'a str>,
    labels: &'a BTreeMap<String, String>,
}

impl Serialize for PrometheusLabels<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut entries: Vec<(&str, &str)> = self
            .labels
            .iter()
            .filter(|(key, _)| self.metric.is_none() || key.as_str() != "__name__")
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        if let Some(metric) = self.metric {
            entries.push(("__name__", metric));
            entries.sort_unstable_by_key(|(key, _)| *key);
        }
        let mut map = serializer.serialize_map(Some(entries.len()))?;
        for (key, value) in entries {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

fn write_prometheus_item_suffix(output: &mut Vec<u8>, instant: bool) {
    if instant {
        output.push(b'}');
    } else {
        output.extend_from_slice(b"]}");
    }
}

fn write_prometheus_sample(output: &mut Vec<u8>, timestamp: i64, value: f64) -> Result<(), String> {
    output.push(b'[');
    write_prometheus_timestamp(output, timestamp);
    output.push(b',');
    write_json(output, &format_prometheus_value(value))?;
    output.push(b']');
    Ok(())
}

fn write_prometheus_scalar_sample(
    output: &mut Vec<u8>,
    timestamp: i64,
    value: f64,
) -> Result<(), String> {
    output.push(b'[');
    write_prometheus_timestamp(output, timestamp);
    output.push(b',');
    write_json(output, &format_prometheus_label_value(value))?;
    output.push(b']');
    Ok(())
}

fn write_prometheus_timestamp(output: &mut Vec<u8>, timestamp_ms: i64) {
    let negative = timestamp_ms < 0;
    let absolute = i128::from(timestamp_ms).abs();
    let seconds = absolute / 1_000;
    let millis = absolute % 1_000;
    if negative {
        output.push(b'-');
    }
    output.extend_from_slice(seconds.to_string().as_bytes());
    if millis == 0 {
        return;
    }
    output.push(b'.');
    let mut fraction = format!("{millis:03}");
    while fraction.ends_with('0') {
        fraction.pop();
    }
    output.extend_from_slice(fraction.as_bytes());
}

fn storage_seconds_floor(timestamp_ms: i64) -> i64 {
    timestamp_ms.div_euclid(1_000)
}

fn seconds_to_millis(timestamp: i64) -> i64 {
    timestamp.saturating_mul(1_000)
}

fn write_prometheus_suffix(output: &mut Vec<u8>) {
    output.extend_from_slice(b"]}}");
}

/// The Prometheus stale marker: a NaN with the sign/exponent/mantissa
/// patterns of this specific bit pattern. The text import writes it as
/// `StaleNaN` in the value position; it means the series ended at this
/// sample. It is never a usable answer — it is always filtered out of
/// vectors and ranges. Ordinary NaN samples remain ordinary.
const PROMETHEUS_STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

fn is_prometheus_stale_nan(value: f64) -> bool {
    value.to_bits() == PROMETHEUS_STALE_NAN_BITS
}

fn format_prometheus_value(value: f64) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    if value == f64::INFINITY {
        return "+Inf".into();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".into();
    }
    let absolute = value.abs();
    if absolute != 0.0 && !(1e-6..1e21).contains(&absolute) {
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

enum BucketValue {
    Integer(i64),
    Real(f64),
}

fn aggregate_raw(
    series: &RawSeries,
    frame: Option<&[u8]>,
    start: i64,
    step: i64,
    aggregate: Aggregate,
) -> Result<Vec<(i64, BucketValue)>, String> {
    let mut points = Vec::with_capacity(series.len());
    for index in 0..series.len() {
        points.push((series.timestamp(frame, index)?, series.value(frame, index)?));
    }
    points.sort_by_key(|point| point.0);
    if aggregate == Aggregate::Rate {
        return Ok(aggregate_rate(&points, start, step));
    }
    let mut buckets: BTreeMap<i64, Vec<(i64, f64)>> = BTreeMap::new();
    for point in points {
        let bucket = start.saturating_add((point.0.saturating_sub(start) / step) * step);
        buckets.entry(bucket).or_default().push(point);
    }
    Ok(buckets
        .into_iter()
        .map(|(timestamp, points)| {
            let value = match aggregate {
                Aggregate::Count => BucketValue::Integer(points.len() as i64),
                Aggregate::Avg => BucketValue::Real(
                    points.iter().map(|point| point.1).sum::<f64>() / points.len() as f64,
                ),
                Aggregate::Sum => {
                    BucketValue::Real(points.iter().map(|point| point.1).sum::<f64>())
                }
                Aggregate::Min => BucketValue::Real(
                    points
                        .iter()
                        .map(|point| point.1)
                        .reduce(f64::min)
                        .unwrap_or(f64::NAN),
                ),
                Aggregate::Max => BucketValue::Real(
                    points
                        .iter()
                        .map(|point| point.1)
                        .reduce(f64::max)
                        .unwrap_or(f64::NAN),
                ),
                Aggregate::First => BucketValue::Real(
                    points
                        .iter()
                        .min_by_key(|point| point.0)
                        .map_or(f64::NAN, |p| p.1),
                ),
                Aggregate::Last => BucketValue::Real(points.last().map_or(f64::NAN, |last| {
                    points
                        .iter()
                        .find(|point| point.0 == last.0)
                        .map_or(f64::NAN, |point| point.1)
                })),
                Aggregate::Rate => unreachable!("rate handled above"),
            };
            (timestamp, value)
        })
        .collect())
}

fn aggregate_rate(points: &[(i64, f64)], start: i64, step: i64) -> Vec<(i64, BucketValue)> {
    let mut output = Vec::new();
    let mut carry = None;
    let mut index = 0;
    while index < points.len() {
        let bucket = start.saturating_add((points[index].0.saturating_sub(start) / step) * step);
        let begin = index;
        while index < points.len()
            && start.saturating_add((points[index].0.saturating_sub(start) / step) * step) == bucket
        {
            index += 1;
        }
        let mut previous = carry;
        let mut delta = 0.0;
        let mut elapsed = 0_i64;
        for point in &points[begin..index] {
            if let Some((prior_ts, prior_value)) = previous {
                if point.1 >= prior_value && point.0 > prior_ts {
                    delta += point.1 - prior_value;
                    elapsed = elapsed.saturating_add(point.0 - prior_ts);
                }
            }
            previous = Some(*point);
        }
        carry = points.get(index - 1).copied();
        if elapsed > 0 {
            output.push((bucket, BucketValue::Real(delta / elapsed as f64)));
        }
    }
    output
}

fn decode_latest_frame(bytes: &[u8]) -> Result<Vec<LatestRow>, String> {
    if bytes.len() < 8 || &bytes[..4] != b"TLF1" {
        return Err("timeless_latest_frame returned an unknown or truncated frame".into());
    }
    let count = u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes")) as usize;
    let bitmap_len = count
        .checked_add(7)
        .map(|value| value / 8)
        .ok_or_else(|| "latest frame bitmap overflow".to_string())?;
    let expected = 8usize
        .checked_add(
            count
                .checked_mul(24)
                .ok_or_else(|| "latest frame column overflow".to_string())?,
        )
        .and_then(|size| size.checked_add(bitmap_len))
        .ok_or_else(|| "latest frame length overflow".to_string())?;
    if bytes.len() != expected {
        return Err(format!(
            "timeless_latest_frame returned {} bytes, expected {expected}",
            bytes.len()
        ));
    }
    let ids = 8;
    let timestamps = ids + count * 8;
    let bitmap = timestamps + count * 8;
    let values = bitmap + bitmap_len;
    validate_bitmap(&bytes[bitmap..values], count, "TLF1")?;
    let mut output = Vec::with_capacity(count);
    for index in 0..count {
        let valid = bit(&bytes[bitmap..values], index);
        let word = u64_at(bytes, values + index * 8);
        let value = if valid {
            let value = f64::from_bits(word);
            if value.is_nan() {
                return Err(format!("TLF1 valid value {index} is NaN"));
            }
            Some(value)
        } else {
            if word != 0 {
                return Err(format!("TLF1 null value {index} has nonzero bits"));
            }
            None
        };
        output.push(LatestRow {
            id: i64_at(bytes, ids + index * 8),
            timestamp: i64_at(bytes, timestamps + index * 8),
            value,
        });
    }
    Ok(output)
}

fn decode_raw_frame(bytes: &[u8]) -> Result<Vec<RawSeries>, String> {
    if bytes.len() < 16 || &bytes[..4] != b"TRF1" {
        return Err("timeless_raw_frame returned an unknown or truncated frame".into());
    }
    let count = u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes")) as usize;
    let total_u64 = u64::from_le_bytes(bytes[8..16].try_into().expect("eight bytes"));
    let total = usize::try_from(total_u64).map_err(|_| "raw frame point count overflow")?;
    let expected = 16usize
        .checked_add(
            count
                .checked_mul(12)
                .ok_or_else(|| "raw frame series column overflow".to_string())?,
        )
        .and_then(|size| size.checked_add(total.checked_mul(16)?))
        .ok_or_else(|| "raw frame length overflow".to_string())?;
    if bytes.len() != expected {
        return Err(format!(
            "timeless_raw_frame returned {} bytes, expected {expected}",
            bytes.len()
        ));
    }
    let ids = 16;
    let counts = ids + count * 8;
    let timestamps = counts + count * 4;
    let values = timestamps + total * 8;
    let mut offset = 0_usize;
    let mut output = Vec::with_capacity(count);
    for index in 0..count {
        let points = u32::from_le_bytes(
            bytes[counts + index * 4..counts + index * 4 + 4]
                .try_into()
                .expect("four bytes"),
        ) as usize;
        let end = offset
            .checked_add(points)
            .filter(|end| *end <= total)
            .ok_or_else(|| "raw frame per-series counts exceed total".to_string())?;
        output.push(RawSeries {
            id: i64_at(bytes, ids + index * 8),
            data: RawSeriesData::Frame {
                timestamps_start: timestamps + offset * 8,
                values_start: values + offset * 8,
                count: points,
            },
        });
        offset = end;
    }
    if offset != total {
        return Err("raw frame per-series counts do not equal total".into());
    }
    Ok(output)
}

struct WindowBatch<'a> {
    bytes: &'a [u8],
    count: usize,
    timestamps_start: usize,
    bitmap_start: usize,
    values_start: usize,
}

impl WindowBatch<'_> {
    fn len(&self) -> usize {
        self.count
    }

    fn timestamp(&self, index: usize) -> i64 {
        debug_assert!(index < self.count);
        i64_at(self.bytes, self.timestamps_start + index * 8)
    }

    fn value(&self, index: usize) -> Option<f64> {
        debug_assert!(index < self.count);
        if bit(&self.bytes[self.bitmap_start..self.values_start], index) {
            Some(f64::from_bits(u64_at(
                self.bytes,
                self.values_start + index * 8,
            )))
        } else {
            None
        }
    }
}

fn decode_window_batch(bytes: &[u8]) -> Result<WindowBatch<'_>, String> {
    if bytes.len() < 8 || &bytes[..4] != b"TWB1" {
        return Err("timeless_window_batches returned an unknown or truncated frame".into());
    }
    let count = u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes")) as usize;
    let bitmap_len = count
        .checked_add(7)
        .map(|value| value / 8)
        .ok_or_else(|| "window batch bitmap overflow".to_string())?;
    let expected = 8usize
        .checked_add(
            count
                .checked_mul(16)
                .ok_or_else(|| "window batch column overflow".to_string())?,
        )
        .and_then(|size| size.checked_add(bitmap_len))
        .ok_or_else(|| "window batch length overflow".to_string())?;
    if bytes.len() != expected {
        return Err(format!(
            "timeless_window_batches returned {} bytes, expected {expected}",
            bytes.len()
        ));
    }
    let timestamps_start = 8;
    let bitmap_start = timestamps_start + count * 8;
    let values_start = bitmap_start + bitmap_len;
    validate_bitmap(&bytes[bitmap_start..values_start], count, "TWB1")?;
    for index in 0..count {
        let word = u64_at(bytes, values_start + index * 8);
        if !bit(&bytes[bitmap_start..values_start], index) && word != 0 {
            return Err(format!("TWB1 null value {index} has nonzero bits"));
        }
    }
    Ok(WindowBatch {
        bytes,
        count,
        timestamps_start,
        bitmap_start,
        values_start,
    })
}

fn validate_bitmap(bitmap: &[u8], count: usize, name: &str) -> Result<(), String> {
    let used = count & 7;
    if used != 0 && bitmap.last().copied().unwrap_or(0) & !((1 << used) - 1) != 0 {
        return Err(format!("{name} has nonzero bitmap padding bits"));
    }
    Ok(())
}

fn bit(bitmap: &[u8], index: usize) -> bool {
    bitmap[index / 8] & (1 << (index % 8)) != 0
}

fn i64_at(bytes: &[u8], offset: usize) -> i64 {
    i64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("validated frame"),
    )
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("validated frame"),
    )
}

fn write_json<T: ?Sized + Serialize>(output: &mut Vec<u8>, value: &T) -> Result<(), String> {
    serde_json::to_writer(output, value).map_err(|error| format!("encode query response: {error}"))
}

struct BoundedVecWriter<'a> {
    output: &'a mut Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl std::io::Write for BoundedVecWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let remaining = self.limit.saturating_sub(self.output.len());
        if bytes.len() > remaining {
            self.exceeded = true;
            return Err(std::io::Error::other("response byte limit exceeded"));
        }
        self.output.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_json_bounded<T: ?Sized + Serialize>(
    output: &mut Vec<u8>,
    value: &T,
    limit: usize,
) -> Result<(), String> {
    let mut writer = BoundedVecWriter {
        output,
        limit,
        exceeded: false,
    };
    let result = serde_json::to_writer(&mut writer, value);
    if writer.exceeded {
        return Err(format!(
            "query exceeded the maximum response-size limit of {limit} bytes"
        ));
    }
    result.map_err(|error| format!("encode query response: {error}"))
}

fn comma(output: &mut Vec<u8>, index: usize) {
    if index > 0 {
        output.push(b',');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Native time bounds are read exactly or refused (#162).
    #[test]
    fn native_time_bounds_are_strict() {
        assert_eq!(parse_time("start", None, 42), Ok(42));
        assert_eq!(
            parse_time("start", Some("1700000000"), 0),
            Ok(1_700_000_000)
        );
        assert_eq!(
            parse_time("start", Some("1700000000.9"), 0),
            Ok(1_700_000_000)
        );
        assert_eq!(parse_time("start", Some("-1.5"), 0), Ok(-2));
        assert_eq!(
            parse_time("start", Some("2023-11-14T22:13:20Z"), 0),
            Ok(1_700_000_000)
        );
        let now = now_seconds();
        let hour_ago = parse_time("start", Some("-1h"), 0).unwrap();
        assert!((now - 3_600 - 1..=now - 3_600 + 1).contains(&hour_ago));
        for bad in [
            "garbage",
            "-xyz",
            "2023-11-14",
            "1700000000abc",
            "",
            "NaN",
            "1e400",
        ] {
            let error = parse_time("start", Some(bad), 0).unwrap_err();
            assert!(error.starts_with("invalid start"), "{bad}: {error}");
        }
    }

    /// MetricsQL lowering is linear in the query's length: a backward
    /// trivia scan from the start of the input at every digit, and a
    /// scan-ahead per anonymous paren, made a few hundred KiB take seconds
    /// before the request's deadline began (#169). And no query may exceed
    /// the length cap.
    #[test]
    fn metricsql_lowering_is_linear_and_length_bounded() {
        let limit = promql::MAX_QUERY_BYTES;
        let digits = format!("{})", "1 ".repeat(limit / 2 - 1));
        let parens = format!("{}1{}", "(".repeat(1_000), ")".repeat(1_000));
        let started = std::time::Instant::now();
        for query in [&digits, &parens] {
            let _ = metricsql::lower_with_max_lookback(
                query, 300_000, 60_000, 300_000, 1_000_000, 1_004_000,
            );
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "took {:?}",
            started.elapsed()
        );
        let long = "1".repeat(limit + 1);
        for error in [
            lower_promql(&long, 300_000).unwrap_err(),
            metricsql::lower_with_max_lookback(
                &long, 300_000, 60_000, 300_000, 1_000_000, 1_004_000,
            )
            .unwrap_err(),
        ] {
            assert!(error.contains("longer than 256 KiB"), "{error}");
        }
    }

    /// Matchers refuse a pattern that only parses once anchored, and take
    /// Perl classes, which once failed as a 422 (#175, #176).
    #[test]
    fn matcher_regexes_parse_alone_and_take_perl_classes() {
        assert!(Matcher::new("h".into(), MatcherOp::Regex, "a)|(b".into()).is_err());
        let matcher = Matcher::new("h".into(), MatcherOp::Regex, r"a\d+\w".into()).unwrap();
        let regex = matcher.regex.as_ref().unwrap();
        assert!(regex.is_match("a12x"));
        assert!(!regex.is_match("xa12x"));
        assert!(lower_promql(r#"gauge{instance=~"a\\d*"}"#, 300_000).is_ok());
    }

    /// A NaN bucket bound made the classic-histogram sort panic once a group
    /// held more than 20 buckets, killing the reader thread for good (#161).
    #[test]
    fn a_nan_bucket_bound_is_an_invalid_histogram_not_a_panic() {
        let cancelled = AtomicBool::new(false);
        let mut buckets: Vec<PromClassicBucket> = (0..30)
            .map(|index| PromClassicBucket {
                upper_bound: f64::from(index),
                count: f64::from(index),
            })
            .collect();
        buckets.push(PromClassicBucket {
            upper_bound: f64::NAN,
            count: 30.0,
        });
        buckets.push(PromClassicBucket {
            upper_bound: f64::INFINITY,
            count: 31.0,
        });
        buckets.reverse();
        let quantile =
            prometheus_classic_bucket_quantile(0.5, buckets.clone(), &cancelled).unwrap();
        assert!(quantile.value.is_nan());
        let fraction = prometheus_classic_bucket_fraction(0.0, 10.0, buckets, &cancelled).unwrap();
        assert!(fraction.is_nan());
    }

    /// Every lowering path refuses a query past the operator bound before
    /// recursing, and the largest query it accepts lowers on a stack no
    /// bigger than a tokio worker's (#160: a long operator chain or deep
    /// bracketing overflowed the stack and aborted the process).
    #[test]
    fn query_shape_bounds_recursion_on_a_worker_sized_stack() {
        let limit = promql::MAX_QUERY_OPERATORS;
        let chain = |terms: usize| format!("1{}", "+1".repeat(terms));
        let nested = |depth: usize| format!("{}1{}", "(".repeat(depth), ")".repeat(depth));
        let ors = |terms: usize| format!("a{}", " or a".repeat(terms));
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                for query in [chain(limit), nested(limit), ors(limit)] {
                    // Accepted by the shape check; the nesting limit then
                    // refuses it, without exhausting the stack.
                    let _ = lower_promql(&query, 300_000);
                    let _ = metricsql::lower_with_max_lookback(
                        &query, 300_000, 60_000, 300_000, 1_000_000, 1_004_000,
                    );
                }
                for query in [chain(limit + 1), nested(limit + 1), ors(limit + 1)] {
                    let error = lower_promql(&query, 300_000).unwrap_err();
                    assert!(error.contains("operators and brackets"), "{error}");
                    let error = metricsql::lower_with_max_lookback(
                        &query, 300_000, 60_000, 300_000, 1_000_000, 1_004_000,
                    )
                    .unwrap_err();
                    assert!(error.contains("operators and brackets"), "{error}");
                }
                // Strings and comments are not counted.
                let quoted = format!(
                    "foo{{a=\"{}\"}} # {}",
                    "+".repeat(4 * limit),
                    "(".repeat(4 * limit)
                );
                assert!(lower_promql(&quoted, 300_000).is_ok());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    #[ignore = "requires TIMELESS_EXT_PATH pointing at libtimeless_ext"]
    fn fused_instant_sums_match_row_execution_and_its_exact_bounds() {
        let extension = std::env::var("TIMELESS_EXT_PATH").unwrap();
        let conn = Connection::open_in_memory().unwrap();
        unsafe {
            let _guard = rusqlite::LoadExtensionGuard::new(&conn).unwrap();
            conn.load_extension(extension, None::<&str>).unwrap();
        }
        conn.execute_batch("CREATE VIRTUAL TABLE metric_samples USING timeless_metrics")
            .unwrap();
        let mut insert = conn
            .prepare("INSERT INTO metric_samples(name,labels,ts,value) VALUES(?1,?2,?3,?4)")
            .unwrap();
        let entries = [
            ("a", "east", vec![(1000, 1.0), (1010, 2.0), (1010, 3.0)]),
            ("b", "east", vec![(710, 90.0), (711, 4.0)]),
            ("c", "", vec![(1010, -0.0), (1011, 999.0)]),
        ];
        for (host, group, points) in entries {
            let labels = json!({"host":host,"group":group,"escaped":"quote\" slash\\ newline\n λ"})
                .to_string();
            for (timestamp, value) in points {
                insert
                    .execute(params!["sum_edges", labels, timestamp, value])
                    .unwrap();
            }
        }
        for (host, value) in [
            ("a", f64::NAN),
            ("b", f64::INFINITY),
            ("c", f64::NEG_INFINITY),
        ] {
            // The public textual ingest preserves IEEE values, unlike an
            // SQLite REAL parameter carrying NaN (which becomes SQL NULL).
            let text = format!(
                "sum_ieee{{host=\"{host}\"}} {} 1010000\n",
                format_prometheus_value(value)
            );
            conn.execute(
                "INSERT INTO metric_samples(metric_samples) VALUES(?1)",
                [text.as_bytes()],
            )
            .unwrap();
        }
        drop(insert);
        let limits = PromQueryLimits::default();
        let cancelled = AtomicBool::new(false);
        for phase in 0..2 {
            let features = QueryFeatures::discover(&conn, MetricsTable::Canonical).unwrap();
            for query in [
                "sum(sum_edges)",
                "sum by (group) (sum_edges)",
                "sum without(host) (sum_edges)",
                "sum by (__name__) (sum_edges)",
                "sum by(missing) (sum_edges)",
                "sum(sum_edges offset 1s)",
                "sum(sum_edges @ 1010)",
                "sum(sum_ieee)",
                "sum by(host) (sum_ieee)",
                "sum(absent_metric)",
            ] {
                let PromPlan::Aggregate(aggregate) = lower_promql(query, 300_000).unwrap() else {
                    panic!("aggregate expected")
                };
                let PromPlan::Selector { selector, lookback } = aggregate.inner.as_ref() else {
                    unreachable!()
                };
                for time in [710_000, 1_010_000, 1_010_500, 1_310_000] {
                    let run = |fused: bool, limits, cancelled: &AtomicBool| {
                        let mut notes = PromAnnotations::default();
                        if fused {
                            execute_prometheus_aggregate(
                                &conn, features, &aggregate, time, time, 1000, true, time, time,
                                limits, &mut notes, cancelled,
                            )
                        } else {
                            execute_prometheus_aggregate_rows(
                                &conn, features, &aggregate, time, time, 1000, true, time, time,
                                limits, &mut notes, cancelled,
                            )
                        }
                    };
                    let optimized = run(true, limits, &cancelled).unwrap();
                    let original = run(false, limits, &cancelled).unwrap();
                    assert_eq!(
                        optimized.body, original.body,
                        "phase={phase}, {query} @ {time}"
                    );
                    assert_eq!(optimized.frame_bytes, original.frame_bytes);
                    assert_eq!(optimized.intermediate_points, original.intermediate_points);
                    assert_eq!(optimized.sum_profile.api_promql_sum_queries, 1);
                    let child = execute_prometheus_selector(
                        &conn, features, selector, time, time, 1000, *lookback, true, time, time,
                        limits, &cancelled,
                    )
                    .unwrap();
                    assert_eq!(
                        optimized.sum_profile.api_promql_sum_input_json_bytes,
                        child.body.len() as u64
                    );
                    for bytes in [
                        1,
                        child.body.len() - 1,
                        child.body.len(),
                        child.body.len() + 1,
                    ] {
                        let bounded = PromQueryLimits {
                            max_response_bytes: bytes,
                            ..limits
                        };
                        assert_eq!(
                            run(true, bounded, &cancelled).is_ok(),
                            run(false, bounded, &cancelled).is_ok(),
                            "byte bound={bytes}, {query}"
                        );
                    }
                    for bound in [1, 2] {
                        for bounded in [
                            PromQueryLimits {
                                max_result_points: bound,
                                ..limits
                            },
                            PromQueryLimits {
                                max_work_points: bound,
                                ..limits
                            },
                            PromQueryLimits {
                                max_storage_points: bound,
                                ..limits
                            },
                        ] {
                            assert_eq!(
                                run(true, bounded, &cancelled).is_ok(),
                                run(false, bounded, &cancelled).is_ok(),
                                "point bound={bound}, {query}"
                            );
                        }
                    }
                    assert!(run(true, limits, &AtomicBool::new(true)).is_err());
                    if query == "sum(sum_edges)" && time == 1_010_000 {
                        let value: Value = serde_json::from_slice(&optimized.body).unwrap();
                        assert_eq!(
                            value["data"]["result"],
                            json!([{"metric":{},"value":[1010,"7"]}])
                        );
                    }
                }
            }
            conn.execute_batch("INSERT INTO metric_samples(metric_samples) VALUES('flush')")
                .unwrap();
        }
    }

    #[test]
    fn user_regex_compilation_is_bounded() {
        // M6: unauthenticated patterns get a length cap and a compiled-
        // program budget. Normal patterns compile and anchor as before.
        let ok = compile_user_regex(&format!("^(?:{})$", "web-.*"), "t").unwrap();
        assert!(ok.is_match("web-1"));
        // Oversized: rejected before any compile work.
        let big = "a".repeat(MAX_REGEX_PATTERN_BYTES + 1);
        let err = compile_user_regex(&big, "t").unwrap_err();
        assert!(err.contains("exceeds the"), "{err}");
        // At the cap: compiles fine.
        let edge = "a".repeat(MAX_REGEX_PATTERN_BYTES);
        assert!(compile_user_regex(&edge, "t").is_ok());
        // Pathological nesting is rejected by the program-size budget,
        // not by hanging the request.
        let nested = "a".repeat(64);
        let nested = format!("({nested}){{100}}");
        let nested = format!("({nested}){{100}}");
        let err = compile_user_regex(&format!("^(?:{nested})$"), "t").unwrap_err();
        assert!(err.contains("t:"), "{err}");
    }

    #[test]
    fn prometheus_atan2_matches_go_rounding_and_ieee_quadrants() {
        for (y, x, expected) in [
            (6.0, 2.0, 1.2490457723982544_f64),
            (7.0, 2.0, 1.2924966677897851_f64),
            (8.0, 2.0, 1.3258176636680323_f64),
        ] {
            assert_eq!(prometheus_atan2(y, x).to_bits(), expected.to_bits());
        }

        assert_eq!(prometheus_atan2(0.0, 1.0).to_bits(), 0.0_f64.to_bits());
        assert_eq!(prometheus_atan2(-0.0, 1.0).to_bits(), (-0.0_f64).to_bits());
        assert_eq!(
            prometheus_atan2(0.0, -1.0).to_bits(),
            std::f64::consts::PI.to_bits()
        );
        assert_eq!(
            prometheus_atan2(-0.0, -1.0).to_bits(),
            (-std::f64::consts::PI).to_bits()
        );
        assert_eq!(
            prometheus_atan2(f64::INFINITY, f64::NEG_INFINITY).to_bits(),
            (3.0 * std::f64::consts::FRAC_PI_4).to_bits()
        );
        assert!(prometheus_atan2(f64::NAN, 1.0).is_nan());
    }

    #[test]
    fn promql_annotation_source_locations_follow_nested_calls_and_skip_literals() {
        let query = "histogram_quantile(\n  -1,\n  rate(foo[5m:1m])\n)";
        let calls = scan_promql_source_calls(query);
        let histogram = calls["histogram_quantile"].front().unwrap();
        assert_eq!(promql_source_position(query, histogram.start), "1:1");
        assert_eq!(promql_source_position(query, histogram.argument(0)), "2:3");
        assert_eq!(promql_source_position(query, histogram.argument(1)), "3:3");
        let rate = calls["rate"].front().unwrap();
        assert_eq!(promql_source_position(query, rate.start), "3:3");
        assert_eq!(promql_source_position(query, rate.argument(0)), "3:8");

        let grouped = "quantile without (pod) (\n  NaN,\n  foo\n)";
        let quantile = scan_promql_source_calls(grouped)["quantile"]
            .front()
            .unwrap()
            .clone();
        assert_eq!(promql_source_position(grouped, quantile.start), "1:1");
        assert_eq!(promql_source_position(grouped, quantile.argument(0)), "2:3");
        assert_eq!(promql_source_position(grouped, quantile.argument(1)), "3:3");

        let quoted = r#"foo{label="sort(fake)",raw=`rate(fake[5m])`} + sort(real)"#;
        let calls = scan_promql_source_calls(quoted);
        assert_eq!(calls["sort"].len(), 1);
        assert!(!calls.contains_key("rate"));
        assert_eq!(
            &quoted[calls["sort"].front().unwrap().argument(0)..],
            "real)"
        );

        let commented = concat!(
            "sort # rate(fake[5m]) and an unmatched ) are comments\n",
            "(\n",
            "  # sort(fake) is not a call or an argument\n",
            "  oracle_temporal\n",
            ")"
        );
        let calls = scan_promql_source_calls(commented);
        assert_eq!(calls["sort"].len(), 1);
        assert!(!calls.contains_key("rate"));
        let sort = calls["sort"].front().unwrap();
        assert_eq!(promql_source_position(commented, sort.start), "1:1");
        assert_eq!(promql_source_position(commented, sort.argument(0)), "4:3");
        assert!(lower_promql(commented, 300_000).is_ok());
    }

    #[test]
    fn prometheus_step_relative_rejection_keeps_exact_source_location() {
        let query = "count_over_time(oracle_temporal[5i])";
        assert_eq!(
            lower_promql(query, 300_000).unwrap_err(),
            "1:33: parse error: bad number or duration syntax: \"5\""
        );
        let multiline = "# future MetricsQL tier\ncount_over_time(oracle_temporal[5i])";
        assert_eq!(
            prometheus_step_relative_parse_error(multiline, "bad number or duration syntax: 5i")
                .unwrap(),
            "2:33: parse error: bad number or duration syntax: \"5\""
        );
    }

    #[test]
    fn prometheus_experimental_and_metricsql_functions_fail_with_pinned_diagnostics() {
        for (query, expected) in [
            (
                "start()",
                "1:1: parse error: function \"start\" is not enabled",
            ),
            ("end()", "1:1: parse error: function \"end\" is not enabled"),
            (
                "start_timestamp()",
                "1:1: parse error: unknown function with name \"start_timestamp\"",
            ),
            (
                "# context\nstep()",
                "2:1: parse error: function \"step\" is not enabled",
            ),
            (
                "range()",
                "1:1: parse error: function \"range\" is not enabled",
            ),
            (
                "min_of(1, 2)",
                "1:1: parse error: function \"min_of\" is not enabled",
            ),
            (
                "max_of(1, 2)",
                "1:1: parse error: function \"max_of\" is not enabled",
            ),
            (
                "histogram_quantiles(buckets, \"quantile\", 0.5)",
                "1:1: parse error: function \"histogram_quantiles\" is not enabled",
            ),
            (
                "mad_over_time(oracle_temporal[1m])",
                "1:1: parse error: function \"mad_over_time\" is not enabled",
            ),
            (
                "ts_of_first_over_time(oracle_temporal[1m])",
                "1:1: parse error: function \"ts_of_first_over_time\" is not enabled",
            ),
            (
                "ts_of_last_over_time(oracle_temporal[1m])",
                "1:1: parse error: function \"ts_of_last_over_time\" is not enabled",
            ),
            (
                "ts_of_min_over_time(oracle_temporal[1m])",
                "1:1: parse error: function \"ts_of_min_over_time\" is not enabled",
            ),
            (
                "ts_of_max_over_time(oracle_temporal[1m])",
                "1:1: parse error: function \"ts_of_max_over_time\" is not enabled",
            ),
            (
                "sort_by_label(oracle_temporal, \"instance\")",
                "1:1: parse error: function \"sort_by_label\" is not enabled",
            ),
            (
                "sort_by_label_desc(oracle_temporal, \"instance\")",
                "1:1: parse error: function \"sort_by_label_desc\" is not enabled",
            ),
            (
                "info(oracle_temporal)",
                "1:1: parse error: function \"info\" is not enabled",
            ),
            (
                "info(oracle_temporal, {__name__=\"target_info\"})",
                "1:1: parse error: function \"info\" is not enabled",
            ),
            (
                "limitk(1, oracle_temporal)",
                "1:1: parse error: limitk() is experimental and must be enabled with --enable-feature=promql-experimental-functions",
            ),
            (
                "# experimental\nlimit_ratio by (host) (0.5, oracle_temporal)",
                "2:1: parse error: limit_ratio() is experimental and must be enabled with --enable-feature=promql-experimental-functions",
            ),
            (
                "oracle_temporal + fill(0) missing_metric",
                "1:1: parse error: binop fill modifiers are experimental and not enabled",
            ),
            (
                "# experimental\noracle_temporal + on(host) group_left(zone) fill_right(-0) missing_metric",
                "2:1: parse error: binop fill modifiers are experimental and not enabled",
            ),
        ] {
            assert_eq!(lower_promql(query, 300_000).unwrap_err(), expected);
        }

        assert!(lower_promql("oracle_temporal @ start()", 300_000).is_ok());
        assert!(lower_promql("oracle_temporal @ end()", 300_000).is_ok());
    }

    #[test]
    fn prometheus_native_histogram_trim_operators_fail_with_typed_storage_prerequisite() {
        for (query, expected) in [
            (
                "oracle_temporal </ 5",
                "1:17: parse error: native histogram trim operator \"</\" requires typed native-histogram storage",
            ),
            (
                "oracle_temporal{job=\"</\"}\n# >/ is only a comment\n>/ 5",
                "3:1: parse error: native histogram trim operator \">/\" requires typed native-histogram storage",
            ),
        ] {
            assert_eq!(lower_promql(query, 300_000).unwrap_err(), expected);
        }
    }

    #[test]
    fn prometheus_native_histogram_scalar_functions_accept_float_vectors() {
        for name in [
            "histogram_avg",
            "histogram_count",
            "histogram_sum",
            "histogram_stddev",
            "histogram_stdvar",
        ] {
            let query = format!("{name}(vector(1))");
            assert!(
                lower_promql(&query, 300_000).is_ok(),
                "stable PromQL function did not lower: {query}"
            );
        }
    }

    #[test]
    fn prometheus_annotations_deduplicate_merge_cap_and_render_exactly() {
        let query = "histogram_quantile(\n  0.5,\n  buckets\n)";
        let bucket_position = scan_promql_source_calls(query)["histogram_quantile"]
            .front()
            .unwrap()
            .argument(1);
        let mut annotations = PromAnnotations::default();
        annotations.warning("duplicate".into(), 0);
        annotations.warning("duplicate".into(), bucket_position);
        annotations.histogram_monotonicity(bucket_position, 1_700_000_000_000, 2.0, 2.0, 1.0);
        annotations.histogram_monotonicity(bucket_position, 1_700_000_010_000, 1.0, 4.0, 10.0);
        assert_eq!(annotations.warnings.len(), 1);
        assert_eq!(
            render_prometheus_annotations(&annotations.warnings, query, "warning"),
            vec!["duplicate (3:3)"]
        );
        assert_eq!(
            render_prometheus_annotations(&annotations.infos, query, "info"),
            vec!["PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets 1 to 4, with a max diff of 10, over 2 samples from 2023-11-14T22:13:20Z to 2023-11-14T22:13:30Z (3:3)"]
        );
        assert_eq!(format_prometheus_annotation_float_precision_2(10.0), "10");
        assert_eq!(
            format_prometheus_annotation_float_precision_2(100.0),
            "1e+02"
        );

        let mut capped = BTreeMap::new();
        for index in 0..12 {
            let raw = format!("warning {index:02}");
            capped.insert(raw.clone(), PromAnnotation::Generic { raw, position: 0 });
        }
        let rendered = render_prometheus_annotations(&capped, "x", "warning");
        assert_eq!(rendered.len(), 11);
        assert_eq!(
            rendered.last().unwrap(),
            "2 more warning annotations omitted"
        );

        let body = br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec();
        let original_len = body.len();
        let mut output = ReadOutput {
            sum_profile: InstantSumProfile::default(),
            body,
            frame_bytes: 0,
            series: 0,
            points: 0,
            intermediate_points: 0,
            rows: 0,
        };
        let error = annotations
            .append_to_success(
                query,
                &mut output,
                PromQueryLimits {
                    max_response_bytes: original_len,
                    ..PromQueryLimits::default()
                },
            )
            .unwrap_err();
        assert_eq!(
            error,
            format!("query exceeded the maximum response-size limit of {original_len} bytes")
        );
    }

    #[test]
    fn merged_params_keep_repeated_selectors_and_body_wins() {
        let params = Params::parse(
            Some("metric=a&match%5B%5D=a%7Bx%3D%221%22%7D&metric=b"),
            b"metric=c&match%5B%5D=d%7By%3D~%22z.%2A%22%7D",
        );
        assert_eq!(params.get("metric"), Some("c"));
        assert_eq!(
            params.all(&["match[]"]),
            vec!["a{x=\"1\"}", "d{y=~\"z.*\"}"]
        );
    }

    #[test]
    fn unsupported_parameters_and_native_aggregates_fail_instead_of_broadening() {
        let instant = Params::parse(Some("query=cpu&silently_ignored=true"), b"");
        assert!(prometheus_instant_request(&instant).is_err());

        let labels = Params::parse(Some("step=10"), b"");
        assert!(labels_request(&labels).is_err());
        // start/end/limit are taken (#194).
        let labels = Params::parse(Some("start=1700000000&limit=5"), b"");
        assert!(labels_request(&labels).is_ok());

        let range = Params::parse(
            Some("metric=cpu&start=1&end=2&step=1&aggregate=median"),
            b"",
        );
        assert!(range_request(&range).is_err());
    }

    #[test]
    fn selector_supports_duplicates_missing_labels_and_metric_regex() {
        let selector =
            parse_selector(r#"{__name__=~"http_.*",env!="dev",host=~"web-.*",host!="web-9"}"#)
                .unwrap();
        assert!(matches!(selector.metric, MetricSelection::Regex(_)));
        let labels = BTreeMap::from([
            ("env".into(), "prod".into()),
            ("host".into(), "web-1".into()),
        ]);
        assert!(selector.filter.matches(&labels));
        assert!(!selector.filter.matches(&BTreeMap::new()));
    }

    #[test]
    fn promql_nameless_selectors_lower_to_catalog_expansion() {
        let PromPlan::Selector { selector, lookback } =
            lower_promql(r#"{job="api",region=""}"#, 300_000).unwrap()
        else {
            panic!("nameless selector lowered to the wrong plan")
        };
        assert!(matches!(selector.metric, MetricSelection::All));
        assert_eq!(selector.filter.matchers.len(), 2);
        assert_eq!(lookback, 300_000);

        let error = lower_promql(r#"{job=~".*"}"#, 300_000).unwrap_err();
        assert!(error.contains("at least one non-empty matcher"), "{error}");
    }

    #[test]
    fn promql_metric_name_matchers_are_anchored_and_anded() {
        let PromPlan::Selector { selector, .. } = lower_promql(
            r#"{__name__=~"http_.+",__name__!~"http_internal_.+",job="api"}"#,
            300_000,
        )
        .unwrap() else {
            panic!("name-matcher selector lowered to the wrong plan")
        };
        let MetricSelection::Matchers(matchers) = selector.metric else {
            panic!("non-exact name matchers did not retain AND composition")
        };
        assert_eq!(matchers.len(), 2);
        assert!(matchers
            .iter()
            .all(|matcher| matcher.matches_value("http_requests")));
        assert!(!matchers
            .iter()
            .all(|matcher| matcher.matches_value("http_internal_debug")));
        assert!(!matchers
            .iter()
            .all(|matcher| matcher.matches_value("prefix_http_requests")));

        let error = lower_promql(r#"{__name__!="missing"}"#, 300_000).unwrap_err();
        assert!(error.contains("at least one non-empty matcher"), "{error}");
    }

    #[test]
    fn promql_temporal_modifiers_resolve_anchor_before_signed_offset() {
        let PromPlan::Selector { selector, .. } =
            lower_promql("cpu @ 50 offset 10s", 300_000).unwrap()
        else {
            panic!("temporal selector lowered to the wrong plan")
        };
        assert_eq!(selector.timing.offset_ms, 10_000);
        assert_eq!(selector.timing.at, Some(SelectorAt::Timestamp(50_000)));
        assert_eq!(
            selector.timing.selection_time(60_000, 0, 60_000).unwrap(),
            40_000
        );

        let PromPlan::Selector { selector, .. } = lower_promql("cpu offset -20s", 300_000).unwrap()
        else {
            panic!("negative-offset selector lowered to the wrong plan")
        };
        assert_eq!(selector.timing.offset_ms, -20_000);
        assert_eq!(
            selector.timing.selection_time(10_000, 0, 60_000).unwrap(),
            30_000
        );

        let PromPlan::Selector { selector, .. } = lower_promql("cpu @ -1", 300_000).unwrap() else {
            panic!("pre-epoch selector lowered to the wrong plan")
        };
        assert_eq!(selector.timing.at, Some(SelectorAt::Timestamp(-1_000)));
    }

    #[test]
    fn promql_subqueries_lower_and_align_over_the_complete_timestamp_domain() {
        let PromPlan::Subquery(subquery) = lower_promql("cpu[30s:10s] offset 5s", 300_000).unwrap()
        else {
            panic!("subquery lowered to the wrong plan")
        };
        assert_eq!(subquery.window, 30_000);
        assert_eq!(subquery.resolution, Some(10_000));
        assert_eq!(subquery.timing.offset_ms, 5_000);
        assert!(matches!(*subquery.inner, PromPlan::Selector { .. }));
        assert_eq!(
            aligned_subquery_grid(25_000, 25_000, 30_000, 10_000).unwrap(),
            Some((0, 20_000, 3))
        );
        assert_eq!(
            aligned_subquery_grid(-1, -1, 20, 10).unwrap(),
            Some((-20, -10, 2))
        );

        let PromPlan::RangeReduction(PromRangePlan {
            op: PromRangeOp::Avg,
            input: PromRangeInput::Subquery(average),
            parameter: None,
            ..
        }) = lower_promql("avg_over_time(cpu[30s:])", 300_000).unwrap()
        else {
            panic!("subquery range function lowered to the wrong plan")
        };
        assert_eq!(average.resolution, None);
        assert!(matches!(*average.inner, PromPlan::Selector { .. }));

        let PromPlan::RangeReduction(PromRangePlan {
            op: PromRangeOp::Avg,
            input: PromRangeInput::Subquery(nested),
            parameter: None,
            ..
        }) = lower_promql(
            "avg_over_time(avg_over_time(cpu[20s:10s])[20s:10s])",
            300_000,
        )
        .unwrap()
        else {
            panic!("nested subquery lowered to the wrong plan")
        };
        assert!(matches!(
            *nested.inner,
            PromPlan::RangeReduction(PromRangePlan {
                op: PromRangeOp::Avg,
                input: PromRangeInput::Subquery(_),
                parameter: None,
                ..
            })
        ));
        assert!(aligned_subquery_grid(0, 0, 10, 0).is_err());
    }

    #[test]
    fn frame_decoders_reject_unknown_and_inconsistent_envelopes() {
        assert!(decode_latest_frame(b"TLF0\0\0\0\0").is_err());
        let mut raw = Vec::new();
        raw.extend_from_slice(b"TRF1");
        raw.extend_from_slice(&1_u32.to_le_bytes());
        raw.extend_from_slice(&1_u64.to_le_bytes());
        raw.extend_from_slice(&9_i64.to_le_bytes());
        raw.extend_from_slice(&0_u32.to_le_bytes());
        raw.extend_from_slice(&10_i64.to_le_bytes());
        raw.extend_from_slice(&1.5_f64.to_bits().to_le_bytes());
        assert!(decode_raw_frame(&raw).is_err());

        let mut window = Vec::new();
        window.extend_from_slice(b"TWB1");
        window.extend_from_slice(&1_u32.to_le_bytes());
        window.extend_from_slice(&10_i64.to_le_bytes());
        window.push(1);
        window.extend_from_slice(&f64::NAN.to_bits().to_le_bytes());
        let decoded = decode_window_batch(&window).unwrap();
        assert_eq!(decoded.value(0).unwrap().to_bits(), f64::NAN.to_bits());
    }

    #[test]
    fn raw_first_and_last_keep_the_first_value_at_duplicate_extreme_timestamps() {
        let series = RawSeries {
            id: 1,
            data: RawSeriesData::Owned {
                timestamps: vec![10, 10, 20, 20],
                values: vec![1.0, 2.0, 3.0, 4.0],
            },
        };
        let first = aggregate_raw(&series, None, 0, 60, Aggregate::First).unwrap();
        let last = aggregate_raw(&series, None, 0, 60, Aggregate::Last).unwrap();
        assert!(matches!(first[0].1, BucketValue::Real(1.0)));
        assert!(matches!(last[0].1, BucketValue::Real(3.0)));
    }

    #[test]
    fn prometheus_quantile_keeps_input_order_for_signed_zero_ties() {
        let mut positive_then_negative = [0.0, -0.0];
        let low = prometheus_quantile(0.0, &mut positive_then_negative);
        let high = prometheus_quantile(1.0, &mut positive_then_negative);
        assert_eq!(low.to_bits(), 0.0_f64.to_bits());
        assert_eq!(high.to_bits(), (-0.0_f64).to_bits());

        let mut negative_then_positive = [-0.0, 0.0];
        let low = prometheus_quantile(0.0, &mut negative_then_positive);
        let high = prometheus_quantile(1.0, &mut negative_then_positive);
        // The interpolation expression adds a zero-weight +0 upper endpoint,
        // which normalizes this exact q=0 result just as Prometheus does.
        assert_eq!(low.to_bits(), 0.0_f64.to_bits());
        assert_eq!(high.to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    fn prometheus_rate_extrapolates_resets_sparse_edges_and_zero_point() {
        let cancelled = AtomicBool::new(false);
        for (points, range_end, expected) in [
            (
                vec![(10_000, 100.0), (30_000, 300.0), (50_000, 500.0)],
                60_000,
                10.0,
            ),
            (
                vec![(10_000, 100.0), (30_000, 150.0), (50_000, 20.0)],
                60_000,
                1.75,
            ),
            (vec![(30_000, 100.0), (40_000, 200.0)], 60_000, 10.0 / 3.0),
            (vec![(10_000, 1.0), (30_000, 101.0)], 40_000, 3.775),
        ] {
            let actual =
                prometheus_extrapolated_rate(&points, 0, range_end, true, true, &cancelled)
                    .unwrap()
                    .unwrap();
            assert_eq!(actual, expected);
        }

        assert_eq!(
            prometheus_extrapolated_rate(&[(50_000, 5.0)], 0, 60_000, true, true, &cancelled,)
                .unwrap(),
            None
        );
        assert!(prometheus_extrapolated_rate(
            &[(20_000, f64::NAN), (40_000, 2.0)],
            0,
            60_000,
            true,
            true,
            &cancelled,
        )
        .unwrap()
        .unwrap()
        .is_nan());

        let increase = prometheus_extrapolated_rate(
            &[(10_000, 100.0), (30_000, 150.0), (50_000, 20.0)],
            0,
            60_000,
            true,
            false,
            &cancelled,
        )
        .unwrap()
        .unwrap();
        assert_eq!(increase, 105.0);

        let delta = prometheus_extrapolated_rate(
            &[(10_000, 100.0), (30_000, 150.0), (50_000, 20.0)],
            0,
            60_000,
            false,
            false,
            &cancelled,
        )
        .unwrap()
        .unwrap();
        assert_eq!(delta, -120.0);
    }

    #[test]
    fn prometheus_irate_uses_only_the_last_two_samples_and_requires_nonzero_interval() {
        let cancelled = AtomicBool::new(false);
        for (points, expected) in [
            (
                vec![(10_000, 100.0), (30_000, 300.0), (50_000, 500.0)],
                Some(10.0),
            ),
            (
                vec![(10_000, 100.0), (30_000, 150.0), (50_000, 20.0)],
                Some(1.0),
            ),
            (vec![(30_000, 100.0), (40_000, 200.0)], Some(10.0)),
            (vec![(50_000, 5.0)], None),
            (vec![(50_000, 5.0), (50_000, 6.0)], None),
        ] {
            assert_eq!(
                prometheus_instant_delta(&points, true, &cancelled).unwrap(),
                expected
            );
        }
        assert!(
            prometheus_instant_delta(&[(20_000, f64::NAN), (40_000, 2.0)], true, &cancelled,)
                .unwrap()
                .unwrap()
                .is_nan()
        );

        assert_eq!(
            prometheus_instant_delta(
                &[(10_000, 100.0), (30_000, 150.0), (50_000, 20.0)],
                false,
                &cancelled,
            )
            .unwrap(),
            Some(-130.0)
        );
    }

    #[test]
    fn prometheus_linear_regression_is_centered_compensated_and_cancellable() {
        let cancelled = AtomicBool::new(false);
        for (points, expected) in [
            (
                vec![
                    (1_700_750_010_000, 100.0),
                    (1_700_750_030_000, 300.0),
                    (1_700_750_050_000, 500.0),
                ],
                10.0,
            ),
            (
                vec![
                    (1_700_750_010_000, 100.0),
                    (1_700_750_030_000, 150.0),
                    (1_700_750_050_000, 20.0),
                ],
                -2.0,
            ),
            (
                vec![
                    (1_700_750_010_000, 7.0),
                    (1_700_750_030_000, 7.0),
                    (1_700_750_050_000, 7.0),
                ],
                0.0,
            ),
        ] {
            let actual = prometheus_linear_regression(&points, points[0].0, &cancelled)
                .unwrap()
                .unwrap();
            assert_eq!(actual.0, expected);
        }

        let points = [
            (1_700_760_010_000, 100.0),
            (1_700_760_030_000, 300.0),
            (1_700_760_050_000, 500.0),
        ];
        let (slope, intercept) =
            prometheus_linear_regression(&points, 1_700_760_060_000, &cancelled)
                .unwrap()
                .unwrap();
        assert_eq!((slope, intercept), (10.0, 600.0));
        assert_eq!(slope * 10.0 + intercept, 700.0);

        assert_eq!(
            prometheus_linear_regression(&[(50_000, 5.0)], 50_000, &cancelled).unwrap(),
            None
        );
        for points in [
            vec![(20_000, f64::NAN), (40_000, 2.0)],
            vec![(20_000, 1.0), (40_000, f64::INFINITY)],
            vec![(20_000, f64::INFINITY), (40_000, f64::INFINITY)],
        ] {
            let regression = prometheus_linear_regression(&points, points[0].0, &cancelled)
                .unwrap()
                .unwrap();
            assert!(regression.0.is_nan());
        }

        cancelled.store(true, Ordering::Relaxed);
        assert!(
            prometheus_linear_regression(&[(10_000, 1.0), (20_000, 2.0)], 10_000, &cancelled,)
                .unwrap_err()
                .contains("cancelled")
        );
    }

    #[test]
    fn prometheus_changes_treats_repeated_nan_and_signed_zero_as_equal() {
        let cancelled = AtomicBool::new(false);
        for (points, expected) in [
            (
                vec![
                    (10_000, 1.0),
                    (20_000, 1.0),
                    (30_000, 2.0),
                    (40_000, 2.0),
                    (50_000, 1.0),
                ],
                2.0,
            ),
            (vec![(20_000, f64::NAN), (40_000, f64::NAN)], 0.0),
            (vec![(20_000, f64::NAN), (40_000, 2.0)], 1.0),
            (vec![(20_000, 0.0), (40_000, -0.0)], 0.0),
            (vec![(50_000, 5.0)], 0.0),
        ] {
            assert_eq!(prometheus_changes(&points, &cancelled).unwrap(), expected);
        }

        cancelled.store(true, Ordering::Relaxed);
        assert!(prometheus_changes(&[(10_000, 1.0)], &cancelled)
            .unwrap_err()
            .contains("cancelled"));
    }

    #[test]
    fn prometheus_resets_counts_only_strict_float_decreases() {
        let cancelled = AtomicBool::new(false);
        for (points, expected) in [
            (vec![(10_000, 100.0), (30_000, 150.0), (50_000, 20.0)], 1.0),
            (
                vec![
                    (10_000, 1.0),
                    (20_000, 1.0),
                    (30_000, 2.0),
                    (40_000, 2.0),
                    (50_000, 1.0),
                ],
                1.0,
            ),
            (vec![(20_000, f64::NAN), (40_000, 2.0)], 0.0),
            (vec![(20_000, 0.0), (40_000, -0.0)], 0.0),
            (vec![(20_000, 1.0), (40_000, f64::INFINITY)], 0.0),
            (vec![(20_000, f64::INFINITY), (40_000, 1.0)], 1.0),
            (vec![(20_000, 1.0), (40_000, f64::NEG_INFINITY)], 1.0),
            (vec![(50_000, 5.0)], 0.0),
        ] {
            assert_eq!(prometheus_resets(&points, &cancelled).unwrap(), expected);
        }

        cancelled.store(true, Ordering::Relaxed);
        assert!(prometheus_resets(&[(10_000, 1.0)], &cancelled)
            .unwrap_err()
            .contains("cancelled"));
    }

    #[test]
    fn prometheus_samples_match_the_pinned_json_float_thresholds() {
        for (value, expected) in [
            (0.0, "0"),
            (-0.0, "-0"),
            (1e-6, "0.000001"),
            (1e-7, "1e-07"),
            (999_999.0, "999999"),
            (1_000_000.0, "1000000"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (6.666_666_666_666_666e31, "6.666666666666666e+31"),
        ] {
            assert_eq!(format_prometheus_value(value), expected, "{value}");
        }

        assert_eq!(
            format_prometheus_label_value(1e23),
            "100000000000000000000000"
        );
    }

    #[test]
    fn prometheus_time_and_duration_inputs_use_a_millisecond_clock() {
        assert_eq!(parse_prom_time(None, 42).unwrap(), 42);
        assert_eq!(parse_prom_time(Some("2.0005"), 0).unwrap(), 2_001);
        assert_eq!(
            parse_prom_time(Some("2023-11-14T22:13:20.125Z"), 0).unwrap(),
            1_700_000_000_125
        );
        assert!(parse_prom_time(Some("not-a-time"), 0).is_err());
        assert!(parse_prom_time(Some("NaN"), 0).is_err());

        assert_eq!(parse_prom_step(Some("1h30m250ms"), 0).unwrap(), 5_400_250);
        assert_eq!(parse_prom_step(Some("0.5"), 0).unwrap(), 500);
        assert!(parse_prom_step(Some("0"), 0).is_err());
        assert!(parse_prom_step(Some("-1"), 0).is_err());
        assert!(parse_prom_step(Some("NaN"), 0).is_err());
        assert!(parse_prom_step(Some("1m1h"), 0).is_err());

        assert_eq!(parse_prom_lookback(None, 300_000).unwrap(), 300_000);
        assert_eq!(parse_prom_lookback(Some("0"), 300_000).unwrap(), 300_000);
        assert_eq!(parse_prom_lookback(Some("0s"), 300_000).unwrap(), 300_000);
        assert_eq!(parse_prom_lookback(Some("1501ms"), 300_000).unwrap(), 1_501);
        assert!(parse_prom_lookback(Some("1.5s"), 300_000).is_err());
    }

    #[test]
    fn prometheus_timestamps_are_exact_seconds_with_optional_milliseconds() {
        for (timestamp, expected) in [
            (1_700_000_000_000, "1700000000"),
            (1_700_000_000_500, "1700000000.5"),
            (1_700_000_000_125, "1700000000.125"),
            (-500, "-0.5"),
            (i64::MIN, "-9223372036854775.808"),
        ] {
            let mut output = Vec::new();
            write_prometheus_timestamp(&mut output, timestamp);
            assert_eq!(String::from_utf8(output).unwrap(), expected);
        }
    }

    #[test]
    fn prometheus_grid_size_rejects_extreme_ranges_without_overflow() {
        let params = Params::parse(
            Some("query=1&start=-9223372036854775.808&end=9223372036854775.807&step=0.001"),
            b"",
        );
        let error = prometheus_range_request(&params).unwrap_err();
        assert!(error.contains("maximum resolution"), "{error}");
    }

    #[test]
    fn prometheus_calendar_components_cover_utc_and_non_finite_sentinel() {
        assert_eq!(prometheus_utc_civil_date(0), (1970, 1, 1));
        assert_eq!(prometheus_utc_civil_date(90_061), (1970, 1, 2));
        assert_eq!(
            prometheus_utc_civil_date(i64::MAX),
            (292_277_026_596, 12, 4)
        );
        assert_eq!(PromCalendarOp::Minute.apply(90_061.9), 1.0);
        assert_eq!(PromCalendarOp::Hour.apply(-0.1), 0.0);
        assert_eq!(PromCalendarOp::DayOfMonth.apply(i64::MIN as f64), 4.0);
        assert_eq!(PromCalendarOp::DayOfMonth.apply(-1e20), 4.0);
        assert_eq!(PromCalendarOp::DayOfYear.apply(90_061.9), 2.0);
        assert_eq!(PromCalendarOp::DayOfYear.apply(1_709_208_000.0), 60.0);
        assert_eq!(PromCalendarOp::DaysInMonth.apply(1_709_208_000.0), 29.0);
        assert_eq!(PromCalendarOp::Month.apply(90_061.9), 1.0);
        assert_eq!(PromCalendarOp::Year.apply(90_061.9), 1970.0);
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(PromCalendarOp::Minute.apply(value), 30.0);
            assert_eq!(PromCalendarOp::Hour.apply(value), 15.0);
            assert_eq!(PromCalendarOp::DayOfWeek.apply(value), 0.0);
            assert_eq!(PromCalendarOp::DayOfMonth.apply(value), 4.0);
            assert_eq!(PromCalendarOp::DayOfYear.apply(value), 339.0);
            assert_eq!(PromCalendarOp::DaysInMonth.apply(value), 31.0);
            assert_eq!(PromCalendarOp::Month.apply(value), 12.0);
            assert_eq!(PromCalendarOp::Year.apply(value), 292_277_026_596.0);
        }
    }

    #[test]
    fn prometheus_classic_histogram_quantile_corrects_precision_and_cancels() {
        let cancelled = AtomicBool::new(false);
        let value = prometheus_classic_bucket_quantile(
            0.5,
            vec![
                PromClassicBucket {
                    upper_bound: 1.0,
                    count: 1e12,
                },
                PromClassicBucket {
                    upper_bound: 2.0,
                    count: 1e12 + 0.5,
                },
                PromClassicBucket {
                    upper_bound: 3.0,
                    count: 2e12,
                },
                PromClassicBucket {
                    upper_bound: f64::INFINITY,
                    count: 3e12,
                },
            ],
            &cancelled,
        )
        .unwrap();
        assert_eq!(value.value, 2.5);
        assert!(value.repair.is_none());

        assert_eq!(parse_prometheus_bucket_bound("+Inf"), Ok(f64::INFINITY));
        assert_eq!(
            parse_prometheus_bucket_bound("-Infinity"),
            Ok(f64::NEG_INFINITY)
        );
        assert!(parse_prometheus_bucket_bound("bogus").is_err());
        assert!(parse_prometheus_bucket_bound("inf").is_err());

        cancelled.store(true, Ordering::Relaxed);
        let error = prometheus_classic_bucket_quantile(
            0.5,
            vec![
                PromClassicBucket {
                    upper_bound: 1.0,
                    count: 1.0,
                },
                PromClassicBucket {
                    upper_bound: f64::INFINITY,
                    count: 2.0,
                },
            ],
            &cancelled,
        )
        .unwrap_err();
        assert!(error.contains("cancelled"), "{error}");
    }

    #[test]
    fn prometheus_classic_histogram_fraction_matches_interpolation_and_boundaries() {
        let cancelled = AtomicBool::new(false);
        let buckets = || {
            vec![
                PromClassicBucket {
                    upper_bound: 0.1,
                    count: 10.0,
                },
                PromClassicBucket {
                    upper_bound: 0.5,
                    count: 20.0,
                },
                PromClassicBucket {
                    upper_bound: 1.0,
                    count: 30.0,
                },
                PromClassicBucket {
                    upper_bound: f64::INFINITY,
                    count: 40.0,
                },
            ]
        };
        assert_eq!(
            prometheus_classic_bucket_fraction(0.1, 0.5, buckets(), &cancelled).unwrap(),
            0.25
        );
        assert_eq!(
            prometheus_classic_bucket_fraction(0.25, 0.75, buckets(), &cancelled).unwrap(),
            0.28125
        );
        assert_eq!(
            prometheus_classic_bucket_fraction(
                f64::NEG_INFINITY,
                f64::INFINITY,
                buckets(),
                &cancelled,
            )
            .unwrap(),
            1.0
        );
        assert_eq!(
            prometheus_classic_bucket_fraction(1.0, 1.0, buckets(), &cancelled).unwrap(),
            0.0
        );
        assert!(
            prometheus_classic_bucket_fraction(f64::NAN, 1.0, buckets(), &cancelled,)
                .unwrap()
                .is_nan()
        );
        assert!(prometheus_classic_bucket_fraction(
            0.0,
            1.0,
            vec![PromClassicBucket {
                upper_bound: 1.0,
                count: 1.0,
            }],
            &cancelled,
        )
        .unwrap()
        .is_nan());

        let negative = vec![
            PromClassicBucket {
                upper_bound: -5.0,
                count: 2.0,
            },
            PromClassicBucket {
                upper_bound: -1.0,
                count: 4.0,
            },
            PromClassicBucket {
                upper_bound: f64::INFINITY,
                count: 4.0,
            },
        ];
        assert_eq!(
            prometheus_classic_bucket_fraction(f64::NEG_INFINITY, -5.0, negative, &cancelled,)
                .unwrap(),
            0.5
        );

        cancelled.store(true, Ordering::Relaxed);
        let error =
            prometheus_classic_bucket_fraction(0.0, 1.0, buckets(), &cancelled).unwrap_err();
        assert!(error.contains("cancelled"), "{error}");
    }
}
