use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rusqlite::types::Value as SqlValue;
use rusqlite::{params, params_from_iter, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value as JsonValue;
use timeless_api_common::otel::{
    ExporterHealth, KeyValue, MaintenanceTelemetry, OptimizeSweepReport, OtelTracesStats,
};
use timeless_api_common::{
    acquire_database_lease, apply_schema_ledger, checkpoint_wal, create_verified_backup,
    periodic_wal_checkpoint, preflight_database, preflight_extension, require_current_schema,
    require_query_surface, BackupReport, BytesGate, DataPlaneSpec, DatabaseLease,
    ExtensionCapabilities,
};
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::logsql::{
    logsql_field_comparison, parse_ipv4_address, parse_ipv6_address, LogsqlPlan, PipelineField,
    PipelineOp, StatsKind, StatsSpec,
};
use crate::pipeline::{self, PipelineLimits};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampUnit {
    Milliseconds,
    Microseconds,
}

impl TimestampUnit {
    fn sql_name(self) -> &'static str {
        match self {
            Self::Milliseconds => "ms",
            Self::Microseconds => "us",
        }
    }
}

const NANOSECONDS_PER_DAY: i128 = 86_400_000_000_000;

pub(crate) fn day_range_matches(
    timestamp: i64,
    timestamp_unit: TimestampUnit,
    start_ns: i64,
    end_ns: i64,
    start_inclusive: bool,
    end_inclusive: bool,
    offset_ns: i64,
) -> bool {
    if start_ns > end_ns {
        return false;
    }
    let nanoseconds_per_unit = match timestamp_unit {
        TimestampUnit::Milliseconds => 1_000_000_i128,
        TimestampUnit::Microseconds => 1_000_i128,
    };
    day_range_matches_ns(
        i128::from(timestamp) * nanoseconds_per_unit,
        start_ns,
        end_ns,
        start_inclusive,
        end_inclusive,
        offset_ns,
    )
}

/// [`day_range_matches`] for an exact instant in nanoseconds. The time of
/// day is Euclidean, so it is right before 1970 too.
pub(crate) fn day_range_matches_ns(
    timestamp_ns: i128,
    start_ns: i64,
    end_ns: i64,
    start_inclusive: bool,
    end_inclusive: bool,
    offset_ns: i64,
) -> bool {
    if start_ns > end_ns {
        return false;
    }
    let day_offset = (timestamp_ns + i128::from(offset_ns)).rem_euclid(NANOSECONDS_PER_DAY);
    let start_ns = i128::from(start_ns);
    let end_ns = i128::from(end_ns);
    (if start_inclusive {
        day_offset >= start_ns
    } else {
        day_offset > start_ns
    }) && (if end_inclusive {
        day_offset <= end_ns
    } else {
        day_offset < end_ns
    })
}

pub(crate) fn week_range_matches(
    timestamp: i64,
    timestamp_unit: TimestampUnit,
    start_day: u8,
    end_day: u8,
    offset_ns: i64,
) -> bool {
    let nanoseconds_per_unit = match timestamp_unit {
        TimestampUnit::Milliseconds => 1_000_000_i128,
        TimestampUnit::Microseconds => 1_000_i128,
    };
    week_range_matches_ns(
        i128::from(timestamp) * nanoseconds_per_unit,
        start_day,
        end_day,
        offset_ns,
    )
}

/// [`week_range_matches`] for an exact instant in nanoseconds.
pub(crate) fn week_range_matches_ns(
    timestamp_ns: i128,
    start_day: u8,
    end_day: u8,
    offset_ns: i64,
) -> bool {
    if start_day > end_day || end_day > 6 {
        return false;
    }
    let adjusted_ns = timestamp_ns + i128::from(offset_ns);
    // Unix epoch 1970-01-01 was Thursday (4 with Sunday numbered zero).
    // Euclidean division preserves the civil weekday for pre-epoch values.
    let days_since_epoch = adjusted_ns.div_euclid(NANOSECONDS_PER_DAY);
    let weekday = (days_since_epoch + 4).rem_euclid(7) as u8;
    weekday >= start_day && weekday <= end_day
}

#[derive(Clone, Debug)]
pub struct LogEntry {
    pub ts: i64,
    pub level: u8,
    pub severity: String,
    pub message: String,
    pub metadata_json: String,
}

#[derive(Clone, Debug)]
pub struct QuerySpec {
    pub level: Option<String>,
    pub service: Option<String>,
    pub metadata_eq: BTreeMap<String, String>,
    pub metadata_exact: Vec<MetadataExact>,
    pub message: Option<String>,
    pub message_phrase: Option<String>,
    /// Bounded API-owned row predicate for LogsQL behavior that has no honest
    /// storage pushdown. Language syntax never enters the extension.
    pub predicate: Option<LogPredicate>,
    pub ts_min: Option<i64>,
    pub ts_max: Option<i64>,
    pub limit: usize,
    pub offset: usize,
    pub descending: bool,
    /// Hard upper bound on entries examined by the public extension query.
    /// This is work, not output cardinality; `LIMIT 1` cannot conceal an
    /// unbounded decode.
    pub max_work_rows: usize,
}

impl Default for QuerySpec {
    fn default() -> Self {
        Self {
            level: None,
            service: None,
            metadata_eq: BTreeMap::new(),
            metadata_exact: Vec::new(),
            message: None,
            message_phrase: None,
            predicate: None,
            ts_min: None,
            ts_max: None,
            limit: 0,
            offset: 0,
            descending: false,
            max_work_rows: 100_000,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LogField {
    Message,
    Level,
    Time,
    Metadata(Vec<String>),
    /// A VictoriaLogs-compatible row-local wildcard over canonical field
    /// names. The prefix excludes the trailing `*`; an empty prefix searches
    /// every existing field. It is resolved before an atomic predicate is
    /// evaluated and is never passed to extension storage.
    FieldPrefix(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NumericOp {
    Greater,
    GreaterOrEqual,
    Less,
    LessOrEqual,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldCompareOp {
    Equal,
    LessOrEqual,
    Less,
}

impl FieldCompareOp {
    pub(crate) fn matches(self, ordering: CmpOrdering) -> bool {
        match self {
            Self::Equal => ordering == CmpOrdering::Equal,
            Self::LessOrEqual => ordering != CmpOrdering::Greater,
            Self::Less => ordering == CmpOrdering::Less,
        }
    }
}

impl NumericOp {
    fn matches(self, ordering: CmpOrdering) -> bool {
        match self {
            Self::Greater => ordering == CmpOrdering::Greater,
            Self::GreaterOrEqual => ordering != CmpOrdering::Less,
            Self::Less => ordering == CmpOrdering::Less,
            Self::LessOrEqual => ordering != CmpOrdering::Greater,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValueTypeKind {
    String,
    Uint64,
    Int64,
    Float64,
    Bool,
    Null,
    Array,
    Object,
    Number,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PatternMatchMode {
    Any,
    Full,
    Prefix,
    Suffix,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PatternPlaceholder {
    Number,
    Uuid,
    Ipv4,
    Time,
    Date,
    DateTime,
    Word,
}

/// Compiled VictoriaLogs-compatible pattern used by API-owned row predicates.
///
/// This matcher operates only after a bounded public-table read. It is not an
/// extension contract and does not expose LogsQL syntax to SQLite.
#[derive(Clone, Debug)]
pub struct PatternMatcher {
    mode: PatternMatchMode,
    separators: Vec<Vec<u8>>,
    placeholders: Vec<PatternPlaceholder>,
}

impl PatternMatcher {
    pub fn new(pattern: &str, mode: PatternMatchMode) -> Self {
        let mut separators = Vec::new();
        let mut placeholders = Vec::new();
        let mut separator = Vec::new();
        let bytes = pattern.as_bytes();
        let mut offset = 0usize;
        while offset < bytes.len() {
            let Some(relative_start) = bytes[offset..].iter().position(|byte| *byte == b'<') else {
                separator.extend_from_slice(&bytes[offset..]);
                break;
            };
            let start = offset + relative_start;
            separator.extend_from_slice(&bytes[offset..start]);
            let Some(relative_end) = bytes[start..].iter().position(|byte| *byte == b'>') else {
                separator.extend_from_slice(&bytes[start..]);
                break;
            };
            let end = start + relative_end + 1;
            let placeholder = match &bytes[start..end] {
                b"<N>" => Some(PatternPlaceholder::Number),
                b"<UUID>" => Some(PatternPlaceholder::Uuid),
                b"<IP4>" => Some(PatternPlaceholder::Ipv4),
                b"<TIME>" => Some(PatternPlaceholder::Time),
                b"<DATE>" => Some(PatternPlaceholder::Date),
                b"<DATETIME>" => Some(PatternPlaceholder::DateTime),
                b"<W>" => Some(PatternPlaceholder::Word),
                _ => None,
            };
            if let Some(placeholder) = placeholder {
                separators.push(std::mem::take(&mut separator));
                placeholders.push(placeholder);
            } else {
                separator.extend_from_slice(&bytes[start..end]);
            }
            offset = end;
        }
        separators.push(separator);
        Self {
            mode,
            separators,
            placeholders,
        }
    }

    pub fn matches(&self, value: &str) -> bool {
        let bytes = value.as_bytes();
        match self.mode {
            PatternMatchMode::Any => self.index_start_end(bytes, 0).is_some(),
            PatternMatchMode::Full => self.index_end(bytes, 0) == Some(bytes.len()),
            PatternMatchMode::Prefix => self.index_end(bytes, 0).is_some(),
            PatternMatchMode::Suffix => {
                if self.is_empty() {
                    return true;
                }
                if !bytes.ends_with(self.separators.last().expect("one separator")) {
                    return false;
                }
                let mut offset = 0usize;
                while offset <= bytes.len() {
                    let Some((start, end)) = self.index_start_end(bytes, offset) else {
                        return false;
                    };
                    if end == bytes.len() {
                        return true;
                    }
                    offset = start.saturating_add(1);
                }
                false
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.separators.len() == 1 && self.separators[0].is_empty()
    }

    fn index_start_end(&self, value: &[u8], mut offset: usize) -> Option<(usize, usize)> {
        while offset <= value.len() {
            let start = self.index_start(value, offset)?;
            if let Some(end) = self.index_end(value, start) {
                return Some((start, end));
            }
            offset = start.saturating_add(1);
        }
        None
    }

    fn index_start(&self, value: &[u8], offset: usize) -> Option<usize> {
        let first = &self.separators[0];
        if !first.is_empty() {
            return find_bytes(value, first, offset);
        }
        let Some(first_placeholder) = self.placeholders.first() else {
            return Some(0);
        };
        match first_placeholder {
            PatternPlaceholder::Word => index_word_start(value, offset),
            _ => index_number_start(value, offset),
        }
    }

    fn index_end(&self, value: &[u8], mut offset: usize) -> Option<usize> {
        for (index, separator) in self.separators.iter().enumerate() {
            if !value.get(offset..)?.starts_with(separator) {
                return None;
            }
            offset = offset.checked_add(separator.len())?;
            let Some(placeholder) = self.placeholders.get(index) else {
                return Some(offset);
            };
            offset = placeholder.index_end(value, offset)?;
        }
        Some(offset)
    }
}

impl PatternPlaceholder {
    fn index_end(self, value: &[u8], offset: usize) -> Option<usize> {
        match self {
            Self::Number => index_placeholder_number_end(value, offset),
            Self::Uuid => index_generic_placeholder_end(value, offset, 5, b'-'),
            Self::Ipv4 => index_generic_placeholder_end(value, offset, 4, b'.'),
            Self::Time => index_time_end(value, offset),
            Self::Date => index_date_end(value, offset),
            Self::DateTime => index_datetime_end(value, offset),
            Self::Word => index_word_end(value, offset),
        }
    }
}

fn find_bytes(value: &[u8], needle: &[u8], offset: usize) -> Option<usize> {
    if offset > value.len() {
        return None;
    }
    if needle.is_empty() {
        return Some(offset);
    }
    value[offset..]
        .windows(needle.len())
        .position(|candidate| candidate == needle)
        .map(|relative| offset + relative)
}

fn is_ascii_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_hex(byte: u8) -> bool {
    byte.is_ascii_hexdigit()
}

fn index_number_start(value: &[u8], mut offset: usize) -> Option<usize> {
    while offset < value.len() {
        if !is_hex(value[offset]) {
            offset += 1;
            continue;
        }
        if offset == 0
            || !is_ascii_token(value[offset - 1])
            || is_special_number_start(value[offset - 1])
        {
            return Some(offset);
        }
        offset += 1;
    }
    None
}

fn index_number_end(value: &[u8], mut offset: usize) -> usize {
    while offset < value.len() && is_hex(value[offset]) {
        offset += 1;
    }
    offset
}

fn index_placeholder_number_end(value: &[u8], start: usize) -> Option<usize> {
    let end = index_number_end(value, start);
    if end < value.len() && is_ascii_token(value[end]) && !is_special_number_end(value[end]) {
        return None;
    }
    let number = value.get(start..end)?;
    if number.is_empty() {
        return None;
    }
    let has_hex_letter = number
        .iter()
        .any(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_digit());
    if has_hex_letter && (number.len() < 4 || number.len() % 2 == 1) {
        return None;
    }
    Some(end)
}

fn is_special_number_start(byte: u8) -> bool {
    matches!(byte, b'_' | b'T' | b'X' | b'x' | b'v' | b's' | b'h' | b'm')
}

fn is_special_number_end(byte: u8) -> bool {
    matches!(byte, b'_' | b'T' | b'Z' | b's' | b'm' | b'h' | b'u' | b'n')
}

fn index_generic_placeholder_end(
    value: &[u8],
    start: usize,
    count: usize,
    separator: u8,
) -> Option<usize> {
    let mut end = index_placeholder_number_end(value, start)?;
    for _ in 1..count {
        if value.get(end).copied()? != separator {
            return None;
        }
        end = index_placeholder_number_end(value, end + 1)?;
    }
    Some(end)
}

fn index_time_end(value: &[u8], start: usize) -> Option<usize> {
    let end = index_generic_placeholder_end(value, start, 3, b':')?;
    if matches!(value.get(end), Some(b'.' | b',')) {
        if let Some(fraction_end) = index_placeholder_number_end(value, end + 1) {
            return Some(fraction_end);
        }
    }
    Some(end)
}

fn index_date_end(value: &[u8], start: usize) -> Option<usize> {
    index_generic_placeholder_end(value, start, 3, b'-')
        .or_else(|| index_generic_placeholder_end(value, start, 3, b'/'))
}

fn index_datetime_end(value: &[u8], start: usize) -> Option<usize> {
    let date_end = index_date_end(value, start)?;
    if !matches!(value.get(date_end), Some(b'T' | b' ')) {
        return None;
    }
    let time_end = index_time_end(value, date_end + 1)?;
    match value.get(time_end) {
        Some(b'Z') => Some(time_end + 1),
        Some(b'+' | b'-') => index_generic_placeholder_end(value, time_end + 1, 2, b':'),
        _ => Some(time_end),
    }
}

fn index_word_start(value: &[u8], mut offset: usize) -> Option<usize> {
    while offset < value.len() && std::str::from_utf8(&value[offset..]).is_err() {
        offset += 1;
    }
    let value = std::str::from_utf8(value.get(offset..)?).ok()?;
    pattern_token_start_regex()
        .find(value)
        .map(|matched| offset + matched.start())
}

fn index_word_end(value: &[u8], start: usize) -> Option<usize> {
    if start >= value.len() {
        return None;
    }
    if matches!(value[start], b'\'' | b'"' | b'`') {
        return index_quoted_word_end(value, start);
    }
    let value = std::str::from_utf8(value.get(start..)?).ok()?;
    Some(
        pattern_token_end_regex()
            .find(value)
            .map_or(start + value.len(), |matched| start + matched.start()),
    )
}

fn utf8_character_at(value: &[u8], offset: usize) -> Option<char> {
    std::str::from_utf8(value.get(offset..)?)
        .ok()?
        .chars()
        .next()
}

fn pattern_token_start_regex() -> &'static regex::Regex {
    // VictoriaLogs uses Go's unicode.IsLetter || unicode.IsDigit rather than
    // the wider Unicode Alphabetic or Number properties. In particular,
    // Letter_Number (Nl), Other_Number (No), and combining marks are not word
    // runes, while every Decimal_Number (Nd) remains valid.
    static TOKEN_START: OnceLock<regex::Regex> = OnceLock::new();
    TOKEN_START.get_or_init(|| {
        regex::Regex::new(r"[\p{L}\p{Nd}_]")
            .expect("VictoriaLogs token-rune regex is a build-time constant")
    })
}

fn pattern_token_end_regex() -> &'static regex::Regex {
    static TOKEN_END: OnceLock<regex::Regex> = OnceLock::new();
    TOKEN_END.get_or_init(|| {
        regex::Regex::new(r"[^\p{L}\p{Nd}_]")
            .expect("VictoriaLogs token-rune regex is a build-time constant")
    })
}

fn index_quoted_word_end(value: &[u8], start: usize) -> Option<usize> {
    let delimiter = *value.get(start)?;
    if delimiter == b'`' {
        return value[start + 1..]
            .iter()
            .position(|byte| *byte == b'`')
            .map(|relative| start + relative + 2);
    }
    let mut offset = start + 1;
    while offset < value.len() {
        match value[offset] {
            byte if byte == delimiter => return Some(offset + 1),
            b'\n' | b'\r' => return None,
            b'\\' => {
                offset += 1;
                let escape = *value.get(offset)?;
                offset += 1;
                match escape {
                    b'a' | b'b' | b'f' | b'n' | b'r' | b't' | b'v' | b'\\' | b'\'' | b'"' => {}
                    b'x' => validate_quoted_digits(value, &mut offset, 2, 16, false)?,
                    b'u' => validate_quoted_digits(value, &mut offset, 4, 16, true)?,
                    b'U' => validate_quoted_digits(value, &mut offset, 8, 16, true)?,
                    b'0'..=b'7' => {
                        offset -= 1;
                        validate_quoted_digits(value, &mut offset, 3, 8, false)?;
                    }
                    _ => return None,
                }
            }
            _ => {
                let character = utf8_character_at(value, offset)?;
                offset += character.len_utf8();
            }
        }
    }
    None
}

fn validate_quoted_digits(
    value: &[u8],
    offset: &mut usize,
    count: usize,
    radix: u32,
    unicode: bool,
) -> Option<()> {
    let end = offset.checked_add(count)?;
    let digits = value.get(*offset..end)?;
    let mut decoded = 0u32;
    for digit in digits {
        decoded = decoded.checked_mul(radix)? + char::from(*digit).to_digit(radix)?;
    }
    if unicode && char::from_u32(decoded).is_none() {
        return None;
    }
    if radix == 8 && decoded > u8::MAX as u32 {
        return None;
    }
    *offset = end;
    Some(())
}

#[derive(Clone, Debug)]
pub enum LogPredicate {
    True,
    And(Vec<LogPredicate>),
    Or(Vec<LogPredicate>),
    Not(Box<LogPredicate>),
    Word {
        field: LogField,
        value: String,
        case_insensitive: bool,
    },
    Phrase {
        field: LogField,
        value: String,
        case_insensitive: bool,
    },
    Prefix {
        field: LogField,
        value: String,
        phrase: bool,
        case_insensitive: bool,
    },
    Substring {
        field: LogField,
        value: String,
        case_insensitive: bool,
    },
    Exact {
        field: LogField,
        value: String,
    },
    /// VictoriaLogs `=value`/`exact(value)` semantics over the public textual
    /// projection of a retained field. This remains distinct from Timeless's
    /// typed exact predicate, which compares JSON types without stringifying.
    TextualExact {
        field: LogField,
        value: String,
    },
    /// VictoriaLogs `in(v1, ..., vN)` semantics over the public textual
    /// projection of a retained field. Values are sorted and deduplicated by
    /// the parser, so membership remains deterministic and logarithmic in the
    /// request-bounded value count.
    TextualIn {
        field: LogField,
        values: Vec<String>,
    },
    /// API-owned `in(query | fields field)` plan. HTTP and embedded LogsQL
    /// execution must resolve this through the public row/pipeline surface
    /// before a storage cursor sees the predicate.
    QueryBackedTextualIn {
        field: LogField,
        query: Box<LogsqlPlan>,
        output_path: Vec<String>,
        cache_key: String,
    },
    /// VictoriaLogs `contains_all(v1, ..., vN)` semantics over the public
    /// textual projection of a retained field. Every non-empty value must
    /// match as a case-sensitive phrase with LogsQL word boundaries.
    TextualContainsAll {
        field: LogField,
        values: Vec<String>,
    },
    /// API-owned `contains_all(query | fields field)` plan. This variant is
    /// never extension syntax and must be replaced by a static bounded list
    /// before storage execution.
    QueryBackedTextualContainsAll {
        field: LogField,
        query: Box<LogsqlPlan>,
        output_path: Vec<String>,
        cache_key: String,
    },
    /// VictoriaLogs `contains_any(v1, ..., vN)` semantics over the public
    /// textual projection of a retained field. At least one non-empty value
    /// must match as a case-sensitive phrase with LogsQL word boundaries.
    TextualContainsAny {
        field: LogField,
        values: Vec<String>,
    },
    /// API-owned `contains_any(query | fields field)` plan. This variant is
    /// resolved recursively by the Rust API and never crosses into SQLite.
    QueryBackedTextualContainsAny {
        field: LogField,
        query: Box<LogsqlPlan>,
        output_path: Vec<String>,
        cache_key: String,
    },
    /// VictoriaLogs `seq(v1, ..., vN)` semantics over the public textual
    /// projection of a retained field. Phrases remain ordered (including
    /// duplicates) and each match resumes after the preceding phrase.
    TextualSequence {
        field: LogField,
        phrases: Vec<String>,
    },
    /// VictoriaLogs `json_array_contains_any(v1, ..., vN)` over a retained
    /// typed JSON array. Primitive elements compare by their exact string
    /// representation; nested arrays and objects never match.
    JsonArrayContainsAny {
        field: LogField,
        values: Vec<String>,
    },
    /// VictoriaLogs `ipv4_range(...)` over an exact retained string. Bounds
    /// are inclusive unsigned network-order addresses; malformed, embedded,
    /// missing, null, and non-string values do not match.
    Ipv4Range {
        field: LogField,
        minimum: u32,
        maximum: u32,
    },
    /// VictoriaLogs `ipv6_range(...)` over an exact retained string. IPv4
    /// input is normalized to its IPv4-mapped 16-byte address. Bounds are
    /// inclusive unsigned network order; invalid and non-string values do
    /// not match.
    Ipv6Range {
        field: LogField,
        minimum: [u8; 16],
        maximum: [u8; 16],
    },
    /// VictoriaLogs bytewise `string_range(minimum, maximum)` over the rich
    /// textual projection. The lower bound is inclusive and the upper bound
    /// is exclusive; missing and null project to the empty string.
    StringRange {
        field: LogField,
        minimum: String,
        maximum: String,
    },
    /// VictoriaLogs `len_range(minimum, maximum)` over the rich textual
    /// projection. Length is measured in Unicode scalar values; both bounds
    /// are inclusive, and missing and null project to length zero.
    LenRange {
        field: LogField,
        minimum: u64,
        maximum: u64,
    },
    /// VictoriaLogs same-row field comparison over each field's public
    /// textual projection. Equality is exact; ordering is numeric only when
    /// both values parse as VictoriaLogs math values and otherwise bytewise.
    FieldCompare {
        left: LogField,
        right: LogField,
        operator: FieldCompareOp,
    },
    /// Case-sensitive, start-anchored VictoriaLogs `="prefix"*` semantics.
    ExactPrefix {
        field: LogField,
        value: String,
    },
    TypedExact {
        field: LogField,
        value: JsonValue,
    },
    Empty {
        field: LogField,
    },
    AnyValue {
        field: LogField,
    },
    Numeric {
        field: LogField,
        operator: NumericOp,
        value: serde_json::Number,
    },
    ValueType {
        field: LogField,
        kind: ValueTypeKind,
    },
    /// `minimum`/`maximum` bound stored ticks; `minimum_ns`/`maximum_ns`
    /// are the same window as exact inclusive nanoseconds, for rows whose
    /// `_time` is finer than a tick (after `time_add` or an offset, #253).
    Timestamp {
        minimum: Option<i64>,
        maximum: Option<i64>,
        minimum_ns: Option<i128>,
        maximum_ns: Option<i128>,
    },
    /// VictoriaLogs `_time:day_range` semantics over the UTC time of day.
    /// The optional query offset is explicit request state; the process local
    /// timezone is never consulted.
    DayRange {
        start_ns: i64,
        end_ns: i64,
        start_inclusive: bool,
        end_inclusive: bool,
        offset_ns: i64,
    },
    /// VictoriaLogs `_time:week_range` semantics over the UTC weekday, with
    /// Sunday numbered zero. Open brackets are normalized by the parser.
    WeekRange {
        start_day: u8,
        end_day: u8,
        offset_ns: i64,
    },
    Regex {
        field: LogField,
        regex: regex::Regex,
    },
    PatternMatch {
        field: LogField,
        matcher: PatternMatcher,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct MetadataExact {
    pub path: Vec<String>,
    pub expected: JsonValue,
}

#[derive(Clone, Debug, Serialize)]
pub struct QueryRow {
    pub ts: i64,
    pub level: String,
    pub message: String,
    pub metadata_json: String,
}

/// Request-owned physical work returned by the public extension surface after
/// one successful `timeless_logs` scan on this reader connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LogQueryExecutionReport {
    pub query_total_ns: u64,
    pub query_snapshot_ns: u64,
    pub query_materialize_ns: u64,
    pub snapshot_payload_bytes: u64,
    pub payload_bytes_read: u64,
    pub candidate_blocks: u64,
    pub processed_blocks: u64,
    pub blocks_skipped_by_bound: u64,
    pub buffered_entries_processed: u64,
    pub decoded_entries: u64,
    pub processed_entries: u64,
    pub matched_entries: u64,
    pub returned_entries: u64,
    pub values_read: u64,
    pub timestamps_read: u64,
    pub stable_location_snapshot: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StorageStats {
    pub total_blocks: i64,
    pub total_entries: i64,
    pub total_bytes: i64,
    pub disk_size: i64,
    pub index_size: i64,
    pub database_file_bytes: u64,
    pub database_wal_bytes: u64,
    pub database_shm_bytes: u64,
    pub physical_database_bytes: u64,
    pub sqlite_page_bytes: i64,
    pub freelist_pages: i64,
    pub freelist_bytes: i64,
    pub writer_connections: usize,
    pub reader_connections: usize,
    pub command_queue_capacity_batches: usize,
    pub term_postings: i64,
    pub oldest_timestamp: Option<i64>,
    pub newest_timestamp: Option<i64>,
    pub raw_blocks: i64,
    pub raw_bytes: i64,
    pub compressed_blocks: i64,
    pub compressed_bytes: i64,
    pub buffered_entries: i64,
    pub queued_batches: i64,
    pub queued_entries: i64,
    pub oldest_queued_ms: i64,
    pub admitted_batches: i64,
    pub admitted_entries: i64,
    pub completed_batches: i64,
    pub completed_entries: i64,
    pub api_parse_ns: i64,
    pub api_batch_encode_ns: i64,
    pub api_sqlite_insert_ns: i64,
    pub api_queue_wait_ns: i64,
    pub api_queue_wait_max_ns: i64,
    pub api_query_count: i64,
    pub api_query_ns: i64,
    pub api_query_in_flight: i64,
    pub api_query_cancelled: i64,
    pub tail_active_subscribers: i64,
    pub tail_entries_sent: i64,
    pub tail_entries_dropped: i64,
    pub api_query_errors: i64,
    pub api_query_result_rows: i64,
    pub api_query_response_bytes: i64,
    pub ingest_batch_count: i64,
    pub ingest_batch_entries: i64,
    pub ingest_wire_decode_ns: i64,
    pub ingest_normalize_ns: i64,
    pub ingest_buffer_append_ns: i64,
    pub flush_count: i64,
    pub flush_entries: i64,
    pub flush_total_ns: i64,
    pub flush_partition_ns: i64,
    pub flush_encode_terms_ns: i64,
    pub flush_store_ns: i64,
    pub query_count: i64,
    pub query_total_ns: i64,
    pub query_snapshot_ns: i64,
    pub query_materialize_ns: i64,
    pub query_snapshot_payload_bytes: i64,
    pub query_snapshot_payload_max_bytes: i64,
    pub query_snapshot_buffered_entries: i64,
    pub query_stable_location_snapshots: i64,
    pub query_payload_bytes_read: i64,
    pub query_candidate_blocks: i64,
    pub query_decoded_entries: i64,
    pub query_values_read: i64,
    pub query_stream_count: i64,
    pub query_stream_max_entries: i64,
    pub query_matched_entries: i64,
    pub query_returned_entries: i64,
    pub query_clp_pruned_blocks: i64,
    pub query_clp_skipped_rows: i64,
    pub query_bounded_count: i64,
    pub query_bounded_requested_entries: i64,
    pub query_bounded_max_entries: i64,
    pub query_blocks_skipped_by_bound: i64,
    pub native_count_count: i64,
    pub native_count_total_ns: i64,
    pub native_count_snapshot_ns: i64,
    pub native_count_payload_bytes_read: i64,
    pub native_count_metadata_blocks: i64,
    pub native_count_metadata_entries: i64,
    pub native_count_decoded_blocks: i64,
    pub native_count_decoded_entries: i64,
    /// OpenTelemetry maintenance-span exporter health (issue #53/#55);
    /// `state` is `disabled` when no endpoint is configured.
    pub otel_traces: OtelTracesStats,
    pub optimize_count: i64,
    pub optimize_total_ns: i64,
    pub optimize_blocks_removed: i64,
    pub optimize_blocks_written: i64,
    pub optimize_budgeted_count: i64,
    pub optimize_budget_entries: i64,
    pub optimize_budget_limited_count: i64,
    pub optimize_raw_groups: i64,
    pub optimize_raw_blocks: i64,
    pub optimize_raw_entries: i64,
    pub optimize_raw_input_bytes: i64,
    pub optimize_raw_output_bytes: i64,
    pub compression_input_bytes_total: i64,
    pub compression_output_bytes_total: i64,
    pub raw_ingested_bytes_total: i64,
    pub optimize_raw_total_ns: i64,
    pub optimize_merge_groups: i64,
    pub optimize_merge_blocks: i64,
    pub optimize_merge_entries: i64,
    pub optimize_merge_input_bytes: i64,
    pub optimize_merge_output_bytes: i64,
    pub optimize_merge_total_ns: i64,
    pub optimize_pending_raw_blocks: i64,
    pub optimize_pending_raw_entries: i64,
    pub optimize_merge_ready_groups: i64,
    pub optimize_merge_ready_blocks: i64,
    pub optimize_merge_ready_entries: i64,
    pub optimize_merge_deferred_blocks: i64,
    pub optimize_merge_deferred_entries: i64,
    pub read_permit_count: i64,
    pub read_permit_hold_ns: i64,
    pub read_conflicts: i64,
    pub read_barge_rejections: i64,
    pub waiting_writers: i64,
    pub writer_wait_count: i64,
    pub writer_wait_ns: i64,
    pub writer_timeouts: i64,
    pub checkpoint_count: i64,
    pub checkpoint_total_ns: i64,
    pub checkpoint_errors: i64,
    pub backup_count: i64,
    pub backup_total_ns: i64,
    pub backup_errors: i64,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct QueueProfile {
    pending: VecDeque<(Instant, usize)>,
    admitted_batches: u64,
    admitted_entries: u64,
    completed_batches: u64,
    completed_entries: u64,
    parse_ns: u64,
    batch_encode_ns: u64,
    sqlite_insert_ns: u64,
    queue_wait_ns: u64,
    queue_wait_max_ns: u64,
    query_count: u64,
    query_ns: u64,
    query_in_flight: u64,
    query_cancelled: u64,
    query_errors: u64,
    query_result_rows: u64,
    query_response_bytes: u64,
    checkpoint_count: u64,
    checkpoint_total_ns: u64,
    checkpoint_errors: u64,
    backup_count: u64,
    backup_total_ns: u64,
    backup_errors: u64,
    last_error: Option<String>,
}

enum WriteCommand {
    Ingest {
        entries: Vec<LogEntry>,
        reply: oneshot::Sender<Result<(), String>>,
        /// The queue-bytes charge for `entries`. It travels with the batch
        /// and is released by the writer once the batch is applied: held
        /// by the request instead, it was freed when the client
        /// disconnected while the batch was still queued (#238).
        gate_permit: timeless_api_common::GatePermit,
    },
    Flush(Option<oneshot::Sender<Result<(), String>>>),
    /// One bounded optimize pass; the reply (when requested) carries the
    /// extension-stat deltas for the maintenance span.
    Optimize(Option<oneshot::Sender<Result<OptimizeSweepReport, String>>>),
    Barrier(oneshot::Sender<()>),
    Backup {
        destination: PathBuf,
        reply: oneshot::Sender<Result<BackupReport, String>>,
    },
    WalCheckpoint(oneshot::Sender<Result<(), String>>),
    Shutdown(oneshot::Sender<Result<(), String>>),
}

enum ReadCommand {
    Query {
        spec: QuerySpec,
        cancelled: Arc<AtomicBool>,
        reply: oneshot::Sender<Result<Vec<QueryRow>, String>>,
    },
    Pipeline {
        spec: QuerySpec,
        operations: Vec<PipelineOp>,
        implicit_result_limit: Option<usize>,
        rate_window_seconds: Option<f64>,
        timestamp_unit: TimestampUnit,
        limits: PipelineLimits,
        capture_query_report: bool,
        cancelled: Arc<AtomicBool>,
        reply: oneshot::Sender<Result<(Vec<JsonValue>, LogQueryExecutionReport), String>>,
    },
    Count {
        spec: QuerySpec,
        cancelled: Arc<AtomicBool>,
        reply: oneshot::Sender<Result<i64, String>>,
    },
    FieldValues {
        spec: QuerySpec,
        key: String,
        limit: usize,
        cancelled: Arc<AtomicBool>,
        reply: oneshot::Sender<Result<Vec<String>, String>>,
    },
    Stats(oneshot::Sender<Result<StorageStats, String>>),
    Shutdown,
}

// Optimize remains extension-owned. The API timer is only a maintenance
// wake-up; this byte target turns the extension's current actionable backlog
// into a bounded entry budget without adding a host-side flush/block policy.
const OPTIMIZE_SOURCE_BYTE_BUDGET: u64 = 32 * 1024 * 1024;
const OPTIMIZE_TARGET_ENTRIES: usize = 8192;
const MAX_BACKUP_OPTIMIZE_STEPS: usize = 1_000_000;

struct StorageInner {
    /// At most one backup at a time: it occupies the single writer
    /// for its whole duration (see SingleFlight).
    backup_guard: timeless_api_common::SingleFlight,
    writer: mpsc::Sender<WriteCommand>,
    /// One queue every reader takes from: a request goes to whichever
    /// reader is free instead of waiting, in a fixed rotation, behind a slow
    /// query while another reader idles (#240; metrics #190).
    readers: mpsc::Sender<ReadCommand>,
    reader_count: usize,
    profile: Arc<StdMutex<QueueProfile>>,
    joins: Mutex<Vec<JoinHandle<Result<(), String>>>>,
    admission: Mutex<()>,
    lease: StdMutex<Option<DatabaseLease>>,
    shutting_down: AtomicBool,
    timestamp_unit: TimestampUnit,
    database_path: PathBuf,
    queue_capacity: usize,
    gate: BytesGate,
    tail: Arc<crate::tail::TailHub>,
    /// The table's indexed metadata keys, read once the writer has opened it.
    /// An exact string match on any of them is pushed to the extension's
    /// posting lists as a candidate prefilter (#130).
    index_keys: Vec<String>,
    /// Set once by the server after the exporter starts; stats read it.
    otel_health: OnceLock<Arc<ExporterHealth>>,
}

#[derive(Clone)]
pub struct Storage(Arc<StorageInner>);

/// The longest `stats()` waits for a reader.
const STATS_TIMEOUT: Duration = Duration::from_secs(5);

/// Bytes one queued entry holds: the struct plus each string's heap block,
/// rounded up as an allocator would, with a minimum per allocation (#223).
pub(crate) fn queued_entry_bytes(entry: &LogEntry) -> usize {
    fn heap(capacity: usize) -> usize {
        if capacity == 0 {
            0
        } else {
            capacity.max(16).next_multiple_of(16)
        }
    }
    std::mem::size_of::<LogEntry>()
        + heap(entry.severity.capacity())
        + heap(entry.message.capacity())
        + heap(entry.metadata_json.capacity())
}

impl Storage {
    /// Upper bound on payload bytes queued ahead of the writer. The
    /// default gate tightens the historical worst case
    /// (`queue_batches` × 10 MiB bodies) to 128 MiB of queued payload.
    pub const DEFAULT_QUEUE_BYTES: usize = 128 * 1024 * 1024;

    pub fn start(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
    ) -> Result<Self, String> {
        Self::start_with_timestamp_unit(
            database_path,
            extension_path,
            reader_connections,
            queue_batches,
            TimestampUnit::Milliseconds,
        )
    }

    pub fn start_with_timestamp_unit(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        timestamp_unit: TimestampUnit,
    ) -> Result<Self, String> {
        Self::start_with_queue_bytes(
            database_path,
            extension_path,
            reader_connections,
            queue_batches,
            timestamp_unit,
            Self::DEFAULT_QUEUE_BYTES,
        )
    }

    pub fn start_with_queue_bytes(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        timestamp_unit: TimestampUnit,
        queue_bytes: usize,
    ) -> Result<Self, String> {
        Self::start_with_policy_full(
            database_path,
            extension_path,
            reader_connections,
            queue_batches,
            timestamp_unit,
            queue_bytes,
            StorePolicy::default(),
        )
    }

    pub fn start_with_policy(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        timestamp_unit: TimestampUnit,
        policy: StorePolicy,
    ) -> Result<Self, String> {
        Self::start_with_policy_full(
            database_path,
            extension_path,
            reader_connections,
            queue_batches,
            timestamp_unit,
            Self::DEFAULT_QUEUE_BYTES,
            policy,
        )
    }

    pub fn start_with_policy_full(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        timestamp_unit: TimestampUnit,
        queue_bytes: usize,
        policy: StorePolicy,
    ) -> Result<Self, String> {
        if reader_connections == 0 {
            return Err("reader_connections must be positive".into());
        }
        if queue_batches == 0 {
            return Err("command_queue_batches must be positive".into());
        }
        if queue_bytes == 0 {
            return Err("queue_bytes must be positive".into());
        }
        if let Some(parent) = database_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|error| {
                format!("create database directory {}: {error}", parent.display())
            })?;
        }
        let lease = acquire_database_lease(&database_path, "logs")?;
        let database_path = lease.database_path().to_path_buf();
        apply_store_policy(&database_path, &extension_path, timestamp_unit, &policy)?;
        let (writer_tx, writer_rx) = mpsc::channel(queue_batches);
        let (ready_tx, ready_rx) = std_mpsc::channel();
        let profile = Arc::new(StdMutex::new(QueueProfile::default()));
        let writer_profile = Arc::clone(&profile);
        let writer_db = database_path.clone();
        let writer_ext = extension_path.clone();
        let tail = crate::tail::TailHub::new();
        let writer_tail = Arc::clone(&tail);
        let writer_join = thread::Builder::new()
            .name("timeless-logs-writer".into())
            .spawn(move || {
                writer_main(
                    writer_db,
                    writer_ext,
                    writer_rx,
                    ready_tx,
                    writer_profile,
                    timestamp_unit,
                    writer_tail,
                )
            })
            .map_err(|e| format!("spawn SQLite writer: {e}"))?;
        ready_rx
            .recv()
            .map_err(|_| "SQLite writer exited during startup".to_string())??;

        let mut joins = vec![writer_join];
        let (reader_tx, reader_rx) = mpsc::channel(queue_batches);
        let reader_rx = Arc::new(StdMutex::new(reader_rx));
        for number in 0..reader_connections {
            let reader_rx = Arc::clone(&reader_rx);
            let (ready_tx, ready_rx) = std_mpsc::channel();
            let reader_db = database_path.clone();
            let reader_ext = extension_path.clone();
            let reader_profile = Arc::clone(&profile);
            let join = thread::Builder::new()
                .name(format!("timeless-logs-reader-{number}"))
                .spawn(move || {
                    reader_main(
                        reader_db,
                        reader_ext,
                        reader_rx,
                        ready_tx,
                        reader_profile,
                        timestamp_unit,
                    )
                })
                .map_err(|e| format!("spawn SQLite reader {number}: {e}"))?;
            ready_rx
                .recv()
                .map_err(|_| format!("SQLite reader {number} exited during startup"))??;
            joins.push(join);
        }

        let index_keys = read_index_keys(&database_path, &extension_path)?;
        Ok(Storage(Arc::new(StorageInner {
            index_keys,
            otel_health: OnceLock::new(),
            writer: writer_tx,
            readers: reader_tx,
            reader_count: reader_connections,
            profile,
            joins: Mutex::new(joins),
            admission: Mutex::new(()),
            lease: StdMutex::new(Some(lease)),
            shutting_down: AtomicBool::new(false),
            backup_guard: timeless_api_common::SingleFlight::new(),
            timestamp_unit,
            database_path,
            queue_capacity: queue_batches,
            gate: BytesGate::new(queue_bytes as u64),
            tail,
        })))
    }

    pub fn timestamp_unit(&self) -> TimestampUnit {
        self.0.timestamp_unit
    }

    /// Add a posting-list prefilter for every exact string match on an
    /// indexed metadata key. The typed exact check stays, so this only
    /// narrows the candidates the extension decodes: a rare value on an
    /// indexed key costs the blocks that hold it, not the whole window.
    fn with_index_prefilters(&self, mut spec: QuerySpec) -> QuerySpec {
        for exact in &spec.metadata_exact {
            let ([key], JsonValue::String(value)) = (exact.path.as_slice(), &exact.expected) else {
                continue;
            };
            if key == "service" || !self.0.index_keys.iter().any(|indexed| indexed == key) {
                continue;
            }
            spec.metadata_eq
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
        spec
    }

    pub fn is_ready(&self) -> bool {
        !self.0.shutting_down.load(Ordering::Acquire)
    }

    pub async fn ingest(&self, entries: Vec<LogEntry>) -> Result<usize, String> {
        let _admission = self.0.admission.lock().await;
        if self.0.shutting_down.load(Ordering::Acquire) {
            return Err("logs data plane is shutting down".into());
        }
        let count = entries.len();
        // M5: bound queued payload bytes: what each entry holds while it
        // sits in the channel until the writer applies it, the struct and
        // its three strings' heap blocks with allocator overhead. A flat
        // 96 bytes undercharged tiny entries several times over (#223).
        let payload_bytes = entries.iter().map(queued_entry_bytes).sum::<usize>();
        let gate_permit = self.0.gate.acquire(payload_bytes).await;
        let (reply_tx, reply_rx) = oneshot::channel();
        let permit = self
            .0
            .writer
            .reserve()
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        {
            let mut profile = profile_lock(&self.0.profile);
            profile.pending.push_back((Instant::now(), count));
            profile.admitted_batches = profile.admitted_batches.saturating_add(1);
            profile.admitted_entries = profile.admitted_entries.saturating_add(count as u64);
        }
        permit.send(WriteCommand::Ingest {
            entries,
            reply: reply_tx,
            gate_permit,
        });
        // The admission lock only orders queue-slot reservation; drop it
        // before the apply wait so one slow apply never blocks later
        // admissions.
        drop(_admission);
        // Wait for the writer to apply the batch: the writer publishes
        // to the live tail itself on success, so a subscriber never sees
        // an entry a search would not return (the traces server already
        // keeps this contract — see its ingest path). On writer failure
        // nothing is published and the error propagates instead.
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before ingest completed".to_string())??;
        Ok(count)
    }

    pub(crate) fn tail_hub(&self) -> Arc<crate::tail::TailHub> {
        Arc::clone(&self.0.tail)
    }

    pub fn record_parse(&self, duration: Duration) {
        let mut profile = profile_lock(&self.0.profile);
        profile.parse_ns = profile.parse_ns.saturating_add(duration_ns(duration));
    }

    pub async fn schedule_flush(&self) -> Result<(), String> {
        self.0
            .writer
            .send(WriteCommand::Flush(None))
            .await
            .map_err(|_| "SQLite writer is not running".to_string())
    }

    pub async fn flush(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::Flush(Some(reply_tx)))
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before flush completed".to_string())?
    }

    pub async fn schedule_optimize(&self) -> Result<(), String> {
        self.schedule_optimize_with_telemetry(None).await
    }

    /// One scheduled optimize/retention sweep. Without telemetry the
    /// command is queued and this returns immediately, as before. With
    /// telemetry the sweep is awaited so its one summary span carries the
    /// writer's report; nothing per entry or block is ever emitted.
    pub async fn schedule_optimize_with_telemetry(
        &self,
        telemetry: Option<&MaintenanceTelemetry>,
    ) -> Result<(), String> {
        let Some(telemetry) = telemetry else {
            return self
                .0
                .writer
                .send(WriteCommand::Optimize(None))
                .await
                .map_err(|_| "SQLite writer is not running".to_string());
        };
        let trace = telemetry.start(
            "optimize",
            vec![KeyValue::new(
                "timeless.maintenance.operation",
                "optimize_retention",
            )],
        );
        let (reply_tx, reply_rx) = oneshot::channel();
        let report = match self
            .0
            .writer
            .send(WriteCommand::Optimize(Some(reply_tx)))
            .await
        {
            Err(_) => Err("SQLite writer is not running".to_string()),
            Ok(()) => reply_rx
                .await
                .unwrap_or_else(|_| Err("SQLite writer stopped before optimize completed".into())),
        };
        let result = report.as_ref().map(|_| ()).map_err(Clone::clone);
        trace.finish_optimize(report.as_ref().ok(), &result);
        result
    }

    /// Expose the OpenTelemetry exporter's health through `stats()`. Only
    /// the first attachment takes effect.
    pub fn attach_otel_health(&self, health: Arc<ExporterHealth>) {
        let _ = self.0.otel_health.set(health);
    }

    /// Best-effort periodic TRUNCATE checkpoint so the WAL file cannot keep
    /// its high-water size between backups. A busy result is surfaced, not
    /// retried; the next interval tries again.
    pub async fn schedule_wal_checkpoint(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::WalCheckpoint(reply_tx))
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before WAL checkpoint completed".to_string())?
    }

    /// Ordered API test/administration barrier. It changes no storage state;
    /// the reply only proves all previously admitted batches reached the
    /// established extension ingest path.
    pub async fn barrier(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::Barrier(reply_tx))
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before barrier".to_string())
    }

    pub async fn backup(&self, destination: PathBuf) -> Result<BackupReport, String> {
        // Claimed BEFORE the admission lock: a caller that would only wait
        // for an in-flight backup should be told so immediately, not queue
        // behind it. The guard releases on drop, including if this future
        // is cancelled when the client disconnects.
        let Some(_backup_slot) = self.0.backup_guard.try_enter() else {
            return Err(timeless_api_common::BACKUP_IN_PROGRESS.to_string());
        };
        let _ordered = self.0.admission.lock().await;
        if self.0.shutting_down.load(Ordering::Acquire) {
            return Err("logs API is shutting down; backup is closed".into());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::Backup {
                destination,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        drop(_ordered);
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before backup completed".to_string())?
    }

    pub async fn query(&self, spec: QuerySpec) -> Result<Vec<QueryRow>, String> {
        validate_query_spec(&spec)?;
        let spec = self.with_index_prefilters(spec);
        let (cancelled, mut cancellation) = self.begin_read();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .reader()
            .send(ReadCommand::Query {
                spec,
                cancelled,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            cancellation.disarm();
            record_read_return(&self.0.profile);
            return Err("SQLite reader is not running".into());
        }
        cancellation.handoff_to_reader();
        let result = match reply_rx.await {
            Ok(result) => result,
            Err(_) => {
                cancellation.disarm();
                record_read_return(&self.0.profile);
                return Err("SQLite reader stopped before query completed".into());
            }
        };
        cancellation.disarm();
        result
    }

    /// Return the complete bounded base rowset for ordered API-owned query
    /// transforms. The extension still owns every storage read and enforces
    /// `max_work_entries`; this method only prevents an API pipeline from
    /// mistaking a truncated rowset for a complete aggregate input.
    pub(crate) async fn pipeline(
        &self,
        spec: QuerySpec,
        operations: Vec<PipelineOp>,
        implicit_result_limit: Option<usize>,
        rate_window_seconds: Option<f64>,
        limits: PipelineLimits,
    ) -> Result<Vec<JsonValue>, String> {
        let capture_query_report = operations
            .iter()
            .any(|operation| matches!(operation, PipelineOp::QueryStats));
        self.pipeline_inner(
            spec,
            operations,
            implicit_result_limit,
            rate_window_seconds,
            limits,
            capture_query_report,
        )
        .await
        .map(|(rows, _report)| rows)
    }

    pub(crate) async fn pipeline_with_report(
        &self,
        spec: QuerySpec,
        operations: Vec<PipelineOp>,
        implicit_result_limit: Option<usize>,
        rate_window_seconds: Option<f64>,
        limits: PipelineLimits,
    ) -> Result<(Vec<JsonValue>, LogQueryExecutionReport), String> {
        self.pipeline_inner(
            spec,
            operations,
            implicit_result_limit,
            rate_window_seconds,
            limits,
            true,
        )
        .await
    }

    async fn pipeline_inner(
        &self,
        spec: QuerySpec,
        operations: Vec<PipelineOp>,
        implicit_result_limit: Option<usize>,
        rate_window_seconds: Option<f64>,
        limits: PipelineLimits,
        capture_query_report: bool,
    ) -> Result<(Vec<JsonValue>, LogQueryExecutionReport), String> {
        validate_work_limit(&spec)?;
        let spec = self.with_index_prefilters(spec);
        let (cancelled, mut cancellation) = self.begin_read();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .reader()
            .send(ReadCommand::Pipeline {
                spec,
                operations,
                implicit_result_limit,
                rate_window_seconds,
                timestamp_unit: self.timestamp_unit(),
                limits,
                capture_query_report,
                cancelled,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            cancellation.disarm();
            record_read_return(&self.0.profile);
            return Err("SQLite reader is not running".into());
        }
        cancellation.handoff_to_reader();
        let result = match reply_rx.await {
            Ok(result) => result,
            Err(_) => {
                cancellation.disarm();
                record_read_return(&self.0.profile);
                return Err("SQLite reader stopped before LogsQL pipeline completed".into());
            }
        };
        cancellation.disarm();
        result
    }

    pub async fn count(&self, spec: QuerySpec) -> Result<i64, String> {
        validate_work_limit(&spec)?;
        let spec = self.with_index_prefilters(spec);
        let (cancelled, mut cancellation) = self.begin_read();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .reader()
            .send(ReadCommand::Count {
                spec,
                cancelled,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            cancellation.disarm();
            record_read_return(&self.0.profile);
            return Err("SQLite reader is not running".into());
        }
        cancellation.handoff_to_reader();
        let result = match reply_rx.await {
            Ok(result) => result,
            Err(_) => {
                cancellation.disarm();
                record_read_return(&self.0.profile);
                return Err("SQLite reader stopped before count completed".into());
            }
        };
        cancellation.disarm();
        result
    }

    pub async fn field_values(
        &self,
        spec: QuerySpec,
        key: String,
        limit: usize,
    ) -> Result<Vec<String>, String> {
        validate_work_limit(&spec)?;
        let spec = self.with_index_prefilters(spec);
        let (cancelled, mut cancellation) = self.begin_read();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .reader()
            .send(ReadCommand::FieldValues {
                spec,
                key,
                limit,
                cancelled,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            cancellation.disarm();
            record_read_return(&self.0.profile);
            return Err("SQLite reader is not running".into());
        }
        cancellation.handoff_to_reader();
        let result = match reply_rx.await {
            Ok(result) => result,
            Err(_) => {
                cancellation.disarm();
                record_read_return(&self.0.profile);
                return Err("SQLite reader stopped before field discovery completed".into());
            }
        };
        cancellation.disarm();
        result
    }

    pub(crate) fn record_query_response_bytes(&self, bytes: usize) {
        let mut profile = profile_lock(&self.0.profile);
        profile.query_response_bytes = profile.query_response_bytes.saturating_add(bytes as u64);
    }

    pub async fn stats(&self) -> Result<StorageStats, String> {
        // Bounded: /health and /metrics call this unauthenticated, and must
        // answer even when every reader is busy with a long query (#240).
        let read = async {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.reader()
                .send(ReadCommand::Stats(reply_tx))
                .await
                .map_err(|_| "SQLite reader is not running".to_string())?;
            reply_rx
                .await
                .map_err(|_| "SQLite reader stopped before stats completed".to_string())?
        };
        let mut stats = tokio::time::timeout(STATS_TIMEOUT, read)
            .await
            .map_err(|_| format!("logs stats timed out after {STATS_TIMEOUT:?}"))??;
        stats.otel_traces = self
            .0
            .otel_health
            .get()
            .map(|health| health.snapshot())
            .unwrap_or_default();
        let profile = profile_lock(&self.0.profile);
        stats.queued_batches = profile.pending.len() as i64;
        stats.queued_entries = profile.pending.iter().map(|(_, count)| *count as i64).sum();
        stats.oldest_queued_ms = profile
            .pending
            .front()
            .map(|(queued_at, _)| queued_at.elapsed().as_millis() as i64)
            .unwrap_or(0);
        stats.admitted_batches = profile.admitted_batches as i64;
        stats.admitted_entries = profile.admitted_entries as i64;
        stats.completed_batches = profile.completed_batches as i64;
        stats.completed_entries = profile.completed_entries as i64;
        stats.api_parse_ns = profile.parse_ns as i64;
        stats.api_batch_encode_ns = profile.batch_encode_ns as i64;
        stats.api_sqlite_insert_ns = profile.sqlite_insert_ns as i64;
        stats.api_queue_wait_ns = profile.queue_wait_ns as i64;
        stats.api_queue_wait_max_ns = profile.queue_wait_max_ns as i64;
        stats.api_query_count = profile.query_count as i64;
        stats.api_query_ns = profile.query_ns as i64;
        stats.api_query_in_flight = profile.query_in_flight as i64;
        let (tail_active, tail_sent, tail_dropped) = self.0.tail.stats();
        stats.tail_active_subscribers = tail_active as i64;
        stats.tail_entries_sent = tail_sent as i64;
        stats.tail_entries_dropped = tail_dropped as i64;
        stats.api_query_cancelled = profile.query_cancelled as i64;
        stats.api_query_errors = profile.query_errors as i64;
        stats.api_query_result_rows = profile.query_result_rows as i64;
        stats.api_query_response_bytes = profile.query_response_bytes as i64;
        stats.checkpoint_count = profile.checkpoint_count as i64;
        stats.checkpoint_total_ns = profile.checkpoint_total_ns as i64;
        stats.checkpoint_errors = profile.checkpoint_errors as i64;
        stats.backup_count = profile.backup_count as i64;
        stats.backup_total_ns = profile.backup_total_ns as i64;
        stats.backup_errors = profile.backup_errors as i64;
        stats.last_error.clone_from(&profile.last_error);
        stats.writer_connections = 1;
        stats.reader_connections = self.0.reader_count;
        stats.command_queue_capacity_batches = self.0.queue_capacity;
        let (file, wal, shm) = database_file_sizes(&self.0.database_path);
        stats.database_file_bytes = file;
        stats.database_wal_bytes = wal;
        stats.database_shm_bytes = shm;
        stats.physical_database_bytes = file.saturating_add(wal).saturating_add(shm);
        Ok(stats)
    }

    fn reader(&self) -> &mpsc::Sender<ReadCommand> {
        &self.0.readers
    }

    fn begin_read(&self) -> (Arc<AtomicBool>, ReadCancellation) {
        let cancelled = Arc::new(AtomicBool::new(false));
        {
            let mut profile = profile_lock(&self.0.profile);
            profile.query_in_flight = profile.query_in_flight.saturating_add(1);
        }
        (
            Arc::clone(&cancelled),
            ReadCancellation {
                cancelled,
                profile: Arc::clone(&self.0.profile),
                reader_owned: false,
                armed: true,
            },
        )
    }

    pub async fn shutdown(&self) -> Result<(), String> {
        if self.0.shutting_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let _admission = self.0.admission.lock().await;
        // Each reader stops at the first Shutdown it takes.
        for _ in 0..self.0.reader_count {
            let _ = self.0.readers.send(ReadCommand::Shutdown).await;
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        let writer_result = match self.0.writer.send(WriteCommand::Shutdown(reply_tx)).await {
            Ok(()) => reply_rx
                .await
                .map_err(|_| "SQLite writer stopped during shutdown".to_string())?,
            Err(_) => Err("SQLite writer is not running".into()),
        };
        let joins = {
            let mut guard = self.0.joins.lock().await;
            std::mem::take(&mut *guard)
        };
        for join in joins {
            join.join()
                .map_err(|_| "SQLite API worker panicked".to_string())??;
        }
        if let Some(file) = self
            .0
            .lease
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        {
            file.unlock()
                .map_err(|error| format!("release database owner lease: {error}"))?;
        }
        writer_result
    }
}

struct ReadCancellation {
    cancelled: Arc<AtomicBool>,
    profile: Arc<StdMutex<QueueProfile>>,
    reader_owned: bool,
    armed: bool,
}

impl ReadCancellation {
    fn handoff_to_reader(&mut self) {
        self.reader_owned = true;
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ReadCancellation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.cancelled.store(true, Ordering::Release);
        let mut profile = profile_lock(&self.profile);
        profile.query_cancelled = profile.query_cancelled.saturating_add(1);
        if !self.reader_owned {
            profile.query_in_flight = profile.query_in_flight.saturating_sub(1);
        }
    }
}

fn writer_main(
    database_path: PathBuf,
    extension_path: PathBuf,
    mut commands: mpsc::Receiver<WriteCommand>,
    ready: std_mpsc::Sender<Result<(), String>>,
    profile: Arc<StdMutex<QueueProfile>>,
    timestamp_unit: TimestampUnit,
    tail: Arc<crate::tail::TailHub>,
) -> Result<(), String> {
    let conn = match open_connection(&database_path, &extension_path, Some(timestamp_unit)) {
        Ok(conn) => {
            let _ = ready.send(Ok(()));
            conn
        }
        Err(error) => {
            let _ = ready.send(Err(error.clone()));
            return Err(error);
        }
    };
    // A failed command is reported to its caller and the writer carries on:
    // returning from this loop left every later write refused and dropped
    // the rows still buffered at shutdown (#211). A failure no caller
    // received (a scheduled flush, or a client that went away) is held for
    // the next explicit flush, backup or shutdown to report.
    let mut unreported_error: Option<String> = None;
    while let Some(command) = commands.blocking_recv() {
        match command {
            WriteCommand::Ingest {
                entries,
                reply,
                gate_permit,
            } => {
                let count = entries.len();
                record_queue_start(&profile);
                let result = insert_batch(&conn, &entries, &profile);
                record_queue_completion(&profile, count, result.is_ok());
                if result.is_ok() {
                    // Publish only after the batch is applied: a live
                    // subscriber never sees an entry a search would not
                    // return. The batch is handed to the hub's fan-out
                    // thread, so filters never run here (#239); an idle
                    // hub costs one atomic load.
                    tail.publish(entries, timestamp_unit);
                } else {
                    drop(entries);
                }
                if let Err(error) = &result {
                    record_writer_error(&profile, error);
                }
                drop(gate_permit);
                if let Err(Err(error)) = reply.send(result) {
                    unreported_error.get_or_insert(error);
                }
            }
            WriteCommand::Flush(reply) => {
                let result = conn
                    .execute("INSERT INTO logs(logs) VALUES ('flush')", [])
                    .map(|_| ())
                    .map_err(|e| format!("flush logs: {e}"));
                if let Err(error) = &result {
                    record_writer_error(&profile, error);
                }
                match reply {
                    Some(reply) => {
                        let result = match unreported_error.take() {
                            Some(error) => Err(error),
                            None => result,
                        };
                        if let Err(Err(error)) = reply.send(result) {
                            unreported_error.get_or_insert(error);
                        }
                    }
                    None => {
                        if let Err(error) = result {
                            unreported_error.get_or_insert(error);
                        }
                    }
                }
            }
            WriteCommand::Optimize(reply) => {
                // An optimize that fails loses nothing: the next pass
                // retries the same backlog.
                let result = optimize_sweep(&conn);
                if let Err(error) = &result {
                    record_writer_error(&profile, error);
                }
                if let Some(reply) = reply {
                    let _ = reply.send(result);
                }
            }
            WriteCommand::Barrier(reply) => {
                let _ = reply.send(());
            }
            WriteCommand::Backup { destination, reply } => {
                let started = Instant::now();
                let result = (|| {
                    if let Some(error) = unreported_error.take() {
                        return Err(format!(
                            "refusing logs backup after an unreported write failure: {error}"
                        ));
                    }
                    conn.execute("INSERT INTO logs(logs) VALUES ('flush')", [])
                        .map_err(|error| format!("flush logs for backup: {error}"))?;
                    optimize_all_backlog(&conn)?;
                    let checkpoint_started = Instant::now();
                    let checkpoint = checkpoint_wal(&conn, "logs");
                    record_checkpoint(&profile, checkpoint_started.elapsed(), &checkpoint);
                    let checkpoint = checkpoint?;
                    create_verified_backup(&conn, &destination, "logs", checkpoint)
                })();
                record_backup(&profile, started.elapsed(), &result);
                let _ = reply.send(result);
            }
            WriteCommand::WalCheckpoint(reply) => {
                let _ = reply.send(periodic_wal_checkpoint(&conn, "logs"));
            }
            WriteCommand::Shutdown(reply) => {
                let flush = conn
                    .execute("INSERT INTO logs(logs) VALUES ('flush')", [])
                    .map(|_| ())
                    .map_err(|e| format!("graceful logs flush: {e}"));
                let checkpoint_started = Instant::now();
                let checkpoint = checkpoint_wal(&conn, "logs").map(|_| ());
                record_checkpoint(&profile, checkpoint_started.elapsed(), &checkpoint);
                let result = match (unreported_error.take(), flush, checkpoint) {
                    (Some(error), _, _) | (None, Err(error), _) | (None, Ok(()), Err(error)) => {
                        Err(error)
                    }
                    (None, Ok(()), Ok(())) => Ok(()),
                };
                let _ = reply.send(result.clone());
                return result;
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct OptimizeBacklog {
    pending_raw_blocks: u64,
    pending_raw_entries: u64,
    merge_ready_groups: u64,
    merge_ready_blocks: u64,
    merge_ready_entries: u64,
}

impl OptimizeBacklog {
    fn actionable_entries(self) -> u64 {
        self.pending_raw_entries
            .saturating_add(self.merge_ready_entries)
    }
}

fn optimize_made_progress(before: OptimizeBacklog, after: OptimizeBacklog) -> bool {
    after.actionable_entries() == 0 || after != before
}

fn backlog_from(stat: &dyn Fn(&str) -> u64) -> OptimizeBacklog {
    OptimizeBacklog {
        pending_raw_blocks: stat("optimize_pending_raw_blocks"),
        pending_raw_entries: stat("optimize_pending_raw_entries"),
        merge_ready_groups: stat("optimize_merge_ready_groups"),
        merge_ready_blocks: stat("optimize_merge_ready_blocks"),
        merge_ready_entries: stat("optimize_merge_ready_entries"),
    }
}

fn optimize_backlog_state(conn: &Connection) -> Result<OptimizeBacklog, String> {
    let stats = stat_values(conn)?;
    let stat = |key: &str| stats.get(key).copied().unwrap_or(0).max(0) as u64;
    Ok(backlog_from(&stat))
}

/// One scheduled pass: read the backlog, run at most one budgeted optimize,
/// and report the extension-stat deltas. Two stats reads, as before.
fn optimize_sweep(conn: &Connection) -> Result<OptimizeSweepReport, String> {
    let started = Instant::now();
    let before = stat_values(conn)?;
    let stat_before = |key: &str| before.get(key).copied().unwrap_or(0).max(0) as u64;
    let actionable_entries = backlog_from(&stat_before).actionable_entries();
    if actionable_entries == 0 {
        return Ok(OptimizeSweepReport::from_stats(
            stat_before,
            stat_before,
            0,
            elapsed_ns(started),
        ));
    }
    let budget = optimize_entry_budget(
        actionable_entries,
        stat_before("optimize_source_entries"),
        stat_before("optimize_source_bytes"),
    );
    conn.execute(
        "INSERT INTO logs(logs) VALUES (?1)",
        [format!("optimize:{budget}")],
    )
    .map_err(|error| format!("optimize logs with {budget}-entry budget: {error}"))?;
    let after = stat_values(conn)?;
    let stat_after = |key: &str| after.get(key).copied().unwrap_or(0).max(0) as u64;
    Ok(OptimizeSweepReport::from_stats(
        stat_before,
        stat_after,
        budget as u64,
        elapsed_ns(started),
    ))
}

fn optimize_backlog_with_actionable(
    conn: &Connection,
    actionable_entries: u64,
) -> Result<(), String> {
    // The extension owns block layout and publishes this source sample through
    // its public stats TVF. The server turns it into a maintenance budget
    // without inspecting private block tables or duplicating block policy.
    let stats = stat_values(conn)?;
    let sample_entries = stats.get("optimize_source_entries").copied().unwrap_or(0);
    let sample_bytes = stats.get("optimize_source_bytes").copied().unwrap_or(0);
    let budget = optimize_entry_budget(
        actionable_entries,
        sample_entries.max(0) as u64,
        sample_bytes.max(0) as u64,
    );
    conn.execute(
        "INSERT INTO logs(logs) VALUES (?1)",
        [format!("optimize:{budget}")],
    )
    .map_err(|error| format!("optimize logs with {budget}-entry budget: {error}"))?;
    Ok(())
}

fn optimize_all_backlog(conn: &Connection) -> Result<(), String> {
    for step in 0..MAX_BACKUP_OPTIMIZE_STEPS {
        let before = optimize_backlog_state(conn)?;
        let actionable = before.actionable_entries();
        if actionable == 0 {
            return Ok(());
        }
        optimize_backlog_with_actionable(conn, actionable)?;
        let after = optimize_backlog_state(conn)?;
        if after.actionable_entries() == 0 {
            return Ok(());
        }
        if !optimize_made_progress(before, after) {
            return Err(format!(
                "logs optimize backlog made no progress at step {step}: {after:?}"
            ));
        }
    }
    Err(format!(
        "logs optimize backlog exceeded {MAX_BACKUP_OPTIMIZE_STEPS} steps"
    ))
}

fn optimize_entry_budget(actionable_entries: u64, sample_entries: u64, sample_bytes: u64) -> usize {
    if actionable_entries == 0 {
        return 0;
    }
    let target_entries = OPTIMIZE_TARGET_ENTRIES as u64;
    if sample_entries == 0 || sample_bytes == 0 {
        return usize::try_from(actionable_entries.min(target_entries)).unwrap_or(usize::MAX);
    }
    let estimated = (u128::from(OPTIMIZE_SOURCE_BYTE_BUDGET)
        .saturating_mul(u128::from(sample_entries))
        .saturating_add(u128::from(sample_bytes - 1))
        / u128::from(sample_bytes))
    .min(u128::from(u64::MAX)) as u64;
    usize::try_from(actionable_entries.min(estimated.max(target_entries))).unwrap_or(usize::MAX)
}

fn reader_main(
    database_path: PathBuf,
    extension_path: PathBuf,
    commands: Arc<StdMutex<mpsc::Receiver<ReadCommand>>>,
    ready: std_mpsc::Sender<Result<(), String>>,
    profile: Arc<StdMutex<QueueProfile>>,
    timestamp_unit: TimestampUnit,
) -> Result<(), String> {
    let conn = match open_connection(&database_path, &extension_path, None) {
        Ok(conn) => {
            let _ = ready.send(Ok(()));
            conn
        }
        Err(error) => {
            let _ = ready.send(Err(error.clone()));
            return Err(error);
        }
    };
    // The lock is held only while waiting for the next command: a reader
    // running a query does not hold it, so another takes the next one.
    let next = || {
        commands
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .blocking_recv()
    };
    while let Some(command) = next() {
        match command {
            ReadCommand::Query {
                spec,
                cancelled,
                reply,
            } => {
                let started = Instant::now();
                let result = cancellable_read(&conn, &cancelled, || {
                    query_rows(&conn, &spec, cancelled.as_ref(), timestamp_unit)
                });
                let rows = result.as_ref().map_or(0, Vec::len);
                record_query(&profile, started.elapsed(), result.is_err(), rows);
                let _ = reply.send(result);
            }
            ReadCommand::Pipeline {
                spec,
                operations,
                implicit_result_limit,
                rate_window_seconds,
                timestamp_unit,
                limits,
                capture_query_report,
                cancelled,
                reply,
            } => {
                let started = Instant::now();
                let result = cancellable_read(&conn, &cancelled, || {
                    if let Some(sequence_index) = operations
                        .iter()
                        .rposition(|operation| matches!(operation, PipelineOp::GenerateSequence(_)))
                    {
                        // generate_sequence replaces its complete input even
                        // when the source is empty. Execute from the last such
                        // operator without opening a public logs cursor. This
                        // preserves the language contract and proves zero
                        // block reads, decodes, or payload crossing.
                        let report = LogQueryExecutionReport::default();
                        let rows = pipeline::execute(
                            Vec::new(),
                            pipeline::PipelineExecution {
                                report,
                                operations: &operations[sequence_index..],
                                implicit_result_limit,
                                rate_window_seconds,
                                timestamp_unit,
                                limits,
                                cancelled: cancelled.as_ref(),
                                query_started: started,
                            },
                        )?;
                        return Ok((rows, report));
                    }
                    // A scalar count owns its input cardinality. Carry its
                    // alias into one aggregate row, then replay only the
                    // suffix; naming the result must not force a row scan.
                    // Diagnostic/nested reads still require a cursor report:
                    // the native count TVF does not publish that contract.
                    if let Some((prefix_len, alias)) =
                        native_count_prefix(&operations).filter(|_| !capture_query_report)
                    {
                        let total = query_count(&conn, &spec, cancelled.as_ref(), timestamp_unit)?;
                        let report = LogQueryExecutionReport::default();
                        let rows = pipeline::execute(
                            vec![serde_json::json!({(alias): total})],
                            pipeline::PipelineExecution {
                                report,
                                operations: &operations[prefix_len..],
                                implicit_result_limit,
                                rate_window_seconds,
                                timestamp_unit,
                                limits,
                                cancelled: cancelled.as_ref(),
                                query_started: started,
                            },
                        )?;
                        return Ok((rows, report));
                    }
                    if let Some((prefix_len, stats)) = metadata_count_prefix(&operations)
                        .filter(|_| !capture_query_report && metadata_only_postfilters(&spec))
                    {
                        let mut groups = pipeline::MetadataCountGroups::new(stats, limits);
                        fold_metadata_rows(&conn, &spec, cancelled.as_ref(), |metadata| {
                            groups.add(&metadata)
                        })?;
                        let report = LogQueryExecutionReport::default();
                        let rows = pipeline::execute(
                            groups.finish(cancelled.as_ref())?,
                            pipeline::PipelineExecution {
                                report,
                                operations: &operations[prefix_len..],
                                implicit_result_limit,
                                rate_window_seconds,
                                timestamp_unit,
                                limits,
                                cancelled: cancelled.as_ref(),
                                query_started: started,
                            },
                        )?;
                        return Ok((rows, report));
                    }
                    let (rows, report) = query_pipeline_rows(
                        &conn,
                        &spec,
                        cancelled.as_ref(),
                        timestamp_unit,
                        capture_query_report,
                    )?;
                    let rows = pipeline::execute_query_rows(
                        rows,
                        pipeline::PipelineExecution {
                            report,
                            operations: &operations,
                            implicit_result_limit,
                            rate_window_seconds,
                            timestamp_unit,
                            limits,
                            cancelled: cancelled.as_ref(),
                            query_started: started,
                        },
                    )?;
                    Ok((rows, report))
                });
                let rows = result.as_ref().map_or(0, |(rows, _)| rows.len());
                record_query(&profile, started.elapsed(), result.is_err(), rows);
                let _ = reply.send(result);
            }
            ReadCommand::Count {
                spec,
                cancelled,
                reply,
            } => {
                let started = Instant::now();
                let result = cancellable_read(&conn, &cancelled, || {
                    query_count(&conn, &spec, cancelled.as_ref(), timestamp_unit)
                });
                let rows = usize::from(result.is_ok());
                record_query(&profile, started.elapsed(), result.is_err(), rows);
                let _ = reply.send(result);
            }
            ReadCommand::FieldValues {
                spec,
                key,
                limit,
                cancelled,
                reply,
            } => {
                let started = Instant::now();
                let result = cancellable_read(&conn, &cancelled, || {
                    query_field_values(&conn, &spec, &key, limit)
                });
                let rows = result.as_ref().map_or(0, Vec::len);
                record_query(&profile, started.elapsed(), result.is_err(), rows);
                let _ = reply.send(result);
            }
            ReadCommand::Stats(reply) => {
                let _ = reply.send(retry_read(|| storage_stats(&conn)));
            }
            ReadCommand::Shutdown => return Ok(()),
        }
    }
    Ok(())
}

/// The indexed-metadata allowlist new stores are created with when no
/// policy overrides it.
const DEFAULT_INDEX_KEYS: &str = "service,path,status,host";

/// Store-policy knobs applied before the connection pool opens — the
/// no-SQL-migrations configuration surface for the two persisted store
/// properties operators actually change: the indexed-metadata allowlist
/// and the retention window.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorePolicy {
    /// Comma-separated metadata keys to index (`TIMELESS_LOGS_INDEX_KEYS`).
    /// New stores are created with these; an existing store whose
    /// persisted allowlist differs is reindexed at startup (every block's
    /// postings rewritten — startup takes proportionally longer that one
    /// time).
    pub index_keys: Option<String>,
    /// Retention window (`TIMELESS_LOGS_RETENTION`, `<n>[s|m|h|d]`).
    /// Applied to new and existing stores alike; enforcement happens at
    /// flush/optimize boundaries as before.
    pub retention: Option<String>,
}

/// Apply a [`StorePolicy`] on a throwaway connection BEFORE the pool
/// opens. The scope matters: `reindex` persists the new allowlist but a
/// live engine keeps the keys it was built with, so the policy engine
/// must be gone before the pool's first connection builds the engine
/// the servers will actually use.
fn apply_store_policy(
    path: &Path,
    extension: &Path,
    timestamp_unit: TimestampUnit,
    policy: &StorePolicy,
) -> Result<(), String> {
    if policy.index_keys.is_none() && policy.retention.is_none() {
        return Ok(());
    }
    if let Some(retention) = policy.retention.as_deref() {
        // The extension grammar treats a bare number as NATIVE timestamp
        // ticks — a silent footgun for an environment knob. Operators
        // must state the unit.
        if !retention.ends_with(['s', 'm', 'h', 'd']) {
            return Err(format!(
                "TIMELESS_LOGS_RETENTION must carry a unit suffix (<n>[s|m|h|d]), got {retention:?}"
            ));
        }
    }
    let conn = open_bare_connection(path, extension)?;
    preflight_logs(&conn)?;
    validate_stored_timestamp_unit(&conn, timestamp_unit)?;
    let exists: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'logs'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|count| count > 0)
        .map_err(|e| format!("probe logs table: {e}"))?;
    if !exists {
        let keys = policy.index_keys.as_deref().unwrap_or(DEFAULT_INDEX_KEYS);
        let retention_arg = policy
            .retention
            .as_deref()
            .map(|value| format!(", retention='{}'", value.replace('\'', "")))
            .unwrap_or_default();
        // Same WAL bound as the long-lived writer: this creation connection
        // can churn the WAL (a policy change reindexes every block), so it
        // must not leave a high-water WAL file behind either.
        conn.execute_batch(&format!(
            "PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA wal_autocheckpoint = 1000;
             PRAGMA journal_size_limit = 67108864;
             CREATE VIRTUAL TABLE logs USING timeless_logs(
               index_keys='{}', timestamp_unit='{}', auto_optimize='off'{retention_arg});",
            keys.replace('\'', ""),
            timestamp_unit.sql_name()
        ))
        .map_err(|e| format!("create logs store with policy: {e}"))?;
        return Ok(());
    }
    if let Some(keys) = policy.index_keys.as_deref() {
        let stored: Option<String> = conn
            .query_row(
                "SELECT value FROM timeless_stats('logs') WHERE key = 'index_keys'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| format!("read persisted index_keys: {e}"))?;
        let stored = stored.unwrap_or_default();
        let normalize = |list: &str| {
            list.split(',')
                .map(str::trim)
                .filter(|key| !key.is_empty())
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        if normalize(&stored) != normalize(keys) {
            eprintln!(
                "timeless-logs-api: index_keys policy changed ({stored:?} -> {keys:?}); \
                 reindexing every block before startup"
            );
            conn.execute(
                &format!(
                    "INSERT INTO logs(logs) VALUES ('reindex:{}')",
                    keys.replace('\'', "")
                ),
                [],
            )
            .map_err(|e| format!("reindex logs store: {e}"))?;
        }
    }
    if let Some(retention) = policy.retention.as_deref() {
        conn.execute(
            &format!(
                "INSERT INTO logs(logs) VALUES ('retention:{}')",
                retention.replace('\'', "")
            ),
            [],
        )
        .map_err(|e| format!("set logs retention: {e}"))?;
    }
    Ok(())
}

/// The logs table's persisted indexed-metadata keys, excluding names that
/// are fixed columns of the table.
fn read_index_keys(path: &Path, extension: &Path) -> Result<Vec<String>, String> {
    let conn = open_bare_connection(path, extension)?;
    let stored: Option<String> = conn
        .query_row(
            "SELECT value FROM timeless_stats('logs') WHERE key = 'index_keys'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| format!("read logs index_keys: {e}"))?;
    Ok(stored
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|key| !key.is_empty() && !FIXED_LOG_COLUMNS.contains(key))
        .map(str::to_owned)
        .collect())
}

/// Column names of the logs table that are not index keys.
const FIXED_LOG_COLUMNS: &[&str] = &[
    "ts",
    "level",
    "message",
    "metadata",
    "message_contains",
    "max_work_entries",
    "logs",
];

fn open_bare_connection(path: &Path, extension: &Path) -> Result<Connection, String> {
    let conn = Connection::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    unsafe {
        conn.load_extension_enable()
            .map_err(|e| format!("enable extension loading: {e}"))?;
        conn.load_extension(extension, None::<&str>)
            .map_err(|e| format!("load {}: {e}", extension.display()))?;
    }
    conn.load_extension_disable()
        .map_err(|e| format!("disable extension loading: {e}"))?;
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|e| format!("set busy timeout: {e}"))?;
    Ok(conn)
}

fn preflight_logs(conn: &Connection) -> Result<ExtensionCapabilities, String> {
    let spec = DataPlaneSpec {
        signal: "logs",
        required_batch: "rich-v1",
    };
    let capabilities = preflight_extension(conn, spec)?;
    for surface in ["timeless_logs", "timeless_log_count", "timeless_log_values"] {
        require_query_surface(&capabilities, surface, "max_work_entries")?;
    }
    for capability in ["request_local", "same_connection", "single_use"] {
        require_query_surface(&capabilities, "timeless_log_query_stats", capability)?;
    }
    preflight_database(conn, spec.signal)?;
    Ok(capabilities)
}

/// Validate a persisted unit before PRAGMAs, policy changes, or ledger writes.
fn validate_stored_timestamp_unit(
    conn: &Connection,
    requested: TimestampUnit,
) -> Result<(), String> {
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='logs')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("probe logs table: {error}"))?;
    if !exists {
        return Ok(());
    }
    let stored = stat_text(conn, "timestamp_unit")?;
    if stored.as_deref() != Some(requested.sql_name()) {
        let unit = stored.as_deref().unwrap_or("<missing>");
        return Err(format!("logs timestamp capability mismatch: binary requested {}, database stores {unit}; set TIMELESS_LOGS_TIMESTAMP_UNIT={unit} to serve this database without converting stored timestamps", requested.sql_name()));
    }
    Ok(())
}

fn open_connection(
    path: &Path,
    extension: &Path,
    initialize: Option<TimestampUnit>,
) -> Result<Connection, String> {
    let conn = open_bare_connection(path, extension)?;
    let capabilities = preflight_logs(&conn)?;
    let spec = DataPlaneSpec {
        signal: "logs",
        required_batch: "rich-v1",
    };
    if let Some(timestamp_unit) = initialize {
        validate_stored_timestamp_unit(&conn, timestamp_unit)?;
    }
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|e| format!("set busy timeout: {e}"))?;
    if let Some(timestamp_unit) = initialize {
        // Writer WAL discipline: logs keeps SQLite's default 4 KiB page
        // size, so wal_autocheckpoint = 1000 attempts a passive checkpoint
        // once the WAL holds ~4 MiB, and journal_size_limit truncates the
        // WAL file back to at most 64 MiB after checkpoints instead of
        // leaving it at its high-water size. Both are per-connection
        // settings; the writer always takes this branch, so they apply on
        // every boot. The cache/mmap/temp_store tuning matches the metrics
        // and traces writers.
        conn.execute_batch(&format!(
            "PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA cache_size = -128000;
             PRAGMA mmap_size = 2147483648;
             PRAGMA wal_autocheckpoint = 1000;
             PRAGMA journal_size_limit = 67108864;
             PRAGMA temp_store = MEMORY;
             CREATE VIRTUAL TABLE IF NOT EXISTS logs USING timeless_logs(
               index_keys='{DEFAULT_INDEX_KEYS}', timestamp_unit='{}',
               auto_optimize='off');",
            timestamp_unit.sql_name()
        ))
        .map_err(|e| format!("initialize logs database: {e}"))?;
        // Additive shadow-schema upgrades for a database made by an older
        // extension (the block-size table, #312): the table refuses to open
        // without them, and the writer runs before any reader. Idempotent.
        // Only for an existing virtual table; a plain table named `logs` is
        // left to the capability check below.
        let timeless_table: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema \
                 WHERE type = 'table' AND name = 'logs' \
                 AND sql LIKE 'CREATE VIRTUAL TABLE%')",
                [],
                |row| row.get(0),
            )
            .map_err(|error| format!("inspect logs shadow schema: {error}"))?;
        if timeless_table {
            conn.query_row("SELECT timeless_upgrade('logs')", [], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|error| format!("upgrade logs shadow schema: {error}"))?;
        }
        // This server schedules its own budgeted optimize every 30 s
        // (Config::optimize_interval -> schedule_optimize -> the writer
        // queue), so the extension's flush-path pass would compact the same
        // backlog a second time — and it rides an ingesting statement inside
        // the write transaction, where its cost lands on write latency.
        // Turn it off here rather than only in CREATE, so databases made
        // before this argument existed are corrected on the next boot. The
        // command persists to _meta and is idempotent.
        conn.execute("INSERT INTO logs(logs) VALUES ('auto_optimize:off')", [])
            .map_err(|e| format!("disable flush-path auto-optimize: {e}"))?;
        apply_schema_ledger(&conn, spec, &capabilities)?;
    } else {
        require_current_schema(&conn, spec.signal)?;
    }
    Ok(conn)
}

/// The extension deliberately reports a retryable conflict when a reader
/// reaches a shared engine during the writer's short virtual-table
/// transaction. HTTP callers should wait behind that publication boundary,
/// not receive a spurious 500. This is API scheduling only; it does not alter
/// the engine, its buffer, or its transactions.
fn retry_read<T>(mut operation: impl FnMut() -> Result<T, String>) -> Result<T, String> {
    retry_read_with_cancellation(&mut operation, None)
}

fn retry_read_with_cancellation<T>(
    operation: &mut impl FnMut() -> Result<T, String>,
    cancelled: Option<&AtomicBool>,
) -> Result<T, String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
            return Err("logs query cancelled".into());
        }
        match operation() {
            Ok(value) => return Ok(value),
            Err(error) if std::time::Instant::now() < deadline && is_retryable_read(&error) => {
                if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
                    return Err("logs query cancelled".into());
                }
                thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(error) => return Err(error),
        }
    }
}

pub(crate) fn is_retryable_read(error: &str) -> bool {
    error.contains("active write transaction")
        || error.contains("pending writer transaction")
        || error.contains("database is locked")
        || error.contains("database is busy")
}

fn cancellable_read<T>(
    conn: &Connection,
    cancelled: &Arc<AtomicBool>,
    mut operation: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let progress_cancelled = Arc::clone(cancelled);
    conn.progress_handler(
        1_000,
        Some(move || progress_cancelled.load(Ordering::Acquire)),
    )
    .map_err(|error| format!("install log query cancellation handler: {error}"))?;
    let result =
        contain_read_panic(|| retry_read_with_cancellation(&mut operation, Some(cancelled)));
    let cleared = conn.progress_handler(0, None::<fn() -> bool>);
    if cancelled.load(Ordering::Acquire) {
        return Err("logs query cancelled".into());
    }
    match (result, cleared) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(format!("clear log query cancellation handler: {error}")),
    }
}

/// Run one read, turning a panic into that read's error. A reader thread
/// serves every request routed to it for the life of the process and is
/// never started again, so a panicking query used to leave its reader dead
/// and every later read sent to it refused (#208). The statements a panic
/// unwinds through are finalized as they drop, so the connection is fit for
/// the next read.
fn contain_read_panic<T>(read: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|message| (*message).to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        Err(format!("internal error: logs read panicked: {message}"))
    })
}

/// Keep a writer failure where the stats endpoint reports it.
fn record_writer_error(profile: &StdMutex<QueueProfile>, error: &str) {
    profile_lock(profile).last_error = Some(error.to_owned());
}

fn profile_lock(profile: &StdMutex<QueueProfile>) -> std::sync::MutexGuard<'_, QueueProfile> {
    profile.lock().unwrap_or_else(|error| error.into_inner())
}

fn duration_ns(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn elapsed_ns(started: Instant) -> u64 {
    duration_ns(started.elapsed())
}

fn record_queue_start(profile: &StdMutex<QueueProfile>) {
    let mut profile = profile_lock(profile);
    if let Some((queued_at, _)) = profile.pending.front() {
        let wait_ns = elapsed_ns(*queued_at);
        profile.queue_wait_ns = profile.queue_wait_ns.saturating_add(wait_ns);
        profile.queue_wait_max_ns = profile.queue_wait_max_ns.max(wait_ns);
    }
}

fn record_queue_completion(profile: &StdMutex<QueueProfile>, count: usize, success: bool) {
    let mut profile = profile_lock(profile);
    let queued = profile.pending.pop_front();
    debug_assert_eq!(queued.map(|(_, queued_count)| queued_count), Some(count));
    if success {
        profile.completed_batches = profile.completed_batches.saturating_add(1);
        profile.completed_entries = profile.completed_entries.saturating_add(count as u64);
    }
}

fn record_query(
    profile: &StdMutex<QueueProfile>,
    duration: Duration,
    error: bool,
    result_rows: usize,
) {
    let mut profile = profile_lock(profile);
    profile.query_count = profile.query_count.saturating_add(1);
    profile.query_ns = profile.query_ns.saturating_add(duration_ns(duration));
    profile.query_in_flight = profile.query_in_flight.saturating_sub(1);
    profile.query_errors = profile.query_errors.saturating_add(u64::from(error));
    profile.query_result_rows = profile.query_result_rows.saturating_add(result_rows as u64);
}

fn record_read_return(profile: &StdMutex<QueueProfile>) {
    let mut profile = profile_lock(profile);
    profile.query_in_flight = profile.query_in_flight.saturating_sub(1);
}

fn insert_batch(
    conn: &Connection,
    entries: &[LogEntry],
    profile: &StdMutex<QueueProfile>,
) -> Result<(), String> {
    if entries.is_empty() {
        return Ok(());
    }
    let encode_started = Instant::now();
    let blob = encode_batch(entries)?;
    let encode_ns = elapsed_ns(encode_started);
    let insert_started = Instant::now();
    let result = conn
        .execute("INSERT INTO logs(logs) VALUES (?1)", params![blob])
        .map(|_| ())
        .map_err(|e| format!("insert logs batch: {e}"));
    let insert_ns = elapsed_ns(insert_started);
    let mut profile = profile_lock(profile);
    profile.batch_encode_ns = profile.batch_encode_ns.saturating_add(encode_ns);
    profile.sqlite_insert_ns = profile.sqlite_insert_ns.saturating_add(insert_ns);
    result
}

fn encode_batch(entries: &[LogEntry]) -> Result<Vec<u8>, String> {
    let count = u32::try_from(entries.len()).map_err(|_| "log batch exceeds u32::MAX entries")?;
    let mut out = Vec::with_capacity(8 + entries.len() * 80);
    out.push(0x02);
    out.push(0x00);
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    for entry in entries {
        out.extend_from_slice(&entry.ts.to_le_bytes());
    }
    for entry in entries {
        if entry.level > 3 {
            return Err(format!("invalid log level {}", entry.level));
        }
        push_string(&mut out, &entry.severity)?;
    }
    for entry in entries {
        push_string(&mut out, &entry.message)?;
    }
    for entry in entries {
        push_string(&mut out, &entry.metadata_json)?;
    }
    Ok(out)
}

fn push_string(out: &mut Vec<u8>, value: &str) -> Result<(), String> {
    let len = u32::try_from(value.len()).map_err(|_| "log string exceeds u32::MAX bytes")?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn validate_work_limit(spec: &QuerySpec) -> Result<(), String> {
    if spec.max_work_rows == 0 {
        return Err("max_work_rows must be positive".into());
    }
    Ok(())
}

fn validate_query_spec(spec: &QuerySpec) -> Result<(), String> {
    validate_work_limit(spec)?;
    if spec.limit > 100_000 {
        return Err("log query limit exceeds the extension maximum of 100000 rows".into());
    }
    let window = spec
        .offset
        .checked_add(spec.limit)
        .ok_or_else(|| "log query offset plus limit overflows usize".to_string())?;
    if window > spec.max_work_rows {
        return Err(format!(
            "log query offset plus limit exceeds max_work_rows={}",
            spec.max_work_rows
        ));
    }
    Ok(())
}

fn query_parts(spec: &QuerySpec) -> Result<(String, Vec<SqlValue>), String> {
    let mut clauses = Vec::new();
    let mut values = Vec::new();
    if let Some(level) = &spec.level {
        clauses.push("level = ?");
        values.push(SqlValue::Text(level.clone()));
    }
    if let Some(service) = &spec.service {
        clauses.push("service = ?");
        values.push(SqlValue::Text(service.clone()));
    }
    // Index keys are the table's HIDDEN columns. Callers put only declared
    // keys here (the parser's four defaults, native GET's three, and
    // `with_index_prefilters`' table keys); the name is quoted either way.
    let indexed: Vec<String> = spec
        .metadata_eq
        .keys()
        .map(|key| {
            if key.is_empty() || FIXED_LOG_COLUMNS.contains(&key.as_str()) {
                return Err(format!("unsupported indexed log metadata field {key:?}"));
            }
            Ok(format!("\"{}\" = ?", key.replace('"', "\"\"")))
        })
        .collect::<Result<_, String>>()?;
    clauses.extend(indexed.iter().map(String::as_str));
    values.extend(
        spec.metadata_eq
            .values()
            .map(|value| SqlValue::Text(value.clone())),
    );
    if let Some(message) = &spec.message {
        clauses.push("message_contains = ?");
        values.push(SqlValue::Text(message.clone()));
    } else if let Some(phrase) = spec.message_phrase.as_deref().filter(|p| !p.is_empty()) {
        // A word-bounded phrase match implies substring containment, so
        // the phrase rides the message_contains pushdown as a PRUNING
        // SUPERSET: the extension's CLP-dictionary gate and candidate-row
        // work accounting engage, and the exact word-boundary semantics
        // stay with the API-side postfilter. Without this, every LogsQL
        // word/phrase filter decodes the full window (the issue #2
        // failure shape) no matter what the storage layer can prove.
        clauses.push("message_contains = ?");
        values.push(SqlValue::Text(phrase.to_owned()));
    } else if let Some(needle) = spec
        .predicate
        .as_ref()
        .and_then(predicate_containment_needle)
    {
        // Same superset trick for the API-side predicate tree: any
        // message literal the top-level conjunction REQUIRES is a sound
        // containment pushdown; the predicate itself still runs exactly.
        clauses.push("message_contains = ?");
        values.push(SqlValue::Text(needle.to_owned()));
    }
    if let Some(ts_min) = spec.ts_min {
        clauses.push("ts >= ?");
        values.push(SqlValue::Integer(ts_min));
    }
    if let Some(ts_max) = spec.ts_max {
        clauses.push("ts <= ?");
        values.push(SqlValue::Integer(ts_max));
    }
    clauses.push("max_work_entries = ?");
    values.push(SqlValue::Integer(
        i64::try_from(spec.max_work_rows)
            .map_err(|_| "max_work_rows exceeds SQLite INTEGER range".to_string())?,
    ));
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    Ok((where_sql, values))
}

fn query_rows(
    conn: &Connection,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<Vec<QueryRow>, String> {
    if spec.limit == 0 {
        return Ok(Vec::new());
    }
    if has_api_postfilter(spec) {
        return query_rows_with_postfilters(conn, spec, cancelled, timestamp_unit);
    }
    let (where_sql, mut values) = query_parts(spec)?;
    let order = if spec.descending { "DESC" } else { "ASC" };
    let sql = format!(
        "SELECT ts, level, message, metadata FROM logs{where_sql} \
         ORDER BY ts {order} LIMIT ? OFFSET ?"
    );
    values.push(SqlValue::Integer(
        i64::try_from(spec.limit.max(1))
            .map_err(|_| "log query limit exceeds SQLite INTEGER range".to_string())?,
    ));
    values.push(SqlValue::Integer(spec.offset as i64));
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("prepare query: {e}"))?;
    let rows = stmt
        .query_map(params_from_iter(values), |row| {
            Ok(QueryRow {
                ts: row.get(0)?,
                level: row.get(1)?,
                message: row.get(2)?,
                metadata_json: row.get(3)?,
            })
        })
        .map_err(|e| format!("query logs: {e}"))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("read log row: {e}"))
}

/// Rows for a query the API must filter itself, read from the extension in
/// pages that grow from the result size. Asking for every row the work limit
/// allows made the extension order and hand over the whole time window to
/// find the first `limit` matches (#130). A common value now costs a page or
/// two; a value the first page never matched reads the rest of the window at
/// once, as the single read did.
///
/// Each page is bounded by the timestamp where the last ended, not by
/// OFFSET, so ingest between pages cannot shift it: rows sharing a full
/// page's last timestamp are left for the next page, which starts at that
/// timestamp, and no row is seen twice.
fn query_rows_with_postfilters(
    conn: &Connection,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<Vec<QueryRow>, String> {
    const FIRST_PAGE_MIN: usize = 256;
    const PAGE_GROWTH: usize = 4;
    if spec.limit == 0 {
        return Ok(Vec::new());
    }
    let order = if spec.descending { "DESC" } else { "ASC" };
    let cap = spec.max_work_rows.saturating_add(1);
    let mut page = spec
        .limit
        .saturating_add(spec.offset)
        .saturating_mul(2)
        .max(FIRST_PAGE_MIN)
        .min(cap);
    let mut bounded = spec.clone();
    let limit = spec.limit;
    let mut considered = 0usize;
    let mut matched = 0usize;
    let mut output = Vec::new();
    loop {
        let (where_sql, mut values) = query_parts(&bounded)?;
        let sql = format!(
            "SELECT ts, level, message, metadata FROM logs{where_sql} \
             ORDER BY ts {order} LIMIT ?"
        );
        values.push(SqlValue::Integer(i64::try_from(page).unwrap_or(i64::MAX)));
        let mut statement = conn
            .prepare_cached(&sql)
            .map_err(|error| format!("prepare LogsQL post-filter query: {error}"))?;
        let mut rows = statement
            .query(params_from_iter(values))
            .map_err(|error| format!("query LogsQL post-filter candidates: {error}"))?;
        let mut candidates = Vec::with_capacity(page.min(4096));
        while let Some(row) = rows
            .next()
            .map_err(|error| format!("read LogsQL post-filter candidate: {error}"))?
        {
            ensure_query_active(cancelled)?;
            let timestamp: i64 = row
                .get(0)
                .map_err(|error| format!("read post-filtered log timestamp: {error}"))?;
            let level: String = row
                .get(1)
                .map_err(|error| format!("read post-filtered log level: {error}"))?;
            let message: String = row
                .get(2)
                .map_err(|error| format!("read post-filtered log message: {error}"))?;
            let metadata_json: String = row
                .get(3)
                .map_err(|error| format!("read post-filtered log metadata JSON: {error}"))?;
            candidates.push(QueryRow {
                ts: timestamp,
                level,
                message,
                metadata_json,
            });
        }
        let full = candidates.len() == page;
        // A full page may have cut a run of equal timestamps short: leave
        // that run for the next page, unless it is the whole page.
        let boundary = candidates.last().map(|row| row.ts);
        let keep = match boundary {
            Some(last) if full => candidates
                .iter()
                .position(|row| row.ts == last)
                .unwrap_or(candidates.len()),
            _ => candidates.len(),
        };
        if full && keep == 0 {
            if page == cap {
                return Err(format!(
                    "LogsQL post-filter exceeded max_work_rows={}",
                    spec.max_work_rows
                ));
            }
            page = page.saturating_mul(PAGE_GROWTH).min(cap);
            continue;
        }
        for row in candidates.into_iter().take(keep) {
            considered = considered.saturating_add(1);
            if considered > spec.max_work_rows {
                return Err(format!(
                    "LogsQL post-filter exceeded max_work_rows={}",
                    spec.max_work_rows
                ));
            }
            if api_postfilters_match(
                row.ts,
                &row.message,
                &row.level,
                &row.metadata_json,
                spec,
                cancelled,
                timestamp_unit,
            )? {
                if matched < spec.offset {
                    matched += 1;
                    continue;
                }
                output.push(row);
                if output.len() == limit {
                    return Ok(output);
                }
            }
        }
        let (true, Some(last)) = (full, boundary) else {
            return Ok(output);
        };
        if spec.descending {
            bounded.ts_max = Some(last);
        } else {
            bounded.ts_min = Some(last);
        }
        // Matches so far make a few more pages likely enough; none means a
        // rare value, which only the rest of the window can answer, so it is
        // read at once rather than again and again in growing pages.
        let remaining = spec
            .max_work_rows
            .saturating_sub(considered)
            .saturating_add(1);
        page = if matched == 0 && output.is_empty() {
            remaining
        } else {
            page.saturating_mul(PAGE_GROWTH).min(remaining)
        }
        .max(1);
    }
}

/// Ordering and query-time presentation cannot change count(*). Every other
/// preceding operation can change its input and must remain on the row path.
fn native_count_prefix(operations: &[PipelineOp]) -> Option<(usize, &str)> {
    let index = operations
        .iter()
        .take_while(|operation| {
            matches!(
                operation,
                PipelineOp::SortTime { .. } | PipelineOp::QueryTimeOffset(_)
            )
        })
        .count();
    let PipelineOp::Stats(stats) = operations.get(index)? else {
        return None;
    };
    let [expression] = stats.expressions.as_slice() else {
        return None;
    };
    (stats.group_by.is_empty()
        && expression.kind == StatsKind::Count
        && matches!(expression.fields.as_slice(), [PipelineField::All])
        && expression.limit.is_none())
    .then_some((index + 1, expression.alias.as_str()))
}

/// Reduce metadata groups directly from the public cursor. Other input
/// transforms, built-in presentation fields and diagnostic reports retain
/// their row semantics. A time presentation offset cannot change metadata.
fn metadata_count_prefix(operations: &[PipelineOp]) -> Option<(usize, &StatsSpec)> {
    let index = operations
        .iter()
        .take_while(|operation| {
            matches!(
                operation,
                PipelineOp::SortTime { .. } | PipelineOp::QueryTimeOffset(_)
            )
        })
        .count();
    let PipelineOp::Stats(stats) = operations.get(index)? else {
        return None;
    };
    let [expression] = stats.expressions.as_slice() else {
        return None;
    };
    (!stats.group_by.is_empty()
        && stats.group_by.iter().all(|field| {
            matches!(field,
            PipelineField::Exact { path, .. } if path.first().is_some_and(|name|
                !matches!(name.as_str(), "_time" | "_msg" | "level")))
        })
        && expression.kind == StatsKind::Count
        && matches!(expression.fields.as_slice(), [PipelineField::All])
        && expression.limit.is_none())
    .then_some((index + 1, stats))
}

fn metadata_only_postfilters(spec: &QuerySpec) -> bool {
    spec.message_phrase.is_none() && spec.predicate.is_none()
}

/// Read only metadata across the API/SQLite boundary and retain one decoded
/// JSON value at a time. The extension still owns candidate selection and its
/// bounded scan; typed exact checks must run even after a posting-list filter.
fn fold_metadata_rows(
    conn: &Connection,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    mut visit: impl FnMut(JsonValue) -> Result<(), String>,
) -> Result<(), String> {
    let (where_sql, mut values) = query_parts(spec)?;
    let sql = format!("SELECT metadata FROM logs{where_sql} LIMIT ?");
    values.push(SqlValue::Integer(
        i64::try_from(spec.max_work_rows.saturating_add(1)).unwrap_or(i64::MAX),
    ));
    let mut statement = conn
        .prepare(&sql)
        .map_err(|error| format!("prepare LogsQL metadata reduction: {error}"))?;
    let mut rows = statement
        .query(params_from_iter(values))
        .map_err(|error| format!("query LogsQL metadata reduction: {error}"))?;
    let mut considered = 0usize;
    loop {
        ensure_query_active(cancelled)?;
        let Some(row) = rows
            .next()
            .map_err(|error| format!("read LogsQL metadata reduction: {error}"))?
        else {
            break;
        };
        considered = considered.saturating_add(1);
        if considered > spec.max_work_rows {
            return Err(format!(
                "LogsQL metadata reduction exceeded max_work_rows={}",
                spec.max_work_rows
            ));
        }
        let raw = row
            .get_ref(0)
            .and_then(|value| value.as_str().map_err(Into::into))
            .map_err(|error| format!("read reduction metadata: {error}"))?;
        let metadata = serde_json::from_str(raw)
            .map_err(|error| format!("decode stored typed log metadata: {error}"))?;
        if metadata_exact_matches(Some(&metadata), &spec.metadata_exact) {
            visit(metadata)?;
        }
    }
    Ok(())
}

fn query_pipeline_rows(
    conn: &Connection,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
    needs_query_report: bool,
) -> Result<(Vec<QueryRow>, LogQueryExecutionReport), String> {
    let mut scan = spec.clone();
    scan.offset = 0;
    scan.limit = spec
        .max_work_rows
        .checked_add(1)
        .ok_or_else(|| "LogsQL max_work_rows overflows internal sentinel limit".to_string())?;
    let rows = query_rows(conn, &scan, cancelled, timestamp_unit)?;
    if rows.len() > spec.max_work_rows {
        return Err(format!(
            "LogsQL pipeline exceeded max_work_rows={}",
            spec.max_work_rows
        ));
    }
    let mut report = if needs_query_report {
        take_log_query_execution_report(conn)?
    } else {
        LogQueryExecutionReport::default()
    };
    // The extension reports predicates it owns. The API may apply additional
    // exact LogsQL predicates over typed/nested metadata; after the complete
    // bounded scan, this is the request's logical pre-pipeline cardinality.
    report.matched_entries = rows.len() as u64;
    report.returned_entries = rows.len() as u64;
    Ok((rows, report))
}

fn take_log_query_execution_report(conn: &Connection) -> Result<LogQueryExecutionReport, String> {
    let value = conn
        .query_row(
            "SELECT query_total_ns, query_snapshot_ns, query_materialize_ns, \
                    snapshot_payload_bytes, payload_bytes_read, candidate_blocks, \
                    processed_blocks, blocks_skipped_by_bound, \
                    buffered_entries_processed, decoded_entries, processed_entries, \
                    matched_entries, returned_entries, values_read, timestamps_read, \
                    stable_location_snapshot \
               FROM timeless_log_query_stats('logs')",
            [],
            |row| {
                Ok([
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, i64>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, i64>(12)?,
                    row.get::<_, i64>(13)?,
                    row.get::<_, i64>(14)?,
                    row.get::<_, i64>(15)?,
                ])
            },
        )
        .map_err(|error| format!("read request-local log query report: {error}"))?;
    let unsigned = |name: &str, value: i64| {
        u64::try_from(value)
            .map_err(|_| format!("request-local log query report {name} is negative: {value}"))
    };
    Ok(LogQueryExecutionReport {
        query_total_ns: unsigned("query_total_ns", value[0])?,
        query_snapshot_ns: unsigned("query_snapshot_ns", value[1])?,
        query_materialize_ns: unsigned("query_materialize_ns", value[2])?,
        snapshot_payload_bytes: unsigned("snapshot_payload_bytes", value[3])?,
        payload_bytes_read: unsigned("payload_bytes_read", value[4])?,
        candidate_blocks: unsigned("candidate_blocks", value[5])?,
        processed_blocks: unsigned("processed_blocks", value[6])?,
        blocks_skipped_by_bound: unsigned("blocks_skipped_by_bound", value[7])?,
        buffered_entries_processed: unsigned("buffered_entries_processed", value[8])?,
        decoded_entries: unsigned("decoded_entries", value[9])?,
        processed_entries: unsigned("processed_entries", value[10])?,
        matched_entries: unsigned("matched_entries", value[11])?,
        returned_entries: unsigned("returned_entries", value[12])?,
        values_read: unsigned("values_read", value[13])?,
        timestamps_read: unsigned("timestamps_read", value[14])?,
        stable_location_snapshot: match value[15] {
            0 => false,
            1 => true,
            other => {
                return Err(format!(
                    "request-local log query report stable_location_snapshot is not 0/1: {other}"
                ))
            }
        },
    })
}

fn query_count(
    conn: &Connection,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<i64, String> {
    if has_api_postfilter(spec) {
        return query_count_with_postfilters(conn, spec, cancelled, timestamp_unit);
    }
    let mut filter = BTreeMap::new();
    if let Some(level) = &spec.level {
        filter.insert("level", level);
    }
    if let Some(service) = &spec.service {
        filter.insert("service", service);
    }
    for (key, value) in &spec.metadata_eq {
        filter.insert(key, value);
    }
    let filter_json = if filter.is_empty() {
        None
    } else {
        Some(
            serde_json::to_string(&filter)
                .map_err(|error| format!("encode native count filter: {error}"))?,
        )
    };
    conn.query_row(
        "SELECT n FROM timeless_log_count('logs', ?1, ?2, ?3, ?4, ?5)",
        params![
            filter_json,
            spec.message.as_deref(),
            spec.ts_min.unwrap_or(i64::MIN),
            spec.ts_max.unwrap_or(i64::MAX),
            i64::try_from(spec.max_work_rows)
                .map_err(|_| "max_work_rows exceeds SQLite INTEGER range".to_string())?
        ],
        |row| row.get(0),
    )
    .map_err(|e| format!("count logs: {e}"))
}

fn query_count_with_postfilters(
    conn: &Connection,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<i64, String> {
    if metadata_only_postfilters(spec) {
        let mut total = 0i64;
        fold_metadata_rows(conn, spec, cancelled, |_| {
            total = total.saturating_add(1);
            Ok(())
        })?;
        return Ok(total);
    }
    let (where_sql, mut values) = query_parts(spec)?;
    let sql =
        format!("SELECT ts, level, message, metadata FROM logs{where_sql} ORDER BY ts ASC LIMIT ?");
    values.push(SqlValue::Integer(
        i64::try_from(spec.max_work_rows.saturating_add(1)).unwrap_or(i64::MAX),
    ));
    let mut statement = conn
        .prepare(&sql)
        .map_err(|error| format!("prepare LogsQL post-filter count: {error}"))?;
    let mut rows = statement
        .query(params_from_iter(values))
        .map_err(|error| format!("query LogsQL post-filter count: {error}"))?;
    let mut considered = 0usize;
    let mut total = 0i64;
    loop {
        ensure_query_active(cancelled)?;
        let Some(row) = rows
            .next()
            .map_err(|error| format!("read LogsQL post-filter count row: {error}"))?
        else {
            break;
        };
        considered = considered.saturating_add(1);
        if considered > spec.max_work_rows {
            return Err(format!(
                "LogsQL post-filter count exceeded max_work_rows={}",
                spec.max_work_rows
            ));
        }
        let timestamp: i64 = row
            .get(0)
            .map_err(|error| format!("read post-filter count timestamp: {error}"))?;
        let level: String = row
            .get(1)
            .map_err(|error| format!("read post-filter count level: {error}"))?;
        let message: String = row
            .get(2)
            .map_err(|error| format!("read post-filter count message: {error}"))?;
        let metadata_json: String = row
            .get(3)
            .map_err(|error| format!("read post-filter count metadata: {error}"))?;
        if api_postfilters_match(
            timestamp,
            &message,
            &level,
            &metadata_json,
            spec,
            cancelled,
            timestamp_unit,
        )? {
            total = total.saturating_add(1);
        }
    }
    Ok(total)
}

fn has_api_postfilter(spec: &QuerySpec) -> bool {
    spec.message_phrase.is_some() || !spec.metadata_exact.is_empty() || spec.predicate.is_some()
}

/// The longest message literal every match must CONTAIN, derived from
/// the predicate's top-level conjunctive structure. Word, Phrase,
/// Prefix, Substring, and exact-equality nodes on the message field imply substring
/// containment of their literal (case-insensitive containment is a
/// superset of every variant's semantics, case-sensitive or not);
/// Or/Not/other nodes contribute nothing — conservative by design.
/// This is a pruning aid only: the exact predicate still runs.
fn predicate_containment_needle(predicate: &LogPredicate) -> Option<&str> {
    fn literal(node: &LogPredicate) -> Option<&str> {
        match node {
            LogPredicate::Word { field, value, .. }
            | LogPredicate::Phrase { field, value, .. }
            | LogPredicate::Prefix { field, value, .. }
            | LogPredicate::Substring { field, value, .. }
            | LogPredicate::Exact { field, value }
            | LogPredicate::TextualExact { field, value }
            | LogPredicate::TypedExact {
                field,
                value: JsonValue::String(value),
            } if matches!(field, LogField::Message) && !value.is_empty() => Some(value.as_str()),
            _ => None,
        }
    }
    match predicate {
        LogPredicate::And(nodes) => nodes
            .iter()
            .filter_map(literal)
            .max_by_key(|value| value.len()),
        node => literal(node),
    }
}

fn api_postfilters_match(
    timestamp: i64,
    message: &str,
    level: &str,
    metadata_json: &str,
    spec: &QuerySpec,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<bool, String> {
    ensure_query_active(cancelled)?;
    if spec
        .message_phrase
        .as_deref()
        .is_some_and(|phrase| !logsql_phrase_matches(message, phrase))
    {
        return Ok(false);
    }
    let needs_metadata = !spec.metadata_exact.is_empty()
        || spec
            .predicate
            .as_ref()
            .is_some_and(predicate_references_metadata);
    let metadata = needs_metadata
        .then(|| {
            serde_json::from_str(metadata_json)
                .map_err(|error| format!("decode stored typed log metadata: {error}"))
        })
        .transpose()?;
    if !metadata_exact_matches(metadata.as_ref(), &spec.metadata_exact) {
        return Ok(false);
    }
    match spec.predicate.as_ref() {
        None => Ok(true),
        Some(predicate) => log_predicate_matches(
            predicate,
            timestamp,
            message,
            level,
            metadata.as_ref(),
            cancelled,
            timestamp_unit,
        ),
    }
}

fn log_predicate_matches(
    predicate: &LogPredicate,
    timestamp: i64,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<bool, String> {
    ensure_query_active(cancelled)?;
    if let Some(prefix) = predicate_field_prefix(predicate) {
        if "_msg".starts_with(prefix)
            && log_predicate_matches_resolved(
                predicate,
                timestamp,
                message,
                level,
                metadata,
                cancelled,
                timestamp_unit,
                Some(&LogField::Message),
            )?
        {
            return Ok(true);
        }
        if "_time".starts_with(prefix) {
            let formatted = pipeline::format_timestamp(timestamp, timestamp_unit)?;
            if log_predicate_matches_resolved(
                predicate,
                timestamp,
                &formatted,
                level,
                metadata,
                cancelled,
                timestamp_unit,
                Some(&LogField::Message),
            )? {
                return Ok(true);
            }
        }
        if "level".starts_with(prefix)
            && log_predicate_matches_resolved(
                predicate,
                timestamp,
                message,
                level,
                metadata,
                cancelled,
                timestamp_unit,
                Some(&LogField::Level),
            )?
        {
            return Ok(true);
        }
        if let Some(JsonValue::Object(object)) = metadata {
            let mut path = Vec::new();
            if metadata_prefix_predicate_matches(
                object,
                &mut path,
                prefix,
                predicate,
                timestamp,
                message,
                level,
                metadata,
                cancelled,
                timestamp_unit,
            )? {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    log_predicate_matches_resolved(
        predicate,
        timestamp,
        message,
        level,
        metadata,
        cancelled,
        timestamp_unit,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn log_predicate_matches_resolved(
    predicate: &LogPredicate,
    timestamp: i64,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
    field_override: Option<&LogField>,
) -> Result<bool, String> {
    ensure_query_active(cancelled)?;
    macro_rules! resolved_field {
        ($field:expr) => {
            resolved_log_field($field, field_override)
        };
    }
    match predicate {
        LogPredicate::True => Ok(true),
        LogPredicate::And(predicates) => {
            for predicate in predicates {
                if !log_predicate_matches(
                    predicate,
                    timestamp,
                    message,
                    level,
                    metadata,
                    cancelled,
                    timestamp_unit,
                )? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        LogPredicate::Or(predicates) => {
            for predicate in predicates {
                if log_predicate_matches(
                    predicate,
                    timestamp,
                    message,
                    level,
                    metadata,
                    cancelled,
                    timestamp_unit,
                )? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        LogPredicate::Not(predicate) => Ok(!log_predicate_matches(
            predicate,
            timestamp,
            message,
            level,
            metadata,
            cancelled,
            timestamp_unit,
        )?),
        LogPredicate::Word {
            field,
            value,
            case_insensitive,
        } => Ok(
            log_field_text(resolved_field!(field), message, level, metadata).is_some_and(|text| {
                if *case_insensitive {
                    logsql_word_matches(&text.to_lowercase(), value)
                } else {
                    logsql_word_matches(text, value)
                }
            }),
        ),
        LogPredicate::Phrase {
            field,
            value,
            case_insensitive,
        } => Ok(
            log_field_text(resolved_field!(field), message, level, metadata).is_some_and(|text| {
                if *case_insensitive {
                    logsql_phrase_matches(&text.to_lowercase(), value)
                } else {
                    logsql_phrase_matches(text, value)
                }
            }),
        ),
        LogPredicate::Prefix {
            field,
            value,
            phrase,
            case_insensitive,
        } => Ok(
            log_field_text(resolved_field!(field), message, level, metadata).is_some_and(|text| {
                if *case_insensitive {
                    logsql_prefix_matches(&text.to_lowercase(), value, *phrase)
                } else {
                    logsql_prefix_matches(text, value, *phrase)
                }
            }),
        ),
        LogPredicate::Substring {
            field,
            value,
            case_insensitive,
        } => Ok(
            log_field_text(resolved_field!(field), message, level, metadata).is_some_and(|text| {
                if *case_insensitive {
                    text.to_lowercase().contains(value)
                } else {
                    text.contains(value)
                }
            }),
        ),
        LogPredicate::Exact { field, value } => {
            Ok(
                log_field_text(resolved_field!(field), message, level, metadata)
                    .is_some_and(|text| text == value),
            )
        }
        LogPredicate::TextualExact { field, value } => Ok(log_field_projected_matches(
            resolved_field!(field),
            message,
            level,
            metadata,
            |text| text == value,
        )),
        LogPredicate::TextualIn { field, values } => Ok(log_field_projected_matches(
            resolved_field!(field),
            message,
            level,
            metadata,
            |text| {
                values
                    .binary_search_by(|candidate| candidate.as_str().cmp(text))
                    .is_ok()
            },
        )),
        LogPredicate::QueryBackedTextualIn { .. }
        | LogPredicate::QueryBackedTextualContainsAll { .. }
        | LogPredicate::QueryBackedTextualContainsAny { .. } => {
            Err("unresolved LogsQL query-backed list reached storage execution".into())
        }
        LogPredicate::TextualContainsAll { field, values } => {
            let matched = log_field_projected_matches(
                resolved_field!(field),
                message,
                level,
                metadata,
                |text| {
                    values
                        .iter()
                        .all(|phrase| logsql_phrase_matches(text, phrase))
                },
            );
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::TextualContainsAny { field, values } => {
            let matched = log_field_projected_matches(
                resolved_field!(field),
                message,
                level,
                metadata,
                |text| {
                    values
                        .iter()
                        .any(|phrase| logsql_phrase_matches(text, phrase))
                },
            );
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::TextualSequence { field, phrases } => {
            let matched = log_field_projected_matches(
                resolved_field!(field),
                message,
                level,
                metadata,
                |text| logsql_sequence_matches(text, phrases),
            );
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::JsonArrayContainsAny { field, values } => {
            let matched = match resolved_field!(field) {
                LogField::Metadata(path) => metadata
                    .and_then(|value| metadata_path(value, path))
                    .and_then(JsonValue::as_array)
                    .is_some_and(|array| {
                        array
                            .iter()
                            .any(|value| json_array_primitive_in(values, value))
                    }),
                LogField::Message | LogField::Level | LogField::Time | LogField::FieldPrefix(_) => {
                    false
                }
            };
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::Ipv4Range {
            field,
            minimum,
            maximum,
        } => {
            let matched = minimum <= maximum
                && log_field_text(resolved_field!(field), message, level, metadata)
                    .and_then(parse_ipv4_address)
                    .is_some_and(|address| address >= *minimum && address <= *maximum);
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::Ipv6Range {
            field,
            minimum,
            maximum,
        } => {
            let matched = minimum <= maximum
                && log_field_text(resolved_field!(field), message, level, metadata)
                    .and_then(parse_ipv6_address)
                    .is_some_and(|address| address >= *minimum && address <= *maximum);
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::StringRange {
            field,
            minimum,
            maximum,
        } => {
            let matched = minimum <= maximum
                && log_field_projected_matches(
                    resolved_field!(field),
                    message,
                    level,
                    metadata,
                    |text| text >= minimum.as_str() && text < maximum.as_str(),
                );
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::LenRange {
            field,
            minimum,
            maximum,
        } => {
            let matched = minimum <= maximum
                && log_field_projected_matches(
                    resolved_field!(field),
                    message,
                    level,
                    metadata,
                    |text| {
                        let length = u64::try_from(text.chars().count()).unwrap_or(u64::MAX);
                        length >= *minimum && length <= *maximum
                    },
                );
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::FieldCompare {
            left,
            right,
            operator,
        } => {
            let exact_numeric = (!matches!(operator, FieldCompareOp::Equal))
                .then(|| {
                    let left = log_field_value(left, message, level, metadata)?.number()?;
                    let right = log_field_value(right, message, level, metadata)?.number()?;
                    compare_json_numbers(left, right).map(|ordering| operator.matches(ordering))
                })
                .flatten();
            let matched = match exact_numeric {
                Some(matched) => matched,
                None => log_field_pair_projected_matches(
                    (left, right),
                    timestamp,
                    timestamp_unit,
                    message,
                    level,
                    metadata,
                    |left, right| logsql_field_comparison(left, right, *operator),
                )?,
            };
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::ExactPrefix { field, value } => Ok(log_field_projected_matches(
            resolved_field!(field),
            message,
            level,
            metadata,
            |text| text.starts_with(value),
        )),
        LogPredicate::TypedExact { field, value } => {
            Ok(
                log_field_value(resolved_field!(field), message, level, metadata)
                    .is_some_and(|actual| actual.equals_json(value)),
            )
        }
        LogPredicate::Empty { field } => {
            Ok(
                log_field_value(resolved_field!(field), message, level, metadata)
                    .is_none_or(LogFieldValue::is_empty),
            )
        }
        LogPredicate::AnyValue { field } => {
            Ok(
                log_field_value(resolved_field!(field), message, level, metadata)
                    .is_some_and(LogFieldValue::is_nonempty),
            )
        }
        LogPredicate::Numeric {
            field,
            operator,
            value,
        } => Ok(
            log_field_value(resolved_field!(field), message, level, metadata)
                .and_then(LogFieldValue::number)
                .and_then(|actual| compare_json_numbers(actual, value))
                .is_some_and(|ordering| operator.matches(ordering)),
        ),
        LogPredicate::ValueType { field, kind } => {
            Ok(
                log_field_value(resolved_field!(field), message, level, metadata)
                    .is_some_and(|value| value.is_type(*kind)),
            )
        }
        LogPredicate::Timestamp {
            minimum, maximum, ..
        } => Ok(minimum.is_none_or(|minimum| timestamp >= minimum)
            && maximum.is_none_or(|maximum| timestamp <= maximum)),
        LogPredicate::DayRange {
            start_ns,
            end_ns,
            start_inclusive,
            end_inclusive,
            offset_ns,
        } => Ok(day_range_matches(
            timestamp,
            timestamp_unit,
            *start_ns,
            *end_ns,
            *start_inclusive,
            *end_inclusive,
            *offset_ns,
        )),
        LogPredicate::WeekRange {
            start_day,
            end_day,
            offset_ns,
        } => Ok(week_range_matches(
            timestamp,
            timestamp_unit,
            *start_day,
            *end_day,
            *offset_ns,
        )),
        LogPredicate::Regex { field, regex } => {
            let matched = log_field_text(resolved_field!(field), message, level, metadata)
                .is_some_and(|text| regex.is_match(text));
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
        LogPredicate::PatternMatch { field, matcher } => {
            let matched = log_field_pattern_matches(
                resolved_field!(field),
                message,
                level,
                metadata,
                matcher,
            );
            ensure_query_active(cancelled)?;
            Ok(matched)
        }
    }
}

fn predicate_field_prefix(predicate: &LogPredicate) -> Option<&str> {
    let field = match predicate {
        LogPredicate::Word { field, .. }
        | LogPredicate::Phrase { field, .. }
        | LogPredicate::Prefix { field, .. }
        | LogPredicate::Substring { field, .. }
        | LogPredicate::Exact { field, .. }
        | LogPredicate::TextualExact { field, .. }
        | LogPredicate::TextualIn { field, .. }
        | LogPredicate::QueryBackedTextualIn { field, .. }
        | LogPredicate::TextualContainsAll { field, .. }
        | LogPredicate::QueryBackedTextualContainsAll { field, .. }
        | LogPredicate::TextualContainsAny { field, .. }
        | LogPredicate::QueryBackedTextualContainsAny { field, .. }
        | LogPredicate::TextualSequence { field, .. }
        | LogPredicate::JsonArrayContainsAny { field, .. }
        | LogPredicate::Ipv4Range { field, .. }
        | LogPredicate::Ipv6Range { field, .. }
        | LogPredicate::StringRange { field, .. }
        | LogPredicate::LenRange { field, .. }
        | LogPredicate::ExactPrefix { field, .. }
        | LogPredicate::TypedExact { field, .. }
        | LogPredicate::Empty { field }
        | LogPredicate::AnyValue { field }
        | LogPredicate::Numeric { field, .. }
        | LogPredicate::ValueType { field, .. }
        | LogPredicate::Regex { field, .. }
        | LogPredicate::PatternMatch { field, .. } => field,
        LogPredicate::True
        | LogPredicate::And(_)
        | LogPredicate::Or(_)
        | LogPredicate::Not(_)
        | LogPredicate::FieldCompare { .. }
        | LogPredicate::Timestamp { .. }
        | LogPredicate::DayRange { .. }
        | LogPredicate::WeekRange { .. } => return None,
    };
    match field {
        LogField::FieldPrefix(prefix) => Some(prefix),
        LogField::Message | LogField::Level | LogField::Time | LogField::Metadata(_) => None,
    }
}

fn resolved_log_field<'a>(
    field: &'a LogField,
    field_override: Option<&'a LogField>,
) -> &'a LogField {
    match field {
        LogField::FieldPrefix(_) => {
            field_override.expect("field-prefix predicates are resolved before evaluation")
        }
        LogField::Message | LogField::Level | LogField::Time | LogField::Metadata(_) => field,
    }
}

#[allow(clippy::too_many_arguments)]
fn metadata_prefix_predicate_matches(
    object: &serde_json::Map<String, JsonValue>,
    path: &mut Vec<String>,
    prefix: &str,
    predicate: &LogPredicate,
    timestamp: i64,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    cancelled: &AtomicBool,
    timestamp_unit: TimestampUnit,
) -> Result<bool, String> {
    for (name, value) in object {
        ensure_query_active(cancelled)?;
        path.push(name.clone());
        let matched = match value {
            JsonValue::Object(child) => metadata_prefix_predicate_matches(
                child,
                path,
                prefix,
                predicate,
                timestamp,
                message,
                level,
                metadata,
                cancelled,
                timestamp_unit,
            )?,
            JsonValue::Null
            | JsonValue::Bool(_)
            | JsonValue::Number(_)
            | JsonValue::String(_)
            | JsonValue::Array(_) => {
                let canonical = path.join(".");
                canonical.starts_with(prefix)
                    && log_predicate_matches_resolved(
                        predicate,
                        timestamp,
                        message,
                        level,
                        metadata,
                        cancelled,
                        timestamp_unit,
                        Some(&LogField::Metadata(path.clone())),
                    )?
            }
        };
        path.pop();
        if matched {
            return Ok(true);
        }
    }
    Ok(false)
}

fn predicate_references_metadata(predicate: &LogPredicate) -> bool {
    match predicate {
        LogPredicate::True
        | LogPredicate::Timestamp { .. }
        | LogPredicate::DayRange { .. }
        | LogPredicate::WeekRange { .. } => false,
        LogPredicate::And(predicates) | LogPredicate::Or(predicates) => {
            predicates.iter().any(predicate_references_metadata)
        }
        LogPredicate::Not(predicate) => predicate_references_metadata(predicate),
        LogPredicate::Word { field, .. }
        | LogPredicate::Phrase { field, .. }
        | LogPredicate::Prefix { field, .. }
        | LogPredicate::Substring { field, .. }
        | LogPredicate::Exact { field, .. }
        | LogPredicate::TextualExact { field, .. }
        | LogPredicate::TextualIn { field, .. }
        | LogPredicate::QueryBackedTextualIn { field, .. }
        | LogPredicate::TextualContainsAll { field, .. }
        | LogPredicate::QueryBackedTextualContainsAll { field, .. }
        | LogPredicate::TextualContainsAny { field, .. }
        | LogPredicate::QueryBackedTextualContainsAny { field, .. }
        | LogPredicate::TextualSequence { field, .. }
        | LogPredicate::JsonArrayContainsAny { field, .. }
        | LogPredicate::Ipv4Range { field, .. }
        | LogPredicate::Ipv6Range { field, .. }
        | LogPredicate::StringRange { field, .. }
        | LogPredicate::LenRange { field, .. }
        | LogPredicate::ExactPrefix { field, .. }
        | LogPredicate::TypedExact { field, .. }
        | LogPredicate::Empty { field }
        | LogPredicate::AnyValue { field }
        | LogPredicate::Numeric { field, .. }
        | LogPredicate::ValueType { field, .. }
        | LogPredicate::Regex { field, .. }
        | LogPredicate::PatternMatch { field, .. } => {
            matches!(field, LogField::Metadata(_) | LogField::FieldPrefix(_))
        }
        LogPredicate::FieldCompare { left, right, .. } => {
            matches!(left, LogField::Metadata(_) | LogField::FieldPrefix(_))
                || matches!(right, LogField::Metadata(_) | LogField::FieldPrefix(_))
        }
    }
}

#[derive(Clone, Copy)]
enum LogFieldValue<'a> {
    Text(&'a str),
    Json(&'a JsonValue),
}

impl<'a> LogFieldValue<'a> {
    fn is_empty(self) -> bool {
        match self {
            Self::Text(value) => value.is_empty(),
            Self::Json(JsonValue::Null) => true,
            Self::Json(JsonValue::String(value)) => value.is_empty(),
            Self::Json(_) => false,
        }
    }

    fn is_nonempty(self) -> bool {
        !self.is_empty()
    }

    fn number(self) -> Option<&'a serde_json::Number> {
        match self {
            Self::Json(JsonValue::Number(value)) => Some(value),
            Self::Text(_) | Self::Json(_) => None,
        }
    }

    fn equals_json(self, expected: &JsonValue) -> bool {
        match self {
            Self::Text(actual) => expected.as_str().is_some_and(|expected| actual == expected),
            Self::Json(actual) => json_values_equal(actual, expected),
        }
    }

    fn is_type(self, kind: ValueTypeKind) -> bool {
        match (self, kind) {
            (Self::Text(_), ValueTypeKind::String)
            | (Self::Json(JsonValue::String(_)), ValueTypeKind::String)
            | (Self::Json(JsonValue::Bool(_)), ValueTypeKind::Bool)
            | (Self::Json(JsonValue::Null), ValueTypeKind::Null)
            | (Self::Json(JsonValue::Array(_)), ValueTypeKind::Array)
            | (Self::Json(JsonValue::Object(_)), ValueTypeKind::Object)
            | (Self::Json(JsonValue::Number(_)), ValueTypeKind::Number) => true,
            (Self::Json(JsonValue::Number(value)), ValueTypeKind::Uint64) => {
                value.as_u64().is_some()
            }
            (Self::Json(JsonValue::Number(value)), ValueTypeKind::Int64) => {
                value.as_i64().is_some() && value.as_u64().is_none()
            }
            (Self::Json(JsonValue::Number(value)), ValueTypeKind::Float64) => {
                value.as_i64().is_none() && value.as_u64().is_none() && value.as_f64().is_some()
            }
            _ => false,
        }
    }
}

fn compare_json_numbers(
    left: &serde_json::Number,
    right: &serde_json::Number,
) -> Option<CmpOrdering> {
    match (exact_integer(left), exact_integer(right)) {
        (Some(left), Some(right)) => Some(left.cmp(&right)),
        (Some(left), None) => compare_i128_to_f64(left, right.as_f64()?),
        (None, Some(right)) => compare_i128_to_f64(right, left.as_f64()?).map(CmpOrdering::reverse),
        (None, None) => left.as_f64()?.partial_cmp(&right.as_f64()?),
    }
}

fn exact_integer(value: &serde_json::Number) -> Option<i128> {
    value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
}

fn compare_i128_to_f64(integer: i128, float: f64) -> Option<CmpOrdering> {
    if !float.is_finite() {
        return None;
    }
    if integer < 0 {
        if float >= 0.0 {
            return Some(CmpOrdering::Less);
        }
        return compare_u128_to_positive_f64(integer.unsigned_abs(), -float)
            .map(CmpOrdering::reverse);
    }
    if float < 0.0 {
        return Some(CmpOrdering::Greater);
    }
    compare_u128_to_positive_f64(integer as u128, float)
}

fn compare_u128_to_positive_f64(integer: u128, float: f64) -> Option<CmpOrdering> {
    debug_assert!(float.is_finite() && float >= 0.0);
    if float == 0.0 {
        return Some(integer.cmp(&0));
    }
    let bits = float.to_bits();
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1u64 << 52) - 1);
    let (significand, shift) = if exponent_bits == 0 {
        (u128::from(fraction), -1074)
    } else {
        (
            u128::from((1u64 << 52) | fraction),
            exponent_bits - 1023 - 52,
        )
    };
    if shift >= 0 {
        let shift = u32::try_from(shift).ok()?;
        let Some(float_integer) = significand.checked_shl(shift) else {
            return Some(CmpOrdering::Less);
        };
        return Some(integer.cmp(&float_integer));
    }
    let right_shift = u32::try_from(-shift).ok()?;
    if right_shift >= 128 {
        return Some(if integer == 0 {
            CmpOrdering::Less
        } else {
            CmpOrdering::Greater
        });
    }
    let whole = significand >> right_shift;
    match integer.cmp(&whole) {
        CmpOrdering::Equal => {
            let mask = (1u128 << right_shift) - 1;
            Some(if significand & mask == 0 {
                CmpOrdering::Equal
            } else {
                CmpOrdering::Less
            })
        }
        ordering => Some(ordering),
    }
}

fn log_field_value<'a>(
    field: &LogField,
    message: &'a str,
    level: &'a str,
    metadata: Option<&'a JsonValue>,
) -> Option<LogFieldValue<'a>> {
    match field {
        LogField::Message => Some(LogFieldValue::Text(message)),
        LogField::Level => Some(LogFieldValue::Text(level)),
        LogField::Time => None,
        LogField::Metadata(path) => Some(LogFieldValue::Json(metadata_path(metadata?, path)?)),
        LogField::FieldPrefix(_) => None,
    }
}

fn ensure_query_active(cancelled: &AtomicBool) -> Result<(), String> {
    if cancelled.load(Ordering::Acquire) {
        Err("logs query cancelled".into())
    } else {
        Ok(())
    }
}

fn log_field_text<'a>(
    field: &LogField,
    message: &'a str,
    level: &'a str,
    metadata: Option<&'a JsonValue>,
) -> Option<&'a str> {
    match field {
        LogField::Message => Some(message),
        LogField::Level => Some(level),
        LogField::Time => None,
        LogField::Metadata(path) => metadata_path(metadata?, path)?.as_str(),
        LogField::FieldPrefix(_) => None,
    }
}

fn log_field_pattern_matches(
    field: &LogField,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    matcher: &PatternMatcher,
) -> bool {
    log_field_projected_matches(field, message, level, metadata, |text| {
        matcher.matches(text)
    })
}

fn log_field_projected_matches(
    field: &LogField,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    predicate: impl FnOnce(&str) -> bool,
) -> bool {
    match field {
        LogField::Message => predicate(message),
        LogField::Level => predicate(level),
        LogField::Time => false,
        LogField::Metadata(path) => match metadata.and_then(|value| metadata_path(value, path)) {
            None | Some(JsonValue::Null) => predicate(""),
            Some(JsonValue::String(value)) => predicate(value),
            Some(value) => predicate(&value.to_string()),
        },
        LogField::FieldPrefix(_) => false,
    }
}

fn log_field_pair_projected_matches(
    fields: (&LogField, &LogField),
    timestamp: i64,
    timestamp_unit: TimestampUnit,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    predicate: impl FnOnce(&str, &str) -> bool,
) -> Result<bool, String> {
    let (left, right) = fields;
    let mut predicate = Some(predicate);
    project_log_field(
        left,
        timestamp,
        timestamp_unit,
        message,
        level,
        metadata,
        |left| {
            project_log_field(
                right,
                timestamp,
                timestamp_unit,
                message,
                level,
                metadata,
                |right| Ok(predicate.take().unwrap()(left, right)),
            )
        },
    )
}

fn project_log_field<T>(
    field: &LogField,
    timestamp: i64,
    timestamp_unit: TimestampUnit,
    message: &str,
    level: &str,
    metadata: Option<&JsonValue>,
    callback: impl FnOnce(&str) -> Result<T, String>,
) -> Result<T, String> {
    match field {
        LogField::Message => callback(message),
        LogField::Level => callback(level),
        LogField::Time => callback(&pipeline::format_timestamp(timestamp, timestamp_unit)?),
        LogField::Metadata(path) => match metadata.and_then(|value| metadata_path(value, path)) {
            None | Some(JsonValue::Null) => callback(""),
            Some(JsonValue::String(value)) => callback(value),
            Some(value) => callback(&value.to_string()),
        },
        LogField::FieldPrefix(_) => {
            Err("unresolved LogsQL field prefix reached scalar field projection".into())
        }
    }
}

fn logsql_word_matches(value: &str, expected: &str) -> bool {
    value
        .split(|character: char| !logsql_word_char(character))
        .any(|word| word == expected)
}

fn json_array_primitive_in(values: &[String], value: &JsonValue) -> bool {
    let matches = |candidate: &str| {
        values
            .binary_search_by(|value| value.as_str().cmp(candidate))
            .is_ok()
    };
    match value {
        JsonValue::Null => matches("null"),
        JsonValue::Bool(true) => matches("true"),
        JsonValue::Bool(false) => matches("false"),
        JsonValue::Number(value) => matches(&value.to_string()),
        JsonValue::String(value) => matches(value),
        JsonValue::Array(_) | JsonValue::Object(_) => false,
    }
}

fn logsql_prefix_matches(value: &str, prefix: &str, phrase: bool) -> bool {
    if prefix.is_empty() {
        return false;
    }
    if !phrase {
        return value
            .split(|character: char| !logsql_word_char(character))
            .any(|word| word.starts_with(prefix));
    }
    let require_start_boundary = prefix.chars().next().is_some_and(logsql_word_char);
    value.match_indices(prefix).any(|(start, _)| {
        !require_start_boundary
            || start == 0
            || value[..start]
                .chars()
                .next_back()
                .is_none_or(|character| !logsql_word_char(character))
    })
}

/// VictoriaLogs phrases preserve every byte between the quotes, while word
/// characters at either edge must begin/end a LogsQL word. Punctuation at an
/// edge has no additional boundary requirement.
fn logsql_phrase_matches(message: &str, phrase: &str) -> bool {
    logsql_phrase_match_end(message, phrase).is_some()
}

fn logsql_sequence_matches(message: &str, phrases: &[String]) -> bool {
    let mut remaining = message;
    for phrase in phrases {
        let Some(end) = logsql_phrase_match_end(remaining, phrase) else {
            return false;
        };
        remaining = &remaining[end..];
    }
    true
}

fn logsql_phrase_match_end(message: &str, phrase: &str) -> Option<usize> {
    if phrase.is_empty() {
        return None;
    }
    let require_start_boundary = phrase.chars().next().is_some_and(logsql_word_char);
    let require_end_boundary = phrase.chars().next_back().is_some_and(logsql_word_char);

    message.match_indices(phrase).find_map(|(start, matched)| {
        let start_ok = !require_start_boundary
            || start == 0
            || message[..start]
                .chars()
                .next_back()
                .is_none_or(|character| !logsql_word_char(character));
        let end = start + matched.len();
        let end_ok = !require_end_boundary
            || end == message.len()
            || message[end..]
                .chars()
                .next()
                .is_none_or(|character| !logsql_word_char(character));
        (start_ok && end_ok).then_some(end)
    })
}

fn logsql_word_char(character: char) -> bool {
    pipeline::word_character(character)
}

fn metadata_exact_matches(metadata: Option<&JsonValue>, predicates: &[MetadataExact]) -> bool {
    if predicates.is_empty() {
        return true;
    }
    let Some(metadata) = metadata else {
        return false;
    };
    for predicate in predicates {
        let Some(actual) = metadata_path(metadata, &predicate.path) else {
            return false;
        };
        if !json_values_equal(actual, &predicate.expected) {
            return false;
        }
    }
    true
}

fn metadata_path<'a>(metadata: &'a JsonValue, path: &[String]) -> Option<&'a JsonValue> {
    let mut value = metadata;
    for segment in path {
        value = match value {
            JsonValue::Object(object) => object.get(segment)?,
            JsonValue::Array(array) => array.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(value)
}

fn json_values_equal(left: &JsonValue, right: &JsonValue) -> bool {
    match (left, right) {
        (JsonValue::Number(left), JsonValue::Number(right)) => {
            match (left.as_i64(), right.as_i64()) {
                (Some(left), Some(right)) => left == right,
                _ => match (left.as_u64(), right.as_u64()) {
                    (Some(left), Some(right)) => left == right,
                    _ => left.as_f64() == right.as_f64(),
                },
            }
        }
        _ => left == right,
    }
}

fn query_field_values(
    conn: &Connection,
    spec: &QuerySpec,
    key: &str,
    limit: usize,
) -> Result<Vec<String>, String> {
    if !matches!(key, "service" | "host" | "path" | "status") {
        return Err(format!("unsupported indexed log field {key:?}"));
    }
    let mut filter = BTreeMap::new();
    if let Some(level) = &spec.level {
        filter.insert("level", level);
    }
    if let Some(service) = &spec.service {
        filter.insert("service", service);
    }
    for (filter_key, value) in &spec.metadata_eq {
        filter.insert(filter_key, value);
    }
    let filter_json = if filter.is_empty() {
        None
    } else {
        Some(
            serde_json::to_string(&filter)
                .map_err(|error| format!("encode field-values filter: {error}"))?,
        )
    };
    let mut statement = conn
        .prepare("SELECT value FROM timeless_log_values('logs', ?1, ?2, ?3, ?4, ?5, ?6, ?7)")
        .map_err(|error| format!("prepare log field-values query: {error}"))?;
    let values = statement
        .query_map(
            params![
                key,
                filter_json,
                spec.message.as_deref(),
                spec.ts_min,
                spec.ts_max,
                i64::try_from(limit).unwrap_or(i64::MAX),
                i64::try_from(spec.max_work_rows)
                    .map_err(|_| "max_work_rows exceeds SQLite INTEGER range".to_string())?
            ],
            |row| row.get(0),
        )
        .map_err(|error| format!("query log field values: {error}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("read log field value: {error}"))?;
    Ok(values)
}

fn storage_stats(conn: &Connection) -> Result<StorageStats, String> {
    let engine = stat_values(conn)?;
    let stat = |key: &str| engine.get(key).copied().unwrap_or(0);
    let buffered = stat("buffered_entries");
    let blocks = stat("blocks");
    let disk_entries = stat("disk_entries");
    let bytes = stat("bytes_on_disk");
    let raw_blocks = stat("raw_blocks");
    let raw_bytes = stat("raw_bytes");
    let oldest = engine.get("ts_min").copied();
    let newest = engine.get("ts_max").copied();
    let (page_count, page_size, freelist_pages): (i64, i64, i64) = conn
        .query_row(
            "SELECT (SELECT page_count FROM pragma_page_count),
                    (SELECT page_size FROM pragma_page_size),
                    (SELECT freelist_count FROM pragma_freelist_count)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|e| format!("read database size: {e}"))?;
    let page_bytes = page_count.saturating_mul(page_size);
    let index_bytes = stat("index_bytes");
    let term_postings = stat("terms");
    Ok(StorageStats {
        otel_traces: OtelTracesStats::default(),
        total_blocks: blocks,
        total_entries: disk_entries + buffered,
        total_bytes: bytes,
        disk_size: page_bytes,
        index_size: index_bytes,
        database_file_bytes: 0,
        database_wal_bytes: 0,
        database_shm_bytes: 0,
        physical_database_bytes: 0,
        sqlite_page_bytes: page_bytes,
        freelist_pages,
        freelist_bytes: freelist_pages.saturating_mul(page_size),
        writer_connections: 0,
        reader_connections: 0,
        command_queue_capacity_batches: 0,
        term_postings,
        oldest_timestamp: oldest,
        newest_timestamp: newest,
        raw_blocks,
        raw_bytes,
        compressed_blocks: blocks.saturating_sub(raw_blocks),
        compressed_bytes: bytes.saturating_sub(raw_bytes),
        buffered_entries: buffered,
        queued_batches: 0,
        queued_entries: 0,
        oldest_queued_ms: 0,
        admitted_batches: 0,
        admitted_entries: 0,
        completed_batches: 0,
        completed_entries: 0,
        api_parse_ns: 0,
        api_batch_encode_ns: 0,
        api_sqlite_insert_ns: 0,
        api_queue_wait_ns: 0,
        api_queue_wait_max_ns: 0,
        api_query_count: 0,
        api_query_ns: 0,
        api_query_in_flight: 0,
        api_query_cancelled: 0,
        tail_active_subscribers: 0,
        tail_entries_sent: 0,
        tail_entries_dropped: 0,
        api_query_errors: 0,
        api_query_result_rows: 0,
        api_query_response_bytes: 0,
        ingest_batch_count: stat("ingest_batch_count"),
        ingest_batch_entries: stat("ingest_batch_entries"),
        ingest_wire_decode_ns: stat("ingest_wire_decode_ns"),
        ingest_normalize_ns: stat("ingest_normalize_ns"),
        ingest_buffer_append_ns: stat("ingest_buffer_append_ns"),
        flush_count: stat("flush_count"),
        flush_entries: stat("flush_entries"),
        flush_total_ns: stat("flush_total_ns"),
        flush_partition_ns: stat("flush_partition_ns"),
        flush_encode_terms_ns: stat("flush_encode_terms_ns"),
        flush_store_ns: stat("flush_store_ns"),
        query_count: stat("query_count"),
        query_total_ns: stat("query_total_ns"),
        query_snapshot_ns: stat("query_snapshot_ns"),
        query_materialize_ns: stat("query_materialize_ns"),
        query_snapshot_payload_bytes: stat("query_snapshot_payload_bytes"),
        query_snapshot_payload_max_bytes: stat("query_snapshot_payload_max_bytes"),
        query_snapshot_buffered_entries: stat("query_snapshot_buffered_entries"),
        query_stable_location_snapshots: stat("query_stable_location_snapshots"),
        query_payload_bytes_read: stat("query_payload_bytes_read"),
        query_candidate_blocks: stat("query_candidate_blocks"),
        query_decoded_entries: stat("query_decoded_entries"),
        query_values_read: stat("query_values_read"),
        query_stream_count: stat("query_stream_count"),
        query_stream_max_entries: stat("query_stream_max_entries"),
        query_matched_entries: stat("query_matched_entries"),
        query_returned_entries: stat("query_returned_entries"),
        query_clp_pruned_blocks: stat("query_clp_pruned_blocks"),
        query_clp_skipped_rows: stat("query_clp_skipped_rows"),
        query_bounded_count: stat("query_bounded_count"),
        query_bounded_requested_entries: stat("query_bounded_requested_entries"),
        query_bounded_max_entries: stat("query_bounded_max_entries"),
        query_blocks_skipped_by_bound: stat("query_blocks_skipped_by_bound"),
        native_count_count: stat("native_count_count"),
        native_count_total_ns: stat("native_count_total_ns"),
        native_count_snapshot_ns: stat("native_count_snapshot_ns"),
        native_count_payload_bytes_read: stat("native_count_payload_bytes_read"),
        native_count_metadata_blocks: stat("native_count_metadata_blocks"),
        native_count_metadata_entries: stat("native_count_metadata_entries"),
        native_count_decoded_blocks: stat("native_count_decoded_blocks"),
        native_count_decoded_entries: stat("native_count_decoded_entries"),
        optimize_count: stat("optimize_count"),
        optimize_total_ns: stat("optimize_total_ns"),
        optimize_blocks_removed: stat("optimize_blocks_removed"),
        optimize_blocks_written: stat("optimize_blocks_written"),
        optimize_budgeted_count: stat("optimize_budgeted_count"),
        optimize_budget_entries: stat("optimize_budget_entries"),
        optimize_budget_limited_count: stat("optimize_budget_limited_count"),
        optimize_raw_groups: stat("optimize_raw_groups"),
        optimize_raw_blocks: stat("optimize_raw_blocks"),
        optimize_raw_entries: stat("optimize_raw_entries"),
        optimize_raw_input_bytes: stat("optimize_raw_input_bytes"),
        optimize_raw_output_bytes: stat("optimize_raw_output_bytes"),
        compression_input_bytes_total: stat("compression_input_bytes_total"),
        compression_output_bytes_total: stat("compression_output_bytes_total"),
        // Interim raw-ingested derivation (COMPRESSION_REPORTING_PLAN.md
        // Phase 2). The engine's persistent compression input total already
        // counts each entry's block payload exactly once, at first-pass
        // The engine's persistent ingest-raw counter: logical row bytes
        // (ts + level + message + metadata) accrued in the same transaction
        // that makes entries durable. Monotonic under optimize/merge/prune,
        // survives restarts; entries still buffered in memory are not yet
        // counted. Clamped at zero for pre-upgrade stores that read 0.
        raw_ingested_bytes_total: stat("ingest_raw_bytes_total").max(0),
        optimize_raw_total_ns: stat("optimize_raw_total_ns"),
        optimize_merge_groups: stat("optimize_merge_groups"),
        optimize_merge_blocks: stat("optimize_merge_blocks"),
        optimize_merge_entries: stat("optimize_merge_entries"),
        optimize_merge_input_bytes: stat("optimize_merge_input_bytes"),
        optimize_merge_output_bytes: stat("optimize_merge_output_bytes"),
        optimize_merge_total_ns: stat("optimize_merge_total_ns"),
        optimize_pending_raw_blocks: stat("optimize_pending_raw_blocks"),
        optimize_pending_raw_entries: stat("optimize_pending_raw_entries"),
        optimize_merge_ready_groups: stat("optimize_merge_ready_groups"),
        optimize_merge_ready_blocks: stat("optimize_merge_ready_blocks"),
        optimize_merge_ready_entries: stat("optimize_merge_ready_entries"),
        optimize_merge_deferred_blocks: stat("optimize_merge_deferred_blocks"),
        optimize_merge_deferred_entries: stat("optimize_merge_deferred_entries"),
        read_permit_count: stat("read_permit_count"),
        read_permit_hold_ns: stat("read_permit_hold_ns"),
        read_conflicts: stat("read_conflicts"),
        read_barge_rejections: stat("read_barge_rejections"),
        waiting_writers: stat("waiting_writers"),
        writer_wait_count: stat("writer_wait_count"),
        writer_wait_ns: stat("writer_wait_ns"),
        writer_timeouts: stat("writer_timeouts"),
        checkpoint_count: 0,
        checkpoint_total_ns: 0,
        checkpoint_errors: 0,
        backup_count: 0,
        backup_total_ns: 0,
        backup_errors: 0,
        last_error: None,
    })
}

fn record_checkpoint<T>(
    profile: &StdMutex<QueueProfile>,
    duration: Duration,
    result: &Result<T, String>,
) {
    let mut profile = profile_lock(profile);
    profile.checkpoint_count = profile.checkpoint_count.saturating_add(1);
    profile.checkpoint_total_ns = profile
        .checkpoint_total_ns
        .saturating_add(duration_ns(duration));
    if let Err(error) = result {
        profile.checkpoint_errors = profile.checkpoint_errors.saturating_add(1);
        profile.last_error = Some(error.clone());
    }
}

fn record_backup(
    profile: &StdMutex<QueueProfile>,
    duration: Duration,
    result: &Result<BackupReport, String>,
) {
    let mut profile = profile_lock(profile);
    profile.backup_count = profile.backup_count.saturating_add(1);
    profile.backup_total_ns = profile
        .backup_total_ns
        .saturating_add(duration_ns(duration));
    if let Err(error) = result {
        profile.backup_errors = profile.backup_errors.saturating_add(1);
        profile.last_error = Some(error.clone());
    }
}

fn database_file_sizes(database_path: &Path) -> (u64, u64, u64) {
    (
        file_size(database_path),
        file_size(&suffix_path(database_path, "-wal")),
        file_size(&suffix_path(database_path, "-shm")),
    )
}

fn suffix_path(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path)
        .map(|value| value.len())
        .unwrap_or(0)
}

fn stat_values(conn: &Connection) -> Result<HashMap<String, i64>, String> {
    let mut stmt = conn
        .prepare("SELECT key, CAST(value AS INTEGER) FROM timeless_stats('logs')")
        .map_err(|e| format!("prepare timeless_stats: {e}"))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(|e| format!("read timeless_stats: {e}"))?;
    let mut values = HashMap::new();
    for row in rows {
        let (key, value) = row.map_err(|e| format!("collect timeless_stats: {e}"))?;
        if let Some(value) = value {
            values.insert(key, value);
        }
    }
    Ok(values)
}

fn stat_text(conn: &Connection, key: &str) -> Result<Option<String>, String> {
    conn.query_row(
        "SELECT CAST(value AS TEXT) FROM timeless_stats('logs') WHERE key = ?1",
        [key],
        |row| row.get(0),
    )
    .optional()
    .map_err(|error| format!("read public log stat {key:?}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The queue gate charges an entry what it holds, struct and heap,
    /// so a body of tiny lines is no longer admitted at a fraction of its
    /// real size (#223).
    #[test]
    fn queued_entry_bytes_counts_the_struct_and_its_strings() {
        let tiny = LogEntry {
            ts: 0,
            level: 1,
            severity: String::new(),
            message: String::new(),
            metadata_json: "{}".to_owned(),
        };
        assert_eq!(
            queued_entry_bytes(&tiny),
            std::mem::size_of::<LogEntry>() + 16
        );
        let big = LogEntry {
            message: "x".repeat(1_000),
            ..tiny
        };
        assert!(queued_entry_bytes(&big) >= std::mem::size_of::<LogEntry>() + 1_000 + 16);
    }
    use std::cell::Cell;

    #[test]
    fn exact_message_pushdown_requires_a_nonempty_positive_message_conjunct() {
        let exact = LogPredicate::Exact {
            field: LogField::Message,
            value: "event 42".into(),
        };
        assert_eq!(predicate_containment_needle(&exact), Some("event 42"));
        assert_eq!(
            predicate_containment_needle(&LogPredicate::And(vec![
                LogPredicate::True,
                exact.clone()
            ])),
            Some("event 42")
        );
        for predicate in [
            LogPredicate::Or(vec![exact.clone(), LogPredicate::True]),
            LogPredicate::Not(Box::new(exact)),
            LogPredicate::Exact {
                field: LogField::Message,
                value: String::new(),
            },
            LogPredicate::Exact {
                field: LogField::Metadata(vec!["service".into()]),
                value: "api".into(),
            },
            LogPredicate::TypedExact {
                field: LogField::Message,
                value: JsonValue::from(42),
            },
        ] {
            assert_eq!(predicate_containment_needle(&predicate), None);
        }
        for predicate in [
            LogPredicate::TextualExact {
                field: LogField::Message,
                value: "event 42".into(),
            },
            LogPredicate::TypedExact {
                field: LogField::Message,
                value: JsonValue::from("event 42"),
            },
        ] {
            assert_eq!(predicate_containment_needle(&predicate), Some("event 42"));
        }
    }

    #[test]
    fn owner_lease_is_exclusive_and_recoverable() {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("logs.db");
        let first = acquire_database_lease(&database, "logs").unwrap();
        let error = acquire_database_lease(&database, "logs").unwrap_err();
        assert!(error.contains("already owned"), "{error}");
        first.unlock().unwrap();
        acquire_database_lease(&database, "logs").unwrap();
    }

    #[test]
    fn cancellation_accounting_transfers_only_after_reader_queue_admission() {
        let profile = Arc::new(StdMutex::new(QueueProfile {
            query_in_flight: 1,
            ..QueueProfile::default()
        }));
        let before_queue = Arc::new(AtomicBool::new(false));
        drop(ReadCancellation {
            cancelled: Arc::clone(&before_queue),
            profile: Arc::clone(&profile),
            reader_owned: false,
            armed: true,
        });
        assert!(before_queue.load(Ordering::Acquire));
        assert_eq!(profile_lock(&profile).query_in_flight, 0);
        assert_eq!(profile_lock(&profile).query_cancelled, 1);

        {
            let mut values = profile_lock(&profile);
            values.query_in_flight = 1;
        }
        let after_queue = Arc::new(AtomicBool::new(false));
        let mut cancellation = ReadCancellation {
            cancelled: Arc::clone(&after_queue),
            profile: Arc::clone(&profile),
            reader_owned: false,
            armed: true,
        };
        cancellation.handoff_to_reader();
        drop(cancellation);
        assert!(after_queue.load(Ordering::Acquire));
        assert_eq!(profile_lock(&profile).query_in_flight, 1);
        assert_eq!(profile_lock(&profile).query_cancelled, 2);

        record_read_return(&profile);
        assert_eq!(profile_lock(&profile).query_in_flight, 0);
    }

    #[test]
    fn decoded_log_predicates_observe_query_cancellation() {
        let cancelled = AtomicBool::new(true);
        for predicate in [
            LogPredicate::Word {
                field: LogField::FieldPrefix(String::new()),
                value: "request".into(),
                case_insensitive: false,
            },
            LogPredicate::TextualIn {
                field: LogField::Message,
                values: vec!["other".into(), "request 42".into()],
            },
            LogPredicate::TextualContainsAll {
                field: LogField::Message,
                values: vec!["request".into(), "42".into()],
            },
            LogPredicate::TextualContainsAny {
                field: LogField::Message,
                values: vec!["other".into(), "request".into()],
            },
            LogPredicate::JsonArrayContainsAny {
                field: LogField::Metadata(vec!["tags".into()]),
                values: vec!["other".into(), "request".into()],
            },
            LogPredicate::Ipv4Range {
                field: LogField::Message,
                minimum: 0,
                maximum: u32::MAX,
            },
            LogPredicate::Ipv6Range {
                field: LogField::Message,
                minimum: [0; 16],
                maximum: [u8::MAX; 16],
            },
            LogPredicate::StringRange {
                field: LogField::Message,
                minimum: String::new(),
                maximum: "z".into(),
            },
            LogPredicate::LenRange {
                field: LogField::Message,
                minimum: 0,
                maximum: u64::MAX,
            },
            LogPredicate::FieldCompare {
                left: LogField::Message,
                right: LogField::Level,
                operator: FieldCompareOp::LessOrEqual,
            },
            LogPredicate::DayRange {
                start_ns: 0,
                end_ns: 86_400_000_000_000 - 1,
                start_inclusive: true,
                end_inclusive: true,
                offset_ns: 0,
            },
            LogPredicate::WeekRange {
                start_day: 0,
                end_day: 6,
                offset_ns: 0,
            },
            LogPredicate::Regex {
                field: LogField::Message,
                regex: regex::Regex::new("request").unwrap(),
            },
            LogPredicate::PatternMatch {
                field: LogField::Message,
                matcher: PatternMatcher::new("request <N>", PatternMatchMode::Any),
            },
        ] {
            assert_eq!(
                log_predicate_matches(
                    &predicate,
                    0,
                    "request 42",
                    "info",
                    None,
                    &cancelled,
                    TimestampUnit::Microseconds,
                )
                .unwrap_err(),
                "logs query cancelled"
            );
        }
    }

    #[test]
    fn day_range_uses_native_precision_and_explicit_offsets() {
        let hour = 3_600_000_000_000_i64;
        let at_ten_us = 1_800_007_200_000_000_i64;
        assert!(day_range_matches(
            at_ten_us,
            TimestampUnit::Microseconds,
            10 * hour,
            12 * hour,
            true,
            true,
            0,
        ));
        assert!(!day_range_matches(
            at_ten_us,
            TimestampUnit::Microseconds,
            10 * hour,
            12 * hour,
            false,
            true,
            0,
        ));
        assert!(day_range_matches(
            at_ten_us,
            TimestampUnit::Microseconds,
            12 * hour,
            14 * hour,
            true,
            true,
            2 * hour,
        ));
        assert!(day_range_matches(
            at_ten_us / 1_000,
            TimestampUnit::Milliseconds,
            8 * hour,
            10 * hour,
            true,
            true,
            -2 * hour,
        ));
        assert!(!day_range_matches(
            at_ten_us,
            TimestampUnit::Microseconds,
            12 * hour,
            10 * hour,
            true,
            true,
            0,
        ));
    }

    #[test]
    fn week_range_uses_native_precision_explicit_offsets_and_euclidean_days() {
        const HOUR_NS: i64 = 3_600_000_000_000;
        const DAY_US: i64 = 86_400_000_000;
        const SUNDAY_US: i64 = 1_798_934_400_000_000;
        assert!(week_range_matches(
            SUNDAY_US + 12 * HOUR_NS / 1_000,
            TimestampUnit::Microseconds,
            0,
            0,
            0,
        ));
        assert!(week_range_matches(
            (SUNDAY_US + DAY_US + 12 * HOUR_NS / 1_000) / 1_000,
            TimestampUnit::Milliseconds,
            1,
            1,
            0,
        ));
        assert!(week_range_matches(
            SUNDAY_US + 23 * HOUR_NS / 1_000 + HOUR_NS / 2 / 1_000,
            TimestampUnit::Microseconds,
            1,
            1,
            HOUR_NS,
        ));
        assert!(week_range_matches(
            SUNDAY_US + DAY_US + HOUR_NS / 2 / 1_000,
            TimestampUnit::Microseconds,
            0,
            0,
            -HOUR_NS,
        ));
        assert!(week_range_matches(
            -4 * DAY_US,
            TimestampUnit::Microseconds,
            0,
            0,
            0,
        ));
        assert!(!week_range_matches(
            SUNDAY_US,
            TimestampUnit::Microseconds,
            5,
            1,
            0,
        ));
    }

    #[test]
    fn pattern_matcher_pins_victorialogs_anchors_placeholders_and_progress() {
        let matcher = |pattern, mode| PatternMatcher::new(pattern, mode);
        let any = matcher("x <N> y", PatternMatchMode::Any);
        assert!(any.matches("before x 10 y after"));
        assert!(any.matches("a x nope a x 12 y"));
        assert!(!any.matches("before x nope y after"));

        let full = matcher("x <N> y", PatternMatchMode::Full);
        assert!(full.matches("x 10 y"));
        assert!(!full.matches("x 10 y after"));
        let prefix = matcher("x <N> y", PatternMatchMode::Prefix);
        assert!(prefix.matches("x 10 y after"));
        assert!(!prefix.matches("before x 10 y"));
        let suffix = matcher("x <N> y", PatternMatchMode::Suffix);
        assert!(suffix.matches("before x 10 y"));
        assert!(!suffix.matches("x 10 y after"));

        for matching in ["job-123", "job-12abcdEF"] {
            assert!(matcher("job-<N>", PatternMatchMode::Full).matches(matching));
        }
        assert!(!matcher("job-<N>", PatternMatchMode::Full).matches("job-be"));
        assert!(matcher("id=<UUID>", PatternMatchMode::Full)
            .matches("id=2edfed59-3e98-4073-bbb2-28d321ca71a7"));
        assert!(matcher("ip=<IP4>", PatternMatchMode::Full).matches("ip=123.45.67.89"));
        assert!(matcher("time=<TIME>", PatternMatchMode::Full).matches("time=10:20:30,123"));
        assert!(matcher("date=<DATE>", PatternMatchMode::Full).matches("date=2025/10/20"));
        assert!(matcher("at=<DATETIME>", PatternMatchMode::Full)
            .matches("at=2025-10-20T08:09:11.123+01:30"));
        assert!(matcher("word=<W>", PatternMatchMode::Full).matches("word=привет_45"));
        assert!(matcher("word=<W>", PatternMatchMode::Full).matches("word=\"hello world\""));
        assert!(matcher("word=<W>", PatternMatchMode::Full).matches("word='hello\\' world'"));
        assert!(matcher("word=<W>", PatternMatchMode::Full).matches("word=१२"));
        assert!(!matcher("word=<W>", PatternMatchMode::Full).matches("word=²"));
        assert!(!matcher("word=<W>", PatternMatchMode::Full).matches("word=Ⅳ"));
        assert!(!matcher("word=<W>", PatternMatchMode::Full).matches("word=e\u{301}"));
        assert!(matcher("value=<BOGUS>", PatternMatchMode::Full).matches("value=<BOGUS>"));

        assert!(matcher("", PatternMatchMode::Any).matches("anything"));
        assert!(matcher("", PatternMatchMode::Prefix).matches("anything"));
        assert!(matcher("", PatternMatchMode::Suffix).matches("anything"));
        assert!(matcher("", PatternMatchMode::Full).matches(""));
        assert!(!matcher("", PatternMatchMode::Full).matches("anything"));
    }

    #[test]
    fn pattern_predicate_textually_matches_retained_types_without_changing_them() {
        let matcher = PatternMatcher::new("<N>", PatternMatchMode::Full);
        let predicate = LogPredicate::PatternMatch {
            field: LogField::Metadata(vec!["n".into()]),
            matcher,
        };
        let metadata = serde_json::json!({"n": 42, "nested": {"value": true}});
        let cancelled = AtomicBool::new(false);
        assert!(log_predicate_matches(
            &predicate,
            0,
            "message",
            "info",
            Some(&metadata),
            &cancelled,
            TimestampUnit::Microseconds,
        )
        .unwrap());
        assert_eq!(metadata["n"], 42);

        let missing = LogPredicate::PatternMatch {
            field: LogField::Metadata(vec!["missing".into()]),
            matcher: PatternMatcher::new("", PatternMatchMode::Full),
        };
        assert!(log_predicate_matches(
            &missing,
            0,
            "message",
            "info",
            Some(&metadata),
            &cancelled,
            TimestampUnit::Microseconds,
        )
        .unwrap());
    }

    #[test]
    fn exact_prefix_textually_matches_rich_values_missing_and_null() {
        let metadata = serde_json::json!({
            "n": 42,
            "flag": true,
            "list": [1, "x"],
            "nested": {"value": true},
            "nullish": null,
            "unicode": "१२"
        });
        let cancelled = AtomicBool::new(false);
        for (path, prefix) in [
            ("n", "4"),
            ("flag", "tr"),
            ("list", "[1,"),
            ("nested", r#"{"value":"#),
            ("unicode", "१"),
            ("nullish", ""),
            ("missing", ""),
        ] {
            let predicate = LogPredicate::ExactPrefix {
                field: LogField::Metadata(vec![path.into()]),
                value: prefix.into(),
            };
            assert!(
                log_predicate_matches(
                    &predicate,
                    0,
                    "message",
                    "info",
                    Some(&metadata),
                    &cancelled,
                    TimestampUnit::Microseconds,
                )
                .unwrap(),
                "{path}: {prefix:?}"
            );
        }
        assert_eq!(metadata["n"], 42);
        assert_eq!(metadata["flag"], true);
        assert!(metadata["list"].is_array());
        assert!(metadata["nested"].is_object());
        assert!(metadata["nullish"].is_null());
    }

    #[test]
    fn typed_numeric_comparison_keeps_integer_bits_and_fractional_ordering() {
        let number = |value: &str| {
            serde_json::from_str::<JsonValue>(value)
                .unwrap()
                .as_number()
                .unwrap()
                .clone()
        };
        assert_eq!(
            compare_json_numbers(&number("9007199254740993"), &number("9007199254740992")),
            Some(CmpOrdering::Greater)
        );
        assert_eq!(
            compare_json_numbers(&number("2"), &number("2.5")),
            Some(CmpOrdering::Less)
        );
        assert_eq!(
            compare_json_numbers(&number("-3"), &number("-2.5")),
            Some(CmpOrdering::Less)
        );
        assert_eq!(
            compare_json_numbers(&number("10"), &number("10.0")),
            Some(CmpOrdering::Equal)
        );
    }

    #[test]
    fn batch_encoding_uses_rich_v1_header_and_exact_severity() {
        let entries = vec![LogEntry {
            ts: 42,
            level: 3,
            severity: "critical".into(),
            message: "boom".into(),
            metadata_json: "{\"service\":\"api\"}".into(),
        }];
        let blob = encode_batch(&entries).unwrap();
        assert_eq!(&blob[..4], &[2, 0, 0, 0]);
        assert_eq!(&blob[4..8], &1u32.to_le_bytes());
        assert_eq!(&blob[8..16], &42i64.to_le_bytes());
        assert_eq!(&blob[16..20], &8u32.to_le_bytes());
        assert_eq!(&blob[20..28], b"critical");
    }

    #[test]
    fn pending_writer_conflicts_are_retried_instead_of_becoming_http_errors() {
        let attempts = Cell::new(0);
        let value = retry_read(|| {
            attempts.set(attempts.get() + 1);
            if attempts.get() == 1 {
                Err("table \"logs\" read is blocked by a pending writer transaction — retry, as for SQLITE_BUSY".to_string())
            } else {
                Ok(42)
            }
        })
        .unwrap();

        assert_eq!(value, 42);
        assert_eq!(attempts.get(), 2);
    }

    #[test]
    fn optimize_budget_tracks_source_bytes_and_one_complete_group() {
        assert_eq!(optimize_entry_budget(0, 0, 0), 0);
        assert_eq!(optimize_entry_budget(4_000, 4_000, 1024), 4_000);
        assert_eq!(optimize_entry_budget(100_000, 100_000, 64 << 20), 50_000);
        assert_eq!(
            optimize_entry_budget(100_000, 100_000, 1024 << 20),
            OPTIMIZE_TARGET_ENTRIES
        );
        assert_eq!(
            optimize_entry_budget(100_000, 0, 0),
            OPTIMIZE_TARGET_ENTRIES
        );
    }

    #[test]
    fn optimize_progress_accepts_raw_to_merge_phase_expansion() {
        let raw = OptimizeBacklog {
            pending_raw_blocks: 1,
            pending_raw_entries: 1_280,
            merge_ready_groups: 0,
            merge_ready_blocks: 0,
            merge_ready_entries: 0,
        };
        let merge = OptimizeBacklog {
            pending_raw_blocks: 0,
            pending_raw_entries: 0,
            merge_ready_groups: 1,
            merge_ready_blocks: 4,
            merge_ready_entries: 4_698,
        };

        assert_ne!(raw, merge);
        assert!(merge.actionable_entries() > raw.actionable_entries());
        assert!(optimize_made_progress(raw, merge));
        assert!(!optimize_made_progress(raw, raw));
    }

    #[test]
    fn logsql_phrase_preserves_bytes_and_unicode_word_boundaries() {
        for matching in [
            "ssh: login fail",
            "prefix ssh: login fail suffix",
            "(ssh: login fail)!",
            "ssh: login fail—next",
        ] {
            assert!(logsql_phrase_matches(matching, "ssh: login fail"));
        }
        for non_matching in [
            "SSH: login fail",
            "ssh:  login fail",
            "ssh: login failed",
            "xssh: login fail",
            "x_ssh: login fail",
            "éssh: login fail",
        ] {
            assert!(!logsql_phrase_matches(non_matching, "ssh: login fail"));
        }
        assert!(logsql_phrase_matches("xssh: login failed", ": login"));
        assert!(logsql_phrase_matches("тест45 done", "тест45"));
        assert!(!logsql_phrase_matches("xтест45 done", "тест45"));
        assert!(!logsql_phrase_matches("тест45x done", "тест45"));
        assert!(!logsql_phrase_matches("anything", ""));
    }
}
