use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{params_from_iter, Connection};
use serde::Deserialize;
use serde_json::{json, Map, Value};

const DEFAULT_LIMIT: i64 = 100;
/// Server-side ceiling for Jaeger search spans: without it a single
/// `limit=9223372036854775807` forces a full-table scan grouped in
/// memory. Dashboard search stays 1..=100. The Jaeger ceiling is
/// deliberately generous, not tight: the contract suite bulk-reads
/// 131072 spans and the production gate uses 10000, so anything near
/// those would break established behavior. 1M still rejects the
/// absurd while the read deadline and response-byte cap bound what a
/// maxed-out search can cost in time and egress.
const MAX_SEARCH_LIMIT: i64 = 1_000_000;

#[derive(Clone, Copy)]
pub(crate) enum ReadKind {
    Services,
    Operations,
    Trace,
    Search,
}

#[derive(Clone)]
pub(crate) enum ReadRequest {
    Services,
    Operations { service: String },
    Trace { trace_id: String },
    Search(SearchQuery),
    DashboardTrace { trace_id: String },
    DashboardSearch(DashboardSearchQuery),
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(crate) struct SearchParams {
    pub service: Option<String>,
    pub operation: Option<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub limit: Option<String>,
    pub min_duration: Option<String>,
    pub max_duration: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(crate) struct DashboardSearchParams {
    pub name: Option<String>,
    pub service: Option<String>,
    pub kind: Option<String>,
    pub status: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub limit: Option<String>,
    pub offset: Option<String>,
    pub order: Option<String>,
}

#[derive(Clone)]
pub(crate) struct SearchQuery {
    service: Option<String>,
    operation: Option<String>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    limit: i64,
    min_duration_ns: Option<i64>,
    max_duration_ns: Option<i64>,
}

#[derive(Clone)]
pub(crate) struct DashboardSearchQuery {
    name: Option<String>,
    service: Option<String>,
    kind: Option<String>,
    status: Option<String>,
    since_ns: Option<i64>,
    until_ns: Option<i64>,
    limit: i64,
    offset: i64,
    descending: bool,
}

pub(crate) struct ReadOutput {
    pub body: Vec<u8>,
    pub traces: u64,
    pub spans: u64,
    pub rows: u64,
}

impl ReadRequest {
    pub(crate) fn search(params: SearchParams) -> Result<Self, String> {
        // Exact parsing throughout: garbage ("100xyz") and overflowing
        // values are a 400, never a silent truncation or a downgrade to
        // an unbounded scan.
        let start_ns = match params.start.as_deref() {
            None => None,
            Some(raw) => Some(parse_time_micros("start", raw)?),
        };
        // `end` names a whole microsecond: its last nanosecond is the
        // inclusive bound, so a span later in it is not dropped (#288).
        let end_ns = match params.end.as_deref() {
            None => None,
            Some(raw) => Some(parse_time_micros("end", raw)?.saturating_add(999)),
        };
        let limit = match params.limit.as_deref() {
            None => DEFAULT_LIMIT,
            Some(raw) => parse_exact_integer("limit", raw)?,
        };
        if !(0..=MAX_SEARCH_LIMIT).contains(&limit) {
            return Err(format!("limit must be between 0 and {MAX_SEARCH_LIMIT}"));
        }
        let min_duration_ns = params
            .min_duration
            .as_deref()
            .map(parse_duration)
            .transpose()?;
        let max_duration_ns = params
            .max_duration
            .as_deref()
            .map(parse_duration)
            .transpose()?;
        Ok(Self::Search(SearchQuery {
            service: params.service,
            operation: params.operation,
            start_ns,
            end_ns,
            limit,
            min_duration_ns,
            max_duration_ns,
        }))
    }

    pub(crate) fn kind(&self) -> ReadKind {
        match self {
            Self::Services => ReadKind::Services,
            Self::Operations { .. } => ReadKind::Operations,
            Self::Trace { .. } | Self::DashboardTrace { .. } => ReadKind::Trace,
            Self::Search(_) | Self::DashboardSearch(_) => ReadKind::Search,
        }
    }

    pub(crate) fn dashboard_search(params: DashboardSearchParams) -> Result<Self, String> {
        let parse_exact = |field: &str, value: Option<&str>, default: i64| {
            value.map_or(Ok(default), |value| {
                value
                    .parse::<i64>()
                    .map_err(|_| format!("invalid dashboard {field} {value:?}"))
            })
        };
        let limit = parse_exact("limit", params.limit.as_deref(), DEFAULT_LIMIT)?;
        let offset = parse_exact("offset", params.offset.as_deref(), 0)?;
        if !(1..=100).contains(&limit) {
            return Err("dashboard limit must be between 1 and 100".into());
        }
        if offset < 0 {
            return Err("dashboard offset must be non-negative".into());
        }
        let descending = match params.order.as_deref().unwrap_or("desc") {
            "desc" => true,
            "asc" => false,
            value => return Err(format!("invalid dashboard order {value:?}")),
        };
        let kind = nonempty(params.kind);
        if kind.as_deref().is_some_and(|value| {
            !matches!(
                value,
                "internal" | "server" | "client" | "producer" | "consumer"
            )
        }) {
            return Err("invalid dashboard span kind".into());
        }
        let status = nonempty(params.status);
        if status
            .as_deref()
            .is_some_and(|value| !matches!(value, "unset" | "ok" | "error"))
        {
            return Err("invalid dashboard span status".into());
        }
        let since_ns = optional_exact_integer("since", params.since.as_deref())?;
        let until_ns = optional_exact_integer("until", params.until.as_deref())?;
        Ok(Self::DashboardSearch(DashboardSearchQuery {
            name: nonempty(params.name),
            service: nonempty(params.service),
            kind,
            status,
            since_ns,
            until_ns,
            limit,
            offset,
            descending,
        }))
    }
}

/// The read error for a response past `max_response_bytes`: the read stops
/// as soon as that is certain, instead of building the whole response first
/// (#269).
pub(crate) const RESPONSE_TOO_LARGE: &str = "response exceeds max_response_bytes";

/// The stored span columns a Jaeger span renders, each at least as large in
/// the response as in storage: ids, name, attributes, status description and
/// events. Resources are merged into the trace's processes, so they are not
/// charged per span.
const JAEGER_CHARGED_COLUMNS: &[usize] = &[0, 1, 2, 3, 9, 10, 11];

/// Every stored span column, as the dashboard renders them all.
const DASHBOARD_CHARGED_COLUMNS: &[usize] =
    &[0, 1, 2, 3, 4, 5, 6, 9, 10, 11, 12, 13, 14, 15, 20, 21];

/// Stops a read once its response certainly passes the byte cap: rows are
/// charged their stored bytes, a lower bound on what they render to (#269).
struct ResponseBudget {
    max_bytes: usize,
    charged: Cell<usize>,
}

impl ResponseBudget {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            charged: Cell::new(0),
        }
    }

    fn charge(&self, row: &rusqlite::Row<'_>, columns: &[usize]) -> Result<(), String> {
        let bytes = columns
            .iter()
            .map(|&index| match row.get_ref(index) {
                Ok(ValueRef::Text(bytes) | ValueRef::Blob(bytes)) => bytes.len(),
                _ => 0,
            })
            .sum::<usize>();
        let charged = self.charged.get().saturating_add(bytes);
        self.charged.set(charged);
        if charged > self.max_bytes {
            Err(RESPONSE_TOO_LARGE.into())
        } else {
            Ok(())
        }
    }
}

/// A JSON response written item by item, so each rendered item is dropped
/// as soon as it is encoded, and the cap is enforced as it grows (#269).
struct ResponseWriter {
    body: Vec<u8>,
    max_bytes: usize,
    empty: bool,
}

impl ResponseWriter {
    /// `prefix` opens the response through the items' array, e.g.
    /// `{"data":[`. Its keys must sort first, as `json!` sorts them.
    fn new(prefix: &str, max_bytes: usize) -> Self {
        Self {
            body: prefix.as_bytes().to_vec(),
            max_bytes,
            empty: true,
        }
    }

    fn push(&mut self, item: &impl serde::Serialize) -> Result<(), String> {
        if !self.empty {
            self.body.push(b',');
        }
        self.empty = false;
        serde_json::to_writer(&mut self.body, item)
            .map_err(|error| format!("encode response item: {error}"))?;
        self.check()
    }

    /// `suffix` closes the array and the response.
    fn finish(mut self, suffix: &str) -> Result<Vec<u8>, String> {
        self.body.extend_from_slice(suffix.as_bytes());
        self.check()?;
        Ok(self.body)
    }

    fn check(&self) -> Result<(), String> {
        if self.body.len() > self.max_bytes {
            Err(RESPONSE_TOO_LARGE.into())
        } else {
            Ok(())
        }
    }
}

pub(crate) fn execute(
    conn: &Connection,
    request: ReadRequest,
    cancelled: &AtomicBool,
    max_bytes: usize,
) -> Result<ReadOutput, String> {
    check_cancelled(cancelled)?;
    let budget = ResponseBudget::new(max_bytes);
    match request {
        ReadRequest::Services => string_list(
            conn,
            "SELECT value FROM timeless_trace_services('traces') ORDER BY value",
            [],
            cancelled,
        ),
        ReadRequest::Operations { service } => string_list(
            conn,
            "SELECT value FROM timeless_trace_operations('traces', ?1) ORDER BY value",
            [service],
            cancelled,
        ),
        ReadRequest::Trace { trace_id } => {
            let spans = query_spans(
                conn,
                "SELECT trace_id,span_id,parent_span_id,name,service,kind,status,start_ts,\
                        duration_ns,attributes,status_description,events,resource,instrumentation_scope,links,trace_state,trace_flags,dropped_attributes_count,dropped_events_count,dropped_links_count,resource_schema_url,scope_schema_url,resource_dropped_attributes_count,scope_dropped_attributes_count \
                   FROM traces WHERE trace_id=?1 ORDER BY start_ts,span_id",
                vec![SqlValue::Text(trace_id.clone())],
                cancelled,
                &budget,
                JAEGER_CHARGED_COLUMNS,
            )?;
            let mut writer = ResponseWriter::new(r#"{"data":["#, max_bytes);
            writer.push(&jaeger_trace(&trace_id, &spans, cancelled)?)?;
            let body = writer.finish(&envelope_suffix(1))?;
            // Rows are spans, as on the native and dashboard reads: one
            // trace is not one row for `max_query_rows` (#286).
            Ok(ReadOutput {
                body,
                traces: 1,
                spans: spans.len() as u64,
                rows: spans.len() as u64,
            })
        }
        ReadRequest::Search(search) => execute_search(conn, &search, cancelled, &budget),
        ReadRequest::DashboardTrace { trace_id } => {
            let spans = query_spans(
                conn,
                "SELECT trace_id,span_id,parent_span_id,name,service,kind,status,start_ts,\
                        duration_ns,attributes,status_description,events,resource,instrumentation_scope,links,trace_state,trace_flags,dropped_attributes_count,dropped_events_count,dropped_links_count,resource_schema_url,scope_schema_url,resource_dropped_attributes_count,scope_dropped_attributes_count \
                   FROM traces WHERE trace_id=?1 ORDER BY start_ts,span_id",
                vec![SqlValue::Text(trace_id)],
                cancelled,
                &budget,
                DASHBOARD_CHARGED_COLUMNS,
            )?;
            dashboard_trace_envelope(spans, max_bytes)
        }
        ReadRequest::DashboardSearch(search) => {
            execute_dashboard_search(conn, &search, cancelled, &budget)
        }
    }
}

fn string_list<I>(
    conn: &Connection,
    sql: &str,
    params: I,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String>
where
    I: rusqlite::Params,
{
    let mut statement = conn
        .prepare(sql)
        .map_err(|error| format!("prepare Jaeger discovery query: {error}"))?;
    let mut rows = statement
        .query(params)
        .map_err(|error| format!("execute Jaeger discovery query: {error}"))?;
    let mut values = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("read Jaeger discovery row: {error}"))?
    {
        check_cancelled(cancelled)?;
        values.push(
            row.get::<_, String>(0)
                .map_err(|error| format!("decode Jaeger discovery row: {error}"))?,
        );
    }
    let total = values.len() as u64;
    envelope(values, total, 0, 0)
}

fn execute_search(
    conn: &Connection,
    search: &SearchQuery,
    cancelled: &AtomicBool,
    budget: &ResponseBudget,
) -> Result<ReadOutput, String> {
    let mut sql = String::from(
        "SELECT trace_id,span_id,parent_span_id,name,service,kind,status,start_ts,\
                duration_ns,attributes,status_description,events,resource,instrumentation_scope,links,trace_state,trace_flags,dropped_attributes_count,dropped_events_count,dropped_links_count,resource_schema_url,scope_schema_url,resource_dropped_attributes_count,scope_dropped_attributes_count \
           FROM traces",
    );
    let mut values = Vec::new();
    {
        let mut add = |clause: &str, value: SqlValue| {
            sql.push_str(if values.is_empty() {
                " WHERE "
            } else {
                " AND "
            });
            sql.push_str(clause);
            values.push(value);
        };
        if let Some(value) = &search.service {
            add("service=?", SqlValue::Text(value.clone()));
        }
        if let Some(value) = &search.operation {
            add("name=?", SqlValue::Text(value.clone()));
        }
        if let Some(value) = search.start_ns {
            add("start_ts>=?", SqlValue::Integer(value));
        }
        if let Some(value) = search.end_ns {
            add("start_ts<=?", SqlValue::Integer(value));
        }
        if let Some(value) = search.min_duration_ns {
            add("duration_ns>=?", SqlValue::Integer(value));
        }
        if let Some(value) = search.max_duration_ns {
            add("duration_ns<=?", SqlValue::Integer(value));
        }
    }
    // Compatibility contract: newest spans first, then apply the span limit,
    // then group. This can return an incomplete trace and is intentionally
    // not relabeled as a Jaeger trace limit.
    sql.push_str(" ORDER BY start_ts DESC,span_id DESC LIMIT ?");
    values.push(SqlValue::Integer(search.limit));
    let spans = query_spans(
        conn,
        &sql,
        values,
        cancelled,
        budget,
        JAEGER_CHARGED_COLUMNS,
    )?;
    let mut grouped: BTreeMap<String, Vec<SpanRow>> = BTreeMap::new();
    for span in spans {
        check_cancelled(cancelled)?;
        grouped.entry(span.trace_id.clone()).or_default().push(span);
    }
    let span_count = grouped.values().map(Vec::len).sum::<usize>() as u64;
    let trace_count = grouped.len() as u64;
    // Each trace is rendered, encoded and dropped in turn, with its rows.
    let mut writer = ResponseWriter::new(r#"{"data":["#, budget.max_bytes);
    for (trace_id, mut spans) in grouped {
        spans.sort_by(|a, b| (a.start_ts, &a.span_id).cmp(&(b.start_ts, &b.span_id)));
        writer.push(&jaeger_trace(&trace_id, &spans, cancelled)?)?;
    }
    Ok(ReadOutput {
        body: writer.finish(&envelope_suffix(trace_count))?,
        traces: trace_count,
        spans: span_count,
        rows: span_count,
    })
}

/// Closes a `{"data":[` Jaeger envelope: the keys after `data`, sorted as
/// `json!` sorts them.
fn envelope_suffix(total: u64) -> String {
    format!(r#"],"errors":null,"limit":0,"offset":0,"total":{total}}}"#)
}

fn execute_dashboard_search(
    conn: &Connection,
    search: &DashboardSearchQuery,
    cancelled: &AtomicBool,
    budget: &ResponseBudget,
) -> Result<ReadOutput, String> {
    let mut sql = String::from(
        "SELECT trace_id,span_id,parent_span_id,name,service,kind,status,start_ts,\
                duration_ns,attributes,status_description,events,resource,instrumentation_scope,links,trace_state,trace_flags,dropped_attributes_count,dropped_events_count,dropped_links_count,resource_schema_url,scope_schema_url,resource_dropped_attributes_count,scope_dropped_attributes_count \
           FROM traces",
    );
    let mut values = Vec::new();
    {
        let mut add = |clause: &str, value: SqlValue| {
            sql.push_str(if values.is_empty() {
                " WHERE "
            } else {
                " AND "
            });
            sql.push_str(clause);
            values.push(value);
        };
        if let Some(value) = &search.service {
            add("service=?", SqlValue::Text(value.clone()));
        }
        if let Some(value) = &search.kind {
            add("kind=?", SqlValue::Text(value.clone()));
        }
        if let Some(value) = &search.status {
            add("status=?", SqlValue::Text(value.clone()));
        }
        if let Some(value) = search.since_ns {
            add("start_ts>=?", SqlValue::Integer(value));
        }
        if let Some(value) = search.until_ns {
            add("start_ts<=?", SqlValue::Integer(value));
        }
    }
    if search.descending {
        sql.push_str(" ORDER BY start_ts DESC,span_id DESC");
    } else {
        sql.push_str(" ORDER BY start_ts ASC,span_id ASC");
    }

    // The native product's name filter also searches string-valued span
    // attributes. JSON text LIKE would produce false positives, so keep this
    // predicate in a bounded host loop. The public vtab cursor streams blocks
    // and the loop stops after OFFSET + LIMIT + 1 exact matches.
    let needed = search.offset.saturating_add(search.limit).saturating_add(1);
    if search.name.is_none() {
        sql.push_str(" LIMIT ? OFFSET ?");
        values.push(SqlValue::Integer(search.limit.saturating_add(1)));
        values.push(SqlValue::Integer(search.offset));
    }
    let mut statement = conn
        .prepare(&sql)
        .map_err(|error| format!("prepare dashboard spans query: {error}"))?;
    let mut rows = statement
        .query(params_from_iter(values))
        .map_err(|error| format!("execute dashboard spans query: {error}"))?;
    let mut matched = Vec::new();
    let mut interner = TextInterner::default();
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("read dashboard span row: {error}"))?
    {
        check_cancelled(cancelled)?;
        let span = decode_span_row(row, &mut interner)?;
        let keep = match search.name.as_deref() {
            None => true,
            Some(pattern) => dashboard_name_matches(&span, pattern)?,
        };
        if keep {
            // Only kept rows are charged; a name-filtered scan may pass
            // over far more.
            budget.charge(row, DASHBOARD_CHARGED_COLUMNS)?;
            matched.push(span);
            if search.name.is_some() && matched.len() as i64 >= needed {
                break;
            }
        }
    }

    let (page, has_more) = if search.name.is_some() {
        let page = matched
            .into_iter()
            .skip(search.offset as usize)
            .collect::<Vec<_>>();
        let has_more = page.len() > search.limit as usize;
        (
            page.into_iter().take(search.limit as usize).collect(),
            has_more,
        )
    } else {
        let has_more = matched.len() > search.limit as usize;
        (
            matched.into_iter().take(search.limit as usize).collect(),
            has_more,
        )
    };
    dashboard_search_envelope(
        page,
        search.limit,
        search.offset,
        has_more,
        budget.max_bytes,
    )
}

#[derive(Clone)]
struct SpanRow {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    name: String,
    service: String,
    kind: String,
    status: String,
    start_ts: i64,
    duration_ns: i64,
    // The JSON columns stay stored text until a span is rendered (#269):
    // parsed maps cost several times their text. Resources and scopes are
    // shared by the spans of one group, so each distinct text is held once.
    attributes: String,
    status_description: String,
    events: String,
    resource: Arc<str>,
    instrumentation_scope: Arc<str>,
    links: String,
    trace_state: String,
    trace_flags: i64,
    dropped_attributes_count: i64,
    dropped_events_count: i64,
    dropped_links_count: i64,
    resource_schema_url: String,
    scope_schema_url: String,
    resource_dropped_attributes_count: i64,
    scope_dropped_attributes_count: i64,
}

fn query_spans(
    conn: &Connection,
    sql: &str,
    values: Vec<SqlValue>,
    cancelled: &AtomicBool,
    budget: &ResponseBudget,
    charged_columns: &[usize],
) -> Result<Vec<SpanRow>, String> {
    let mut statement = conn
        .prepare(sql)
        .map_err(|error| format!("prepare Jaeger spans query: {error}"))?;
    let mut rows = statement
        .query(params_from_iter(values))
        .map_err(|error| format!("execute Jaeger spans query: {error}"))?;
    let mut output = Vec::new();
    let mut interner = TextInterner::default();
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("read Jaeger span row: {error}"))?
    {
        check_cancelled(cancelled)?;
        budget.charge(row, charged_columns)?;
        output.push(decode_span_row(row, &mut interner)?);
    }
    Ok(output)
}

/// One copy of each distinct resource or scope text in a read.
#[derive(Default)]
struct TextInterner(HashSet<Arc<str>>);

impl TextInterner {
    fn intern(&mut self, text: &str) -> Arc<str> {
        if let Some(shared) = self.0.get(text) {
            return Arc::clone(shared);
        }
        let shared: Arc<str> = Arc::from(text);
        self.0.insert(Arc::clone(&shared));
        shared
    }
}

fn decode_span_row(
    row: &rusqlite::Row<'_>,
    interner: &mut TextInterner,
) -> Result<SpanRow, String> {
    macro_rules! column {
        ($index:expr) => {
            row.get($index)
                .map_err(|error| format!("decode traces span column {}: {error}", $index))?
        };
    }
    let attributes = column!(9);
    let events = column!(11);
    let resource: String = column!(12);
    let resource = interner.intern(&resource);
    let instrumentation_scope: String = column!(13);
    let instrumentation_scope = interner.intern(&instrumentation_scope);
    let links = column!(14);
    let parent_span_id: Option<Vec<u8>> = column!(2);
    let service: String = column!(4);
    Ok(SpanRow {
        trace_id: hex_blob(column!(0), 16, "trace_id")?,
        span_id: hex_blob(column!(1), 8, "span_id")?,
        parent_span_id: parent_span_id
            .map(|value| hex_bytes(&value, 8, "parent_span_id"))
            .transpose()?,
        name: column!(3),
        service: if service.is_empty() {
            "unknown".to_owned()
        } else {
            service
        },
        kind: column!(5),
        status: column!(6),
        start_ts: column!(7),
        duration_ns: column!(8),
        attributes,
        status_description: column!(10),
        events,
        resource,
        instrumentation_scope,
        links,
        trace_state: column!(15),
        trace_flags: column!(16),
        dropped_attributes_count: column!(17),
        dropped_events_count: column!(18),
        dropped_links_count: column!(19),
        resource_schema_url: column!(20),
        scope_schema_url: column!(21),
        resource_dropped_attributes_count: column!(22),
        scope_dropped_attributes_count: column!(23),
    })
}

/// A service's merged resource, and the resource text merged last.
type MergedResource = (Map<String, Value>, Option<Arc<str>>);

fn jaeger_trace(
    trace_id: &str,
    spans: &[SpanRow],
    cancelled: &AtomicBool,
) -> Result<Value, String> {
    // Each service's resources merge in span order, later keys winning. A
    // resource equal to the one merged last for its service changes nothing,
    // so the spans of one group parse it once.
    let mut service_resources: BTreeMap<String, MergedResource> = BTreeMap::new();
    for span in spans {
        check_cancelled(cancelled)?;
        let (resource, last) = service_resources.entry(span.service.clone()).or_default();
        if last.as_deref() != Some(&*span.resource) {
            resource.extend(json_object(&span.resource, "resource")?);
            *last = Some(Arc::clone(&span.resource));
        }
    }
    let service_resources = service_resources
        .into_iter()
        .map(|(service, (resource, _))| (service, resource));
    let mut process_ids = BTreeMap::new();
    let mut processes = Map::new();
    for (index, (service, resource)) in service_resources.into_iter().enumerate() {
        check_cancelled(cancelled)?;
        let id = format!("p{}", index + 1);
        process_ids.insert(service.clone(), id.clone());
        let tags = resource
            .into_iter()
            .filter(|(key, _)| key != "service.name")
            .map(|(key, value)| jaeger_tag(key, value))
            .collect::<Vec<_>>();
        processes.insert(id, json!({"serviceName": service, "tags": tags}));
    }
    let mut rendered = Vec::with_capacity(spans.len());
    for span in spans {
        check_cancelled(cancelled)?;
        let mut references = span
            .parent_span_id
            .as_ref()
            .map_or_else(Vec::new, |parent| {
                vec![json!({"refType":"CHILD_OF", "traceID":trace_id, "spanID":parent})]
            });
        for link in &json_array(&span.links, "links")? {
            let link = link
                .as_object()
                .ok_or_else(|| "stored link is not a JSON object".to_string())?;
            let link_trace_id = stored_link_id(link, "trace_id", 32)?;
            let link_span_id = stored_link_id(link, "span_id", 16)?;
            references.push(json!({
                "refType": "FOLLOWS_FROM",
                "traceID": link_trace_id,
                "spanID": link_span_id
            }));
        }
        let mut tags = vec![
            json!({"key":"span.kind", "type":"string", "value":span.kind}),
            json!({"key":"otel.status_code", "type":"string", "value":span.status.to_uppercase()}),
        ];
        if !span.status_description.is_empty() {
            tags.push(json!({"key":"otel.status_description", "type":"string", "value":span.status_description}));
        }
        tags.extend(
            json_object(&span.attributes, "attributes")?
                .into_iter()
                .map(|(key, value)| jaeger_tag(key, value)),
        );
        let logs = json_array(&span.events, "events")?
            .iter()
            .map(jaeger_log)
            .collect::<Result<Vec<_>, _>>()?;
        rendered.push(json!({
            "traceID": trace_id,
            "spanID": span.span_id,
            "operationName": span.name,
            "references": references,
            "startTime": span.start_ts / 1_000,
            "duration": span.duration_ns / 1_000,
            "tags": tags,
            "logs": logs,
            "processID": process_ids.get(&span.service).map(String::as_str).unwrap_or("p1"),
            "warnings": Value::Null
        }));
    }
    Ok(json!({
        "traceID": trace_id,
        "spans": rendered,
        "processes": processes,
        "warnings": Value::Null
    }))
}

fn stored_link_id<'a>(
    link: &'a Map<String, Value>,
    key: &str,
    length: usize,
) -> Result<&'a str, String> {
    let value = link
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("stored link {key} is not a string"))?;
    if value.len() != length || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!(
            "stored link {key} must be a {length}-character hexadecimal string"
        ));
    }
    Ok(value)
}

fn jaeger_log(event: &Value) -> Result<Value, String> {
    let event = event
        .as_object()
        .ok_or_else(|| "stored event is not a JSON object".to_string())?;
    let name = event.get("name").and_then(Value::as_str).unwrap_or("");
    let timestamp = event.get("timestamp").and_then(Value::as_i64).unwrap_or(0) / 1_000;
    let mut fields = vec![json!({"key":"event", "type":"string", "value":name})];
    if let Some(attributes) = event.get("attributes").and_then(Value::as_object) {
        fields.extend(
            attributes
                .clone()
                .into_iter()
                .map(|(key, value)| jaeger_tag(key, value)),
        );
    }
    Ok(json!({"timestamp":timestamp, "fields":fields}))
}

fn jaeger_tag(key: String, value: Value) -> Value {
    match value {
        Value::String(value) => json!({"key":key, "type":"string", "value":value}),
        Value::Bool(value) => json!({"key":key, "type":"bool", "value":value}),
        Value::Number(value) if value.is_i64() || value.is_u64() => {
            json!({"key":key, "type":"int64", "value":value})
        }
        Value::Number(value) => json!({"key":key, "type":"float64", "value":value}),
        value => json!({"key":key, "type":"string", "value":value.to_string()}),
    }
}

fn dashboard_trace_envelope(spans: Vec<SpanRow>, max_bytes: usize) -> Result<ReadOutput, String> {
    let span_count = spans.len() as u64;
    let traces = u64::from(!spans.is_empty());
    let mut writer = ResponseWriter::new(r#"{"spans":["#, max_bytes);
    for span in spans {
        writer.push(&dashboard_span(span)?)?;
    }
    let body = writer.finish("]}")?;
    Ok(ReadOutput {
        body,
        traces,
        spans: span_count,
        rows: span_count,
    })
}

fn dashboard_search_envelope(
    spans: Vec<SpanRow>,
    limit: i64,
    offset: i64,
    has_more: bool,
    max_bytes: usize,
) -> Result<ReadOutput, String> {
    let span_count = spans.len() as u64;
    let trace_count = spans
        .iter()
        .map(|span| span.trace_id.as_str())
        .collect::<BTreeSet<_>>()
        .len() as u64;
    let total = offset
        .saturating_add(spans.len() as i64)
        .saturating_add(i64::from(has_more));
    // `entries` sorts first; the other keys follow in `json!`'s order.
    let mut writer = ResponseWriter::new(r#"{"entries":["#, max_bytes);
    for span in spans {
        writer.push(&dashboard_span(span)?)?;
    }
    let body = writer.finish(&format!(
        r#"],"has_more":{has_more},"limit":{limit},"offset":{offset},"total":{total}}}"#
    ))?;
    Ok(ReadOutput {
        body,
        traces: trace_count,
        spans: span_count,
        rows: span_count,
    })
}

fn dashboard_span(span: SpanRow) -> Result<Value, String> {
    let end_time = span
        .start_ts
        .checked_add(span.duration_ns)
        .ok_or_else(|| "stored span end timestamp overflows i64".to_string())?;
    let status_message = if span.status_description.is_empty() {
        Value::Null
    } else {
        Value::String(span.status_description)
    };
    Ok(json!({
        "trace_id": span.trace_id,
        "span_id": span.span_id,
        "parent_span_id": span.parent_span_id,
        "name": span.name,
        "kind": span.kind,
        "start_time": span.start_ts,
        "end_time": end_time,
        "duration_ns": span.duration_ns,
        "status": span.status,
        "status_message": status_message,
        "attributes": json_object(&span.attributes, "attributes")?,
        "events": json_array(&span.events, "events")?,
        "resource": json_object(&span.resource, "resource")?,
        "instrumentation_scope": json_object(&span.instrumentation_scope, "instrumentation_scope")?,
        "links": json_array(&span.links, "links")?,
        "trace_state": span.trace_state,
        "trace_flags": span.trace_flags,
        "dropped_attributes_count": span.dropped_attributes_count,
        "dropped_events_count": span.dropped_events_count,
        "dropped_links_count": span.dropped_links_count,
        "resource_schema_url": span.resource_schema_url,
        "scope_schema_url": span.scope_schema_url,
        "resource_dropped_attributes_count": span.resource_dropped_attributes_count,
        "scope_dropped_attributes_count": span.scope_dropped_attributes_count
    }))
}

fn dashboard_name_matches(span: &SpanRow, pattern: &str) -> Result<bool, String> {
    let pattern = pattern.to_lowercase();
    if span.name.to_lowercase().contains(&pattern) {
        return Ok(true);
    }
    Ok(json_object(&span.attributes, "attributes")?
        .values()
        .any(|value| {
            value
                .as_str()
                .is_some_and(|value| value.to_lowercase().contains(&pattern))
        }))
}

fn envelope(
    data: impl serde::Serialize,
    total: u64,
    traces: u64,
    spans: u64,
) -> Result<ReadOutput, String> {
    let body = serde_json::to_vec(&json!({
        "data": data,
        "errors": Value::Null,
        "limit": 0,
        "offset": 0,
        "total": total
    }))
    .map_err(|error| format!("encode Jaeger response: {error}"))?;
    Ok(ReadOutput {
        body,
        traces,
        spans,
        rows: total,
    })
}

/// A Jaeger duration in nanoseconds: Go `time.ParseDuration` syntax, as
/// Grafana and the Jaeger UI send it (`1.5ms`, `1m30s`, `250us`, `1µs`), or
/// a bare integer of nanoseconds. Negative durations are refused (#289).
fn parse_duration(value: &str) -> Result<i64, String> {
    let invalid = || format!("invalid Jaeger duration {value:?}");
    if value.starts_with('-') {
        return Err(format!("Jaeger duration {value:?} must not be negative"));
    }
    let text = value.strip_prefix('+').unwrap_or(value);
    if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
        return text.parse::<i64>().map_err(|_| invalid());
    }
    const UNITS: [(&str, i128); 8] = [
        ("ns", 1),
        ("us", 1_000),
        ("\u{b5}s", 1_000),
        ("\u{3bc}s", 1_000),
        ("ms", 1_000_000),
        ("s", 1_000_000_000),
        ("m", 60_000_000_000),
        ("h", 3_600_000_000_000),
    ];
    let mut rest = text;
    let mut total: i128 = 0;
    if rest.is_empty() {
        return Err(invalid());
    }
    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let (number, after) = rest.split_at(digits);
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty() && fraction.is_empty() || fraction.contains('.') {
            return Err(invalid());
        }
        let unit_end = after
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(after.len());
        let (unit, tail) = after.split_at(unit_end);
        let scale = UNITS
            .iter()
            .find(|(name, _)| *name == unit)
            .map(|(_, scale)| *scale)
            .ok_or_else(invalid)?;
        let whole: i128 = if whole.is_empty() {
            0
        } else {
            whole.parse().map_err(|_| invalid())?
        };
        // Fractions truncate to whole nanoseconds, as Go's parser does.
        let mut fractional: i128 = 0;
        let mut divisor: i128 = 1;
        for digit in fraction.bytes().take(18) {
            fractional = fractional * 10 + i128::from(digit - b'0');
            divisor *= 10;
        }
        total = whole
            .checked_mul(scale)
            .and_then(|nanos| nanos.checked_add(fractional * scale / divisor))
            .and_then(|nanos| total.checked_add(nanos))
            .filter(|nanos| *nanos <= i128::from(i64::MAX))
            .ok_or_else(invalid)?;
        rest = tail;
    }
    Ok(total as i64)
}

/// Strict integer parse: no prefixes, no trailing garbage, no silent
/// truncation. Anything else is a 400 from the caller.
fn parse_exact_integer(field: &str, value: &str) -> Result<i64, String> {
    value
        .parse::<i64>()
        .map_err(|_| format!("invalid Jaeger {field} {value:?}"))
}

/// Jaeger timestamps arrive as epoch microseconds; storage speaks
/// nanoseconds. Overflow past i64 ns is a 400, never an unbounded scan.
fn parse_time_micros(field: &str, value: &str) -> Result<i64, String> {
    parse_exact_integer(field, value).and_then(|micros| {
        micros
            .checked_mul(1_000)
            .ok_or_else(|| format!("invalid Jaeger {field} {value:?}"))
    })
}

fn optional_exact_integer(field: &str, value: Option<&str>) -> Result<Option<i64>, String> {
    value
        .map(|value| {
            value
                .parse::<i64>()
                .map_err(|_| format!("invalid dashboard {field} {value:?}"))
        })
        .transpose()
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

fn json_object(text: &str, field: &str) -> Result<Map<String, Value>, String> {
    serde_json::from_str::<Value>(text)
        .map_err(|error| format!("decode stored {field}: {error}"))?
        .as_object()
        .cloned()
        .ok_or_else(|| format!("stored {field} is not a JSON object"))
}

fn json_array(text: &str, field: &str) -> Result<Vec<Value>, String> {
    serde_json::from_str::<Value>(text)
        .map_err(|error| format!("decode stored {field}: {error}"))?
        .as_array()
        .cloned()
        .ok_or_else(|| format!("stored {field} is not a JSON array"))
}

fn hex_blob(value: Vec<u8>, width: usize, field: &str) -> Result<String, String> {
    hex_bytes(&value, width, field)
}

fn hex_bytes(value: &[u8], width: usize, field: &str) -> Result<String, String> {
    if value.len() != width {
        return Err(format!(
            "stored {field} has {} bytes, expected {width}",
            value.len()
        ));
    }
    let mut out = String::with_capacity(width * 2);
    for byte in value {
        use std::fmt::Write;
        write!(&mut out, "{byte:02x}").expect("writing to String cannot fail");
    }
    Ok(out)
}

fn check_cancelled(cancelled: &AtomicBool) -> Result<(), String> {
    if cancelled.load(Ordering::Acquire) {
        Err("query cancelled".into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The streamed envelopes are byte for byte what `json!` built before
    /// #269, keys in the same order.
    #[test]
    fn streamed_envelopes_match_the_json_macro() {
        let items = [json!({"b": 1, "a": "x"}), json!({"c": [1, 2]})];
        let streamed = |prefix: &str, suffix: &str| {
            let mut writer = ResponseWriter::new(prefix, usize::MAX);
            for item in &items {
                writer.push(item).unwrap();
            }
            writer.finish(suffix).unwrap()
        };
        assert_eq!(
            streamed(r#"{"data":["#, &envelope_suffix(7)),
            serde_json::to_vec(&json!({
                "data": items, "errors": Value::Null, "limit": 0, "offset": 0, "total": 7
            }))
            .unwrap()
        );
        assert_eq!(
            streamed(
                r#"{"entries":["#,
                r#"],"has_more":true,"limit":2,"offset":5,"total":8}"#
            ),
            serde_json::to_vec(&json!({
                "entries": items, "total": 8, "limit": 2, "offset": 5, "has_more": true
            }))
            .unwrap()
        );
        let mut empty = ResponseWriter::new(r#"{"spans":["#, usize::MAX);
        assert!(empty.check().is_ok());
        empty.empty = true;
        assert_eq!(
            empty.finish("]}").unwrap(),
            serde_json::to_vec(&json!({"spans": []})).unwrap()
        );
        let mut small = ResponseWriter::new("[", 10);
        assert_eq!(small.push(&items[0]).unwrap_err(), RESPONSE_TOO_LARGE);
    }

    #[test]
    fn established_duration_and_integer_rules_are_pinned() {
        assert_eq!(parse_duration("100us").unwrap(), 100_000);
        assert_eq!(parse_duration("2ms").unwrap(), 2_000_000);
        assert_eq!(parse_duration("3s").unwrap(), 3_000_000_000);
        assert_eq!(parse_duration("42").unwrap(), 42);
        // Strict since the search-bound hardening (issue #47): trailing
        // garbage used to parse as a prefix ("17junk" → 17) and overflow
        // silently downgraded to an unbounded scan. Both are 400s now.
        assert!(parse_exact_integer("limit", "17junk").is_err());
        assert!(parse_time_micros("start", "17junk").is_err());
        assert!(parse_time_micros("start", "9223372036854775807").is_err());
        assert!(parse_duration("oops").is_err());
        assert!(parse_duration("10junkms").is_err());
        // Go duration syntax, as Grafana and the Jaeger UI send it (#289).
        for (text, nanos) in [
            ("1.5ms", 1_500_000),
            ("1m", 60_000_000_000),
            ("1h", 3_600_000_000_000),
            ("1000ns", 1_000),
            ("1\u{b5}s", 1_000),
            ("1\u{3bc}s", 1_000),
            ("1m30s", 90_000_000_000),
            (".5s", 500_000_000),
            ("+2s", 2_000_000_000),
            ("0", 0),
        ] {
            assert_eq!(parse_duration(text).unwrap(), nanos, "{text}");
        }
        for text in ["-5s", "", "1.2.3s", "s", "1x", "3000000h", ".", "1.5"] {
            let error = parse_duration(text).unwrap_err();
            assert!(error.contains(&format!("{text:?}")), "{text}: {error}");
        }
    }

    #[test]
    fn search_rejects_garbage_and_absurd_limits() {
        let base = SearchParams {
            service: None,
            operation: None,
            start: None,
            end: None,
            limit: None,
            min_duration: None,
            max_duration: None,
        };
        // Default limit when absent.
        assert!(ReadRequest::search(base.clone()).is_ok());
        // `end` covers its whole microsecond; `start` begins at its first
        // nanosecond (#288).
        let bounds = |start: &str, end: &str| match ReadRequest::search(SearchParams {
            start: Some(start.into()),
            end: Some(end.into()),
            ..base.clone()
        }) {
            Ok(ReadRequest::Search(search)) => (search.start_ns, search.end_ns),
            _ => panic!("valid bounds"),
        };
        assert_eq!(bounds("5", "5"), (Some(5_000), Some(5_999)));
        assert_eq!(bounds("-1", "-1"), (Some(-1_000), Some(-1)));
        for limit in ["100xyz", "-1", "1000001", "9223372036854775807"] {
            let params = SearchParams {
                limit: Some(limit.into()),
                ..base.clone()
            };
            assert!(
                ReadRequest::search(params).is_err(),
                "limit {limit:?} must be rejected"
            );
        }
        for bound in ["12x", ""] {
            for params in [
                SearchParams {
                    start: Some(bound.into()),
                    ..base.clone()
                },
                SearchParams {
                    end: Some(bound.into()),
                    ..base.clone()
                },
            ] {
                assert!(
                    ReadRequest::search(params).is_err(),
                    "bound {bound:?} must be rejected"
                );
            }
        }
    }
}
