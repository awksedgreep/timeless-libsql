use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{self, Write};
use std::mem::size_of;
use std::pin::Pin;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::rejection::{FormRejection, JsonRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Extension, Form, Query, State};
use axum::http::{header, Response, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use timeless_api_common::{
    build_info, native_error, native_internal_error, server_build_identity, BackupRequest,
    Exposition, PROMETHEUS_CONTENT_TYPE, RESULT_ROWS_HEADER,
};

use crate::logsql::{self, LogsqlError, LogsqlErrorKind, LogsqlOutput, LogsqlPlan};
use crate::pipeline::{self, PipelineLimits};
use crate::storage::{LogEntry, QuerySpec, TimestampUnit};
use crate::{LogsQueryLimits, Storage};

const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
const DEFAULT_FIELD_VALUES_LIMIT: usize = 1_000;

pub fn router(storage: Storage) -> Router {
    router_with_limits(storage, LogsQueryLimits::default())
}

pub fn router_with_limits(storage: Storage, limits: LogsQueryLimits) -> Router {
    limits
        .validate()
        .expect("LogsQL router limits must be valid");
    Router::new()
        .route("/live", get(liveness))
        .route("/ready", get(readiness))
        .route("/health", get(health))
        .route("/metrics", get(self_metrics))
        .route("/insert/jsonline", post(ingest))
        .route("/select/logsql/query", get(query_get).post(query_post))
        .route("/select/logsql/field_values", get(field_values))
        .route("/select/logsql/stats", get(stats))
        .route("/select/logsql/tail", get(tail_get).post(tail_post))
        .route("/api/v1/flush", post(flush))
        .route("/api/v1/backup", post(backup))
        .fallback(unsupported)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(Extension(limits))
        .with_state(storage)
}

async fn liveness() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({"status": "alive"})))
}

async fn readiness(State(storage): State<Storage>) -> impl IntoResponse {
    if !storage.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "not_ready", "reason": "shutting_down"})),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(json!({
            "status": "ready",
            "build": server_build_identity("logs")
        })),
    )
        .into_response()
}

async fn health(State(storage): State<Storage>) -> impl IntoResponse {
    if !storage.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "not_ready", "reason": "shutting_down"})),
        )
            .into_response();
    }
    match storage.stats().await {
        Ok(stats) => (
            StatusCode::OK,
            Json(json!({
                "status": "ok",
                "build": server_build_identity("logs"),
                "blocks": stats.total_blocks,
                "entries": stats.total_entries,
                "disk_size": stats.disk_size,
                "buffered_entries": stats.buffered_entries,
                "queued_batches": stats.queued_batches,
                "queued_entries": stats.queued_entries,
                "oldest_queued_ms": stats.oldest_queued_ms,
                "admitted_entries": stats.admitted_entries,
                "completed_entries": stats.completed_entries,
                "otel_traces_state": stats.otel_traces.state
            })),
        )
            .into_response(),
        Err(error) => server_error("stats_execution", error),
    }
}

/// Prometheus self-metrics: the `/health` operational stats in text
/// exposition format, on the plane's own port (the VictoriaMetrics-
/// family convention).
async fn self_metrics(State(storage): State<Storage>) -> impl IntoResponse {
    if !storage.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "# timeless-logs-api: shutting_down\n",
        )
            .into_response();
    }
    match storage.stats().await {
        Ok(stats) => {
            let mut x = Exposition::new();
            build_info(&mut x, "logs");
            x.counter(
                "timeless_logs_admitted_entries_total",
                "Log entries admitted into the write path.",
                stats.admitted_entries,
            );
            x.counter(
                "timeless_logs_completed_entries_total",
                "Log entries durably written.",
                stats.completed_entries,
            );
            x.counter(
                "timeless_logs_admitted_batches_total",
                "Batches admitted into the write path.",
                stats.admitted_batches,
            );
            x.counter(
                "timeless_logs_completed_batches_total",
                "Batches durably written.",
                stats.completed_batches,
            );
            x.counter(
                "timeless_logs_tail_entries_sent_total",
                "Entries delivered to live-tail subscribers.",
                stats.tail_entries_sent,
            );
            x.counter(
                "timeless_logs_tail_entries_dropped_total",
                "Entries dropped for slow live-tail subscribers.",
                stats.tail_entries_dropped,
            );
            x.counter(
                "timeless_logs_compression_input_bytes_total",
                "Block payload bytes fed into first-pass compression; \
                 lifetime counter persisted in the database, survives \
                 restarts.",
                stats.compression_input_bytes_total,
            );
            x.counter(
                "timeless_logs_compression_output_bytes_total",
                "Compressed block bytes produced, net of optimize merge \
                 savings; lifetime counter persisted in the database, \
                 survives restarts.",
                stats.compression_output_bytes_total,
            );
            x.counter(
                "timeless_logs_raw_ingested_bytes_total",
                "Raw ingested bytes: logical row bytes (timestamp, level, \
                 message, metadata) counted once when entries become \
                 durable, from the engine's persisted ingest_raw_bytes_total; \
                 monotonic under optimize and prune, survives restarts; \
                 buffered entries are not yet counted.",
                stats.raw_ingested_bytes_total,
            );
            x.gauge(
                "timeless_logs_entries",
                "Log entries resident in storage.",
                stats.total_entries,
            );
            x.gauge(
                "timeless_logs_blocks",
                "Storage blocks (raw plus compressed).",
                stats.total_blocks,
            );
            x.gauge(
                "timeless_logs_raw_blocks",
                "Blocks awaiting compression.",
                stats.raw_blocks,
            );
            x.gauge(
                "timeless_logs_raw_bytes",
                "Bytes in blocks awaiting compression.",
                stats.raw_bytes,
            );
            x.gauge(
                "timeless_logs_compressed_blocks",
                "Compressed storage blocks.",
                stats.compressed_blocks,
            );
            x.gauge(
                "timeless_logs_compressed_bytes",
                "Bytes in compressed storage blocks.",
                stats.compressed_bytes,
            );
            x.gauge(
                "timeless_logs_disk_size_bytes",
                "SQLite page bytes of the whole database (page count times \
                 page size); never part of a compression ratio.",
                stats.disk_size,
            );
            x.gauge(
                "timeless_logs_index_size_bytes",
                "Term index bytes on disk.",
                stats.index_size,
            );
            x.gauge(
                "timeless_logs_storage_bytes",
                "Data block payload bytes on disk; the only stored side of \
                 a compression ratio (excludes indexes, WAL, and freelist).",
                stats.total_bytes,
            );
            x.gauge(
                "timeless_logs_index_bytes",
                "Term index bytes on disk, reported beside compression \
                 series, never inside them.",
                stats.index_size,
            );
            x.gauge(
                "timeless_logs_buffered_entries",
                "Entries buffered in memory ahead of flush.",
                stats.buffered_entries,
            );
            x.gauge(
                "timeless_logs_queued_batches",
                "Batches waiting in the write queue.",
                stats.queued_batches,
            );
            x.gauge(
                "timeless_logs_queued_entries",
                "Entries waiting in the write queue.",
                stats.queued_entries,
            );
            x.gauge(
                "timeless_logs_oldest_queued_ms",
                "Age of the oldest queued batch in milliseconds.",
                stats.oldest_queued_ms,
            );
            x.gauge(
                "timeless_logs_tail_active_subscribers",
                "Live-tail subscribers currently connected.",
                stats.tail_active_subscribers,
            );
            x.gauge(
                "timeless_logs_database_file_bytes",
                "Main SQLite database file size.",
                stats.database_file_bytes.min(i64::MAX as u64) as i64,
            );
            x.gauge(
                "timeless_logs_wal_bytes",
                "SQLite write-ahead log size.",
                stats.database_wal_bytes.min(i64::MAX as u64) as i64,
            );
            x.gauge(
                "timeless_logs_freelist_bytes",
                "Reusable free pages inside the database file.",
                stats.freelist_bytes,
            );
            timeless_api_common::otel::expose_health(&mut x, "logs", &stats.otel_traces);
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
                x.finish(),
            )
                .into_response()
        }
        Err(error) => compatibility_server_error(error),
    }
}

#[derive(Deserialize, Default)]
struct IngestParams {
    #[serde(rename = "_msg_field")]
    message_field: Option<String>,
    #[serde(rename = "_time_field")]
    time_field: Option<String>,
}

async fn ingest(
    State(storage): State<Storage>,
    Query(params): Query<IngestParams>,
    body: String,
) -> impl IntoResponse {
    let message_field = params.message_field.as_deref().unwrap_or("_msg");
    let time_field = params.time_field.as_deref().unwrap_or("_time");
    // Parse and admit at most INGEST_CHUNK_ENTRIES at a time, each through
    // the queue gate, before parsing more: parsing a whole 10 MiB body of
    // tiny lines first held millions of entries at once (~3 GB) and was
    // charged to the gate as no more than the body (#223).
    let mut lines = body.lines().filter(|line| !line.trim().is_empty());
    let mut parse_time = Duration::ZERO;
    let mut errors = 0usize;
    let mut admitted = Ok(0usize);
    loop {
        let parse_started = Instant::now();
        let (entries, chunk_errors) = parse_ndjson_lines(
            &mut lines,
            message_field,
            time_field,
            storage.timestamp_unit(),
            INGEST_CHUNK_ENTRIES,
        );
        parse_time += parse_started.elapsed();
        errors += chunk_errors;
        let full = entries.len() == INGEST_CHUNK_ENTRIES;
        if !entries.is_empty() {
            match storage.ingest(entries).await {
                Ok(count) => admitted = admitted.map(|total| total + count),
                Err(error) => {
                    admitted = Err(error);
                    break;
                }
            }
        }
        if !full {
            break;
        }
    }
    storage.record_parse(parse_time);
    match admitted {
        Ok(_count) if errors == 0 => StatusCode::NO_CONTENT.into_response(),
        Ok(count) => (
            StatusCode::OK,
            Json(json!({"entries": count, "errors": errors})),
        )
            .into_response(),
        Err(error) => compatibility_server_error(error),
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct GetQuery {
    level: Option<String>,
    message: Option<String>,
    service: Option<String>,
    host: Option<String>,
    path: Option<String>,
    status: Option<String>,
    start: Option<String>,
    end: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
    order: Option<String>,
}

async fn query_get(
    State(storage): State<Storage>,
    Extension(limits): Extension<LogsQueryLimits>,
    uri: axum::http::Uri,
) -> Response<Body> {
    // A `query` parameter is LogsQL, as VictoriaLogs serves it by GET; any
    // other request is the native field API.
    let Query(query) = match Query::<GetQuery>::try_from_uri(&uri) {
        Ok(query) => query,
        Err(_) => {
            return match Query::<LogsqlQueryForm>::try_from_uri(&uri) {
                Ok(Query(form)) if form.query.is_some() => {
                    logsql_query(storage, limits, form).await.into_response()
                }
                _ => client_error("unsupported_query_parameters"),
            };
        }
    };
    let limit_explicit = query.limit.is_some();
    let mut spec = match get_query_spec(query, storage.timestamp_unit()) {
        Ok(spec) => spec,
        Err(parameter) => return invalid_query_parameter(parameter),
    };
    if let Err((reason, limit)) = apply_query_limits(&mut spec, limit_explicit, limits) {
        return query_limit_error(reason, limit);
    }
    query_response(&storage, spec, 0, limits, limits.deadline).await
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct FieldValuesQuery {
    field: String,
    level: Option<String>,
    message: Option<String>,
    service: Option<String>,
    host: Option<String>,
    path: Option<String>,
    status: Option<String>,
    start: Option<String>,
    end: Option<String>,
    limit: Option<usize>,
}

async fn field_values(
    State(storage): State<Storage>,
    Extension(limits): Extension<LogsQueryLimits>,
    query: Result<Query<FieldValuesQuery>, QueryRejection>,
) -> Response<Body> {
    let Query(query) = match query {
        Ok(query) => query,
        Err(_) => return client_error("unsupported_query_parameters"),
    };
    if !matches!(query.field.as_str(), "service" | "host" | "path" | "status") {
        return client_error("unsupported_log_field").into_response();
    }
    let limit = match field_values_limit(query.limit, limits.max_result_rows) {
        Ok(limit) => limit,
        Err((reason, limit)) => return query_limit_error(reason, limit),
    };
    let ts_min = match optional_query_time(query.start.as_deref(), storage.timestamp_unit()) {
        Ok(value) => value,
        Err(()) => return invalid_query_parameter("start"),
    };
    let ts_max = match optional_query_time(query.end.as_deref(), storage.timestamp_unit()) {
        Ok(value) => value,
        Err(()) => return invalid_query_parameter("end"),
    };
    let spec = QuerySpec {
        level: query.level,
        service: query.service,
        metadata_eq: metadata_filters(query.host, query.path, query.status),
        metadata_exact: Vec::new(),
        message: query.message,
        message_phrase: None,
        predicate: None,
        ts_min,
        ts_max,
        limit,
        max_work_rows: limits.max_work_rows,
        ..QuerySpec::default()
    };
    match tokio::time::timeout(
        limits.deadline,
        storage.field_values(spec, query.field, limit),
    )
    .await
    {
        Err(_) => timeout_error(limits.deadline),
        Ok(Err(error)) => query_execution_error(error),
        Ok(Ok(values)) => {
            let row_count = values.len();
            match bounded_json(&json!({"values": values}), limits.max_response_bytes) {
                Ok(body) => {
                    storage.record_query_response_bytes(body.len());
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(RESULT_ROWS_HEADER, row_count)
                        .body(Body::from(body))
                        .unwrap()
                }
                Err(BoundedJsonError::Limit) => {
                    query_limit_error("max_response_bytes", limits.max_response_bytes)
                }
                Err(BoundedJsonError::Encode(error)) => server_error("query_execution", error),
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryForm {
    query: Option<String>,
    /// Accepted as upstream accepts it; a live tail has no partial response.
    #[allow(dead_code)]
    allow_partial_response: Option<String>,
}

/// `/select/logsql/query` by GET or POST: the LogsQL text, plus the
/// VictoriaLogs request arguments that narrow it. `start`/`end` bound the
/// outer selection's time range and a positive `limit` caps what the query
/// returns, as a final `| limit` would.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogsqlQueryForm {
    query: Option<String>,
    allow_partial_response: Option<String>,
    start: Option<String>,
    end: Option<String>,
    limit: Option<String>,
}

// -- Live tail (VictoriaLogs-compatible /select/logsql/tail) ----------------
//
// One filter expression, no pipelines: the subscription's predicate is the
// COMPLETE parsed expression (parse_tail_filter), matched in-memory against
// every admitted entry by the storage tail hub. Query-backed lists resolve
// ONCE at subscribe time — the stream reflects the subquery as of
// subscription, VictoriaLogs' stored-filter semantics. Slow consumers drop
// entries (counted in stats) rather than backpressuring ingest.

async fn tail_get(
    State(storage): State<Storage>,
    Extension(limits): Extension<LogsQueryLimits>,
    form: Result<Query<QueryForm>, QueryRejection>,
) -> Response<Body> {
    let Ok(Query(form)) = form else {
        return logsql_error(LogsqlError {
            kind: LogsqlErrorKind::Malformed,
            message: "invalid tail query parameters".into(),
        });
    };
    tail(storage, limits, form).await
}

async fn tail_post(
    State(storage): State<Storage>,
    Extension(limits): Extension<LogsQueryLimits>,
    form: Result<Form<QueryForm>, FormRejection>,
) -> Response<Body> {
    let Form(form) = match form {
        Ok(form) => form,
        Err(_) => return client_error("unsupported_query_parameters"),
    };
    tail(storage, limits, form).await
}

async fn tail(storage: Storage, limits: LogsQueryLimits, form: QueryForm) -> Response<Body> {
    let Some(query) = form.query else {
        return logsql_error(LogsqlError {
            kind: LogsqlErrorKind::Malformed,
            message: "LogsQL query parameter is required".into(),
        });
    };
    let mut predicate = match logsql::parse_tail_filter(&query, storage.timestamp_unit()) {
        Ok(predicate) => predicate,
        Err(error) => return logsql_error(error),
    };
    let mut resolution = QueryBackedResolution {
        remaining_work_rows: limits.max_work_rows,
        remaining_state_bytes: limits.max_response_bytes,
        values: BTreeMap::new(),
        limits,
    };
    // Subqueries run under the query deadline, and their failures map as a
    // query's do: limits are 4xx, contention a retryable 503 (#254).
    let deadline = tokio::time::Instant::now() + limits.deadline;
    match tokio::time::timeout_at(
        deadline,
        resolve_query_backed_predicate(&storage, &mut predicate, &mut resolution),
    )
    .await
    {
        Err(_) => return timeout_error(limits.deadline),
        Ok(Err(error)) => return query_execution_error(error),
        Ok(Ok(())) => {}
    }
    let predicate = match predicate {
        crate::LogPredicate::True => None,
        predicate => Some(predicate),
    };
    let Some(subscription) = storage.tail_hub().subscribe(predicate) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "5")],
            Json(json!({
                "error": "temporarily_unavailable",
                "reason": "tail_subscribers_exhausted",
                "max_subscribers": crate::tail::MAX_SUBSCRIBERS
            })),
        )
            .into_response();
    };
    let id = crate::tail::TailHub::subscription_id(&subscription);
    // Heartbeat newlines keep idle connections alive through proxies; a full
    // buffer skips the beat rather than blocking, and a gone subscriber ends
    // the task.
    if let Some(heartbeat) = storage.tail_hub().heartbeat_sender(id) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(15)).await;
                let Some(sender) = heartbeat.upgrade() else {
                    break;
                };
                let _ = sender.try_send("\n".to_owned());
            }
        });
    }
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/x-ndjson")
        .header("cache-control", "no-cache")
        .header(timeless_api_common::STREAMING_RESPONSE_HEADER, "1")
        .body(Body::from_stream(TailStream { subscription }))
        .expect("tail response builds")
}

/// Dropping the stream (client disconnect) drops the subscription, which
/// unsubscribes from the hub.
struct TailStream {
    subscription: crate::tail::TailSubscription,
}

impl futures_core::Stream for TailStream {
    type Item = Result<axum::body::Bytes, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.subscription
            .poll_line(cx)
            .map(|line| line.map(|line| Ok(axum::body::Bytes::from(line))))
    }
}

struct QueryBackedResolution {
    remaining_work_rows: usize,
    remaining_state_bytes: usize,
    values: BTreeMap<String, Vec<String>>,
    limits: LogsQueryLimits,
}

type ResolveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

fn resolve_query_backed_plan<'a>(
    storage: &'a Storage,
    plan: &'a mut LogsqlPlan,
    resolution: &'a mut QueryBackedResolution,
) -> ResolveFuture<'a> {
    Box::pin(async move {
        if let Some(predicate) = &mut plan.spec.predicate {
            resolve_query_backed_predicate(storage, predicate, resolution).await?;
        }
        for operation in &mut plan.pipeline {
            match operation {
                crate::logsql::PipelineOp::Filter(predicate) => {
                    resolve_query_backed_predicate(storage, predicate, resolution).await?;
                }
                crate::logsql::PipelineOp::Format(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::Replace(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::ReplaceRegexp(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::Extract(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::ExtractRegexp(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::UnpackJson(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::UnpackLogfmt(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::UnpackSyslog(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::Unroll(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::SetStreamFields(spec) => {
                    if let Some(predicate) = &mut spec.condition {
                        resolve_query_backed_predicate(storage, predicate, resolution).await?;
                    }
                }
                crate::logsql::PipelineOp::Join(spec) => {
                    resolve_join_source(storage, spec, resolution).await?;
                }
                crate::logsql::PipelineOp::Union(spec) => {
                    resolve_union_source(storage, spec, resolution).await?;
                }
                _ => {}
            }
        }
        if resolution.remaining_work_rows == 0 {
            return Err(format!(
                "LogsQL query-backed composition exceeded max_work_rows={}",
                resolution.limits.max_work_rows
            ));
        }
        plan.spec.max_work_rows = plan.spec.max_work_rows.min(resolution.remaining_work_rows);
        Ok(())
    })
}

async fn resolve_join_source(
    storage: &Storage,
    spec: &mut crate::logsql::JoinSpec,
    resolution: &mut QueryBackedResolution,
) -> Result<(), String> {
    resolve_query_rows_source(storage, &mut spec.source, resolution, "join").await
}

async fn resolve_union_source(
    storage: &Storage,
    spec: &mut crate::logsql::UnionSpec,
    resolution: &mut QueryBackedResolution,
) -> Result<(), String> {
    resolve_query_rows_source(storage, &mut spec.source, resolution, "union").await
}

async fn resolve_query_rows_source(
    storage: &Storage,
    source: &mut crate::logsql::QueryRowsSource,
    resolution: &mut QueryBackedResolution,
    operation: &str,
) -> Result<(), String> {
    let source_value = std::mem::replace(source, crate::logsql::QueryRowsSource::Rows(Vec::new()));
    let rows = match source_value {
        crate::logsql::QueryRowsSource::Rows(rows) => rows,
        crate::logsql::QueryRowsSource::Query(mut query) => {
            resolve_query_backed_plan(storage, &mut query, resolution).await?;
            let limits = resolution.limits;
            let rate_window_seconds = rate_window_seconds(&query.spec, storage.timestamp_unit());
            let (rows, report) = storage
                .pipeline_with_report(
                    query.spec,
                    query.pipeline,
                    query.implicit_result_limit,
                    rate_window_seconds,
                    PipelineLimits {
                        max_result_rows: limits.max_result_rows,
                        max_state_items: resolution.remaining_work_rows,
                        max_state_bytes: resolution.remaining_state_bytes,
                    },
                )
                .await?;
            let physical_work = usize::try_from(report.processed_entries)
                .unwrap_or(usize::MAX)
                .max(rows.len());
            if physical_work > resolution.remaining_work_rows {
                return Err(format!(
                    "LogsQL {operation} composition exceeded max_work_rows={}",
                    limits.max_work_rows
                ));
            }
            resolution.remaining_work_rows -= physical_work;
            rows
        }
    };
    if rows.len() > resolution.limits.max_result_rows {
        return Err(format!(
            "LogsQL {operation} source exceeds max_result_rows={}",
            resolution.limits.max_result_rows
        ));
    }
    let (work_items, state_bytes) = query_rows_resolution_cost(&rows, operation)?;
    if work_items > resolution.remaining_work_rows {
        return Err(format!(
            "LogsQL {operation} composition exceeded max_work_rows={}",
            resolution.limits.max_work_rows
        ));
    }
    if state_bytes > resolution.remaining_state_bytes {
        return Err(format!(
            "LogsQL {operation} source exceeds max_response_bytes={}",
            resolution.limits.max_response_bytes
        ));
    }
    resolution.remaining_work_rows -= work_items;
    resolution.remaining_state_bytes -= state_bytes;
    *source = crate::logsql::QueryRowsSource::Rows(rows);
    Ok(())
}

fn query_rows_resolution_cost(rows: &[Value], operation: &str) -> Result<(usize, usize), String> {
    let mut work_items = rows.len();
    let mut state_bytes = size_of::<Vec<Value>>();
    for row in rows {
        query_row_value_resolution_cost(row, &mut work_items, &mut state_bytes, operation)?;
    }
    Ok((work_items, state_bytes))
}

fn query_row_value_resolution_cost(
    value: &Value,
    work_items: &mut usize,
    state_bytes: &mut usize,
    operation: &str,
) -> Result<(), String> {
    *state_bytes = state_bytes
        .checked_add(size_of::<Value>())
        .ok_or_else(|| format!("LogsQL {operation} state size overflow"))?;
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
        Value::String(value) => {
            *state_bytes = state_bytes
                .checked_add(value.len())
                .ok_or_else(|| format!("LogsQL {operation} state size overflow"))?;
            Ok(())
        }
        Value::Array(values) => {
            *state_bytes = state_bytes
                .checked_add(size_of::<Vec<Value>>())
                .ok_or_else(|| format!("LogsQL {operation} state size overflow"))?;
            for value in values {
                *work_items = work_items
                    .checked_add(1)
                    .ok_or_else(|| format!("LogsQL {operation} work size overflow"))?;
                query_row_value_resolution_cost(value, work_items, state_bytes, operation)?;
            }
            Ok(())
        }
        Value::Object(object) => {
            *state_bytes = state_bytes
                .checked_add(size_of::<serde_json::Map<String, Value>>())
                .ok_or_else(|| format!("LogsQL {operation} state size overflow"))?;
            for (name, value) in object {
                *work_items = work_items
                    .checked_add(1)
                    .ok_or_else(|| format!("LogsQL {operation} work size overflow"))?;
                *state_bytes = state_bytes
                    .checked_add(size_of::<String>())
                    .and_then(|bytes| bytes.checked_add(name.len()))
                    .ok_or_else(|| format!("LogsQL {operation} state size overflow"))?;
                query_row_value_resolution_cost(value, work_items, state_bytes, operation)?;
            }
            Ok(())
        }
    }
}

fn resolve_query_backed_predicate<'a>(
    storage: &'a Storage,
    predicate: &'a mut crate::LogPredicate,
    resolution: &'a mut QueryBackedResolution,
) -> ResolveFuture<'a> {
    Box::pin(async move {
        match predicate {
            crate::LogPredicate::And(predicates) | crate::LogPredicate::Or(predicates) => {
                for predicate in predicates {
                    resolve_query_backed_predicate(storage, predicate, resolution).await?;
                }
            }
            crate::LogPredicate::Not(predicate) => {
                resolve_query_backed_predicate(storage, predicate, resolution).await?;
            }
            crate::LogPredicate::QueryBackedTextualIn {
                field,
                query,
                output_path,
                cache_key,
            } => {
                let values =
                    resolve_query_backed_values(storage, query, output_path, cache_key, resolution)
                        .await?;
                *predicate = crate::LogPredicate::TextualIn {
                    field: field.clone(),
                    values,
                };
            }
            crate::LogPredicate::QueryBackedTextualContainsAll {
                field,
                query,
                output_path,
                cache_key,
            } => {
                let mut values =
                    resolve_query_backed_values(storage, query, output_path, cache_key, resolution)
                        .await?;
                values.retain(|value| !value.is_empty());
                *predicate = if values.is_empty() {
                    crate::LogPredicate::True
                } else {
                    crate::LogPredicate::TextualContainsAll {
                        field: field.clone(),
                        values,
                    }
                };
            }
            crate::LogPredicate::QueryBackedTextualContainsAny {
                field,
                query,
                output_path,
                cache_key,
            } => {
                let values =
                    resolve_query_backed_values(storage, query, output_path, cache_key, resolution)
                        .await?;
                *predicate = if values.iter().any(String::is_empty) {
                    crate::LogPredicate::True
                } else if values.is_empty() {
                    crate::LogPredicate::Or(Vec::new())
                } else {
                    crate::LogPredicate::TextualContainsAny {
                        field: field.clone(),
                        values,
                    }
                };
            }
            _ => {}
        }
        Ok(())
    })
}

async fn resolve_query_backed_values(
    storage: &Storage,
    query: &mut LogsqlPlan,
    output_path: &[String],
    cache_key: &str,
    resolution: &mut QueryBackedResolution,
) -> Result<Vec<String>, String> {
    if let Some(values) = resolution.values.get(cache_key) {
        let state_bytes = query_backed_values_state_bytes(values)?;
        if state_bytes > resolution.remaining_state_bytes {
            return Err(format!(
                "LogsQL query-backed lists exceed max_response_bytes={}",
                resolution.limits.max_response_bytes
            ));
        }
        resolution.remaining_state_bytes -= state_bytes;
        return Ok(values.clone());
    }
    resolve_query_backed_plan(storage, query, resolution).await?;
    if query.output != LogsqlOutput::Pipeline {
        return Err("LogsQL query-backed list did not compile to a row pipeline".into());
    }
    let limits = resolution.limits;
    let rate_window_seconds = rate_window_seconds(&query.spec, storage.timestamp_unit());
    let (rows, report) = storage
        .pipeline_with_report(
            query.spec.clone(),
            query.pipeline.clone(),
            None,
            rate_window_seconds,
            PipelineLimits {
                max_result_rows: limits.max_result_rows,
                max_state_items: resolution.remaining_work_rows,
                max_state_bytes: limits.max_response_bytes,
            },
        )
        .await?;
    let physical_work = usize::try_from(report.processed_entries)
        .unwrap_or(usize::MAX)
        .max(rows.len());
    if physical_work > resolution.remaining_work_rows {
        return Err(format!(
            "LogsQL query-backed composition exceeded max_work_rows={}",
            limits.max_work_rows
        ));
    }
    resolution.remaining_work_rows -= physical_work;

    let mut unique = BTreeSet::new();
    let mut state_bytes = 0usize;
    for (index, row) in rows.iter().enumerate() {
        if index % 1_024 == 0 {
            tokio::task::yield_now().await;
        }
        let value = crate::pipeline::projected_text(crate::pipeline::field_value(row, output_path));
        if unique.contains(value.as_ref()) {
            continue;
        }
        state_bytes = state_bytes
            .checked_add(value.len())
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or_else(|| "LogsQL query-backed list state size overflow".to_string())?;
        if state_bytes > resolution.remaining_state_bytes {
            return Err(format!(
                "LogsQL query-backed lists exceed max_response_bytes={}",
                limits.max_response_bytes
            ));
        }
        if unique.len() >= limits.max_result_rows {
            return Err(format!(
                "LogsQL query-backed list exceeds max_result_rows={}",
                limits.max_result_rows
            ));
        }
        unique.insert(value.into_owned());
    }
    let values = unique.into_iter().collect::<Vec<_>>();
    // The cache owns one copy and the resolved predicate owns another. Charge
    // both at the first use, then charge each later predicate copy on a cache
    // hit. This keeps repeated equivalent subqueries computationally cheap
    // without allowing their materialized values to evade the request bound.
    let cache_bytes = cache_key
        .len()
        .checked_add(64)
        .ok_or_else(|| "LogsQL query-backed list state size overflow".to_string())?;
    let retained_bytes = state_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(cache_bytes))
        .ok_or_else(|| "LogsQL query-backed list state size overflow".to_string())?;
    if retained_bytes > resolution.remaining_state_bytes {
        return Err(format!(
            "LogsQL query-backed lists exceed max_response_bytes={}",
            limits.max_response_bytes
        ));
    }
    resolution.remaining_state_bytes -= retained_bytes;
    resolution
        .values
        .insert(cache_key.to_owned(), values.clone());
    Ok(values)
}

fn query_backed_values_state_bytes(values: &[String]) -> Result<usize, String> {
    values.iter().try_fold(0usize, |bytes, value| {
        bytes
            .checked_add(value.len())
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or_else(|| "LogsQL query-backed list state size overflow".to_string())
    })
}

async fn query_post(
    State(storage): State<Storage>,
    Extension(limits): Extension<LogsQueryLimits>,
    form: Result<Form<LogsqlQueryForm>, FormRejection>,
) -> impl IntoResponse {
    let Form(form) = match form {
        Ok(form) => form,
        Err(_) => return client_error("unsupported_query_parameters"),
    };
    logsql_query(storage, limits, form).await
}

async fn logsql_query(
    storage: Storage,
    limits: LogsQueryLimits,
    form: LogsqlQueryForm,
) -> Response<Body> {
    let Some(query) = form.query.as_deref() else {
        return logsql_error(LogsqlError {
            kind: LogsqlErrorKind::Malformed,
            message: "LogsQL query parameter is required".into(),
        });
    };
    let http_allow_partial_response = match form.allow_partial_response.as_deref() {
        Some(value) => match logsql::parse_partial_response_http(value) {
            Ok(value) => Some(value),
            Err(error) => return logsql_error(error),
        },
        None => None,
    };
    let deadline = tokio::time::Instant::now() + limits.deadline;
    let mut plan = match logsql::parse(query, storage.timestamp_unit()) {
        Ok(parsed) => parsed,
        Err(error) => return logsql_error(error),
    };
    if let Err(response) = apply_request_arguments(&mut plan, &form, storage.timestamp_unit()) {
        return *response;
    }
    if let Some(allow_partial_response) = http_allow_partial_response {
        if allow_partial_response && plan.allow_partial_response.is_none() {
            return logsql_error(logsql::partial_response_deferred_error());
        }
    }
    if let Err((reason, limit)) = apply_plan_limits(&mut plan, limits) {
        return query_limit_error(reason, limit);
    }
    let mut resolution = QueryBackedResolution {
        remaining_work_rows: limits.max_work_rows,
        remaining_state_bytes: limits.max_response_bytes,
        values: BTreeMap::new(),
        limits,
    };
    match tokio::time::timeout_at(
        deadline,
        resolve_query_backed_plan(&storage, &mut plan, &mut resolution),
    )
    .await
    {
        Err(_) => return timeout_error(limits.deadline),
        Ok(Err(error)) => return query_execution_error(error),
        Ok(Ok(())) => {}
    }
    // The plan now owns the bounded static values. Release the request-local
    // deduplication cache before the outer scan to minimize peak overlap.
    drop(resolution);
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return timeout_error(limits.deadline);
    }
    let execution_limits = LogsQueryLimits {
        deadline: remaining,
        ..limits
    };
    if plan.output == LogsqlOutput::Count {
        match tokio::time::timeout(execution_limits.deadline, storage.count(plan.spec)).await {
            Err(_) => timeout_error(limits.deadline),
            Ok(Err(error)) => query_execution_error(error),
            Ok(Ok(total)) => {
                match bounded_json_line(
                    &json!({"total": total}),
                    execution_limits.max_response_bytes,
                ) {
                    Ok(body) => {
                        storage.record_query_response_bytes(body.len());
                        ndjson_response(body, 1)
                    }
                    Err(BoundedJsonError::Limit) => {
                        query_limit_error("max_response_bytes", execution_limits.max_response_bytes)
                    }
                    Err(BoundedJsonError::Encode(error)) => server_error("query_execution", error),
                }
            }
        }
    } else if plan.output == LogsqlOutput::Pipeline {
        pipeline_response(&storage, plan, execution_limits, limits.deadline).await
    } else {
        query_response(
            &storage,
            plan.spec,
            plan.time_offset_ns,
            execution_limits,
            limits.deadline,
        )
        .await
    }
}

async fn pipeline_response(
    storage: &Storage,
    plan: LogsqlPlan,
    limits: LogsQueryLimits,
    reported_deadline: Duration,
) -> Response<Body> {
    let rate_window_seconds = rate_window_seconds(&plan.spec, storage.timestamp_unit());
    let rows = match tokio::time::timeout(
        limits.deadline,
        storage.pipeline(
            plan.spec,
            plan.pipeline,
            plan.implicit_result_limit,
            rate_window_seconds,
            PipelineLimits {
                max_result_rows: limits.max_result_rows,
                max_state_items: limits.max_work_rows,
                max_state_bytes: limits.max_response_bytes,
            },
        ),
    )
    .await
    {
        Err(_) => return timeout_error(reported_deadline),
        Ok(Err(error)) => return query_execution_error(error),
        Ok(Ok(rows)) => rows,
    };
    let row_count = rows.len();
    let mut body = BoundedBuffer::new(limits.max_response_bytes);
    for row in rows {
        if serde_json::to_writer(&mut body, &row).is_err() || body.write_all(b"\n").is_err() {
            return if body.exceeded {
                query_limit_error("max_response_bytes", limits.max_response_bytes)
            } else {
                server_error("query_execution", "encode LogsQL pipeline response".into())
            };
        }
    }
    let body = body.into_inner();
    storage.record_query_response_bytes(body.len());
    ndjson_response(body, row_count)
}

fn rate_window_seconds(spec: &QuerySpec, timestamp_unit: TimestampUnit) -> Option<f64> {
    let (minimum, maximum) = (spec.ts_min?, spec.ts_max?);
    if maximum < minimum {
        return Some(0.0);
    }
    let native_width = maximum.checked_sub(minimum)?.checked_add(1)?;
    Some(match timestamp_unit {
        TimestampUnit::Milliseconds => native_width as f64 / 1_000.0,
        TimestampUnit::Microseconds => native_width as f64 / 1_000_000.0,
    })
}

async fn query_response(
    storage: &Storage,
    spec: QuerySpec,
    time_offset_ns: i64,
    limits: LogsQueryLimits,
    reported_deadline: Duration,
) -> Response<Body> {
    match tokio::time::timeout(limits.deadline, storage.query(spec)).await {
        Err(_) => timeout_error(reported_deadline),
        Ok(Err(error)) => query_execution_error(error),
        Ok(Ok(rows)) => {
            let row_count = rows.len();
            let mut body = BoundedBuffer::new(limits.max_response_bytes);
            for row in rows {
                match pipeline::response_row_with_time_offset(
                    row,
                    storage.timestamp_unit(),
                    time_offset_ns,
                )
                .and_then(|value| {
                    serde_json::to_writer(&mut body, &value)
                        .map_err(|error| format!("encode result row: {error}"))?;
                    body.write_all(b"\n")
                        .map_err(|error| format!("encode result row: {error}"))
                }) {
                    Ok(()) => {}
                    Err(_) if body.exceeded => {
                        return query_limit_error("max_response_bytes", limits.max_response_bytes)
                    }
                    Err(error) => return server_error("query_execution", error),
                }
            }
            let body = body.into_inner();
            storage.record_query_response_bytes(body.len());
            ndjson_response(body, row_count)
        }
    }
}

async fn stats(State(storage): State<Storage>) -> impl IntoResponse {
    match storage.stats().await {
        Ok(stats) => (StatusCode::OK, Json(stats)).into_response(),
        Err(error) => server_error("stats_execution", error),
    }
}

async fn flush(State(storage): State<Storage>) -> impl IntoResponse {
    match storage.flush().await {
        Ok(()) => (StatusCode::OK, Json(json!({"status": "ok"}))).into_response(),
        Err(error) => server_error("flush_execution", error),
    }
}

async fn backup(
    State(storage): State<Storage>,
    request: Result<Json<BackupRequest>, JsonRejection>,
) -> impl IntoResponse {
    let Json(request) = match request {
        Ok(request) => request,
        Err(_) => {
            return native_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid_json_body",
            )
        }
    };
    match storage.backup(request.destination).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        // A backup is already occupying the writer. That is a transient
        // conflict the caller can retry, not an internal fault, so it must
        // not be flattened into 500 by the generic error path.
        Err(error) if error == timeless_api_common::BACKUP_IN_PROGRESS => {
            native_error(StatusCode::CONFLICT, "conflict", "backup_in_progress")
        }
        Err(error) => server_error("backup_execution", error),
    }
}

fn ndjson_response(body: Vec<u8>, rows: usize) -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(RESULT_ROWS_HEADER, rows)
        .body(Body::from(body))
        .unwrap()
}

fn server_error(reason: &'static str, error: String) -> Response<Body> {
    native_internal_error("logs", reason, error)
}

/// VictoriaLogs-compatible ingest and Prometheus self-metrics keep their
/// established response shape.
fn compatibility_server_error(error: String) -> Response<Body> {
    eprintln!("timeless-logs-api: compatibility endpoint internal error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error": "internal"})),
    )
        .into_response()
}

fn client_error(code: &str) -> Response<Body> {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({"error": "unsupported_capability", "reason": code})),
    )
        .into_response()
}

fn logsql_error(error: LogsqlError) -> Response<Body> {
    match error.kind {
        LogsqlErrorKind::Malformed => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "invalid_query",
                "reason": "malformed_logsql",
                "message": error.message
            })),
        )
            .into_response(),
        LogsqlErrorKind::Unsupported => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "error": "unsupported_capability",
                "reason": "unsupported_logsql",
                "message": error.message
            })),
        )
            .into_response(),
    }
}

fn query_limit_error(reason: &str, limit: usize) -> Response<Body> {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({
            "error": "query_limit",
            "reason": reason,
            "limit": limit
        })),
    )
        .into_response()
}

fn invalid_query_parameter(parameter: &'static str) -> Response<Body> {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "invalid_query",
            "reason": "invalid_query_parameter",
            "parameter": parameter
        })),
    )
        .into_response()
}

fn timeout_error(reported_deadline: Duration) -> Response<Body> {
    (
        StatusCode::GATEWAY_TIMEOUT,
        Json(json!({
            "error": "timeout",
            "reason": "query_deadline",
            "deadline_ms": reported_deadline.as_millis()
        })),
    )
        .into_response()
}

fn query_execution_error(error: String) -> Response<Body> {
    if crate::storage::is_retryable_read(&error) {
        eprintln!("timeless-logs-api: transient query read conflict: {error}");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
            Json(json!({
                "error": "temporarily_unavailable",
                "reason": "storage_busy"
            })),
        )
            .into_response();
    }
    if error.starts_with("LogsQL coalesce destination conflict:")
        || error.starts_with("LogsQL copy destination conflict:")
        || error.starts_with("LogsQL rename destination conflict:")
        || error.starts_with("LogsQL format destination conflict:")
        || error.starts_with("LogsQL math destination conflict:")
        || error.starts_with("LogsQL len destination conflict:")
        || error.starts_with("LogsQL hash destination conflict:")
        || error.starts_with("LogsQL json_array_len destination conflict:")
        || error.starts_with("LogsQL json_array_concat destination conflict:")
        || error.starts_with("LogsQL unroll destination conflict:")
        || error.starts_with("LogsQL split destination conflict:")
        || error.starts_with("LogsQL extract destination conflict:")
        || error.starts_with("LogsQL extract_regexp destination conflict:")
        || error.starts_with("LogsQL pack_json destination conflict:")
        || error.starts_with("LogsQL pack_json field selection conflict:")
        || error.starts_with("LogsQL pack_logfmt destination conflict:")
        || error.starts_with("LogsQL unpack_json destination conflict:")
        || error.starts_with("LogsQL unpack_json field selection conflict:")
        || error.starts_with("LogsQL join destination conflict:")
        || error.starts_with("LogsQL unpack_logfmt destination conflict:")
        || error.starts_with("LogsQL unpack_syslog destination conflict:")
        || error.starts_with("LogsQL unpack_words destination conflict:")
    {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "error": "query_execution",
                "reason": "field_conflict",
                "message": error
            })),
        )
            .into_response();
    }
    if let Some(limit) = error
        .split("max_result_rows=")
        .nth(1)
        .and_then(|value| {
            value
                .split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .and_then(|value| value.parse::<usize>().ok())
    {
        return query_limit_error("max_result_rows", limit);
    }
    if let Some(limit) = error
        .split("max_work_entries=")
        .nth(1)
        .and_then(|value| {
            value
                .split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .and_then(|value| value.parse::<usize>().ok())
    {
        return query_limit_error("max_work_rows", limit);
    }
    if let Some(limit) = error
        .split("max_work_rows=")
        .nth(1)
        .and_then(|value| {
            value
                .split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .and_then(|value| value.parse::<usize>().ok())
    {
        return query_limit_error("max_work_rows", limit);
    }
    if let Some(limit) = error
        .split("max_response_bytes=")
        .nth(1)
        // Pipeline state uses the same configured byte ceiling as the
        // response. Reaching it is a bounded-query failure, not a fault.
        .or_else(|| error.split("max_state_bytes=").nth(1))
        .and_then(|value| {
            value
                .split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .and_then(|value| value.parse::<usize>().ok())
    {
        return query_limit_error("max_response_bytes", limit);
    }
    // The request reached the query executor, so distinguish this stable
    // server-fault class from malformed LogsQL without exposing SQLite
    // details, file paths, stored values, or other internals.
    server_error("query_execution", error)
}

type QueryLimit = (&'static str, usize);

/// An omitted discovery limit is a server-selected default and may therefore
/// be clamped to a stricter deployment ceiling. An explicit client limit is a
/// contract request: accept it unchanged or reject it rather than silently
/// returning fewer values.
fn field_values_limit(
    requested: Option<usize>,
    max_result_rows: usize,
) -> Result<usize, QueryLimit> {
    match requested {
        Some(limit) if limit > max_result_rows => Err(("max_result_rows", max_result_rows)),
        Some(limit) => Ok(limit),
        None => Ok(DEFAULT_FIELD_VALUES_LIMIT.min(max_result_rows)),
    }
}

/// Apply the VictoriaLogs `start`, `end`, and `limit` request arguments to a
/// parsed plan. The range intersects whatever `_time` filter the query has;
/// a positive limit is the final pipe (`limit=0` is no limit, as upstream).
fn apply_request_arguments(
    plan: &mut LogsqlPlan,
    form: &LogsqlQueryForm,
    timestamp_unit: TimestampUnit,
) -> Result<(), Box<Response<Body>>> {
    let query_now = now(timestamp_unit);
    let start = request_time(form.start.as_deref(), timestamp_unit, query_now)
        .map_err(|()| Box::new(invalid_query_parameter("start")))?;
    let end = request_time(form.end.as_deref(), timestamp_unit, query_now)
        .map_err(|()| Box::new(invalid_query_parameter("end")))?;
    if (start.is_some() || end.is_some()) && plan.time_offset_ns != 0 {
        return Err(Box::new(logsql_error(LogsqlError {
            kind: LogsqlErrorKind::Unsupported,
            message: "start/end request arguments cannot be combined with a LogsQL time_offset"
                .into(),
        })));
    }
    if let Some(start) = start {
        plan.spec.ts_min = Some(plan.spec.ts_min.map_or(start, |ts| ts.max(start)));
    }
    if let Some(end) = end {
        plan.spec.ts_max = Some(plan.spec.ts_max.map_or(end, |ts| ts.min(end)));
    }
    let limit = match form.limit.as_deref().map(str::parse::<usize>) {
        None | Some(Ok(0)) => return Ok(()),
        Some(Ok(limit)) => limit,
        Some(Err(_)) => return Err(Box::new(invalid_query_parameter("limit"))),
    };
    match plan.output {
        LogsqlOutput::Rows => {
            plan.spec.limit = if plan.limit_explicit {
                plan.spec.limit.min(limit)
            } else {
                limit
            };
            plan.limit_explicit = true;
        }
        LogsqlOutput::Pipeline => plan.pipeline.push(logsql::PipelineOp::Limit(limit)),
        // One aggregate row: any positive limit leaves it as it is.
        LogsqlOutput::Count => {}
    }
    Ok(())
}

fn apply_plan_limits(plan: &mut LogsqlPlan, limits: LogsQueryLimits) -> Result<(), QueryLimit> {
    match plan.output {
        LogsqlOutput::Rows => {
            apply_query_limits(&mut plan.spec, plan.limit_explicit, limits)?;
        }
        LogsqlOutput::Count => plan.spec.max_work_rows = limits.max_work_rows,
        LogsqlOutput::Pipeline => {
            for operation in &plan.pipeline {
                match operation {
                    crate::logsql::PipelineOp::GenerateSequence(count)
                        if *count > u64::try_from(limits.max_work_rows).unwrap_or(u64::MAX) =>
                    {
                        return Err(("max_work_rows", limits.max_work_rows));
                    }
                    crate::logsql::PipelineOp::Limit(limit)
                    | crate::logsql::PipelineOp::FieldValues {
                        limit: Some(limit), ..
                    }
                    | crate::logsql::PipelineOp::First(crate::logsql::FirstSpec {
                        limit, ..
                    })
                    | crate::logsql::PipelineOp::Last(crate::logsql::FirstSpec { limit, .. })
                    | crate::logsql::PipelineOp::Top(crate::logsql::TopSpec { limit, .. })
                        if *limit > limits.max_result_rows =>
                    {
                        return Err(("max_result_rows", limits.max_result_rows));
                    }
                    crate::logsql::PipelineOp::Offset(offset) if *offset > limits.max_work_rows => {
                        return Err(("max_work_rows", limits.max_work_rows));
                    }
                    crate::logsql::PipelineOp::Stats(spec) => {
                        for expression in &spec.expressions {
                            let Some(limit) = expression.limit else {
                                continue;
                            };
                            if matches!(
                                expression.kind,
                                crate::logsql::StatsKind::UniqValues
                                    | crate::logsql::StatsKind::Values
                                    | crate::logsql::StatsKind::JsonValues
                            ) && limit > limits.max_result_rows
                            {
                                return Err(("max_result_rows", limits.max_result_rows));
                            }
                            if matches!(
                                expression.kind,
                                crate::logsql::StatsKind::CountUniq
                                    | crate::logsql::StatsKind::CountUniqHash
                            ) && limit > limits.max_work_rows
                            {
                                return Err(("max_work_rows", limits.max_work_rows));
                            }
                        }
                    }
                    _ => {}
                }
            }
            plan.spec.max_work_rows = limits.max_work_rows;
        }
    }
    if let Some(predicate) = &mut plan.spec.predicate {
        apply_query_backed_predicate_limits(predicate, limits)?;
    }
    for operation in &mut plan.pipeline {
        match operation {
            crate::logsql::PipelineOp::Filter(predicate) => {
                apply_query_backed_predicate_limits(predicate, limits)?;
            }
            crate::logsql::PipelineOp::Format(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::Replace(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::ReplaceRegexp(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::Extract(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::ExtractRegexp(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::UnpackJson(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::UnpackLogfmt(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::UnpackSyslog(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::Unroll(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::SetStreamFields(spec) => {
                if let Some(predicate) = &mut spec.condition {
                    apply_query_backed_predicate_limits(predicate, limits)?;
                }
            }
            crate::logsql::PipelineOp::Join(spec) => {
                if let crate::logsql::QueryRowsSource::Query(query) = &mut spec.source {
                    apply_plan_limits(query, limits)?;
                }
            }
            crate::logsql::PipelineOp::Union(spec) => {
                if let crate::logsql::QueryRowsSource::Query(query) = &mut spec.source {
                    apply_plan_limits(query, limits)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn apply_query_backed_predicate_limits(
    predicate: &mut crate::LogPredicate,
    limits: LogsQueryLimits,
) -> Result<(), QueryLimit> {
    match predicate {
        crate::LogPredicate::And(predicates) | crate::LogPredicate::Or(predicates) => {
            for predicate in predicates {
                apply_query_backed_predicate_limits(predicate, limits)?;
            }
        }
        crate::LogPredicate::Not(predicate) => {
            apply_query_backed_predicate_limits(predicate, limits)?;
        }
        crate::LogPredicate::QueryBackedTextualIn { query, .. }
        | crate::LogPredicate::QueryBackedTextualContainsAll { query, .. }
        | crate::LogPredicate::QueryBackedTextualContainsAny { query, .. } => {
            apply_plan_limits(query, limits)?;
        }
        _ => {}
    }
    Ok(())
}

fn apply_query_limits(
    spec: &mut QuerySpec,
    limit_explicit: bool,
    limits: LogsQueryLimits,
) -> Result<(), QueryLimit> {
    if spec.limit > limits.max_result_rows {
        if limit_explicit {
            return Err(("max_result_rows", limits.max_result_rows));
        }
        spec.limit = limits.max_result_rows;
    }
    let Some(window) = spec.offset.checked_add(spec.limit) else {
        return Err(("max_work_rows", limits.max_work_rows));
    };
    if window > limits.max_work_rows {
        return Err(("max_work_rows", limits.max_work_rows));
    }
    spec.max_work_rows = limits.max_work_rows;
    Ok(())
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl BoundedBuffer {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit.min(8 * 1024)),
            limit,
            exceeded: false,
        }
    }

    fn into_inner(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for BoundedBuffer {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.len() > self.limit.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(io::Error::other("LogsQL response byte limit exceeded"));
        }
        self.bytes.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum BoundedJsonError {
    Limit,
    Encode(String),
}

fn bounded_json(value: &Value, limit: usize) -> Result<Vec<u8>, BoundedJsonError> {
    let mut body = BoundedBuffer::new(limit);
    if let Err(error) = serde_json::to_writer(&mut body, value) {
        return Err(if body.exceeded {
            BoundedJsonError::Limit
        } else {
            BoundedJsonError::Encode(format!("encode query response: {error}"))
        });
    }
    Ok(body.into_inner())
}

fn bounded_json_line(value: &Value, limit: usize) -> Result<Vec<u8>, BoundedJsonError> {
    let mut body = BoundedBuffer::new(limit);
    if let Err(error) = serde_json::to_writer(&mut body, value) {
        return Err(if body.exceeded {
            BoundedJsonError::Limit
        } else {
            BoundedJsonError::Encode(format!("encode query response: {error}"))
        });
    }
    if body.write_all(b"\n").is_err() {
        return Err(BoundedJsonError::Limit);
    }
    Ok(body.into_inner())
}

async fn unsupported() -> Response<Body> {
    client_error("unsupported_route")
}

fn get_query_spec(
    query: GetQuery,
    timestamp_unit: TimestampUnit,
) -> Result<QuerySpec, &'static str> {
    let ts_min =
        optional_query_time(query.start.as_deref(), timestamp_unit).map_err(|()| "start")?;
    let ts_max = optional_query_time(query.end.as_deref(), timestamp_unit).map_err(|()| "end")?;
    let descending = match query.order.as_deref() {
        None | Some("desc") => true,
        Some("asc") => false,
        Some(_) => return Err("order"),
    };
    Ok(QuerySpec {
        level: query.level,
        service: query.service,
        metadata_eq: metadata_filters(query.host, query.path, query.status),
        metadata_exact: Vec::new(),
        message: query.message,
        message_phrase: None,
        predicate: None,
        ts_min,
        ts_max,
        limit: query.limit.unwrap_or(100),
        offset: query.offset.unwrap_or(0),
        descending,
        max_work_rows: QuerySpec::default().max_work_rows,
    })
}

fn metadata_filters(
    host: Option<String>,
    path: Option<String>,
    status: Option<String>,
) -> BTreeMap<String, String> {
    [("host", host), ("path", path), ("status", status)]
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key.to_owned(), value)))
        .collect()
}

/// Entries parsed and admitted at a time by one ingest request.
const INGEST_CHUNK_ENTRIES: usize = 8_192;

#[cfg(test)]
fn parse_ndjson(
    body: &str,
    message_field: &str,
    time_field: &str,
    timestamp_unit: TimestampUnit,
) -> (Vec<LogEntry>, usize) {
    let mut lines = body.lines().filter(|line| !line.trim().is_empty());
    parse_ndjson_lines(
        &mut lines,
        message_field,
        time_field,
        timestamp_unit,
        usize::MAX,
    )
}

/// Parse up to `max_entries` entries from `lines`, counting the lines that
/// fail; the iterator is left after the last line consumed.
fn parse_ndjson_lines<'a>(
    lines: &mut impl Iterator<Item = &'a str>,
    message_field: &str,
    time_field: &str,
    timestamp_unit: TimestampUnit,
    max_entries: usize,
) -> (Vec<LogEntry>, usize) {
    let mut entries = Vec::new();
    let mut errors = 0;
    while entries.len() < max_entries {
        let Some(line) = lines.next() else {
            break;
        };
        match parse_line(line, message_field, time_field, timestamp_unit) {
            Ok(entry) => entries.push(entry),
            Err(()) => errors += 1,
        }
    }
    (entries, errors)
}

fn parse_line(
    line: &str,
    message_field: &str,
    time_field: &str,
    timestamp_unit: TimestampUnit,
) -> Result<LogEntry, ()> {
    let Value::Object(mut object) = serde_json::from_str::<Value>(line).map_err(|_| ())? else {
        return Err(());
    };
    let message = take_ingest_field(&mut object, message_field)
        .map(value_to_string)
        .unwrap_or_default();
    let ts = take_ingest_field(&mut object, time_field)
        .as_ref()
        .map(|value| parse_ingest_time(value, timestamp_unit))
        .unwrap_or_else(|| now(timestamp_unit));
    // Severity names match case-insensitively, with common aliases and
    // syslog numbers 0-7. Anything else collapses to "info" (documented)
    // so the row stays queryable, and keeps its source value as
    // `level_original` instead of losing it (#237).
    let severity = match object.remove("level") {
        None => "info",
        Some(raw) => match canonical_severity_value(&raw) {
            Some(severity) => severity,
            None => {
                object.entry("level_original").or_insert(raw);
                "info"
            }
        },
    };
    let level = level_number(severity);

    // Logs batch v1 preserves the canonical typed object. The extension
    // derives string projections only for equality/posting indexes.
    let metadata_json = serde_json::to_string(&object).map_err(|_| ())?;
    Ok(LogEntry {
        ts,
        level,
        severity: severity.into(),
        message,
        metadata_json,
    })
}

/// Remove the field a `_msg_field`/`_time_field` parameter names, as
/// VictoriaLogs reads it (#255): a comma-separated list whose first present,
/// non-empty field wins, each name either a top-level key or a dotted path
/// into nested objects (`log.message`).
fn take_ingest_field(object: &mut serde_json::Map<String, Value>, spec: &str) -> Option<Value> {
    spec.split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .find_map(|name| {
            let present = |value: &Value| {
                !matches!(value, Value::Null) && value.as_str().is_none_or(|text| !text.is_empty())
            };
            peek_path(object, name)
                .is_some_and(present)
                .then(|| take_path(object, name))
                .flatten()
        })
}

fn peek_path<'a>(object: &'a serde_json::Map<String, Value>, path: &str) -> Option<&'a Value> {
    if let Some(value) = object.get(path) {
        return Some(value);
    }
    path.match_indices('.')
        .find_map(|(dot, _)| match object.get(&path[..dot]) {
            Some(Value::Object(inner)) => peek_path(inner, &path[dot + 1..]),
            _ => None,
        })
}

fn take_path(object: &mut serde_json::Map<String, Value>, path: &str) -> Option<Value> {
    if let Some(value) = object.remove(path) {
        return Some(value);
    }
    for (dot, _) in path.match_indices('.') {
        if let Some(Value::Object(inner)) = object.get_mut(&path[..dot]) {
            if let Some(value) = take_path(inner, &path[dot + 1..]) {
                return Some(value);
            }
        }
    }
    None
}

fn value_to_string(value: Value) -> String {
    match value {
        Value::String(value) => value,
        Value::Null => "null".into(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        value => serde_json::to_string(&value).unwrap_or_default(),
    }
}

fn level_number(level: &str) -> u8 {
    match level {
        "debug" => 0,
        "warning" => 2,
        "error" | "critical" | "alert" | "emergency" => 3,
        _ => 1,
    }
}

fn canonical_severity_value(level: &Value) -> Option<&'static str> {
    match level {
        Value::String(level) => canonical_severity(level),
        Value::Number(number) => number.as_u64().and_then(syslog_severity),
        _ => None,
    }
}

/// Syslog severity numbers (RFC 5424).
fn syslog_severity(number: u64) -> Option<&'static str> {
    Some(match number {
        0 => "emergency",
        1 => "alert",
        2 => "critical",
        3 => "error",
        4 => "warning",
        5 => "notice",
        6 => "info",
        7 => "debug",
        _ => return None,
    })
}

fn canonical_severity(level: &str) -> Option<&'static str> {
    let level = level.trim();
    if let Ok(number) = level.parse::<u64>() {
        return syslog_severity(number);
    }
    Some(match level.to_ascii_lowercase().as_str() {
        "info" | "information" | "informational" => "info",
        "debug" | "dbg" | "trace" | "verbose" => "debug",
        "notice" => "notice",
        "warning" | "warn" => "warning",
        "error" | "err" => "error",
        "critical" | "crit" | "fatal" => "critical",
        "alert" => "alert",
        "emergency" | "emerg" | "panic" => "emergency",
        _ => return None,
    })
}

fn parse_ingest_time(value: &Value, timestamp_unit: TimestampUnit) -> i64 {
    // Unparseable timestamps fall back to receipt time: the row's
    // message and metadata are preserved and stay queryable instead of
    // dropping the line. Absent and garbage timestamps behave alike.
    // As in VictoriaLogs, `_time: 0` means "use the receipt time", and a
    // number may carry a fraction (`1700000000.5` seconds) (#255).
    let numeric = |integer: Option<i64>, real: Option<f64>| match (integer, real) {
        (Some(0), _) => None,
        (Some(value), _) => Some(normalize_integer_time(value, timestamp_unit)),
        (None, Some(0.0)) => None,
        (None, Some(value)) => fractional_ingest_time(value, timestamp_unit),
        (None, None) => None,
    };
    match value {
        Value::Number(number) => numeric(number.as_i64(), number.as_f64()),
        Value::String(value) => {
            let trimmed = value.trim();
            match trimmed.parse::<i64>() {
                Ok(integer) => numeric(Some(integer), None),
                Err(_) => match trimmed.parse::<f64>() {
                    Ok(real)
                        if trimmed.bytes().all(|byte| {
                            byte.is_ascii_digit() || matches!(byte, b'.' | b'-' | b'+')
                        }) =>
                    {
                        numeric(None, Some(real))
                    }
                    _ => DateTime::parse_from_rfc3339(value)
                        .ok()
                        .map(|dt| micros_to_native(dt.timestamp_micros(), timestamp_unit)),
                },
            }
        }
        _ => None,
    }
    .unwrap_or_else(|| now(timestamp_unit))
}

/// A fractional epoch time, its unit chosen by magnitude as for integers,
/// floored to the table's unit. The integral and fractional parts are
/// scaled apart, so a seconds value keeps sub-microsecond precision.
fn fractional_ingest_time(value: f64, timestamp_unit: TimestampUnit) -> Option<i64> {
    if !value.is_finite() {
        return None;
    }
    let magnitude = value.abs();
    let nanoseconds_per_input: f64 = if magnitude < 1e11 {
        1e9
    } else if magnitude < 1e14 {
        1e6
    } else if magnitude < 1e17 {
        1e3
    } else {
        1.0
    };
    let whole = value.trunc();
    if whole.abs() >= 9.2e18 {
        return None;
    }
    let ns = i128::from(whole as i64) * nanoseconds_per_input as i128
        + (value.fract() * nanoseconds_per_input).round() as i128;
    let unit: i128 = match timestamp_unit {
        TimestampUnit::Milliseconds => 1_000_000,
        TimestampUnit::Microseconds => 1_000,
    };
    i64::try_from(ns.div_euclid(unit)).ok()
}

fn normalize_integer_time(ts: i64, timestamp_unit: TimestampUnit) -> i64 {
    let magnitude = ts.unsigned_abs();
    let micros = if magnitude < 100_000_000_000 {
        ts.saturating_mul(1_000_000)
    } else if magnitude < 100_000_000_000_000 {
        ts.saturating_mul(1_000)
    } else if magnitude < 100_000_000_000_000_000 {
        ts
    } else {
        ts / 1_000
    };
    micros_to_native(micros, timestamp_unit)
}

fn parse_query_time(value: &str, timestamp_unit: TimestampUnit) -> Option<i64> {
    value
        .parse::<i64>()
        .ok()
        .map(|value| normalize_integer_time(value, timestamp_unit))
        .or_else(|| {
            DateTime::parse_from_rfc3339(value)
                .ok()
                .map(|dt| micros_to_native(dt.timestamp_micros(), timestamp_unit))
        })
}

/// A VictoriaLogs request-argument time: what [`parse_query_time`] takes,
/// `now`, or a duration such as `15m` meaning that long before now.
fn request_time(
    value: Option<&str>,
    timestamp_unit: TimestampUnit,
    query_now: i64,
) -> Result<Option<i64>, ()> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value == "now" {
        return Ok(Some(query_now));
    }
    if let Some(time) = parse_query_time(value, timestamp_unit) {
        return Ok(Some(time));
    }
    let ago_ns = logsql::parse_victorialogs_human_duration(value).ok_or(())?;
    let ago = match timestamp_unit {
        TimestampUnit::Milliseconds => ago_ns / 1_000_000,
        TimestampUnit::Microseconds => ago_ns / 1_000,
    };
    Ok(Some(query_now.saturating_sub(ago)))
}

fn optional_query_time(
    value: Option<&str>,
    timestamp_unit: TimestampUnit,
) -> Result<Option<i64>, ()> {
    value
        .map(|value| parse_query_time(value, timestamp_unit).ok_or(()))
        .transpose()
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    async fn response_json(response: Response<Body>) -> Value {
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap()
    }

    #[test]
    fn field_values_limit_distinguishes_default_from_explicit_requests() {
        assert_eq!(field_values_limit(None, 100_000), Ok(1_000));
        assert_eq!(field_values_limit(None, 250), Ok(250));
        assert_eq!(field_values_limit(Some(250), 250), Ok(250));
        assert_eq!(
            field_values_limit(Some(251), 250),
            Err(("max_result_rows", 250))
        );
    }

    #[test]
    fn native_query_parameters_fail_closed() {
        let query = GetQuery {
            start: Some("not-a-time".into()),
            ..GetQuery::default()
        };
        assert_eq!(
            get_query_spec(query, TimestampUnit::Microseconds).unwrap_err(),
            "start"
        );

        let query = GetQuery {
            end: Some("9223372036854775808".into()),
            ..GetQuery::default()
        };
        assert_eq!(
            get_query_spec(query, TimestampUnit::Microseconds).unwrap_err(),
            "end"
        );

        let query = GetQuery {
            order: Some("sideways".into()),
            ..GetQuery::default()
        };
        assert_eq!(
            get_query_spec(query, TimestampUnit::Microseconds).unwrap_err(),
            "order"
        );
    }

    #[tokio::test]
    async fn query_execution_faults_are_classified_without_leaking_details() {
        let busy = query_execution_error(
            "table logs read is blocked by another connection's active write transaction".into(),
        );
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let busy_body = response_json(busy).await;
        assert_eq!(busy_body["error"], "temporarily_unavailable");
        assert_eq!(busy_body["reason"], "storage_busy");

        let internal = query_execution_error(
            "prepare query: database path /secret/customer.db is corrupt".into(),
        );
        assert_eq!(internal.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let internal_body = response_json(internal).await;
        assert_eq!(internal_body["error"], "internal");
        assert_eq!(internal_body["reason"], "query_execution");
        assert!(!internal_body.to_string().contains("/secret/customer.db"));
    }

    #[tokio::test]
    async fn native_handler_errors_include_a_stable_operation_reason() {
        let response = server_error(
            "stats_execution",
            "open /secret/customer.db: permission denied".into(),
        );
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response_json(response).await,
            json!({"error": "internal", "reason": "stats_execution"})
        );

        let compatibility = compatibility_server_error("sensitive storage detail".into());
        assert_eq!(compatibility.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response_json(compatibility).await,
            json!({"error": "internal"})
        );
    }

    #[test]
    fn unparseable_timestamps_fall_back_to_receipt_time() {
        // Missing AND garbage timestamps file under receipt time: the
        // row is preserved and queryable, never dropped. Only
        // structurally invalid lines count as errors.
        let body = "{\"_time\":\"yesterday\",\"_msg\":\"bad\"}\n\
                    {\"_time\":0,\"_msg\":\"zero\"}\n\
                    {\"_time\":null,\"_msg\":\"null\"}\n\
                    {\"_msg\":\"missing\",\"level\":\"eror\"}\n\
                    not json\n";
        let (entries, errors) = parse_ndjson(body, "_msg", "_time", TimestampUnit::Microseconds);
        assert_eq!(errors, 1, "only the non-JSON line counts as an error");
        assert_eq!(entries.len(), 4);
        let fresh = now(TimestampUnit::Microseconds);
        for entry in &entries {
            assert!(
                (fresh - entry.ts).abs() < 60_000_000,
                "fallback must be ~now, got {}",
                entry.ts
            );
        }
        assert_eq!(entries[3].severity, "info", "unknown level stays info");
    }

    /// VictoriaLogs' ingest parameters (#255): comma lists and dotted
    /// paths for `_msg_field`/`_time_field`, and fractional times.
    #[test]
    fn ingest_fields_follow_victorialogs() {
        let unit = TimestampUnit::Microseconds;
        let body = "{\"log\":{\"message\":\"nested\",\"file\":\"a\"},\"ts\":1700000000.25}\n\
                    {\"msg\":\"\",\"text\":\"second\",\"t\":\"1700000000.5\"}\n\
                    {\"log.message\":\"flat\",\"t\":1700000000123}\n";
        let (entries, errors) = parse_ndjson(body, "msg, text, log.message", "ts,t", unit);
        assert_eq!(errors, 0);
        assert_eq!(entries[0].message, "nested");
        assert_eq!(entries[0].ts, 1_700_000_000_250_000);
        assert_eq!(entries[0].metadata_json, "{\"log\":{\"file\":\"a\"}}");
        assert_eq!(entries[1].message, "second");
        assert_eq!(entries[1].ts, 1_700_000_000_500_000);
        assert_eq!(entries[1].metadata_json, "{\"msg\":\"\"}");
        assert_eq!(entries[2].message, "flat");
        assert_eq!(entries[2].ts, 1_700_000_000_123_000);
        let (millis, _) = parse_ndjson(
            "{\"_time\":-0.0015,\"_msg\":\"pre-epoch\"}",
            "_msg",
            "_time",
            TimestampUnit::Milliseconds,
        );
        assert_eq!(millis[0].ts, -2);
    }

    #[test]
    fn ndjson_preserves_product_microseconds_severity_and_typed_metadata() {
        let body =
            "{\"_time\":1700000000,\"_msg\":\"hello\",\"level\":\"warn\",\"status\":500,\"context\":{\"retry\":true}}\ninvalid";
        let (entries, errors) = parse_ndjson(body, "_msg", "_time", TimestampUnit::Microseconds);
        assert_eq!(errors, 1);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].ts, 1_700_000_000_000_000);
        assert_eq!(entries[0].level, 2);
        assert_eq!(entries[0].severity, "warning");
        assert_eq!(
            entries[0].metadata_json,
            "{\"context\":{\"retry\":true},\"status\":500}"
        );
    }

    /// Ingest parses a body a bounded chunk at a time, leaving the rest of
    /// the lines for the next chunk (#223).
    #[test]
    fn ndjson_parses_in_bounded_chunks() {
        let body = "{\"_msg\":\"a\"}\nnot json\n{\"_msg\":\"b\"}\n{\"_msg\":\"c\"}\n";
        let mut lines = body.lines().filter(|line| !line.trim().is_empty());
        let unit = TimestampUnit::Microseconds;
        let (first, errors) = parse_ndjson_lines(&mut lines, "_msg", "_time", unit, 2);
        assert_eq!((first.len(), errors), (2, 1));
        assert_eq!(first[1].message, "b");
        let (rest, errors) = parse_ndjson_lines(&mut lines, "_msg", "_time", unit, 2);
        assert_eq!((rest.len(), errors), (1, 0));
        assert_eq!(rest[0].message, "c");
        let (none, _) = parse_ndjson_lines(&mut lines, "_msg", "_time", unit, 2);
        assert!(none.is_empty());
    }

    /// Severities match case-insensitively, with aliases and syslog numbers;
    /// an unrecognized source value is kept as `level_original` (#237).
    #[test]
    fn ingest_severities_are_case_insensitive_and_keep_the_original() {
        let body = [
            r#"{"level":"ERROR"}"#,
            r#"{"level":"Warn"}"#,
            r#"{"level":"fatal"}"#,
            r#"{"level":"trace"}"#,
            r#"{"level":3}"#,
            r#"{"level":"error"}"#,
            r#"{"level":"chatty"}"#,
        ]
        .join("\n");
        let (entries, errors) = parse_ndjson(&body, "_msg", "_time", TimestampUnit::Microseconds);
        assert_eq!(errors, 0);
        let got: Vec<(&str, serde_json::Value)> = entries
            .iter()
            .map(|entry| {
                let fields: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
                (entry.severity.as_str(), fields["level_original"].clone())
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("error", serde_json::Value::Null),
                ("warning", serde_json::Value::Null),
                ("critical", serde_json::Value::Null),
                ("debug", serde_json::Value::Null),
                ("error", serde_json::Value::Null),
                ("error", serde_json::Value::Null),
                ("info", json!("chatty")),
            ]
        );
    }
}
