use std::time::Instant;

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Extension, Path, RawQuery, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use serde_json::json;
use timeless_api_common::{
    build_info, native_error, native_error_with_message, native_internal_error,
    server_build_identity, BackupRequest, Exposition, PROMETHEUS_CONTENT_TYPE, RESULT_ROWS_HEADER,
};

use crate::query::{self, Params, ReadRequest};
use crate::{
    victoria, DurationHistogram, PromQueryLimits, ScrapeTargetSet, Storage,
    DURATION_BUCKET_BOUNDS_NS,
};

const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;

pub fn router(storage: Storage) -> Router {
    router_with_limits(storage, PromQueryLimits::default())
}

pub fn router_with_limits(storage: Storage, limits: PromQueryLimits) -> Router {
    limits
        .validate()
        .expect("PromQL router limits must be valid");
    Router::new()
        .route("/live", get(liveness))
        .route("/ready", get(readiness))
        .route("/health", get(health))
        .route("/metrics", get(self_metrics))
        .route("/select/metrics/stats", get(stats))
        .route("/api/v1/flush", post(flush))
        .route("/api/v1/backup", post(backup))
        .route("/api/v1/admin/delete", post(admin_delete))
        .route("/api/v1/import", post(import_victoria))
        .route("/api/v1/import/prometheus", post(import_prometheus))
        .route(
            "/api/v1/scrape/targets",
            get(scrape_targets).put(replace_scrape_targets),
        )
        .route("/api/v1/query", get(latest).post(latest))
        .route("/api/v1/export", get(export))
        .route("/api/v1/query_range", get(range).post(range))
        .route("/api/v1/labels", get(labels))
        .route("/api/v1/label/{name}/values", get(label_values))
        .route("/api/v1/series", get(series))
        .route("/prometheus/api/v1/labels", get(prometheus_labels))
        .route(
            "/prometheus/api/v1/label/{name}/values",
            get(prometheus_label_values),
        )
        .route("/prometheus/api/v1/series", get(prometheus_series))
        .route(
            "/prometheus/api/v1/query",
            get(prometheus_instant).post(prometheus_instant),
        )
        .route(
            "/prometheus/api/v1/query_range",
            get(prometheus_range).post(prometheus_range),
        )
        .route(
            "/metricsql/api/v1/query",
            get(metricsql_instant).post(metricsql_instant),
        )
        .route(
            "/metricsql/api/v1/query_range",
            get(metricsql_range).post(metricsql_range),
        )
        .fallback(unsupported)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(Extension(limits))
        .with_state(storage)
}

async fn liveness() -> Response {
    (StatusCode::OK, Json(json!({"status": "alive"}))).into_response()
}

async fn readiness(State(storage): State<Storage>) -> Response {
    if storage.is_ready() {
        (
            StatusCode::OK,
            Json(json!({
                "status": "ready",
                "build": server_build_identity("metrics")
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "not_ready", "reason": "shutting_down"})),
        )
            .into_response()
    }
}

async fn latest(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let params = params(query, &body);
    if params.get("query").is_some() {
        prometheus_read_route(storage, limits, query::prometheus_instant_request(&params)).await
    } else {
        read_route(storage, limits, query::latest_request(&params)).await
    }
}

async fn export(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    read_route(
        storage,
        limits,
        query::export_request(&params(query, &body)),
    )
    .await
}

async fn range(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let params = params(query, &body);
    if params.get("query").is_some() {
        prometheus_read_route(storage, limits, query::prometheus_range_request(&params)).await
    } else {
        read_route(storage, limits, query::range_request(&params)).await
    }
}

async fn prometheus_instant(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::prometheus_instant_request(&params(query, &body)),
    )
    .await
}

async fn prometheus_range(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::prometheus_range_request(&params(query, &body)),
    )
    .await
}

async fn metricsql_instant(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::metricsql_instant_request(&params(query, &body)),
    )
    .await
}

async fn metricsql_range(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::metricsql_range_request(&params(query, &body)),
    )
    .await
}

async fn labels(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    read_route(
        storage,
        limits,
        query::labels_request(&params(query, &body)),
    )
    .await
}

async fn label_values(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    Path(name): Path<String>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    read_route(
        storage,
        limits,
        query::label_values_request(&params(query, &body), name),
    )
    .await
}

async fn prometheus_labels(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::labels_request(&params(query, &body)),
    )
    .await
}

async fn prometheus_label_values(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    Path(name): Path<String>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::label_values_request(&params(query, &body), name),
    )
    .await
}

async fn series(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    read_route(
        storage,
        limits,
        query::series_request(&params(query, &body), false),
    )
    .await
}

async fn prometheus_series(
    State(storage): State<Storage>,
    Extension(limits): Extension<PromQueryLimits>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    prometheus_read_route(
        storage,
        limits,
        query::series_request(&params(query, &body), true),
    )
    .await
}

fn params(query: Option<String>, body: &[u8]) -> Params {
    Params::parse(query.as_deref(), body)
}

async fn read_route(
    storage: Storage,
    limits: PromQueryLimits,
    request: Result<ReadRequest, String>,
) -> Response {
    let request = match request.and_then(|request| request.with_limits(limits)) {
        Ok(request) => request,
        Err(error) => return client_error(error),
    };
    match tokio::time::timeout(limits.deadline, storage.read(request)).await {
        Err(_) => native_query_timeout(limits.deadline),
        Ok(Ok(output)) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE.as_str(), "application/json".to_owned()),
                (RESULT_ROWS_HEADER, output.rows.to_string()),
            ],
            Bytes::from(output.body),
        )
            .into_response(),
        Ok(Err(error)) => read_error(error),
    }
}

async fn prometheus_read_route(
    storage: Storage,
    limits: PromQueryLimits,
    request: Result<ReadRequest, String>,
) -> Response {
    let request = match request.and_then(|request| request.with_limits(limits)) {
        Ok(request) => request,
        Err(error) => return prometheus_error(StatusCode::BAD_REQUEST, "bad_data", error),
    };
    match tokio::time::timeout(limits.deadline, storage.read(request)).await {
        Err(_) => prometheus_error(
            StatusCode::GATEWAY_TIMEOUT,
            "timeout",
            format!(
                "query exceeded the {}ms execution deadline",
                limits.deadline.as_millis()
            ),
        ),
        Ok(Ok(output)) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE.as_str(), "application/json".to_owned()),
                (RESULT_ROWS_HEADER, output.rows.to_string()),
            ],
            Bytes::from(output.body),
        )
            .into_response(),
        Ok(Err(error)) if crate::storage::is_retryable_read(&error) => {
            retryable_prometheus_read_error(error)
        }
        Ok(Err(error)) => prometheus_error(StatusCode::UNPROCESSABLE_ENTITY, "execution", error),
    }
}

async fn import_victoria(State(storage): State<Storage>, body: Bytes) -> Response {
    let body_bytes = body.len();
    let parse_started = Instant::now();
    let batch = victoria::parse(&body);
    let parse_duration = parse_started.elapsed();
    let points = batch.point_count();
    let import_errors = batch.errors;
    let encode_started = Instant::now();
    let blob = match batch.encode() {
        Ok(blob) => blob,
        Err(error) => return compatibility_server_error(error),
    };
    let encode_duration = encode_started.elapsed();
    match storage
        .submit_victoria_batch(
            blob,
            points,
            import_errors,
            body_bytes,
            parse_duration,
            encode_duration,
        )
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => compatibility_server_error(error),
    }
}

async fn import_prometheus(State(storage): State<Storage>, body: Bytes) -> Response {
    match storage.submit_prometheus(body).await {
        // A body that was fully read keeps the established 204 contract.
        Ok((_, 0)) => StatusCode::NO_CONTENT.into_response(),
        // A body with rejected lines says how many, the way the logs plane
        // answers its partial success: a sender that only checks the status
        // still sees not-204.
        Ok((points, errors)) => (
            StatusCode::OK,
            Json(json!({"points": points, "errors": errors})),
        )
            .into_response(),
        Err(error) => compatibility_server_error(error),
    }
}

async fn scrape_targets(State(storage): State<Storage>) -> Response {
    // Serialize the redacted view, never the storage types: the stored
    // ScrapeAuth carries bearer tokens and passwords (see scrape.rs views).
    let report = storage.scrape_targets().await;
    (
        StatusCode::OK,
        Json(crate::scrape::ScrapeTargetSetReportView::from(&report)),
    )
        .into_response()
}

async fn replace_scrape_targets(
    State(storage): State<Storage>,
    targets: Result<Json<ScrapeTargetSet>, JsonRejection>,
) -> Response {
    let Json(targets) = match targets {
        Ok(targets) => targets,
        Err(_) => {
            return native_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid_json_body",
            )
        }
    };
    match storage.replace_scrape_targets(targets).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => native_error_with_message(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "scrape_target_validation",
            error,
        ),
    }
}

async fn health(State(storage): State<Storage>) -> Response {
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
                "build": server_build_identity("metrics"),
                "series": stats.series,
                "points": stats.total_points,
                "disk_points": stats.disk_points,
                "buffered_points": stats.buffered_points,
                "raw_tier_chunks": stats.raw_tier_chunks,
                "rollup_chunks": stats.rollup_chunks,
                "admitted_batches": stats.admitted_batches,
                "admitted_points": stats.admitted_points,
                "completed_batches": stats.completed_batches,
                "completed_points": stats.completed_points,
                "failed_batches": stats.failed_batches,
                "failed_points": stats.failed_points,
                "queued_batches": stats.queued_batches,
                "queued_points": stats.queued_points,
                "in_flight_batches": stats.in_flight_batches,
                "in_flight_points": stats.in_flight_points,
                "oldest_queued_ms": stats.oldest_queued_ms,
                "import_errors": stats.import_errors,
                "database_file_bytes": stats.database_file_bytes,
                "database_wal_bytes": stats.database_wal_bytes,
                "freelist_bytes": stats.freelist_bytes,
                "otel_traces_state": stats.otel_traces.state
            })),
        )
            .into_response(),
        Err(error) => server_error("stats_execution", error),
    }
}

async fn stats(State(storage): State<Storage>) -> Response {
    match storage.stats().await {
        Ok(stats) => (StatusCode::OK, Json(stats)).into_response(),
        Err(error) => server_error("stats_execution", error),
    }
}

/// Prometheus self-metrics: the `/health` operational stats in text
/// exposition format, on the plane's own port (the VictoriaMetrics-
/// family convention), so any Prometheus-compatible scraper picks the
/// plane up with zero adapter code.
async fn self_metrics(State(storage): State<Storage>) -> Response {
    if !storage.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "# timeless-metrics-api: shutting_down\n",
        )
            .into_response();
    }
    match storage.stats().await {
        Ok(stats) => {
            let clamp = |value: u64| value.min(i64::MAX as u64) as i64;
            let mut x = Exposition::new();
            build_info(&mut x, "metrics");
            x.counter(
                "timeless_metrics_admitted_points_total",
                "Points admitted into the write path.",
                clamp(stats.admitted_points),
            );
            x.counter(
                "timeless_metrics_completed_points_total",
                "Points durably written.",
                clamp(stats.completed_points),
            );
            x.counter(
                "timeless_metrics_failed_points_total",
                "Points in failed batches.",
                clamp(stats.failed_points),
            );
            x.counter(
                "timeless_metrics_admitted_batches_total",
                "Batches admitted into the write path.",
                clamp(stats.admitted_batches),
            );
            x.counter(
                "timeless_metrics_completed_batches_total",
                "Batches durably written.",
                clamp(stats.completed_batches),
            );
            x.counter(
                "timeless_metrics_failed_batches_total",
                "Batches that failed to write.",
                clamp(stats.failed_batches),
            );
            x.counter(
                "timeless_metrics_import_errors_total",
                "Import requests rejected as unparseable.",
                clamp(stats.import_errors),
            );
            x.gauge(
                "timeless_metrics_series",
                "Distinct series tracked.",
                stats.series,
            );
            x.gauge(
                "timeless_metrics_disk_points",
                "Points resident in storage.",
                stats.disk_points,
            );
            x.gauge(
                "timeless_metrics_buffered_points",
                "Points buffered in memory ahead of flush.",
                stats.buffered_points,
            );
            x.gauge(
                "timeless_metrics_raw_tier_chunks",
                "Chunks in the raw retention tier.",
                stats.raw_tier_chunks,
            );
            x.gauge(
                "timeless_metrics_rollup_chunks",
                "Chunks in rollup tiers.",
                stats.rollup_chunks,
            );
            x.gauge(
                "timeless_metrics_rollup_single_bucket_chunks",
                "Rollup chunks holding one bucket (not yet merged). Up to three \
                 per series per rollup tier is normal, since a run of four merges; \
                 many more than that means rollup merging is not keeping up.",
                stats.rollup_single_bucket_chunks,
            );
            x.counter(
                "timeless_metrics_compaction_plans_total",
                "Times a compaction sweep was planned from the chunk index.",
                stats.extension_compaction_plans,
            );
            x.gauge(
                "timeless_metrics_compaction_planned_groups",
                "Groups the current compaction sweep still has to do.",
                stats.extension_compaction_planned_groups,
            );
            x.gauge(
                "timeless_metrics_storage_bytes",
                "Bytes of chunk payload on disk.",
                stats.bytes_on_disk,
            );
            x.gauge(
                "timeless_metrics_raw_ingested_bytes",
                "Raw bytes of all stored points at the standard 16 bytes per \
                 sample (8-byte timestamp + 8-byte value); the honest \
                 comparator for timeless_metrics_storage_bytes.",
                stats.raw_ingested_bytes,
            );
            x.gauge(
                "timeless_metrics_index_bytes",
                "SQLite index bytes beside the chunk payload; never part of \
                 a compression ratio.",
                stats.sqlite_index_bytes,
            );
            x.gauge(
                "timeless_metrics_queued_batches",
                "Batches waiting in the write queue.",
                clamp(stats.queued_batches),
            );
            x.gauge(
                "timeless_metrics_queued_points",
                "Points waiting in the write queue.",
                clamp(stats.queued_points),
            );
            x.gauge(
                "timeless_metrics_in_flight_batches",
                "Batches currently being written.",
                clamp(stats.in_flight_batches),
            );
            x.gauge(
                "timeless_metrics_in_flight_points",
                "Points currently being written.",
                clamp(stats.in_flight_points),
            );
            x.gauge(
                "timeless_metrics_oldest_queued_ms",
                "Age of the oldest queued batch in milliseconds.",
                clamp(stats.oldest_queued_ms),
            );
            x.gauge(
                "timeless_metrics_database_file_bytes",
                "Main SQLite database file size.",
                clamp(stats.database_file_bytes),
            );
            x.gauge(
                "timeless_metrics_wal_bytes",
                "SQLite write-ahead log size.",
                clamp(stats.database_wal_bytes),
            );
            x.gauge(
                "timeless_metrics_freelist_bytes",
                "Reusable free pages inside the database file.",
                stats.freelist_bytes,
            );
            let histogram = |x: &mut Exposition, name: &str, help: &str, h: &DurationHistogram| {
                x.duration_histogram(name, help, &DURATION_BUCKET_BOUNDS_NS, &h.counts, h.sum_ns);
            };
            histogram(
                &mut x,
                "timeless_metrics_maintenance_step_seconds",
                "Duration of each maintenance (compaction and rollup) step. A step \
                 holds the writer, so ingest and reads wait behind it.",
                &stats.compact_step_histogram,
            );
            x.counter(
                "timeless_metrics_maintenance_step_cpu_nanoseconds_total",
                "Writer-thread CPU time in maintenance steps. The step seconds sum \
                 less this is time the writer was blocked (locks, disk, kernel \
                 write throttling).",
                clamp(stats.compact_step_histogram.cpu_ns),
            );
            x.gauge(
                "timeless_metrics_maintenance_step_max_nanoseconds",
                "Longest maintenance step since start.",
                clamp(stats.compact_step_max_ns),
            );
            x.counter(
                "timeless_metrics_maintenance_sweeps_total",
                "Maintenance sweeps completed or abandoned.",
                clamp(stats.compact_count),
            );
            x.counter(
                "timeless_metrics_maintenance_errors_total",
                "Maintenance sweeps abandoned on an error.",
                clamp(stats.compact_errors),
            );
            x.gauge(
                "timeless_metrics_maintenance_last_sweep_steps",
                "Steps in the most recent maintenance sweep.",
                clamp(stats.compact_last_steps),
            );
            x.gauge(
                "timeless_metrics_maintenance_last_sweep_nanoseconds",
                "Time in steps during the most recent maintenance sweep.",
                clamp(stats.compact_last_total_ns),
            );
            x.gauge(
                "timeless_metrics_maintenance_last_sweep_step_max_nanoseconds",
                "Longest step of the most recent maintenance sweep.",
                clamp(stats.compact_last_step_max_ns),
            );
            x.gauge(
                "timeless_metrics_maintenance_last_sweep_finished_timestamp_seconds",
                "When the most recent maintenance sweep finished (unix seconds; 0 before the first).",
                stats.compact_last_finished_unix,
            );
            histogram(
                &mut x,
                "timeless_metrics_scheduled_flush_seconds",
                "Duration of each scheduled flush.",
                &stats.scheduled_flush_histogram,
            );
            x.counter(
                "timeless_metrics_scheduled_flush_cpu_nanoseconds_total",
                "Writer-thread CPU time in scheduled flushes.",
                clamp(stats.scheduled_flush_histogram.cpu_ns),
            );
            x.counter(
                "timeless_metrics_scheduled_flush_errors_total",
                "Scheduled flushes that failed (retried at the next interval).",
                clamp(stats.scheduled_flush_errors),
            );
            histogram(
                &mut x,
                "timeless_metrics_read_seconds",
                "Duration of each read, from request to result, including time \
                 waiting behind a writer.",
                &stats.api_read_histogram,
            );
            x.counter(
                "timeless_metrics_read_wait_nanoseconds_total",
                "Time reads spent in attempts refused behind a writer.",
                clamp(stats.api_read_wait_ns),
            );
            x.counter(
                "timeless_metrics_read_retries_total",
                "Read attempts refused behind a writer and started again.",
                clamp(stats.api_read_retries),
            );
            x.counter(
                "timeless_metrics_read_errors_total",
                "Reads that failed.",
                clamp(stats.api_read_errors),
            );
            x.counter(
                "timeless_metrics_write_busy_retries_total",
                "Writes (ingest, flush, maintenance) attempted again after a busy \
                 refusal, such as the writer waiting out its gate behind a long read.",
                clamp(stats.write_busy_retries),
            );
            x.gauge(
                "timeless_metrics_wal_high_water_bytes",
                "Largest write-ahead log seen after a flush or maintenance step.",
                clamp(stats.wal_high_water_bytes),
            );
            timeless_api_common::otel::expose_health(&mut x, "metrics", &stats.otel_traces);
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

async fn flush(State(storage): State<Storage>) -> Response {
    let started = Instant::now();
    match storage.flush().await {
        Ok(mut report) => {
            report.api_request_ns = duration_ns(started.elapsed());
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(error) => server_error("flush_execution", error),
    }
}

async fn backup(
    State(storage): State<Storage>,
    request: Result<Json<BackupRequest>, JsonRejection>,
) -> Response {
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

/// Delete the raw and rollup chunks of the series matching a label scope,
/// from a window. Chunks are the deletion unit, so the window is widened to
/// whole chunks — the answer reports the deletion as chunks deleted, not
/// points held in the window.
async fn admin_delete(
    State(storage): State<Storage>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let params = params(query, &body);
    let selectors = match query::parse_selectors(&params) {
        Ok(selectors) => selectors,
        Err(error) => return client_error(error),
    };
    if selectors.len() != 1 {
        return client_error(
            "delete scope accepts exactly one match[] selector (e.g. {node=\"ohm\"})".to_string(),
        );
    }
    let metric = match &selectors[0].metric {
        query::MetricSelection::Exact(name) => name.clone(),
        query::MetricSelection::All => String::new(),
        _ => {
            return client_error(
                "delete scope supports an exact metric (e.g. m{label=\"v\"}) or no metric (e.g. {label=\"v\"})".to_string(),
            )
        }
    };
    let start = match query::parse_time("start", params.get("start"), 0) {
        Ok(start) => start,
        Err(error) => return client_error(error),
    };
    let stop = match query::parse_time("end", params.get("end"), query::now_seconds()) {
        Ok(stop) => stop,
        Err(error) => return client_error(error),
    };
    if start > stop {
        return client_error("end must not be before start".to_string());
    }
    match storage
        .delete_by_scope(start, stop, &metric, selectors[0].filter.pushdown_json())
        .await
    {
        Ok(chunks_deleted) => (
            StatusCode::OK,
            Json(json!({"status": "ok", "chunks_deleted": chunks_deleted})),
        )
            .into_response(),
        Err(error) => server_error("delete_execution", error),
    }
}

fn duration_ns(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn server_error(reason: &'static str, error: String) -> Response {
    native_internal_error("metrics", reason, error)
}

/// Compatibility endpoints retain the established Prometheus/Victoria shape.
fn compatibility_server_error(error: String) -> Response {
    eprintln!("timeless-metrics-api: compatibility endpoint internal error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"status": "error", "error": "internal"})),
    )
        .into_response()
}

fn read_error(error: String) -> Response {
    if error.starts_with("query exceeded the maximum")
        || error.starts_with("query range is too wide")
        || error.starts_with("query range bucket timestamp overflows")
        || error.starts_with("rollup resolution")
        || error.starts_with("requested rollup resolution")
        || error.starts_with("raw samples written after this tier was rolled up")
        || error.starts_with("overlapping rollup buckets")
        || error.starts_with("rollup coverage has too many raw gaps")
        || error.starts_with("effective range resolution overflows")
        || error.starts_with("aggregate=")
        || error.contains("work point limit")
        || error.contains("storage point limit")
        || error.contains("catalog byte limit")
    {
        return client_error(error);
    }
    if !crate::storage::is_retryable_read(&error) {
        return server_error("query_execution", error);
    }
    eprintln!("timeless-metrics-api: transient read conflict: {error}");
    let mut response = native_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "temporarily_unavailable",
        "storage_busy",
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, "1".parse().unwrap());
    response
}

fn retryable_prometheus_read_error(error: String) -> Response {
    eprintln!("timeless-metrics-api: transient read conflict: {error}");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        Json(json!({
            "status": "error",
            "errorType": "unavailable",
            "error": "storage is temporarily busy; retry request"
        })),
    )
        .into_response()
}

fn client_error(error: String) -> Response {
    native_error_with_message(
        StatusCode::BAD_REQUEST,
        "invalid_query",
        "query_validation",
        error,
    )
}

fn native_query_timeout(deadline: std::time::Duration) -> Response {
    (
        StatusCode::GATEWAY_TIMEOUT,
        Json(json!({
            "error": "timeout",
            "reason": "query_deadline",
            "deadline_ms": deadline.as_millis()
        })),
    )
        .into_response()
}

async fn unsupported() -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({"error": "unsupported_capability", "reason": "unsupported_route"})),
    )
        .into_response()
}

fn prometheus_error(status: StatusCode, error_type: &str, error: String) -> Response {
    (
        status,
        Json(json!({"status": "error", "errorType": error_type, "error": error})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use serde_json::Value;

    async fn response_json(response: Response) -> Value {
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap()
    }

    #[tokio::test]
    async fn writer_gate_exhaustion_is_a_retryable_service_response() {
        let response = read_error(
            "collect metric discovery: table metric_samples read is blocked by another \
             connection's active write transaction — retry, as for SQLITE_BUSY"
                .into(),
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
        assert_eq!(
            response_json(response).await,
            json!({"error": "temporarily_unavailable", "reason": "storage_busy"})
        );

        let prometheus = retryable_prometheus_read_error(
            "database is busy while collecting metric discovery".into(),
        );
        assert_eq!(prometheus.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(prometheus.headers().get(header::RETRY_AFTER).unwrap(), "1");
        assert_eq!(
            response_json(prometheus).await,
            json!({
                "status": "error",
                "errorType": "unavailable",
                "error": "storage is temporarily busy; retry request"
            })
        );
    }

    #[tokio::test]
    async fn native_query_errors_use_stable_codes_without_internal_detail() {
        let invalid = client_error("metric is required".into());
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_json(invalid).await,
            json!({
                "error": "invalid_query",
                "reason": "query_validation",
                "message": "metric is required"
            })
        );

        let timeout = native_query_timeout(std::time::Duration::from_millis(25));
        assert_eq!(timeout.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            response_json(timeout).await,
            json!({"error": "timeout", "reason": "query_deadline", "deadline_ms": 25})
        );

        let internal = read_error("corrupt metrics frame at /secret/customer.db".into());
        assert_eq!(internal.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response_json(internal).await,
            json!({"error": "internal", "reason": "query_execution"})
        );
    }
}
