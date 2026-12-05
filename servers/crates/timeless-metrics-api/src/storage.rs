use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex as StdMutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use rusqlite::types::Value as SqlValue;
use rusqlite::{params, Connection};
use serde::Serialize;
use timeless_api_common::{
    acquire_database_lease, apply_schema_ledger, checkpoint_wal, create_verified_backup,
    periodic_wal_checkpoint, preflight_database, preflight_extension, require_current_schema,
    require_query_surface, BackupReport, BytesGate, DataPlaneSpec, DatabaseLease,
};
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::query::{self, QueryFeatures, ReadKind, ReadOutput, ReadRequest};
use crate::scrape::{ScrapeController, ScrapeTargetSet, ScrapeTargetSetReport};
use crate::telemetry::{CompactionTelemetry, CompactionWork};
use timeless_api_common::otel::{ExporterHealth, OtelTracesStats};

/// Maximum metrics series and rollup groups handled by one scheduled
/// maintenance transaction. Production-scale compact/rollup sweeps are
/// resumed across many commits so reads and ingestion never wait behind one
/// full sweep.
///
/// The point and byte budgets bound a step's work when chunks are large;
/// when they hold a handful of points each — a fleet scraped every few
/// minutes — only this cap binds, and it sets the number of transactions.
/// At 64, a 550k-series sweep was ~8,900 steps, each paying a commit, a
/// rollup step, the pause, and a WAL rewrite of every page it touched for
/// a few KB of change. At 1,024 the same sweep is ~550 steps of tens of
/// milliseconds each; 4,096 halved the steps again for little more, at
/// three to four times the hold per step (#121).
const COMPACT_STEP_WORK_ITEMS: usize = 1024;
const COMPACT_STEP_INPUT_POINTS: usize = 256 * 1024;
const COMPACT_STEP_INPUT_BYTES: u64 = 4 * 1024 * 1024;
/// The pause between two steps of a sweep, in which queued writes are
/// taken. Reads need none: a read does not wait for a step, and a step
/// does not wait for a read (#143).
const COMPACT_STEP_PAUSE: Duration = Duration::from_millis(10);

/// The release migration and embedded Elixir engine have always used
/// `metric_samples`. The POC server used `metrics` before the release boundary
/// was established, so it remains a supported single-table database shape.
/// Keeping the name as a closed enum makes every formatted SQL identifier
/// trusted while preventing the server from opening two independent stores.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum MetricsTable {
    #[default]
    Canonical,
    Poc,
}

impl MetricsTable {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Canonical => "metric_samples",
            Self::Poc => "metrics",
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StorageStats {
    #[serde(flatten)]
    pub sum_profile: query::InstantSumProfile,
    pub module: String,
    pub raw_retention_seconds: u64,
    pub table_retention_seconds: Option<i64>,
    pub rollup_tiers: Option<String>,
    pub series: i64,
    pub chunks: i64,
    pub raw_tier_chunks: i64,
    pub rollup_chunks: i64,
    /// Rollup chunks holding one bucket: unmerged ones. Up to three per
    /// series per tier is normal (a run of four merges), so on a healthy
    /// store they can outnumber the merged chunks; many more than
    /// `3 x series x tiers` means rollup merging is not keeping up (#137).
    pub rollup_single_bucket_chunks: i64,
    pub disk_points: i64,
    pub buffered_points: i64,
    pub total_points: i64,
    pub bytes_on_disk: i64,
    pub bytes_per_point: f64,
    // The raw comparator for compression reporting: 16 bytes per sample
    // (8-byte timestamp + 8-byte value; series identity is the amortized
    // catalog, not the row). Derived from durable point counts, so it is
    // lifetime-accurate across restarts, unlike since-open counters.
    pub raw_ingested_bytes: i64,
    pub buffer_memory_bytes: i64,
    pub oldest_timestamp_seconds: Option<i64>,
    pub newest_timestamp_seconds: Option<i64>,

    // These are deliberately named by unit. Row counts are not byte sizes.
    pub series_index_entries: i64,
    pub raw_chunk_index_entries: i64,
    pub rollup_index_entries: i64,
    pub sqlite_index_bytes: i64,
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
    pub admitted_batches: u64,
    pub admitted_points: u64,
    pub completed_batches: u64,
    pub completed_points: u64,
    pub failed_batches: u64,
    pub failed_points: u64,
    pub queued_batches: u64,
    pub queued_points: u64,
    pub in_flight_batches: u64,
    pub in_flight_points: u64,
    pub oldest_queued_ms: u64,
    pub queued_unknown_point_batches: u64,
    pub admitted_body_bytes: u64,
    pub completed_body_bytes: u64,
    pub queued_body_bytes: u64,
    pub in_flight_body_bytes: u64,
    pub import_errors: u64,

    pub api_ingest_requests: u64,
    pub api_victoria_requests: u64,
    pub api_prometheus_requests: u64,
    pub api_parse_ns: u64,
    pub api_batch_encode_ns: u64,
    pub api_admission_wait_ns: u64,
    pub api_queue_wait_ns: u64,
    pub api_queue_wait_max_ns: u64,
    pub api_sqlite_insert_ns: u64,
    pub api_stats_count: u64,
    pub api_stats_total_ns: u64,
    pub api_stats_sqlite_ns: u64,
    pub api_stats_retries: u64,
    pub api_read_requests: u64,
    pub api_latest_requests: u64,
    pub api_export_requests: u64,
    pub api_range_requests: u64,
    pub api_discovery_requests: u64,
    pub api_promql_requests: u64,
    pub api_read_in_flight: u64,
    pub api_read_cancelled: u64,
    pub api_read_total_ns: u64,
    pub api_read_errors: u64,
    pub api_read_retries: u64,
    pub api_read_frame_bytes: u64,
    pub api_read_response_bytes: u64,
    pub api_read_result_series: u64,
    pub api_read_result_points: u64,
    pub api_promql_intermediate_points: u64,
    pub api_flush_count: u64,
    pub api_flush_total_ns: u64,
    pub api_flush_sqlite_ns: u64,
    pub api_flush_errors: u64,
    pub scheduled_flush_count: u64,
    pub scheduled_flush_total_ns: u64,
    pub scheduled_flush_errors: u64,
    pub compact_count: u64,
    pub compact_step_count: u64,
    pub compact_total_ns: u64,
    pub compact_step_max_ns: u64,
    pub compact_yield_count: u64,
    pub compact_yield_total_ns: u64,
    pub compact_errors: u64,
    /// Every maintenance step, by duration; `cpu_ns` is the writer
    /// thread's, so `sum_ns - cpu_ns` is time the writer was blocked.
    pub compact_step_histogram: DurationHistogram,
    /// The most recent sweep: steps, time in steps, its longest step, and
    /// when it finished (unix seconds; 0 before the first).
    pub compact_last_steps: u64,
    pub compact_last_total_ns: u64,
    pub compact_last_step_max_ns: u64,
    pub compact_last_finished_unix: i64,
    /// Every scheduled flush, by duration, with the writer thread's CPU.
    pub scheduled_flush_histogram: DurationHistogram,
    /// Every read, by duration from request to result (CPU not measured).
    pub api_read_histogram: DurationHistogram,
    /// Time reads spent in attempts refused behind a writer and the pauses
    /// between them; part of `api_read_total_ns`.
    pub api_read_wait_ns: u64,
    /// Largest write-ahead log seen after a flush or maintenance step.
    pub wal_high_water_bytes: u64,
    /// Writes (ingest batches, flushes, maintenance steps) attempted again
    /// after a busy refusal: the writer had waited out its gate behind a
    /// reader, or SQLite reported the file busy.
    pub write_busy_retries: u64,
    pub prune_count: u64,
    pub prune_total_ns: u64,
    pub prune_errors: u64,
    pub checkpoint_count: u64,
    pub checkpoint_total_ns: u64,
    pub checkpoint_errors: u64,
    pub backup_count: u64,
    pub backup_total_ns: u64,
    pub backup_errors: u64,
    /// OpenTelemetry compaction-span exporter health (issue #55); `state`
    /// is `disabled` when no endpoint is configured.
    pub otel_traces: OtelTracesStats,
    pub extension_prometheus_ingest_batches: i64,
    pub extension_prometheus_ingest_points: i64,
    pub extension_prometheus_ingest_errors: i64,
    pub extension_prometheus_ingest_total_ns: i64,
    pub extension_compaction_raw_steps: i64,
    pub extension_compaction_raw_chunks: i64,
    pub extension_compaction_raw_points: i64,
    pub extension_compaction_raw_input_bytes: i64,
    pub extension_compaction_raw_output_bytes: i64,
    pub extension_compaction_raw_total_ns: i64,
    pub extension_compaction_merge_steps: i64,
    pub extension_compaction_merge_chunks: i64,
    pub extension_compaction_merge_points: i64,
    pub extension_compaction_merge_input_bytes: i64,
    pub extension_compaction_merge_output_bytes: i64,
    pub extension_compaction_merge_total_ns: i64,
    pub extension_compaction_plans: i64,
    pub extension_compaction_planned_groups: i64,
    pub extension_raw_batch_query_count: i64,
    pub extension_raw_batch_query_total_ns: i64,
    pub extension_raw_batch_query_series_considered: i64,
    pub extension_raw_batch_query_candidate_chunks: i64,
    pub extension_raw_batch_query_payload_bytes_read: i64,
    pub extension_raw_batch_query_decoded_points: i64,
    pub extension_raw_batch_query_buffered_points_considered: i64,
    pub extension_raw_batch_query_returned_points: i64,
    pub extension_window_batch_query_count: i64,
    pub extension_window_batch_query_total_ns: i64,
    pub extension_window_batch_query_series_considered: i64,
    pub extension_window_batch_query_candidate_chunks: i64,
    pub extension_window_batch_query_payload_bytes_read: i64,
    pub extension_window_batch_query_decoded_points: i64,
    pub extension_window_batch_query_buffered_points_considered: i64,
    pub extension_window_batch_query_returned_points: i64,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct FlushReport {
    pub status: String,
    pub through_batches: u64,
    pub through_points: u64,
    pub completed_batches: u64,
    pub completed_points: u64,
    pub failed_batches: u64,
    pub failed_points: u64,
    pub queued_batches: u64,
    pub queued_points: u64,
    pub in_flight_batches: u64,
    pub in_flight_points: u64,
    pub flush_sqlite_ns: u64,
    pub api_request_ns: u64,
}

/// Upper bounds, in nanoseconds, of the buckets a [`DurationHistogram`]
/// counts into: 10 ms, 50 ms, 100 ms, 500 ms, 1 s, 5 s, 10 s, and above.
pub const DURATION_BUCKET_BOUNDS_NS: [u64; 7] = [
    10_000_000,
    50_000_000,
    100_000_000,
    500_000_000,
    1_000_000_000,
    5_000_000_000,
    10_000_000_000,
];

/// How long one kind of operation has taken, since the server started: a
/// count per duration bucket, the total, the longest, and the CPU time the
/// thread doing it used. Wall time less CPU time is time spent blocked — on
/// a lock, on the disk, or throttled by the kernel — which a total and a
/// lifetime maximum cannot tell from computation (#141).
#[derive(Clone, Copy, Debug, Default, Serialize, PartialEq, Eq)]
pub struct DurationHistogram {
    /// One count per bound in [`DURATION_BUCKET_BOUNDS_NS`], then one for
    /// everything longer. Not cumulative.
    pub counts: [u64; 8],
    pub sum_ns: u64,
    pub max_ns: u64,
    /// CPU time of the thread across the same operations; 0 where it is
    /// not measured.
    pub cpu_ns: u64,
}

impl DurationHistogram {
    fn record(&mut self, wall_ns: u64, cpu_ns: u64) {
        let bucket = DURATION_BUCKET_BOUNDS_NS
            .iter()
            .position(|bound| wall_ns <= *bound)
            .unwrap_or(DURATION_BUCKET_BOUNDS_NS.len());
        self.counts[bucket] = self.counts[bucket].saturating_add(1);
        self.sum_ns = self.sum_ns.saturating_add(wall_ns);
        self.max_ns = self.max_ns.max(wall_ns);
        self.cpu_ns = self.cpu_ns.saturating_add(cpu_ns);
    }

    pub fn count(&self) -> u64 {
        self.counts
            .iter()
            .fold(0, |total, count| total.saturating_add(*count))
    }
}

/// CPU time the calling thread has used, in nanoseconds; 0 where the
/// platform has no per-thread clock.
fn thread_cpu_ns() -> u64 {
    #[cfg(unix)]
    {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `time` is a valid timespec for the call to fill.
        if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } == 0 {
            return (time.tv_sec as u64)
                .saturating_mul(1_000_000_000)
                .saturating_add(time.tv_nsec as u64);
        }
    }
    0
}

/// What a read cost beyond its own work: attempts refused behind a writer.
#[derive(Clone, Copy, Debug, Default)]
struct ReadAttempts {
    retries: u64,
    /// Time in refused attempts and the pauses between them.
    wait_ns: u64,
}

#[derive(Default)]
struct ApiProfile {
    sum_profile: query::InstantSumProfile,
    pending: VecDeque<PendingBatch>,
    in_flight_batches: u64,
    in_flight_points: u64,
    in_flight_body_bytes: u64,
    admitted_batches: u64,
    admitted_points: u64,
    admitted_body_bytes: u64,
    completed_batches: u64,
    completed_points: u64,
    completed_body_bytes: u64,
    failed_batches: u64,
    failed_points: u64,
    import_errors: u64,
    ingest_requests: u64,
    victoria_requests: u64,
    prometheus_requests: u64,
    parse_ns: u64,
    batch_encode_ns: u64,
    admission_wait_ns: u64,
    queue_wait_ns: u64,
    queue_wait_max_ns: u64,
    sqlite_insert_ns: u64,
    stats_count: u64,
    stats_total_ns: u64,
    stats_sqlite_ns: u64,
    stats_retries: u64,
    read_requests: u64,
    latest_requests: u64,
    export_requests: u64,
    range_requests: u64,
    discovery_requests: u64,
    promql_requests: u64,
    read_in_flight: u64,
    read_cancelled: u64,
    read_total_ns: u64,
    read_errors: u64,
    read_retries: u64,
    read_frame_bytes: u64,
    read_response_bytes: u64,
    read_result_series: u64,
    read_result_points: u64,
    promql_intermediate_points: u64,
    explicit_flush_count: u64,
    explicit_flush_total_ns: u64,
    explicit_flush_sqlite_ns: u64,
    explicit_flush_errors: u64,
    scheduled_flush_count: u64,
    scheduled_flush_total_ns: u64,
    scheduled_flush_errors: u64,
    compact_count: u64,
    compact_step_count: u64,
    compact_total_ns: u64,
    compact_step_max_ns: u64,
    compact_yield_count: u64,
    compact_yield_total_ns: u64,
    compact_errors: u64,
    compact_steps: DurationHistogram,
    compact_last_steps: u64,
    compact_last_total_ns: u64,
    compact_last_step_max_ns: u64,
    compact_last_finished_unix: i64,
    write_busy_retries: u64,
    scheduled_flushes: DurationHistogram,
    reads: DurationHistogram,
    read_wait_ns: u64,
    wal_high_water_bytes: u64,
    prune_count: u64,
    prune_total_ns: u64,
    prune_errors: u64,
    checkpoint_count: u64,
    checkpoint_total_ns: u64,
    checkpoint_errors: u64,
    backup_count: u64,
    backup_total_ns: u64,
    backup_errors: u64,
    last_error: Option<String>,
}

struct PendingBatch {
    queued_at: Instant,
    points: Option<usize>,
    body_bytes: usize,
}

#[derive(Clone, Copy)]
enum IngestFormat {
    Internal,
    Victoria,
    Prometheus,
}

struct Admission {
    points: Option<usize>,
    body_bytes: usize,
    import_errors: usize,
    parse_duration: Duration,
    encode_duration: Duration,
    format: IngestFormat,
}

#[derive(Clone, Copy)]
struct IngestOutcome {
    /// Points the body was stored as (0 for a fully unreadable body).
    points: usize,
    /// Rejected lines this request reports to the caller.
    import_errors: usize,
    /// Rejected lines this request accounts as profile errors. The prometheus
    /// route reports its rejected lines through the extension's cumulative
    /// counter (which /health combines), so only the reserved-protocol-version
    /// marker accounts here; the named route accounts its server-parsed errors
    /// at admission time.
    profile_errors: usize,
}

enum WriteCommand {
    IngestNamed {
        blob: Vec<u8>,
        points: usize,
        body_bytes: usize,
        reply: oneshot::Sender<Result<(usize, usize), String>>,
    },
    IngestPrometheus {
        body: Bytes,
        body_bytes: usize,
        reply: oneshot::Sender<Result<(usize, usize), String>>,
    },
    Barrier(oneshot::Sender<Result<(), String>>),
    Flush {
        through_batches: u64,
        explicit: bool,
        reply: oneshot::Sender<Result<FlushReport, String>>,
    },
    CompactStep {
        cutoff_ts: i64,
        /// The sweep this step belongs to: the extension runs at most one
        /// rollup cycle per sweep (#123).
        sweep: u64,
        /// Whether to say what the step did: reading the extension's
        /// counters walks its whole index, twice a step, and only a traced
        /// sweep has a use for the answer.
        with_work: bool,
        reply: oneshot::Sender<(Result<CompactStepResult, String>, u64)>,
    },
    Prune {
        cutoff_seconds: i64,
        reply: oneshot::Sender<Result<(), String>>,
    },
    DeleteByScope {
        start: i64,
        stop: i64,
        metric: String,
        filter: String,
        reply: oneshot::Sender<Result<usize, String>>,
    },
    Backup {
        destination: PathBuf,
        reply: oneshot::Sender<Result<BackupReport, String>>,
    },
    WalCheckpoint(oneshot::Sender<Result<(), String>>),
    Shutdown(oneshot::Sender<Result<(), String>>),
}

struct CompactStepResult {
    more: bool,
    work: CompactionWork,
}

enum ReadCommand {
    Stats(oneshot::Sender<Result<(StorageStats, u64, u64), String>>),
    Query {
        request: Box<ReadRequest>,
        cancelled: Arc<AtomicBool>,
        reply: oneshot::Sender<(Result<ReadOutput, String>, ReadAttempts)>,
    },
    Shutdown,
}

struct StorageInner {
    /// At most one backup at a time: it occupies the single writer
    /// for its whole duration (see SingleFlight).
    backup_guard: timeless_api_common::SingleFlight,
    writer: mpsc::Sender<WriteCommand>,
    /// One queue every reader takes from: a request goes to whichever
    /// reader is free, not to a fixed one in rotation, where it waited
    /// behind a slow query while another reader idled (#190).
    readers: mpsc::Sender<ReadCommand>,
    reader_count: usize,
    profile: Arc<StdMutex<ApiProfile>>,
    admission: Mutex<()>,
    joins: Mutex<Vec<JoinHandle<Result<(), String>>>>,
    lease: StdMutex<Option<DatabaseLease>>,
    database_path: PathBuf,
    raw_retention: Duration,
    queue_capacity: usize,
    gate: BytesGate,
    shutting_down: AtomicBool,
    scrape: ScrapeController,
    /// Set once by the server after the exporter starts; stats read it.
    otel_health: std::sync::OnceLock<Arc<ExporterHealth>>,
}

#[derive(Clone)]
pub struct Storage(Arc<StorageInner>);

impl Storage {
    pub fn is_ready(&self) -> bool {
        !self.0.shutting_down.load(Ordering::Acquire)
    }

    /// Expose the OpenTelemetry exporter's health through `stats()`. Only
    /// the first attachment takes effect.
    pub(crate) fn attach_otel_health(&self, health: Arc<ExporterHealth>) {
        let _ = self.0.otel_health.set(health);
    }

    pub async fn replace_scrape_targets(&self, set: ScrapeTargetSet) -> Result<(), String> {
        self.0.scrape.replace(self.clone(), set).await
    }

    pub async fn scrape_targets(&self) -> ScrapeTargetSetReport {
        self.0.scrape.report().await
    }

    /// Upper bound on payload bytes queued ahead of the writer. Batches
    /// are ≤ 10 MiB each and the channel holds `queue_batches` of them,
    /// so the historical worst case was `queue_batches × 10 MiB`
    /// (256 × 10 MiB = 2.5 GiB by default). The default gate tightens
    /// that to 128 MiB of queued payload.
    pub const DEFAULT_QUEUE_BYTES: usize = 128 * 1024 * 1024;

    pub fn start(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        raw_retention: Duration,
    ) -> Result<Self, String> {
        Self::start_with_queue_bytes(
            database_path,
            extension_path,
            reader_connections,
            queue_batches,
            raw_retention,
            Self::DEFAULT_QUEUE_BYTES,
        )
    }

    pub fn start_with_queue_bytes(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        raw_retention: Duration,
        queue_bytes: usize,
    ) -> Result<Self, String> {
        Self::start_with_queue_bytes_and_rollups(
            database_path,
            extension_path,
            reader_connections,
            queue_batches,
            raw_retention,
            queue_bytes,
            None,
        )
    }

    pub fn start_with_queue_bytes_and_rollups(
        database_path: PathBuf,
        extension_path: PathBuf,
        reader_connections: usize,
        queue_batches: usize,
        raw_retention: Duration,
        queue_bytes: usize,
        rollups: Option<&str>,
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
        let lease = acquire_database_lease(&database_path, "metrics")?;
        let database_path = lease.database_path().to_path_buf();
        let profile = Arc::new(StdMutex::new(ApiProfile::default()));

        let (writer_tx, writer_rx) = mpsc::channel(queue_batches);
        let (ready_tx, ready_rx) = std_mpsc::channel();
        let writer_db = database_path.clone();
        let writer_ext = extension_path.clone();
        let writer_profile = Arc::clone(&profile);
        let writer_rollups = rollups.map(str::to_owned);
        let writer_join = thread::Builder::new()
            .name("timeless-metrics-writer".into())
            .spawn(move || {
                writer_main(
                    writer_db,
                    writer_ext,
                    writer_rollups,
                    writer_rx,
                    ready_tx,
                    writer_profile,
                )
            })
            .map_err(|error| format!("spawn SQLite writer: {error}"))?;
        let table = match ready_rx.recv() {
            Ok(Ok(table)) => table,
            Ok(Err(error)) => {
                drop(writer_tx);
                let _ = writer_join.join();
                return Err(error);
            }
            Err(_) => {
                drop(writer_tx);
                let _ = writer_join.join();
                return Err("SQLite writer exited during startup".into());
            }
        };

        let mut joins = vec![writer_join];
        let (reader_tx, reader_rx) = mpsc::channel(queue_batches);
        let reader_rx = Arc::new(StdMutex::new(reader_rx));
        for number in 0..reader_connections {
            let (ready_tx, ready_rx) = std_mpsc::channel();
            let reader_db = database_path.clone();
            let reader_ext = extension_path.clone();
            let commands = Arc::clone(&reader_rx);
            let join = thread::Builder::new()
                .name(format!("timeless-metrics-reader-{number}"))
                .spawn(move || reader_main(reader_db, reader_ext, table, commands, ready_tx))
                .map_err(|error| format!("spawn SQLite reader {number}: {error}"))?;
            match ready_rx.recv() {
                Ok(Ok(())) => {
                    joins.push(join);
                }
                Ok(Err(error)) => {
                    drop(reader_tx);
                    let _ = join.join();
                    drop(writer_tx);
                    for join in joins {
                        let _ = join.join();
                    }
                    return Err(error);
                }
                Err(_) => {
                    drop(reader_tx);
                    let _ = join.join();
                    drop(writer_tx);
                    for join in joins {
                        let _ = join.join();
                    }
                    return Err(format!("SQLite reader {number} exited during startup"));
                }
            }
        }

        Ok(Self(Arc::new(StorageInner {
            writer: writer_tx,
            readers: reader_tx,
            reader_count: reader_connections,
            profile,
            admission: Mutex::new(()),
            joins: Mutex::new(joins),
            lease: StdMutex::new(Some(lease)),
            database_path,
            raw_retention,
            queue_capacity: queue_batches,
            gate: BytesGate::new(queue_bytes as u64),
            shutting_down: AtomicBool::new(false),
            backup_guard: timeless_api_common::SingleFlight::new(),
            scrape: ScrapeController::default(),
            otel_health: std::sync::OnceLock::new(),
        })))
    }

    /// Internal contract seam used by extension-backed tests. Production HTTP
    /// named batches enter through submit_victoria_batch so request telemetry
    /// remains complete.
    pub async fn submit_named_batch(&self, blob: Vec<u8>, points: usize) -> Result<(), String> {
        let body_bytes = blob.len();
        self.admit_ingest(
            WriteCommand::IngestNamed {
                blob,
                points,
                body_bytes,
                // admit_ingest attaches the real reply channel.
                reply: oneshot::channel().0,
            },
            Admission {
                points: Some(points),
                body_bytes,
                import_errors: 0,
                parse_duration: Duration::ZERO,
                encode_duration: Duration::ZERO,
                format: IngestFormat::Internal,
            },
        )
        .await
        .map(|_| ())
    }

    pub async fn submit_victoria_batch(
        &self,
        blob: Vec<u8>,
        points: usize,
        import_errors: usize,
        body_bytes: usize,
        parse_duration: Duration,
        encode_duration: Duration,
    ) -> Result<(), String> {
        self.admit_ingest(
            WriteCommand::IngestNamed {
                blob,
                points,
                body_bytes,
                // admit_ingest attaches the real reply channel.
                reply: oneshot::channel().0,
            },
            Admission {
                points: Some(points),
                body_bytes,
                import_errors,
                parse_duration,
                encode_duration,
                format: IngestFormat::Victoria,
            },
        )
        .await
        .map(|_| ())
    }

    pub async fn submit_prometheus(&self, body: Bytes) -> Result<(usize, usize), String> {
        let body_bytes = body.len();
        self.admit_ingest(
            // admit_ingest attaches the real reply channel; the dangling
            // one here is never observed.
            WriteCommand::IngestPrometheus {
                body,
                body_bytes,
                reply: oneshot::channel().0,
            },
            Admission {
                points: None,
                body_bytes,
                import_errors: 0,
                parse_duration: Duration::ZERO,
                encode_duration: Duration::ZERO,
                format: IngestFormat::Prometheus,
            },
        )
        .await
    }

    async fn admit_ingest(
        &self,
        mut command: WriteCommand,
        admission: Admission,
    ) -> Result<(usize, usize), String> {
        let admission_started = Instant::now();
        let _ordered = self.0.admission.lock().await;
        // M5: bound queued PAYLOAD bytes, not just batch count. The gate
        // is held until the writer has applied the batch (the reply the
        // writer sends below), so in-flight bytes can never exceed the
        // gate. An oversized batch clamps to the full gate and is
        // admitted alone rather than deadlocking the producer.
        let gate_permit = self.0.gate.acquire(admission.body_bytes).await;
        let permit = self
            .0
            .writer
            .reserve()
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        let admission_ns = elapsed_ns(admission_started);
        {
            let mut profile = profile_lock(&self.0.profile);
            profile.pending.push_back(PendingBatch {
                queued_at: Instant::now(),
                points: admission.points,
                body_bytes: admission.body_bytes,
            });
            profile.admitted_batches = profile.admitted_batches.saturating_add(1);
            profile.admitted_points = profile
                .admitted_points
                .saturating_add(admission.points.unwrap_or(0) as u64);
            profile.admitted_body_bytes = profile
                .admitted_body_bytes
                .saturating_add(admission.body_bytes as u64);
            profile.import_errors = profile
                .import_errors
                .saturating_add(admission.import_errors as u64);
            profile.parse_ns = profile
                .parse_ns
                .saturating_add(duration_ns(admission.parse_duration));
            profile.batch_encode_ns = profile
                .batch_encode_ns
                .saturating_add(duration_ns(admission.encode_duration));
            profile.admission_wait_ns = profile.admission_wait_ns.saturating_add(admission_ns);
            match admission.format {
                IngestFormat::Internal => {}
                IngestFormat::Victoria => {
                    profile.ingest_requests = profile.ingest_requests.saturating_add(1);
                    profile.victoria_requests = profile.victoria_requests.saturating_add(1);
                }
                IngestFormat::Prometheus => {
                    profile.ingest_requests = profile.ingest_requests.saturating_add(1);
                    profile.prometheus_requests = profile.prometheus_requests.saturating_add(1);
                }
            }
        }
        // The reply doubles as the M5 release signal: the gate permit
        // below is dropped only after the writer has applied the batch,
        // so queued bytes track what the channel actually holds.
        let (reply_tx, reply_rx) = oneshot::channel();
        match &mut command {
            WriteCommand::IngestNamed { reply, .. } => *reply = reply_tx,
            WriteCommand::IngestPrometheus { reply, .. } => *reply = reply_tx,
            _ => unreachable!("admit_ingest only admits ingest commands"),
        }
        permit.send(command);
        // The admission lock only orders queue-slot reservation; it must
        // drop before the apply wait, or one slow apply would block every
        // later admission (and flush/backup admission behind it).
        drop(_ordered);
        // Unlike the traces/logs planes this is a contract change:
        // a failed insert is now reported to the caller directly (it was
        // previously deferred to the next flush/backup/barrier).
        let result = reply_rx
            .await
            .unwrap_or_else(|_| Err("SQLite writer stopped before ingest completed".to_string()));
        drop(gate_permit);
        result
    }

    /// Proves that every previously admitted batch completed its SQLite
    /// statement. It does not flush extension buffers or alter durability.
    pub async fn barrier(&self) -> Result<(), String> {
        let _ordered = self.0.admission.lock().await;
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::Barrier(reply_tx))
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        drop(_ordered);
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before barrier".to_string())?
    }

    /// Delete the raw and rollup chunks of the series matching a scope.
    /// Returns the number of chunks deleted (raw + rollup) — the deletion
    /// is chunk-granular, so the window is widened to whole chunks.
    pub async fn delete_by_scope(
        &self,
        start: i64,
        stop: i64,
        metric: &str,
        filter: &str,
    ) -> Result<usize, String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::DeleteByScope {
                start,
                stop,
                metric: metric.to_string(),
                filter: filter.to_string(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before delete completed".to_string())?
    }

    pub async fn flush(&self) -> Result<FlushReport, String> {
        self.flush_ordered(true).await
    }

    pub async fn schedule_flush(&self) -> Result<(), String> {
        self.flush_ordered(false).await.map(|_| ())
    }

    async fn flush_ordered(&self, explicit: bool) -> Result<FlushReport, String> {
        let total_started = Instant::now();
        let _ordered = self.0.admission.lock().await;
        let through_batches = {
            let profile = profile_lock(&self.0.profile);
            profile.admitted_batches
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::Flush {
                through_batches,
                explicit,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        drop(_ordered);
        let result = reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before flush completed".to_string())?;
        if explicit {
            let mut profile = profile_lock(&self.0.profile);
            profile.explicit_flush_count = profile.explicit_flush_count.saturating_add(1);
            profile.explicit_flush_total_ns = profile
                .explicit_flush_total_ns
                .saturating_add(elapsed_ns(total_started));
            if result.is_err() {
                profile.explicit_flush_errors = profile.explicit_flush_errors.saturating_add(1);
            }
        }
        result
    }

    pub async fn schedule_compact(&self) -> Result<(), String> {
        self.schedule_compact_with_telemetry(None).await
    }

    pub(crate) async fn schedule_compact_with_telemetry(
        &self,
        telemetry: Option<&CompactionTelemetry>,
    ) -> Result<(), String> {
        let read_retries_before = telemetry
            .map(|_| profile_lock(&self.0.profile).read_retries)
            .unwrap_or(0);
        let mut trace = telemetry.map(|telemetry| {
            telemetry.start(
                COMPACT_STEP_WORK_ITEMS,
                COMPACT_STEP_INPUT_POINTS,
                COMPACT_STEP_INPUT_BYTES,
                COMPACT_STEP_WORK_ITEMS,
                COMPACT_STEP_PAUSE,
            )
        });
        let mut steps = 0_u64;
        let mut total_ns = 0_u64;
        let mut step_max_ns = 0_u64;
        let mut work = CompactionWork::default();
        // The sweep's cutoff: what is flushed while it runs is the next
        // sweep's, so that a sweep over a store being written to ends.
        let cutoff_ts = unix_seconds_now();
        // Unique per sweep in this process; the cutoff alone is not, since
        // two sweeps can start within one second.
        static NEXT_SWEEP: AtomicU64 = AtomicU64::new(1);
        let sweep = NEXT_SWEEP.fetch_add(1, Ordering::Relaxed);
        let result = loop {
            let (reply_tx, reply_rx) = oneshot::channel();
            if self
                .0
                .writer
                .send(WriteCommand::CompactStep {
                    cutoff_ts,
                    sweep,
                    with_work: telemetry.is_some(),
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                break Err("SQLite writer is not running".to_string());
            }
            let (step, step_ns) = match reply_rx.await {
                Ok(reply) => reply,
                Err(_) => {
                    break Err("SQLite writer stopped before compact completed".to_string());
                }
            };
            steps = steps.saturating_add(1);
            total_ns = total_ns.saturating_add(step_ns);
            step_max_ns = step_max_ns.max(step_ns);
            if let Ok(step) = &step {
                work.add(step.work);
            }
            if let Some(trace) = trace.as_mut() {
                trace.record_step(
                    steps,
                    step_ns,
                    step.as_ref().is_ok_and(|step| step.more),
                    step.as_ref()
                        .map_or_else(|_| CompactionWork::default(), |step| step.work),
                );
            }
            match step {
                Err(error) => break Err(error),
                Ok(step) if !step.more => break Ok(()),
                Ok(_) => tokio::time::sleep(COMPACT_STEP_PAUSE).await,
            }
        };
        record_compaction(&self.0.profile, steps, total_ns, step_max_ns, &result);
        if let Some(trace) = trace {
            let read_retries = profile_lock(&self.0.profile)
                .read_retries
                .saturating_sub(read_retries_before);
            trace.finish(steps, total_ns, step_max_ns, read_retries, work, &result);
        }
        result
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

    pub async fn schedule_retention(&self) -> Result<(), String> {
        // Data-time retention belongs to the extension. A server timer must
        // not impose wall-clock expiry on SQL databases or old backfills
        // unless the operator explicitly requests this additional policy.
        if self.0.raw_retention.is_zero() {
            return Ok(());
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| format!("system time precedes Unix epoch: {error}"))?;
        let cutoff = now.as_secs().saturating_sub(self.0.raw_retention.as_secs());
        let cutoff_seconds = i64::try_from(cutoff).unwrap_or(i64::MAX);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.0
            .writer
            .send(WriteCommand::Prune {
                cutoff_seconds,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "SQLite writer is not running".to_string())?;
        reply_rx
            .await
            .map_err(|_| "SQLite writer stopped before prune completed".to_string())?
    }

    /// Serialize a release backup behind every admitted write. The writer
    /// flushes before checkpoint and page-copy;
    /// no second process or connection ever becomes a storage owner.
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
            return Err("metrics API is shutting down; backup is closed".into());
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

    pub async fn stats(&self) -> Result<StorageStats, String> {
        let total_started = Instant::now();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.reader()
            .send(ReadCommand::Stats(reply_tx))
            .await
            .map_err(|_| "SQLite reader is not running".to_string())?;
        let (mut stats, sqlite_ns, retries) = reply_rx
            .await
            .map_err(|_| "SQLite reader stopped before stats completed".to_string())??;
        let total_ns = elapsed_ns(total_started);
        {
            let mut profile = profile_lock(&self.0.profile);
            profile.stats_count = profile.stats_count.saturating_add(1);
            profile.stats_total_ns = profile.stats_total_ns.saturating_add(total_ns);
            profile.stats_sqlite_ns = profile.stats_sqlite_ns.saturating_add(sqlite_ns);
            profile.stats_retries = profile.stats_retries.saturating_add(retries);
            apply_profile(&mut stats, &profile);
        }
        stats.raw_retention_seconds = self.0.raw_retention.as_secs();
        stats.otel_traces = self
            .0
            .otel_health
            .get()
            .map(|health| health.snapshot())
            .unwrap_or_default();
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

    pub(crate) async fn read(&self, request: ReadRequest) -> Result<ReadOutput, String> {
        let started = Instant::now();
        let kind = request.kind();
        {
            let mut profile = profile_lock(&self.0.profile);
            profile.read_requests = profile.read_requests.saturating_add(1);
            profile.read_in_flight = profile.read_in_flight.saturating_add(1);
            match kind {
                ReadKind::Latest => {
                    profile.latest_requests = profile.latest_requests.saturating_add(1)
                }
                ReadKind::Export => {
                    profile.export_requests = profile.export_requests.saturating_add(1)
                }
                ReadKind::Range => {
                    profile.range_requests = profile.range_requests.saturating_add(1)
                }
                ReadKind::Discovery => {
                    profile.discovery_requests = profile.discovery_requests.saturating_add(1)
                }
                ReadKind::Promql => {
                    profile.promql_requests = profile.promql_requests.saturating_add(1)
                }
            }
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut cancellation = ReadCancellation {
            cancelled: Arc::clone(&cancelled),
            profile: Arc::clone(&self.0.profile),
            started,
            armed: true,
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .reader()
            .send(ReadCommand::Query {
                request: Box::new(request),
                cancelled,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            cancellation.disarm();
            let error = "SQLite reader is not running".to_string();
            record_read_completion(
                &self.0.profile,
                started,
                ReadAttempts::default(),
                &Err(error.clone()),
            );
            return Err(error);
        }
        let (result, attempts) = reply_rx.await.unwrap_or_else(|_| {
            (
                Err("SQLite reader stopped before query completed".to_string()),
                ReadAttempts::default(),
            )
        });
        cancellation.disarm();
        record_read_completion(&self.0.profile, started, attempts, &result);
        result
    }

    fn reader(&self) -> &mpsc::Sender<ReadCommand> {
        &self.0.readers
    }

    pub async fn shutdown(&self) -> Result<(), String> {
        if self.0.shutting_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.0.scrape.shutdown().await;
        // Each reader stops at the first Shutdown it takes.
        for _ in 0..self.0.reader_count {
            let _ = self.0.readers.send(ReadCommand::Shutdown).await;
        }
        let _ordered = self.0.admission.lock().await;
        let (reply_tx, reply_rx) = oneshot::channel();
        let writer_result = match self.0.writer.send(WriteCommand::Shutdown(reply_tx)).await {
            Ok(()) => reply_rx
                .await
                .map_err(|_| "SQLite writer stopped during shutdown".to_string())?,
            Err(_) => Err("SQLite writer is not running".into()),
        };
        drop(_ordered);
        let joins = {
            let mut guard = self.0.joins.lock().await;
            std::mem::take(&mut *guard)
        };
        for join in joins {
            join.join()
                .map_err(|_| "SQLite API worker panicked".to_string())??;
        }
        if let Some(file) = profile_lock(&self.0.lease).take() {
            file.unlock()
                .map_err(|error| format!("release database owner lease: {error}"))?;
        }
        writer_result
    }
}

struct ReadCancellation {
    cancelled: Arc<AtomicBool>,
    profile: Arc<StdMutex<ApiProfile>>,
    started: Instant,
    armed: bool,
}

impl ReadCancellation {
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
        profile.read_in_flight = profile.read_in_flight.saturating_sub(1);
        profile.read_cancelled = profile.read_cancelled.saturating_add(1);
        profile.read_total_ns = profile
            .read_total_ns
            .saturating_add(elapsed_ns(self.started));
    }
}

fn record_read_completion(
    profile: &StdMutex<ApiProfile>,
    started: Instant,
    attempts: ReadAttempts,
    result: &Result<ReadOutput, String>,
) {
    let mut profile = profile_lock(profile);
    let read_ns = elapsed_ns(started);
    profile.read_in_flight = profile.read_in_flight.saturating_sub(1);
    profile.read_total_ns = profile.read_total_ns.saturating_add(read_ns);
    profile.reads.record(read_ns, 0);
    profile.read_retries = profile.read_retries.saturating_add(attempts.retries);
    profile.read_wait_ns = profile.read_wait_ns.saturating_add(attempts.wait_ns);
    match result {
        Ok(output) => {
            profile.sum_profile.add(output.sum_profile);
            if profile.last_error.as_deref().is_some_and(is_retryable_read) {
                profile.last_error = None;
            }
            profile.read_frame_bytes = profile
                .read_frame_bytes
                .saturating_add(output.frame_bytes as u64);
            profile.read_response_bytes = profile
                .read_response_bytes
                .saturating_add(output.body.len() as u64);
            profile.read_result_series = profile.read_result_series.saturating_add(output.series);
            profile.read_result_points = profile.read_result_points.saturating_add(output.points);
            profile.promql_intermediate_points = profile
                .promql_intermediate_points
                .saturating_add(output.intermediate_points);
        }
        Err(error) => {
            profile.read_errors = profile.read_errors.saturating_add(1);
            profile.last_error = Some(error.clone());
        }
    }
}

fn writer_main(
    database_path: PathBuf,
    extension_path: PathBuf,
    new_database_rollups: Option<String>,
    mut commands: mpsc::Receiver<WriteCommand>,
    ready: std_mpsc::Sender<Result<MetricsTable, String>>,
    profile: Arc<StdMutex<ApiProfile>>,
) -> Result<(), String> {
    let cleanup_rollups = new_database_rollups
        .as_deref()
        .is_some_and(|rollups| rollups.eq_ignore_ascii_case("none"));
    let (conn, table) = match open_connection(
        &database_path,
        &extension_path,
        true,
        None,
        new_database_rollups.as_deref(),
    ) {
        Ok(opened) => {
            let _ = ready.send(Ok(opened.1));
            opened
        }
        Err(error) => {
            let _ = ready.send(Err(error.clone()));
            return Err(error);
        }
    };
    let mut unreported_error: Option<String> = None;
    while let Some(command) = commands.blocking_recv() {
        match command {
            WriteCommand::IngestNamed {
                blob,
                points,
                body_bytes,
                reply,
            } => {
                record_queue_start(&profile, Some(points), body_bytes);
                let started = Instant::now();
                let result =
                    retry_busy_write(&profile, || insert_named_batch(&conn, table, &blob, points))
                        .map(|()| IngestOutcome {
                            points,
                            import_errors: 0,
                            profile_errors: 0,
                        });
                let insert_ns = elapsed_ns(started);
                record_queue_completion(&profile, Some(points), body_bytes, insert_ns, &result);
                // The admitting caller hears the failure directly. Only one
                // that no caller heard (its request went away) is latched
                // for the next flush/barrier/backup to report: latching
                // every error made an unrelated caller's flush fail or its
                // backup be refused (#191).
                let delivered = reply
                    .send(match &result {
                        Ok(outcome) => Ok((outcome.points, 0)),
                        Err(error) => Err(error.clone()),
                    })
                    .is_ok();
                if let (Err(error), false) = (result, delivered) {
                    unreported_error = Some(error);
                }
            }
            WriteCommand::IngestPrometheus {
                body,
                body_bytes,
                reply,
            } => {
                record_queue_start(&profile, None, body_bytes);
                let started = Instant::now();
                let result = retry_busy_write(&profile, || {
                    insert_prometheus_body(&conn, table, body.as_ref())
                });
                let insert_ns = elapsed_ns(started);
                // /health combines the extension's cumulative rejected-line
                // counter with the profile-side count; the prometheus route
                // reports via the extension, so only the reserved-marker is
                // kept here (same as the named route).
                record_queue_completion(&profile, None, body_bytes, insert_ns, &result);
                let delivered = reply
                    .send(match &result {
                        Ok(outcome) => Ok((outcome.points, outcome.import_errors)),
                        Err(error) => Err(error.clone()),
                    })
                    .is_ok();
                if let (Err(error), false) = (result, delivered) {
                    unreported_error = Some(error);
                }
            }
            WriteCommand::Barrier(reply) => {
                let result = unreported_error.take().map_or(Ok(()), Err);
                let _ = reply.send(result);
            }
            WriteCommand::Flush {
                through_batches,
                explicit,
                reply,
            } => {
                let started = Instant::now();
                let cpu_started = thread_cpu_ns();
                let flush_result = retry_busy_write(&profile, || {
                    run_command(&conn, table, "flush", "flush metrics")
                });
                let flush_ns = elapsed_ns(started);
                let flush_cpu_ns = thread_cpu_ns().saturating_sub(cpu_started);
                let wal_bytes = file_size(&suffix_path(&database_path, "-wal"));
                {
                    let mut api = profile_lock(&profile);
                    api.wal_high_water_bytes = api.wal_high_water_bytes.max(wal_bytes);
                    if explicit {
                        api.explicit_flush_sqlite_ns =
                            api.explicit_flush_sqlite_ns.saturating_add(flush_ns);
                    } else {
                        api.scheduled_flushes.record(flush_ns, flush_cpu_ns);
                        api.scheduled_flush_count = api.scheduled_flush_count.saturating_add(1);
                        api.scheduled_flush_total_ns =
                            api.scheduled_flush_total_ns.saturating_add(flush_ns);
                        if flush_result.is_err() {
                            api.scheduled_flush_errors =
                                api.scheduled_flush_errors.saturating_add(1);
                        }
                    }
                    if let Err(error) = &flush_result {
                        api.last_error = Some(error.clone());
                    }
                }
                let prior_error = unreported_error.take();
                let result = match (prior_error, flush_result) {
                    (Some(error), _) | (None, Err(error)) => Err(error),
                    (None, Ok(())) => {
                        let api = profile_lock(&profile);
                        Ok(flush_report(&api, through_batches, flush_ns))
                    }
                };
                let _ = reply.send(result);
            }
            WriteCommand::CompactStep {
                cutoff_ts,
                sweep,
                with_work,
                reply,
            } => {
                let started = Instant::now();
                let cpu_started = thread_cpu_ns();
                let step = |conn: &Connection| {
                    retry_busy_write(&profile, || {
                        run_compact_step(conn, table, COMPACT_STEP_WORK_ITEMS, cutoff_ts, sweep)
                    })
                    .and_then(|more| {
                        if cleanup_rollups {
                            run_clear_rollup_step(conn, table, COMPACT_STEP_WORK_ITEMS)
                                .map(|clear_more| more || clear_more)
                        } else {
                            Ok(more)
                        }
                    })
                };
                let result = if with_work {
                    compaction_work(&conn, table).and_then(|before| {
                        step(&conn).and_then(|more| {
                            compaction_work(&conn, table).map(|after| CompactStepResult {
                                more,
                                work: after.delta_from(before),
                            })
                        })
                    })
                } else {
                    step(&conn).map(|more| CompactStepResult {
                        more,
                        work: CompactionWork::default(),
                    })
                };
                let step_ns = elapsed_ns(started);
                let step_cpu_ns = thread_cpu_ns().saturating_sub(cpu_started);
                let wal_bytes = file_size(&suffix_path(&database_path, "-wal"));
                {
                    let mut api = profile_lock(&profile);
                    api.compact_steps.record(step_ns, step_cpu_ns);
                    api.wal_high_water_bytes = api.wal_high_water_bytes.max(wal_bytes);
                }
                let _ = reply.send((result, step_ns));
            }
            WriteCommand::DeleteByScope {
                start,
                stop,
                metric,
                filter,
                reply,
            } => {
                let cmd = format!("delete-scope:{start}:{stop}:{metric}:{filter}");
                let result = retry_busy_write(&profile, || {
                    run_command_read_rowid(&conn, table, &cmd, "delete by scope")
                })
                .map(|rowid| rowid as usize);
                let _ = reply.send(result);
            }
            WriteCommand::Prune {
                cutoff_seconds,
                reply,
            } => {
                let started = Instant::now();
                let result = run_command(
                    &conn,
                    table,
                    &format!("prune:{cutoff_seconds}"),
                    "prune raw metrics",
                );
                record_maintenance(&profile, Maintenance::Prune, started.elapsed(), &result);
                let _ = reply.send(result);
            }
            WriteCommand::Backup { destination, reply } => {
                let started = Instant::now();
                let result = (|| {
                    if let Some(error) = unreported_error.take() {
                        return Err(format!(
                            "refusing metrics backup after an unreported write failure: {error}"
                        ));
                    }
                    // Flushed points are all a complete backup needs. The
                    // full `compact` that also ran here was unbounded work
                    // on the writer, so ingest waited behind a backup for
                    // as long as the backlog took (14 s at 3.3M chunks,
                    // #186); scheduled maintenance compacts in bounded
                    // steps instead.
                    run_command(&conn, table, "flush", "flush metrics for backup")?;
                    let checkpoint_started = Instant::now();
                    let checkpoint = checkpoint_wal(&conn, "metrics");
                    record_checkpoint(&profile, checkpoint_started.elapsed(), &checkpoint);
                    let checkpoint = checkpoint?;
                    create_verified_backup(&conn, &destination, "metrics", checkpoint)
                })();
                record_backup(&profile, started.elapsed(), &result);
                let _ = reply.send(result);
            }
            WriteCommand::WalCheckpoint(reply) => {
                let result = periodic_wal_checkpoint(&conn, "metrics");
                let _ = reply.send(result);
            }
            WriteCommand::Shutdown(reply) => {
                let flush = run_command(&conn, table, "flush", "graceful metrics flush");
                let checkpoint_started = Instant::now();
                let checkpoint = checkpoint_wal(&conn, "metrics").map(|_| ());
                record_checkpoint(&profile, checkpoint_started.elapsed(), &checkpoint);
                let result = match (flush, checkpoint) {
                    (Err(error), _) | (Ok(()), Err(error)) => Err(error),
                    (Ok(()), Ok(())) => Ok(()),
                };
                let _ = reply.send(result.clone());
                return result;
            }
        }
    }
    // A dropped API still makes its admitted buffered points durable.
    run_command(
        &conn,
        table,
        "flush",
        "final metrics flush after writer disconnect",
    )
}

fn reader_main(
    database_path: PathBuf,
    extension_path: PathBuf,
    table: MetricsTable,
    commands: Arc<StdMutex<mpsc::Receiver<ReadCommand>>>,
    ready: std_mpsc::Sender<Result<(), String>>,
) -> Result<(), String> {
    let conn = match open_connection(&database_path, &extension_path, false, Some(table), None) {
        Ok((conn, _)) => conn,
        Err(error) => {
            let _ = ready.send(Err(error.clone()));
            return Err(error);
        }
    };
    let features = match QueryFeatures::discover(&conn, table) {
        Ok(features) => {
            let _ = ready.send(Ok(()));
            features
        }
        Err(error) => {
            let _ = ready.send(Err(error.clone()));
            return Err(error);
        }
    };
    // The lock is held only while waiting for the next command: a reader
    // that is running a query does not hold it, so another takes the next.
    let next = || {
        commands
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .blocking_recv()
    };
    while let Some(command) = next() {
        match command {
            ReadCommand::Stats(reply) => {
                let started = Instant::now();
                let mut retries = 0_u64;
                let result = contain_read_panic(|| {
                    retry_read(
                        || storage_stats(&conn, table),
                        |_| retries = retries.saturating_add(1),
                    )
                })
                .map(|stats| (stats, elapsed_ns(started), retries));
                let _ = reply.send(result);
            }
            ReadCommand::Query {
                request,
                cancelled,
                reply,
            } => {
                let progress_cancelled = Arc::clone(&cancelled);
                let mut attempts = ReadAttempts::default();
                let result = conn
                    .progress_handler(
                        1_000,
                        Some(move || progress_cancelled.load(Ordering::Acquire)),
                    )
                    .map_err(|error| format!("install query cancellation handler: {error}"))
                    .and_then(|()| {
                        contain_read_panic(|| {
                            retry_read(
                                || {
                                    query::execute(
                                        &conn,
                                        features,
                                        request.as_ref().clone(),
                                        &cancelled,
                                    )
                                },
                                |wait_ns| {
                                    attempts.retries = attempts.retries.saturating_add(1);
                                    attempts.wait_ns = attempts.wait_ns.saturating_add(wait_ns);
                                },
                            )
                        })
                    });
                let cleared = conn.progress_handler(0, None::<fn() -> bool>);
                let result = match (result, cleared) {
                    (Ok(output), Ok(())) => Ok(output),
                    (Err(error), _) => Err(error),
                    (Ok(_), Err(error)) => {
                        Err(format!("clear query cancellation handler: {error}"))
                    }
                };
                let _ = reply.send((result, attempts));
            }
            ReadCommand::Shutdown => return Ok(()),
        }
    }
    Ok(())
}

/// Run one read, turning a panic into that read's error. A reader thread
/// serves every request routed to it for the life of the process, and none
/// is started again: one panicking query used to leave its reader dead and
/// every later read sent to it refused (#161). The statements a panic
/// unwinds through are finalized as they drop, so the connection is fit for
/// the next read.
fn contain_read_panic<T>(read: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|message| (*message).to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        Err(format!("internal error: metrics read panicked: {message}"))
    })
}

/// Where the operator asked for the metrics index to be read from:
/// `TIMELESS_METRICS_INDEX_CACHE`, `unbounded` or a size such as `64MB`
/// or `0`. Unset, a new table is created `unbounded` and an existing one
/// keeps the setting it has.
const INDEX_CACHE_ENV: &str = "TIMELESS_METRICS_INDEX_CACHE";

fn requested_index_cache() -> Result<Option<String>, String> {
    match std::env::var(INDEX_CACHE_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(format!("{INDEX_CACHE_ENV}: {error}")),
        Ok(value) => index_cache_request(&value).map(Some),
    }
}

/// An `index_cache` value as an operator wrote it, fit to go into SQL text.
/// What it means is the extension's to check.
fn index_cache_request(value: &str) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty() || !value.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(format!(
            "{INDEX_CACHE_ENV} must be 'unbounded' or a size such as '64MB' or '0', got {value:?}"
        ));
    }
    Ok(value.to_owned())
}

fn open_connection(
    path: &Path,
    extension: &Path,
    initialize: bool,
    expected_table: Option<MetricsTable>,
    new_database_rollups: Option<&str>,
) -> Result<(Connection, MetricsTable), String> {
    // A changed index_cache takes effect when the table is next opened, and
    // this connection is the only one there is while it initializes: closing
    // it lets go of the engine, and opening it again reads the new setting.
    match open_connection_once(
        path,
        extension,
        initialize,
        expected_table,
        new_database_rollups,
    )? {
        (conn, table, false) => Ok((conn, table)),
        (conn, _, true) => {
            drop(conn);
            // The engine just let go of was the size of the whole index if
            // it was read from memory; give that back before going on.
            #[cfg(all(target_os = "linux", target_env = "gnu"))]
            // SAFETY: malloc_trim only releases free heap pages.
            unsafe {
                libc::malloc_trim(0);
            }
            let (conn, table, _) = open_connection_once(
                path,
                extension,
                initialize,
                expected_table,
                new_database_rollups,
            )?;
            Ok((conn, table))
        }
    }
}

/// One attempt at [`open_connection`]. The flag says the table's
/// `index_cache` was changed, so the engine under this connection still
/// reads the old way.
fn open_connection_once(
    path: &Path,
    extension: &Path,
    initialize: bool,
    expected_table: Option<MetricsTable>,
    new_database_rollups: Option<&str>,
) -> Result<(Connection, MetricsTable, bool), String> {
    let mut index_cache_changed = false;
    let conn =
        Connection::open(path).map_err(|error| format!("open {}: {error}", path.display()))?;
    unsafe {
        conn.load_extension_enable()
            .map_err(|error| format!("enable extension loading: {error}"))?;
        conn.load_extension(extension, None::<&str>)
            .map_err(|error| format!("load {}: {error}", extension.display()))?;
    }
    conn.load_extension_disable()
        .map_err(|error| format!("disable extension loading: {error}"))?;
    let spec = DataPlaneSpec {
        signal: "metrics",
        required_batch: "named-v0",
    };
    let capabilities = preflight_extension(&conn, spec)?;
    for (surface, capability) in [
        ("timeless_series", "max_work_points"),
        ("timeless_series", "max_catalog_bytes"),
        ("timeless_latest_frame", "max_work_points"),
        ("timeless_raw_frame", "max_work_points"),
    ] {
        require_query_surface(&capabilities, surface, capability)?;
    }
    // Additive (#132): an extension that predates index_cache keeps every
    // catalog in memory and accepts neither the argument nor the command.
    let index_cache_supported =
        require_query_surface(&capabilities, "timeless_metrics", "index_cache").is_ok();
    preflight_database(&conn, spec.signal)?;
    let discovered = discover_metrics_table(&conn)?;
    if let (Some(expected), Some(actual)) = (expected_table, discovered) {
        if expected != actual {
            return Err(format!(
                "metrics virtual table changed during startup: writer selected {:?}, reader found {:?}",
                expected.name(),
                actual.name()
            ));
        }
    }
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|error| format!("set busy timeout: {error}"))?;
    let table = if initialize {
        // Writer WAL discipline: with the 16 KiB pages above,
        // wal_autocheckpoint = 1000 attempts a passive checkpoint once the
        // WAL holds ~16 MiB, and journal_size_limit truncates the WAL file
        // back to at most 64 MiB after checkpoints instead of leaving it at
        // its high-water size. Both are per-connection settings; the writer
        // always takes this branch, so they apply on every boot.
        conn.execute_batch(
            "PRAGMA page_size = 16384;
             PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA cache_size = -128000;
             PRAGMA mmap_size = 2147483648;
             PRAGMA wal_autocheckpoint = 1000;
             PRAGMA journal_size_limit = 67108864;
             PRAGMA temp_store = MEMORY;
             PRAGMA busy_timeout = 5000;",
        )
        .map_err(|error| format!("initialize metrics database: {error}"))?;
        let table = match discovered {
            Some(table) => table,
            None => {
                conn.execute_batch(&new_metrics_table_sql(
                    new_database_rollups,
                    index_cache_supported,
                )?)
                .map_err(|error| format!("create canonical metrics virtual table: {error}"))?;
                MetricsTable::Canonical
            }
        };
        validate_metrics_table(&conn, table)?;
        // A store from before the setting existed has none, which already
        // means the catalog is in memory; record the server's choice so it
        // does not depend on what an absent setting means.
        let read_index_cache = || -> Result<Option<String>, String> {
            match conn.query_row(
                &format!(
                    "SELECT value FROM timeless_stats('{}') WHERE key = 'index_cache'",
                    table.name()
                ),
                [],
                |row| row.get::<_, Option<String>>(0),
            ) {
                Ok(value) => Ok(value),
                Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                Err(error) => Err(format!("read metrics index_cache: {error}")),
            }
        };
        let index_cache: Option<String> = if !index_cache_supported {
            Some("unbounded".to_owned())
        } else {
            read_index_cache()?
        };
        match requested_index_cache()? {
            Some(requested) if index_cache_supported => {
                // The extension stores a size as a number of bytes, so what
                // was asked for is compared after it has been recorded.
                run_command(
                    &conn,
                    table,
                    &format!("index_cache:{requested}"),
                    "apply the metrics index_cache setting",
                )?;
                // A table with no setting reads from memory, as `unbounded`.
                let before = index_cache.unwrap_or_else(|| "unbounded".to_owned());
                index_cache_changed = read_index_cache()?.as_deref() != Some(before.as_str());
            }
            Some(requested) => {
                return Err(format!(
                    "{INDEX_CACHE_ENV}={requested} needs an extension that supports index_cache"
                ));
            }
            None if index_cache.is_none() => {
                run_command(
                    &conn,
                    table,
                    "index_cache:unbounded",
                    "record the metrics index_cache setting",
                )?;
            }
            None => {}
        }
        // The server flushes and compacts on its own timers. Left on, the
        // table's own flush interval would only matter under a server flush
        // interval longer than it, and would then compact inside ingest.
        if require_query_surface(&capabilities, "timeless_metrics", "flush_interval").is_ok() {
            run_command(
                &conn,
                table,
                "flush_interval:off",
                "leave metrics flushing to the server",
            )?;
        }
        if let Some(rollups) = new_database_rollups {
            if rollups.eq_ignore_ascii_case("none") {
                let existing: Option<String> = conn
                    .query_row(
                        "SELECT value FROM timeless_stats(?1) WHERE key='rollup_tiers'",
                        [table.name()],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .ok()
                    .flatten();
                if let Some(existing) = existing.filter(|tiers| !tiers.trim().is_empty()) {
                    eprintln!(
                        "timeless-metrics-api: TIMELESS_METRICS_ROLLUPS=none disables the \
                         stored rollup ladder {existing:?}; maintenance will delete its \
                         rollup chunks"
                    );
                }
            }
            run_command(
                &conn,
                table,
                &format!("rollups:{rollups}"),
                "apply metrics rollup configuration",
            )?;
        }
        apply_schema_ledger(&conn, spec, &capabilities)?;
        table
    } else {
        require_current_schema(&conn, spec.signal)?;
        conn.execute_batch(
            "PRAGMA cache_size = -8000;
             PRAGMA mmap_size = 2147483648;
             PRAGMA temp_store = MEMORY;
             PRAGMA busy_timeout = 5000;",
        )
        .map_err(|error| format!("configure metrics reader: {error}"))?;
        let table = discovered.ok_or_else(|| {
            "metrics database has no supported virtual table; expected exactly one of metric_samples or metrics"
                .to_string()
        })?;
        validate_metrics_table(&conn, table)?;
        table
    };
    Ok((conn, table, index_cache_changed))
}

fn new_metrics_table_sql(rollups: Option<&str>, index_cache: bool) -> Result<String, String> {
    // A dedicated server keeps the series catalog in memory for the lowest
    // read latency, and says so: the extension's own default for a new
    // table is embedded-sized.
    let index_cache = match requested_index_cache()? {
        Some(requested) if index_cache => format!("index_cache='{requested}'"),
        Some(_) | None if index_cache => "index_cache='unbounded'".to_owned(),
        _ => String::new(),
    };
    let arguments = |rollups: Option<String>| -> String {
        let arguments: Vec<String> = rollups
            .into_iter()
            .chain((!index_cache.is_empty()).then(|| index_cache.to_owned()))
            .collect();
        if arguments.is_empty() {
            String::new()
        } else {
            format!("({})", arguments.join(", "))
        }
    };
    match rollups {
        None => Ok(format!(
            "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics{};",
            arguments(None)
        )),
        Some(spec) if spec.eq_ignore_ascii_case("none") => Ok(format!(
            "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics{};",
            arguments(None)
        )),
        Some(spec)
            if spec.chars().all(|character| {
                character.is_ascii_alphanumeric()
                    || character.is_ascii_whitespace()
                    || matches!(character, '@' | ',')
            }) =>
        {
            Ok(format!(
                "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics{};",
                arguments(Some(format!("rollups='{spec}'")))
            ))
        }
        Some(_) => Err("rollups must be a comma-separated resolution@retention ladder".to_string()),
    }
}

fn discover_metrics_table(conn: &Connection) -> Result<Option<MetricsTable>, String> {
    let canonical: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='metric_samples')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("inspect canonical metrics virtual table: {error}"))?;
    let poc: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='metrics')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("inspect POC metrics virtual table: {error}"))?;
    match (canonical, poc) {
        (false, false) => Ok(None),
        (true, false) => Ok(Some(MetricsTable::Canonical)),
        (false, true) => Ok(Some(MetricsTable::Poc)),
        (true, true) => Err(
            "ambiguous metrics database contains both metric_samples and metrics virtual tables; refuse to choose a storage owner"
                .into(),
        ),
    }
}

fn validate_metrics_table(conn: &Connection, table: MetricsTable) -> Result<(), String> {
    // Force xConnect, then verify the schema owner without invoking
    // timeless_stats: that TVF intentionally computes detailed accounting and
    // must not turn every writer/reader startup into another full chunk scan.
    conn.prepare(&format!("SELECT name FROM {} LIMIT 0", table.name()))
        .map_err(|error| format!("connect {} metrics virtual table: {error}", table.name()))?;
    let schema_sql: String = conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = ?1",
            [table.name()],
            |row| row.get(0),
        )
        .map_err(|error| format!("read {} virtual-table schema: {error}", table.name()))?;
    let words: Vec<String> = schema_sql
        .split(|character: char| character.is_ascii_whitespace() || character == '(')
        .map(|word| {
            word.trim_matches(['\'', '"', '`', '[', ']'])
                .to_ascii_lowercase()
        })
        .filter(|word| !word.is_empty())
        .collect();
    if !words
        .windows(2)
        .any(|pair| pair[0] == "using" && pair[1] == "timeless_metrics")
    {
        return Err(format!(
            "{} exists but is not owned by timeless_metrics",
            table.name()
        ));
    }
    Ok(())
}

fn insert_named_batch(
    conn: &Connection,
    table: MetricsTable,
    blob: &[u8],
    points: usize,
) -> Result<(), String> {
    let expected = i64::try_from(points)
        .map_err(|_| "metrics named batch point count exceeds i64::MAX".to_string())?;
    conn.execute(
        &format!("INSERT INTO {0}({0}) VALUES (?1)", table.name()),
        params![blob],
    )
    .map_err(|error| format!("insert metrics named batch: {error}"))?;
    let inserted = conn.last_insert_rowid();
    if inserted != expected {
        return Err(format!(
            "metrics extension accepted {inserted} points; API batch declared {points}"
        ));
    }
    Ok(())
}

fn insert_prometheus_body(
    conn: &Connection,
    table: MetricsTable,
    body: &[u8],
) -> Result<IngestOutcome, String> {
    if body.is_empty() {
        return Ok(IngestOutcome {
            points: 0,
            import_errors: 0,
            profile_errors: 0,
        });
    }
    // The hidden-column public protocol reserves these bytes for batch
    // versions. A Prometheus HTTP route must not let an arbitrary request
    // switch protocols; valid exposition can never start with them.
    if matches!(body.first(), Some(0x00..=0x08)) {
        return Ok(IngestOutcome {
            points: 0,
            import_errors: 1,
            profile_errors: 1,
        });
    }

    // The extension owns Prometheus parsing and exposes its cumulative
    // rejected-line count through timeless_stats. Reading that counter
    // around the insert is observability work on the ingest caller's path,
    // but it is the only channel the caller has for this request's counts:
    // the extension returns the point count through last_insert_rowid() and
    // nothing else. The counter is monotonic across the writer, so the
    // difference around the request is exactly this request's rejects.
    let errors_before = prometheus_ingest_errors(conn, table)?;
    let execution = conn
        .execute(
            &format!("INSERT INTO {0}({0}) VALUES (?1)", table.name()),
            params![body],
        )
        .map_err(|error| format!("insert Prometheus exposition: {error}"));
    let errors_after = prometheus_ingest_errors(conn, table)?;
    let import_errors = errors_after.saturating_sub(errors_before) as usize;

    match execution {
        Ok(_) => {
            let inserted = conn.last_insert_rowid();
            let points = usize::try_from(inserted).map_err(|_| {
                format!("Prometheus extension returned invalid point count {inserted}")
            })?;
            Ok(IngestOutcome {
                points,
                import_errors,
                profile_errors: 0,
            })
        }
        Err(error) if error.contains("prometheus body: 0 samples ingested") => {
            // Preserve the established asynchronous HTTP contract: an
            // all-malformed request is completed with rejected-line telemetry,
            // not converted into a synchronous HTTP/storage failure.
            Ok(IngestOutcome {
                points: 0,
                import_errors,
                profile_errors: 0,
            })
        }
        Err(error) => Err(error),
    }
}

/// The extension's cumulative count of rejected Prometheus lines for the
/// table. Read before and after an insert so the caller can report this
/// request's rejects without a new public surface.
fn prometheus_ingest_errors(conn: &Connection, table: MetricsTable) -> Result<u64, String> {
    let mut stmt = conn
        .prepare("SELECT value FROM timeless_stats(?1) WHERE key = 'prometheus_ingest_errors'")
        .map_err(|error| format!("prepare ingest errors stat: {error}"))?;
    let mut rows = stmt
        .query([table.name()])
        .map_err(|error| format!("read ingest errors stat: {error}"))?;
    match rows
        .next()
        .map_err(|error| format!("read ingest errors stat: {error}"))?
    {
        Some(row) => match row
            .get_ref(0)
            .map_err(|error| format!("read ingest errors stat: {error}"))?
        {
            rusqlite::types::ValueRef::Integer(value) => Ok(value.max(0) as u64),
            rusqlite::types::ValueRef::Real(value) => Ok(value.max(0.0) as u64),
            _ => Ok(0),
        },
        None => Ok(0),
    }
}

fn run_command(
    conn: &Connection,
    table: MetricsTable,
    command: &str,
    context: &str,
) -> Result<(), String> {
    conn.execute(
        &format!("INSERT INTO {0}({0}) VALUES (?1)", table.name()),
        [command],
    )
    .map(|_| ())
    .map_err(|error| format!("{context}: {error}"))
}

/// The same INSERT, but reads the command's synthetic rowid — for commands
/// that report a count through it.
fn run_command_read_rowid(
    conn: &Connection,
    table: MetricsTable,
    command: &str,
    context: &str,
) -> Result<i64, String> {
    conn.execute(
        &format!("INSERT INTO {0}({0}) VALUES (?1)", table.name()),
        [command],
    )
    .map_err(|error| format!("{context}: {error}"))?;
    let rowid = conn.last_insert_rowid();
    if rowid < 0 {
        return Err(format!("{context}: negative rowid {rowid}"));
    }
    Ok(rowid)
}

fn run_compact_step(
    conn: &Connection,
    table: MetricsTable,
    work_items: usize,
    cutoff_ts: i64,
    sweep: u64,
) -> Result<bool, String> {
    let command = format!(
        "compact-step:{work_items}:{COMPACT_STEP_INPUT_POINTS}:{COMPACT_STEP_INPUT_BYTES}:{cutoff_ts}:{sweep}"
    );
    run_continuation_command(conn, table, &command, "run bounded metrics compaction")
}

fn unix_seconds_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

fn run_clear_rollup_step(
    conn: &Connection,
    table: MetricsTable,
    work_items: usize,
) -> Result<bool, String> {
    let command = format!("clear-rollups-step:{work_items}");
    run_continuation_command(conn, table, &command, "clear disabled metrics rollups")
}

fn run_continuation_command(
    conn: &Connection,
    table: MetricsTable,
    command: &str,
    context: &str,
) -> Result<bool, String> {
    conn.execute(
        &format!("INSERT INTO {0}({0}) VALUES (?1)", table.name()),
        [command],
    )
    .map_err(|error| format!("{context}: {error}"))?;
    match conn.last_insert_rowid() {
        0 => Ok(false),
        1 => Ok(true),
        value => Err(format!(
            "{context} returned invalid continuation marker {value}"
        )),
    }
}

fn storage_stats(conn: &Connection, table: MetricsTable) -> Result<StorageStats, String> {
    let values = stat_values(conn, table)?;
    let integer = |key: &str| match values.get(key) {
        Some(SqlValue::Integer(value)) => *value,
        Some(SqlValue::Real(value)) => *value as i64,
        _ => 0,
    };
    let real = |key: &str| match values.get(key) {
        Some(SqlValue::Real(value)) => *value,
        Some(SqlValue::Integer(value)) => *value as f64,
        _ => 0.0,
    };
    let text = |key: &str| match values.get(key) {
        Some(SqlValue::Text(value)) => Some(value.clone()),
        _ => None,
    };
    // The extension owns physical layout and publishes the logical tier/index
    // accounting through its public stats TVF. The server never names or
    // reconstructs shadow tables.
    let raw_tier_chunks = integer("chunks");
    let rollup_entries = integer("rollup_chunks");
    let series_index_entries = integer("series");
    let (page_count, page_size, freelist_pages): (i64, i64, i64) = conn
        .query_row(
            "SELECT (SELECT page_count FROM pragma_page_count),
                    (SELECT page_size FROM pragma_page_size),
                    (SELECT freelist_count FROM pragma_freelist_count)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|error| format!("read SQLite page accounting: {error}"))?;
    let sqlite_index_bytes = integer("index_bytes");
    let disk_points = integer("disk_points");
    let buffered_points = integer("buffered_points");
    let total_points = disk_points.saturating_add(buffered_points);
    Ok(StorageStats {
        module: text("module").unwrap_or_else(|| "metrics".into()),
        table_retention_seconds: match values.get("retention") {
            Some(SqlValue::Integer(value)) if *value > 0 => Some(*value),
            _ => None,
        },
        rollup_tiers: text("rollup_tiers"),
        series: integer("series"),
        chunks: raw_tier_chunks.saturating_add(rollup_entries),
        raw_tier_chunks,
        rollup_chunks: rollup_entries,
        rollup_single_bucket_chunks: integer("rollup_single_bucket_chunks"),
        disk_points,
        buffered_points,
        total_points,
        bytes_on_disk: integer("bytes_on_disk"),
        bytes_per_point: real("bytes_per_point"),
        raw_ingested_bytes: total_points.saturating_mul(16),
        buffer_memory_bytes: integer("buffer_memory"),
        oldest_timestamp_seconds: optional_integer(values.get("ts_min")),
        newest_timestamp_seconds: optional_integer(values.get("ts_max")),
        series_index_entries,
        raw_chunk_index_entries: raw_tier_chunks,
        rollup_index_entries: rollup_entries,
        sqlite_index_bytes,
        sqlite_page_bytes: page_count.saturating_mul(page_size),
        freelist_pages,
        freelist_bytes: freelist_pages.saturating_mul(page_size),
        extension_prometheus_ingest_batches: integer("prometheus_ingest_batches"),
        extension_prometheus_ingest_points: integer("prometheus_ingest_points"),
        extension_prometheus_ingest_errors: integer("prometheus_ingest_errors"),
        extension_prometheus_ingest_total_ns: integer("prometheus_ingest_total_ns"),
        extension_compaction_raw_steps: integer("compaction_raw_steps"),
        extension_compaction_raw_chunks: integer("compaction_raw_chunks"),
        extension_compaction_raw_points: integer("compaction_raw_points"),
        extension_compaction_raw_input_bytes: integer("compaction_raw_input_bytes"),
        extension_compaction_raw_output_bytes: integer("compaction_raw_output_bytes"),
        extension_compaction_raw_total_ns: integer("compaction_raw_total_ns"),
        extension_compaction_merge_steps: integer("compaction_merge_steps"),
        extension_compaction_merge_chunks: integer("compaction_merge_chunks"),
        extension_compaction_merge_points: integer("compaction_merge_points"),
        extension_compaction_merge_input_bytes: integer("compaction_merge_input_bytes"),
        extension_compaction_merge_output_bytes: integer("compaction_merge_output_bytes"),
        extension_compaction_merge_total_ns: integer("compaction_merge_total_ns"),
        extension_compaction_plans: integer("compaction_plans"),
        extension_compaction_planned_groups: integer("compaction_planned_groups"),
        extension_raw_batch_query_count: integer("raw_batch_query_count"),
        extension_raw_batch_query_total_ns: integer("raw_batch_query_total_ns"),
        extension_raw_batch_query_series_considered: integer("raw_batch_query_series_considered"),
        extension_raw_batch_query_candidate_chunks: integer("raw_batch_query_candidate_chunks"),
        extension_raw_batch_query_payload_bytes_read: integer("raw_batch_query_payload_bytes_read"),
        extension_raw_batch_query_decoded_points: integer("raw_batch_query_decoded_points"),
        extension_raw_batch_query_buffered_points_considered: integer(
            "raw_batch_query_buffered_points_considered",
        ),
        extension_raw_batch_query_returned_points: integer("raw_batch_query_returned_points"),
        extension_window_batch_query_count: integer("window_batch_query_count"),
        extension_window_batch_query_total_ns: integer("window_batch_query_total_ns"),
        extension_window_batch_query_series_considered: integer(
            "window_batch_query_series_considered",
        ),
        extension_window_batch_query_candidate_chunks: integer(
            "window_batch_query_candidate_chunks",
        ),
        extension_window_batch_query_payload_bytes_read: integer(
            "window_batch_query_payload_bytes_read",
        ),
        extension_window_batch_query_decoded_points: integer("window_batch_query_decoded_points"),
        extension_window_batch_query_buffered_points_considered: integer(
            "window_batch_query_buffered_points_considered",
        ),
        extension_window_batch_query_returned_points: integer("window_batch_query_returned_points"),
        ..StorageStats::default()
    })
}

fn stat_values(
    conn: &Connection,
    table: MetricsTable,
) -> Result<HashMap<String, SqlValue>, String> {
    let mut stmt = conn
        .prepare("SELECT key, value FROM timeless_stats(?1)")
        .map_err(|error| format!("prepare timeless_stats: {error}"))?;
    let rows = stmt
        .query_map([table.name()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, SqlValue>(1)?))
        })
        .map_err(|error| format!("read timeless_stats: {error}"))?;
    let mut values = HashMap::new();
    for row in rows {
        let (key, value) = row.map_err(|error| format!("collect timeless_stats: {error}"))?;
        values.insert(key, value);
    }
    Ok(values)
}

fn compaction_work(conn: &Connection, table: MetricsTable) -> Result<CompactionWork, String> {
    // Only the counters, each looked up by key: the full stats rescan the
    // catalog after every write, and this runs twice per compaction step
    // (#172).
    let mut stmt = conn
        .prepare_cached(
            "SELECT key, value FROM timeless_stats(?1) WHERE key IN (
               'compaction_raw_steps', 'compaction_raw_chunks',
               'compaction_raw_points', 'compaction_raw_input_bytes',
               'compaction_raw_output_bytes', 'compaction_raw_total_ns',
               'compaction_merge_steps', 'compaction_merge_chunks',
               'compaction_merge_points', 'compaction_merge_input_bytes',
               'compaction_merge_output_bytes', 'compaction_merge_total_ns')",
        )
        .map_err(|error| format!("prepare compaction counters: {error}"))?;
    let values = stmt
        .query_map([table.name()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, SqlValue>(1)?))
        })
        .map_err(|error| format!("read compaction counters: {error}"))?
        .collect::<Result<HashMap<_, _>, _>>()
        .map_err(|error| format!("read compaction counters: {error}"))?;
    let counter = |key: &str| -> u64 {
        match values.get(key) {
            Some(SqlValue::Integer(value)) => (*value).max(0) as u64,
            Some(SqlValue::Real(value)) => (*value).max(0.0) as u64,
            _ => 0,
        }
    };
    Ok(CompactionWork {
        raw_steps: counter("compaction_raw_steps"),
        raw_chunks: counter("compaction_raw_chunks"),
        raw_points: counter("compaction_raw_points"),
        raw_input_bytes: counter("compaction_raw_input_bytes"),
        raw_output_bytes: counter("compaction_raw_output_bytes"),
        raw_total_ns: counter("compaction_raw_total_ns"),
        merge_steps: counter("compaction_merge_steps"),
        merge_chunks: counter("compaction_merge_chunks"),
        merge_points: counter("compaction_merge_points"),
        merge_input_bytes: counter("compaction_merge_input_bytes"),
        merge_output_bytes: counter("compaction_merge_output_bytes"),
        merge_total_ns: counter("compaction_merge_total_ns"),
    })
}

fn optional_integer(value: Option<&SqlValue>) -> Option<i64> {
    match value {
        Some(SqlValue::Integer(value)) => Some(*value),
        Some(SqlValue::Real(value)) => Some(*value as i64),
        _ => None,
    }
}

fn apply_profile(stats: &mut StorageStats, profile: &ApiProfile) {
    stats.admitted_batches = profile.admitted_batches;
    stats.admitted_points = profile.admitted_points;
    stats.completed_batches = profile.completed_batches;
    stats.completed_points = profile.completed_points;
    stats.failed_batches = profile.failed_batches;
    stats.failed_points = profile.failed_points;
    stats.queued_batches = profile.pending.len() as u64;
    stats.queued_points = profile
        .pending
        .iter()
        .filter_map(|pending| pending.points)
        .map(|points| points as u64)
        .sum();
    stats.queued_unknown_point_batches = profile
        .pending
        .iter()
        .filter(|pending| pending.points.is_none())
        .count() as u64;
    stats.in_flight_batches = profile.in_flight_batches;
    stats.in_flight_points = profile.in_flight_points;
    stats.admitted_body_bytes = profile.admitted_body_bytes;
    stats.completed_body_bytes = profile.completed_body_bytes;
    stats.queued_body_bytes = profile
        .pending
        .iter()
        .map(|pending| pending.body_bytes as u64)
        .sum();
    stats.in_flight_body_bytes = profile.in_flight_body_bytes;
    stats.import_errors = profile
        .import_errors
        .saturating_add(stats.extension_prometheus_ingest_errors.max(0) as u64);
    stats.oldest_queued_ms = profile
        .pending
        .front()
        .map(|pending| duration_ms(pending.queued_at.elapsed()))
        .unwrap_or(0);
    stats.api_ingest_requests = profile.ingest_requests;
    stats.api_victoria_requests = profile.victoria_requests;
    stats.api_prometheus_requests = profile.prometheus_requests;
    stats.api_parse_ns = profile.parse_ns;
    stats.api_batch_encode_ns = profile.batch_encode_ns;
    stats.api_admission_wait_ns = profile.admission_wait_ns;
    stats.api_queue_wait_ns = profile.queue_wait_ns;
    stats.api_queue_wait_max_ns = profile.queue_wait_max_ns;
    stats.api_sqlite_insert_ns = profile.sqlite_insert_ns;
    stats.api_stats_count = profile.stats_count;
    stats.api_stats_total_ns = profile.stats_total_ns;
    stats.api_stats_sqlite_ns = profile.stats_sqlite_ns;
    stats.api_stats_retries = profile.stats_retries;
    stats.api_read_requests = profile.read_requests;
    stats.api_latest_requests = profile.latest_requests;
    stats.api_export_requests = profile.export_requests;
    stats.api_range_requests = profile.range_requests;
    stats.api_discovery_requests = profile.discovery_requests;
    stats.api_promql_requests = profile.promql_requests;
    stats.api_read_in_flight = profile.read_in_flight;
    stats.api_read_cancelled = profile.read_cancelled;
    stats.api_read_total_ns = profile.read_total_ns;
    stats.api_read_errors = profile.read_errors;
    stats.api_read_retries = profile.read_retries;
    stats.sum_profile = profile.sum_profile;
    stats.api_read_frame_bytes = profile.read_frame_bytes;
    stats.api_read_response_bytes = profile.read_response_bytes;
    stats.api_read_result_series = profile.read_result_series;
    stats.api_read_result_points = profile.read_result_points;
    stats.api_promql_intermediate_points = profile.promql_intermediate_points;
    stats.api_flush_count = profile.explicit_flush_count;
    stats.api_flush_total_ns = profile.explicit_flush_total_ns;
    stats.api_flush_sqlite_ns = profile.explicit_flush_sqlite_ns;
    stats.api_flush_errors = profile.explicit_flush_errors;
    stats.scheduled_flush_count = profile.scheduled_flush_count;
    stats.scheduled_flush_total_ns = profile.scheduled_flush_total_ns;
    stats.scheduled_flush_errors = profile.scheduled_flush_errors;
    stats.compact_count = profile.compact_count;
    stats.compact_step_count = profile.compact_step_count;
    stats.compact_total_ns = profile.compact_total_ns;
    stats.compact_step_max_ns = profile.compact_step_max_ns;
    stats.compact_yield_count = profile.compact_yield_count;
    stats.compact_yield_total_ns = profile.compact_yield_total_ns;
    stats.compact_errors = profile.compact_errors;
    stats.compact_step_histogram = profile.compact_steps;
    stats.compact_last_steps = profile.compact_last_steps;
    stats.compact_last_total_ns = profile.compact_last_total_ns;
    stats.compact_last_step_max_ns = profile.compact_last_step_max_ns;
    stats.compact_last_finished_unix = profile.compact_last_finished_unix;
    stats.scheduled_flush_histogram = profile.scheduled_flushes;
    stats.api_read_histogram = profile.reads;
    stats.api_read_wait_ns = profile.read_wait_ns;
    stats.wal_high_water_bytes = profile.wal_high_water_bytes;
    stats.write_busy_retries = profile.write_busy_retries;
    stats.prune_count = profile.prune_count;
    stats.prune_total_ns = profile.prune_total_ns;
    stats.prune_errors = profile.prune_errors;
    stats.checkpoint_count = profile.checkpoint_count;
    stats.checkpoint_total_ns = profile.checkpoint_total_ns;
    stats.checkpoint_errors = profile.checkpoint_errors;
    stats.backup_count = profile.backup_count;
    stats.backup_total_ns = profile.backup_total_ns;
    stats.backup_errors = profile.backup_errors;
    stats.last_error = profile.last_error.clone();
}

fn record_checkpoint(
    profile: &StdMutex<ApiProfile>,
    duration: Duration,
    result: &Result<impl Sized, String>,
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
    profile: &StdMutex<ApiProfile>,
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

fn flush_report(profile: &ApiProfile, through_batches: u64, flush_sqlite_ns: u64) -> FlushReport {
    FlushReport {
        status: "ok".into(),
        through_batches,
        through_points: profile.completed_points,
        completed_batches: profile.completed_batches,
        completed_points: profile.completed_points,
        failed_batches: profile.failed_batches,
        failed_points: profile.failed_points,
        queued_batches: profile.pending.len() as u64,
        queued_points: profile
            .pending
            .iter()
            .filter_map(|pending| pending.points)
            .map(|points| points as u64)
            .sum(),
        in_flight_batches: profile.in_flight_batches,
        in_flight_points: profile.in_flight_points,
        flush_sqlite_ns,
        api_request_ns: 0,
    }
}

fn record_queue_start(profile: &StdMutex<ApiProfile>, points: Option<usize>, body_bytes: usize) {
    let mut profile = profile_lock(profile);
    if let Some(pending) = profile.pending.pop_front() {
        debug_assert_eq!(pending.points, points);
        debug_assert_eq!(pending.body_bytes, body_bytes);
        let wait_ns = elapsed_ns(pending.queued_at);
        profile.queue_wait_ns = profile.queue_wait_ns.saturating_add(wait_ns);
        profile.queue_wait_max_ns = profile.queue_wait_max_ns.max(wait_ns);
        profile.in_flight_batches = profile.in_flight_batches.saturating_add(1);
        profile.in_flight_points = profile
            .in_flight_points
            .saturating_add(pending.points.unwrap_or(0) as u64);
        profile.in_flight_body_bytes = profile
            .in_flight_body_bytes
            .saturating_add(body_bytes as u64);
    }
}

fn record_queue_completion(
    profile: &StdMutex<ApiProfile>,
    declared_points: Option<usize>,
    body_bytes: usize,
    insert_ns: u64,
    result: &Result<IngestOutcome, String>,
) {
    let mut profile = profile_lock(profile);
    profile.in_flight_batches = profile.in_flight_batches.saturating_sub(1);
    profile.in_flight_points = profile
        .in_flight_points
        .saturating_sub(declared_points.unwrap_or(0) as u64);
    profile.in_flight_body_bytes = profile
        .in_flight_body_bytes
        .saturating_sub(body_bytes as u64);
    profile.sqlite_insert_ns = profile.sqlite_insert_ns.saturating_add(insert_ns);
    match result {
        Err(error) => {
            profile.failed_batches = profile.failed_batches.saturating_add(1);
            profile.failed_points = profile
                .failed_points
                .saturating_add(declared_points.unwrap_or(0) as u64);
            profile.last_error = Some(error.clone());
        }
        Ok(outcome) => {
            if declared_points.is_none() {
                profile.admitted_points = profile
                    .admitted_points
                    .saturating_add(outcome.points as u64);
            }
            profile.completed_batches = profile.completed_batches.saturating_add(1);
            profile.completed_points = profile
                .completed_points
                .saturating_add(outcome.points as u64);
            profile.completed_body_bytes = profile
                .completed_body_bytes
                .saturating_add(body_bytes as u64);
            profile.import_errors = profile
                .import_errors
                .saturating_add(outcome.profile_errors as u64);
        }
    }
}

enum Maintenance {
    Prune,
}

fn record_compaction(
    profile: &StdMutex<ApiProfile>,
    steps: u64,
    total_ns: u64,
    step_max_ns: u64,
    result: &Result<(), String>,
) {
    let mut profile = profile_lock(profile);
    profile.compact_count = profile.compact_count.saturating_add(1);
    profile.compact_step_count = profile.compact_step_count.saturating_add(steps);
    profile.compact_total_ns = profile.compact_total_ns.saturating_add(total_ns);
    profile.compact_step_max_ns = profile.compact_step_max_ns.max(step_max_ns);
    profile.compact_last_steps = steps;
    profile.compact_last_total_ns = total_ns;
    profile.compact_last_step_max_ns = step_max_ns;
    profile.compact_last_finished_unix = unix_seconds_now();
    if let Err(error) = result {
        profile.compact_errors = profile.compact_errors.saturating_add(1);
        profile.last_error = Some(error.clone());
    }
}

fn record_maintenance(
    profile: &StdMutex<ApiProfile>,
    operation: Maintenance,
    duration: Duration,
    result: &Result<(), String>,
) {
    let mut profile = profile_lock(profile);
    let ns = duration_ns(duration);
    match operation {
        Maintenance::Prune => {
            profile.prune_count = profile.prune_count.saturating_add(1);
            profile.prune_total_ns = profile.prune_total_ns.saturating_add(ns);
            if result.is_err() {
                profile.prune_errors = profile.prune_errors.saturating_add(1);
            }
        }
    }
    if let Err(error) = result {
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
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

/// A write refused as busy is tried again this many times before its error
/// is reported. The refusal comes before the statement has changed anything
/// (the extension's writer gate is taken as the transaction begins, after
/// waiting five seconds for readers to finish), and its message says to
/// retry, as SQLite's own busy does. Without this, one read that ran for
/// five seconds failed whichever ingest batch, flush, or maintenance step
/// was waiting behind it (#140).
const WRITE_BUSY_RETRIES: u32 = 5;

fn is_retryable_write(error: &str) -> bool {
    error.contains("is busy (timed out")
        || error.contains("database is locked")
        || error.contains("database is busy")
}

/// Run a write, again while it is refused as busy, up to
/// [`WRITE_BUSY_RETRIES`] more times. Each refusal has already waited out
/// a timeout, so there is no pause between attempts.
fn retry_busy_write<T>(
    profile: &StdMutex<ApiProfile>,
    mut operation: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let mut retries = 0;
    loop {
        match operation() {
            Err(error) if retries < WRITE_BUSY_RETRIES && is_retryable_write(&error) => {
                retries += 1;
                let mut profile = profile_lock(profile);
                profile.write_busy_retries = profile.write_busy_retries.saturating_add(1);
            }
            result => return result,
        }
    }
}

/// Run a read, starting it again while a writer refuses it, for up to five
/// seconds. `retried` is told, for each refused attempt, how long that
/// attempt and the pause after it took.
fn retry_read<T>(
    mut operation: impl FnMut() -> Result<T, String>,
    mut retried: impl FnMut(u64),
) -> Result<T, String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let attempt = Instant::now();
        match operation() {
            Ok(value) => return Ok(value),
            Err(error) if Instant::now() < deadline && is_retryable_read(&error) => {
                thread::sleep(Duration::from_millis(1));
                retried(elapsed_ns(attempt));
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

fn profile_lock<T>(mutex: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn duration_ns(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn elapsed_ns(started: Instant) -> u64 {
    duration_ns(started.elapsed())
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    /// A panicking read is that read's error; the reader lives on (#161).
    #[test]
    fn a_panicking_read_is_an_error_not_a_dead_reader() {
        let error = contain_read_panic::<()>(|| panic!("comparator broke")).unwrap_err();
        assert!(error.contains("comparator broke"), "{error}");
        assert_eq!(contain_read_panic(|| Ok(7)), Ok(7));
    }

    #[test]
    fn owner_lease_rejects_a_second_server_for_the_same_database() {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("metrics.db");
        let first = acquire_database_lease(&database, "metrics").unwrap();
        let error = acquire_database_lease(&database, "metrics").unwrap_err();
        assert!(error.contains("already owned"), "{error}");
        first.unlock().unwrap();
        acquire_database_lease(&database, "metrics").unwrap();
    }

    #[test]
    fn pending_writer_conflicts_are_retried() {
        let attempts = Cell::new(0_u64);
        let retries = Cell::new(0_u64);
        let waited = Cell::new(0_u64);
        let value = retry_read(
            || {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    Err("metrics read is blocked by a pending writer transaction".into())
                } else {
                    Ok(42)
                }
            },
            |wait_ns| {
                retries.set(retries.get() + 1);
                waited.set(waited.get() + wait_ns);
            },
        )
        .unwrap();
        assert_eq!(value, 42);
        assert_eq!(attempts.get(), 2);
        assert_eq!(retries.get(), 1);
        assert!(
            waited.get() >= 1_000_000,
            "a refused attempt and its pause are reported: {} ns",
            waited.get()
        );
    }

    #[test]
    fn a_busy_write_is_tried_again_and_other_errors_are_not() {
        let profile = StdMutex::new(ApiProfile::default());
        let attempts = Cell::new(0_u32);
        let value = retry_busy_write(&profile, || {
            attempts.set(attempts.get() + 1);
            if attempts.get() <= 2 {
                Err(
                    "flush metrics: table \"metric_samples\" is busy (timed out after 5s \
                     waiting for no writer and 1 active reader(s) — retry, as for SQLITE_BUSY)"
                        .to_string(),
                )
            } else {
                Ok(7)
            }
        });
        assert_eq!(value, Ok(7));
        assert_eq!(attempts.get(), 3);
        assert_eq!(profile_lock(&profile).write_busy_retries, 2);

        // An error that is not a busy refusal is reported at once.
        attempts.set(0);
        let failed: Result<(), String> = retry_busy_write(&profile, || {
            attempts.set(attempts.get() + 1);
            Err("batch blob: unsupported version".to_string())
        });
        assert!(failed.is_err());
        assert_eq!(attempts.get(), 1);

        // A writer that stays busy is given up on, after the bound.
        attempts.set(0);
        let stuck: Result<(), String> = retry_busy_write(&profile, || {
            attempts.set(attempts.get() + 1);
            Err("database is locked".to_string())
        });
        assert!(stuck.is_err());
        assert_eq!(attempts.get(), WRITE_BUSY_RETRIES + 1);
    }

    #[test]
    fn a_duration_histogram_counts_each_observation_once() {
        let mut histogram = DurationHistogram::default();
        for (wall_ns, cpu_ns) in [
            (1, 1),
            (10_000_000, 2_000_000),
            (10_000_001, 0),
            (900_000_000, 100_000_000),
            (9_000_000_000, 1_000_000_000),
            (30_000_000_000, 0),
        ] {
            histogram.record(wall_ns, cpu_ns);
        }
        // <=10ms, <=50ms, <=100ms, <=500ms, <=1s, <=5s, <=10s, above.
        assert_eq!(histogram.counts, [2, 1, 0, 0, 1, 0, 1, 1]);
        assert_eq!(histogram.count(), 6);
        assert_eq!(histogram.max_ns, 30_000_000_000);
        assert_eq!(histogram.sum_ns, 39_920_000_002);
        assert_eq!(histogram.cpu_ns, 1_102_000_001);
    }

    #[test]
    fn thread_cpu_time_advances_with_work_and_not_with_sleep() {
        let before = thread_cpu_ns();
        thread::sleep(Duration::from_millis(30));
        let slept = thread_cpu_ns().saturating_sub(before);
        let mut x = 0_u64;
        for i in 0..20_000_000_u64 {
            x = x.wrapping_mul(31).wrapping_add(i);
        }
        std::hint::black_box(x);
        let worked = thread_cpu_ns().saturating_sub(before);
        if cfg!(unix) {
            assert!(slept < 20_000_000, "sleeping is not CPU time: {slept} ns");
            assert!(worked > slept, "work is CPU time: {worked} vs {slept} ns");
        }
    }

    #[test]
    fn suffixes_do_not_replace_the_database_extension() {
        let database = Path::new("metrics.db");
        assert_eq!(
            suffix_path(database, "-wal"),
            PathBuf::from("metrics.db-wal")
        );
        assert_eq!(
            suffix_path(database, ".timeless-metrics-api.lock"),
            PathBuf::from("metrics.db.timeless-metrics-api.lock")
        );
    }

    #[test]
    fn reader_queue_commands_keep_recursive_query_plans_behind_indirection() {
        assert!(std::mem::size_of::<ReadCommand>() <= 64);
    }

    #[test]
    fn new_metrics_databases_only_persist_explicit_rollups() {
        // Against an extension that predates index_cache: nothing it would
        // reject.
        assert_eq!(
            new_metrics_table_sql(None, false).unwrap(),
            "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics;"
        );
        // An index_cache request is a word or a size, and nothing else
        // reaches the SQL it is written into.
        assert_eq!(index_cache_request(" 64MB ").unwrap(), "64MB");
        assert_eq!(index_cache_request("unbounded").unwrap(), "unbounded");
        assert_eq!(index_cache_request("0").unwrap(), "0");
        for refused in ["", "64 MB", "1MB'); DROP TABLE x; --", "64MB;"] {
            assert!(index_cache_request(refused).is_err(), "{refused:?}");
        }
        assert_eq!(
            new_metrics_table_sql(Some("NONE"), false).unwrap(),
            new_metrics_table_sql(None, false).unwrap()
        );
        assert!(
            new_metrics_table_sql(Some("3600s@2592000s,86400s@31536000s,2592000s@0"), false)
                .unwrap()
                .contains("(rollups='3600s@2592000s,86400s@31536000s,2592000s@0')")
        );
        assert!(new_metrics_table_sql(Some("1h@0'); DROP TABLE metric_samples;--"), true).is_err());
    }

    #[test]
    fn a_server_asks_for_its_catalog_in_memory_explicitly() {
        // The extension's default for a new table is embedded-sized; a
        // dedicated server says 'unbounded' whenever the extension can hear it.
        assert_eq!(
            new_metrics_table_sql(None, true).unwrap(),
            "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(index_cache='unbounded');"
        );
        assert_eq!(
            new_metrics_table_sql(Some("none"), true).unwrap(),
            new_metrics_table_sql(None, true).unwrap()
        );
        assert_eq!(
            new_metrics_table_sql(Some("1h@30d"), true).unwrap(),
            "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(rollups='1h@30d', index_cache='unbounded');"
        );
    }
}
