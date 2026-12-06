//! Stored metrics timestamp unit, shared by the metrics benchmarks.
//!
//! The metrics server stores whole seconds (docs/GUIDE.md), so benchmarks
//! generate timestamps in milliseconds and store them in seconds by
//! default. `BENCH_TS_UNIT=ms` runs the same workload in milliseconds.

/// Stored timestamp ticks per second: 1 (seconds, the default) or 1000.
pub(crate) fn ticks_per_second() -> i64 {
    static TICKS: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *TICKS.get_or_init(|| match std::env::var("BENCH_TS_UNIT").as_deref() {
        Err(_) | Ok("s") => 1,
        Ok("ms") => 1000,
        Ok(other) => panic!("BENCH_TS_UNIT must be s or ms, not {other:?}"),
    })
}

/// A millisecond time in stored ticks (truncating, as the server does).
pub(crate) fn ticks(ms: i64) -> i64 {
    ms / (1000 / ticks_per_second())
}

/// The stored unit's name, for benchmark headers.
pub(crate) fn unit_name() -> &'static str {
    if ticks_per_second() == 1 {
        "seconds"
    } else {
        "milliseconds"
    }
}

/// A Prometheus-like scrape time: a fixed `offset_ms` within the interval,
/// give or take `jitter_ms` (-5..=5), in stored ticks.
pub(crate) fn scrape_ts(
    base_ms: i64,
    step_ms: i64,
    i: usize,
    offset_ms: i64,
    jitter_ms: i64,
) -> i64 {
    ticks(base_ms + offset_ms + i as i64 * step_ms + jitter_ms)
}
