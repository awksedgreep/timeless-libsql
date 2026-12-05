//! Regression: the last write for a series and a timestamp is the one that
//! is kept — in the buffer, after flush, and across chunks. A sender that is
//! re-sent the same body (or a retry of a body it already received) must
//! not double-count.
use std::collections::HashMap;
use timeless_core::Engine;

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("timeless_dup_ts_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn engine(dir: &std::path::Path) -> Engine {
    Engine::in_memory(dir, 100, 1, 8, usize::MAX, false).unwrap()
}

#[test]
fn the_last_write_for_a_timestamp_is_the_one_kept() {
    let dir = temp_dir("last_write");
    let e = engine(&dir);
    let sid = e.resolve_cached("counter", &HashMap::new()).unwrap();

    // Same buffer, same timestamp, two writes: flush keeps the last.
    e.write_point(sid, 100, 1.0);
    e.write_point(sid, 100, 2.0);
    e.flush_all().unwrap();
    assert_eq!(e.query_range_by_id(sid, 0, 200).unwrap(), vec![(100, 2.0)]);
    assert_eq!(e.query_latest_by_id(sid, 0, 200).unwrap(), Some((100, 2.0)));

    // The same timestamp sent again in a later transaction: the later
    // chunk's value wins.
    e.flush_all().unwrap();
    e.write_point(sid, 100, 3.0);
    e.flush_all().unwrap();
    assert_eq!(e.query_range_by_id(sid, 0, 200).unwrap(), vec![(100, 3.0)]);
    assert_eq!(e.query_latest_by_id(sid, 0, 200).unwrap(), Some((100, 3.0)));

    // And it stays single-count across a restart.
    e.shutdown().unwrap();
    let restarted = engine(&dir);
    assert_eq!(
        restarted.query_range_by_id(sid, 0, 200).unwrap(),
        vec![(100, 3.0)]
    );
    assert_eq!(
        restarted.query_latest_by_id(sid, 0, 200).unwrap(),
        Some((100, 3.0))
    );
    restarted.shutdown().unwrap();

    // Buffered on top of a persisted chunk: the in-flight write is not yet
    // queryable (it is stored before the read, store_own_writes), and once
    // flushed it is the last write and survives.
    let e = engine(&dir);
    let sid = e.resolve_cached("counter", &HashMap::new()).unwrap();
    e.write_point(sid, 100, 4.0);
    e.flush_all().unwrap();
    assert_eq!(
        e.query_range_by_id(sid, 0, 200).unwrap(),
        vec![(100, 4.0)],
        "flushed: single point, last write kept"
    );
    assert_eq!(e.query_latest_by_id(sid, 0, 200).unwrap(), Some((100, 4.0)));
    e.shutdown().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn count_over_time_counts_a_series_once_even_after_a_resent_body() {
    let dir = temp_dir("count");
    let e = engine(&dir);
    let labels: HashMap<String, String> = HashMap::new();
    let sid = e.resolve_cached("two_times", &labels).unwrap();

    // The repro in the issue: the same sample, sent twice.
    e.write_point(sid, 1000, 5.0);
    e.flush_all().unwrap();
    e.write_point(sid, 1000, 5.0);
    e.flush_all().unwrap();

    let points = e.query_range_by_id(sid, 0, i64::MAX).unwrap();
    assert_eq!(points.len(), 1, "one sample stored once");
    let summary = e
        .query_aggregate_summary_by_id(sid, 0, i64::MAX)
        .unwrap()
        .unwrap();
    assert_eq!(summary.count(), 1, "count over the window counts once");
    e.shutdown().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}

/// A LIMIT read streams a prefix of the series. It skipped the last-write
/// dedupe, so an overwritten timestamp came back twice (#164); every limit
/// must now give a prefix of the full answer.
#[test]
fn a_limited_read_is_a_prefix_of_the_full_answer() {
    let dir = temp_dir("prefix");
    let e = engine(&dir);
    let sid = e.resolve_cached("counter", &HashMap::new()).unwrap();
    e.write_point(sid, 100, 1.0);
    e.write_point(sid, 110, 1.5);
    e.flush_all().unwrap();
    e.write_point(sid, 100, 2.0);
    e.write_point(sid, 120, 3.0);
    e.flush_all().unwrap();
    e.write_point(sid, 300, 4.0);
    e.flush_all().unwrap();

    let full = e.query_range_by_id(sid, 0, 1_000).unwrap();
    assert_eq!(full, vec![(100, 2.0), (110, 1.5), (120, 3.0), (300, 4.0)]);
    for limit in 1..=full.len() + 2 {
        let prefix = e.query_range_prefix_by_id(sid, 0, 1_000, limit).unwrap();
        assert_eq!(prefix, full[..limit.min(full.len())], "LIMIT {limit}");
    }
}
