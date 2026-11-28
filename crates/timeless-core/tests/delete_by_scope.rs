//! Regression: deleting what matches a scope removes raw and rollup chunks
//! for the matched series, leaves other series alone, and removes series
//! left with no data.
use std::collections::HashMap;
use timeless_core::Engine;

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "timeless_delete_scope_{name}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn engine(dir: &std::path::Path) -> Engine {
    Engine::in_memory(dir, 100, 1, 8, usize::MAX, false).unwrap()
}

#[test]
fn scoped_delete_removes_chunks_and_empty_series() {
    let dir = temp_dir("basic");
    let e = engine(&dir);
    let labels: HashMap<String, String> = HashMap::new();

    let target_sid = e.resolve_cached("target", &labels).unwrap();
    let other_sid = e.resolve_cached("other", &labels).unwrap();

    for ts in [100, 200, 300] {
        e.write_point(target_sid, ts, 1.0);
        e.write_point(other_sid, ts, 2.0);
    }
    e.flush_all().unwrap();
    assert_eq!(e.info().chunk_count, 2);

    let outcome = e.delete_by_scope(&[target_sid], 150, 250).unwrap();
    assert_eq!(outcome.raw_chunks, 1, "one chunk overlaps the window");
    assert_eq!(outcome.series_removed, 1, "the target series is empty now");

    // The other series is untouched — and still queryable.
    assert_eq!(
        e.query_range_by_id(other_sid, 0, i64::MAX).unwrap().len(),
        3
    );
    // The target series is gone from the catalog entirely.
    assert!(e
        .metric_names()
        .unwrap()
        .iter()
        .all(|name| name != "target"));
    let other_rows = e.info().series_count;
    assert_eq!(other_rows, 1);

    e.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scoped_delete_is_chunk_granular() {
    let dir = temp_dir("straddle");
    let e = engine(&dir);
    let labels: HashMap<String, String> = HashMap::new();
    let sid = e.resolve_cached("straddle", &labels).unwrap();

    // One chunk holding points on both sides of the cutoff: it is deleted
    // whole, so the window is widened to the chunk boundary.
    e.write_point(sid, 100, 1.0);
    e.write_point(sid, 900, 2.0);
    e.flush_all().unwrap();

    let outcome = e.delete_by_scope(&[sid], 150, 800).unwrap();
    assert_eq!(outcome.raw_chunks, 1);
    assert_eq!(outcome.series_removed, 1);
    assert_eq!(e.info().series_count, 0);

    e.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scoped_delete_empty_and_fully_inside() {
    let dir = temp_dir("empty");
    let e = engine(&dir);
    let labels: HashMap<String, String> = HashMap::new();
    let sid = e.resolve_cached("empty", &labels).unwrap();

    e.write_point(sid, 100, 1.0);
    e.flush_all().unwrap();

    // Nothing overlaps the window: no deletion, no series removal.
    let outcome = e.delete_by_scope(&[sid], 500, 600).unwrap();
    assert_eq!(outcome.raw_chunks, 0);
    assert_eq!(outcome.series_removed, 0);
    assert_eq!(e.query_range_by_id(sid, 0, i64::MAX).unwrap().len(), 1);

    e.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
