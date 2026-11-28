//! F1: Engine::series_overview must agree with a naive per-series walk
//! over the engine's own query results (FEATURE_PLAN.md F1).

use std::collections::HashMap;

use timeless_core::{Engine, Labels};

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("timeless_f1_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn overview_matches_naive_walk() {
    let dir = temp_dir("overview");
    let engine = Engine::in_memory(dir, 10_000, 0, 3, 64 * 1024 * 1024, false).unwrap();

    // Three series across two metrics; one gets flushed data + buffered
    // overlap, one flushed only, one buffered only.
    let mut sids = Vec::new();
    for (metric, host) in [("cpu", "a"), ("cpu", "b"), ("mem", "a")] {
        let labels: HashMap<String, String> = [("host".to_string(), host.to_string())]
            .into_iter()
            .collect();
        sids.push(engine.resolve_cached(metric, &labels).unwrap());
    }
    for ts in 0..500 {
        engine.write_point(sids[0], ts * 10, ts as f64);
        engine.write_point(sids[1], ts * 10 + 5, ts as f64 * 2.0);
    }
    engine.flush_all().unwrap();
    for ts in 0..100 {
        engine.write_point(sids[0], 4000 + ts, 1.0); // overlaps flushed range
        engine.write_point(sids[2], 100_000 + ts, 3.0); // a series with one chunk
    }

    engine.flush_all().unwrap();
    let overview = engine.series_overview();
    assert_eq!(overview.len(), 3);

    for row in &overview {
        // Naive truth: everything the engine says is queryable. The
        // overview reports what the store holds on disk (stored points,
        // all of them, including the later write of a duplicated
        // timestamp); the query reports the deduped, last-write-wins
        // view, so the overview is never short, only potentially longer.
        engine.flush_all().unwrap();
        let all = engine
            .query_range_by_id(row.series_id, i64::MIN, i64::MAX)
            .unwrap();
        assert!(
            row.disk_points as usize + row.buffered >= all.len(),
            "series {} point count: stored {} vs queried {}",
            row.series_id,
            row.disk_points,
            all.len()
        );
        assert_eq!(
            (row.min_ts, row.max_ts),
            (
                all.first().map(|&(ts, _)| ts),
                all.last().map(|&(ts, _)| ts)
            ),
            "series {} ts span",
            row.series_id
        );
        // Duplicated timestamps appear once, with the later write's value.
        let mut by_ts: HashMap<i64, f64> = HashMap::new();
        for &(ts, value) in &all {
            by_ts.insert(ts, value);
        }
        assert_eq!(
            by_ts.len(),
            all.len(),
            "series {} has no duplicated timestamps in the answer",
            row.series_id
        );
    }

    // The overlapping series' answer is the later write, once per slot.
    let overlapped = overview
        .iter()
        .find(|r| r.name == "cpu" && r.labels.get("host").map(String::as_str) == Some("a"))
        .unwrap();
    let all = engine
        .query_range_by_id(overlapped.series_id, i64::MIN, i64::MAX)
        .unwrap();
    let value_at = |ts: i64| all.iter().find(|&(t, _)| *t == ts).map(|&(_, v)| v);
    assert_eq!(value_at(4000), Some(1.0), "later write at ts 4000 wins");
    assert_eq!(value_at(4990), Some(499.0), "untouched slot survives");

    // A series written once: one chunk, and nothing reported as buffered
    // (a transaction's points are stored before anything reads them).
    let mem = overview.iter().find(|r| r.name == "mem").unwrap();
    assert_eq!((mem.chunks, mem.disk_points, mem.buffered), (1, 100, 0));

    // Ordering contract: sorted by (name, series_id).
    let names: Vec<_> = overview.iter().map(|r| (&r.name, r.series_id)).collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);

    // The selective discovery path must return the same catalog row as the
    // full overview without walking unrelated metric/chunk candidates.
    let filter: Labels = [("host".to_string(), "a".to_string())]
        .into_iter()
        .collect();
    engine.flush_all().unwrap();
    let filtered = engine.series_overview_matching("cpu", &filter);
    assert_eq!(filtered.len(), 1);
    let expected = overview
        .iter()
        .find(|row| row.name == "cpu" && row.labels == filter)
        .unwrap();
    let actual = &filtered[0];
    assert_eq!(actual.series_id, expected.series_id);
    assert_eq!(actual.min_ts, expected.min_ts);
    assert_eq!(actual.max_ts, expected.max_ts);
    assert_eq!(actual.disk_points, expected.disk_points);
    assert_eq!(actual.chunks, expected.chunks);
    assert_eq!(actual.buffered, expected.buffered);

    engine.shutdown().unwrap();
}
