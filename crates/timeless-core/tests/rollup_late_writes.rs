//! Late raw writes against stored rollups, at the engine level.
//!
//! Rollups are never re-rolled, so a raw sample stored inside a series'
//! already-rolled coverage leaves that tier's aggregate stale. The engine
//! records each such write; a compaction, which rewrites raw chunks into
//! new rows holding the same points, must never be mistaken for one.

use std::collections::HashMap;

use timeless_core::{Engine, MemStore, RollupPlanRow, RollupTier};

const TIER: i64 = 60;
const BASE: i64 = 1_700_000_040;

fn engine_over(store: &MemStore) -> Engine {
    let engine =
        Engine::with_store(Box::new(store.clone()), 1_000_000, 0, 3, 64 << 20, false).unwrap();
    engine.set_rollups(vec![RollupTier {
        resolution: TIER,
        retention: 0,
    }]);
    engine
}

/// 120 samples a minute apart, written and flushed as one batch.
fn write_minutes(engine: &Engine, series_id: i64, first: i64, minutes: i64) {
    for minute in 0..minutes {
        let ts = BASE + (first + minute) * 60;
        engine.write_point(series_id, ts, minute as f64);
    }
    engine.flush_all().unwrap();
}

fn compact_fully(engine: &Engine) {
    loop {
        let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
        if !more {
            break;
        }
    }
}

fn plan(engine: &Engine, series_id: i64, start: i64, stop: i64) -> Option<RollupPlanRow> {
    let rows = engine.rollup_plan(&[series_id], TIER, start, stop).unwrap();
    assert!(rows.len() <= 1, "one row per series: {rows:?}");
    rows.into_iter().next()
}

#[test]
fn compaction_rewrites_are_not_late_writes() {
    let store = MemStore::new();
    let engine = engine_over(&store);
    let sid = engine.resolve_cached("cpu", &HashMap::new()).unwrap();

    // One batch, rolled at flush time and then compacted into new rows
    // with higher ids than the rollup's: the shape that made 0.11.0 report
    // a late write that never happened.
    write_minutes(&engine, sid, 0, 120);
    engine.rollup().unwrap();
    compact_fully(&engine);
    write_minutes(&engine, sid, 120, 120);
    engine.rollup().unwrap();
    compact_fully(&engine);

    let end = BASE + 239 * 60;
    let row = plan(&engine, sid, BASE, end).expect("rolled coverage");
    assert!(!row.late, "compaction is not a late write: {row:?}");
    assert!(row.buckets > 0);
    assert!(row.covered_from <= BASE && row.covered_to < end);
}

#[test]
fn a_write_inside_rolled_coverage_marks_only_its_window() {
    let store = MemStore::new();
    let engine = engine_over(&store);
    let sid = engine.resolve_cached("cpu", &HashMap::new()).unwrap();
    write_minutes(&engine, sid, 0, 120);
    engine.rollup().unwrap();
    let rolled_to = plan(&engine, sid, BASE, BASE + 119 * 60)
        .unwrap()
        .covered_to;

    // Past the watermark: the next rollup pass covers it, nothing is late.
    engine.write_point(sid, rolled_to + 1, 1.0);
    engine.flush_all().unwrap();
    assert!(!plan(&engine, sid, BASE, rolled_to).unwrap().late);

    // Inside rolled coverage: late, for windows that include it only.
    let late_ts = BASE + 10 * 60 + 30;
    engine.write_point(sid, late_ts, 999.0);
    engine.flush_all().unwrap();
    assert!(plan(&engine, sid, BASE, rolled_to).unwrap().late);
    assert!(plan(&engine, sid, late_ts, late_ts).unwrap().late);
    assert!(!plan(&engine, sid, BASE + 60 * 60, rolled_to).unwrap().late);

    // Compaction keeps the mark: the stale bucket is still stale.
    compact_fully(&engine);
    assert!(plan(&engine, sid, BASE, rolled_to).unwrap().late);

    // A series of its own is unaffected.
    let other = engine.resolve_cached("mem", &HashMap::new()).unwrap();
    write_minutes(&engine, other, 0, 120);
    engine.rollup().unwrap();
    assert!(!plan(&engine, other, BASE, rolled_to).unwrap().late);
}

#[test]
fn a_late_mark_rolls_back_with_its_write() {
    let store = MemStore::new();
    let engine = engine_over(&store);
    let sid = engine.resolve_cached("cpu", &HashMap::new()).unwrap();
    write_minutes(&engine, sid, 0, 120);
    engine.rollup().unwrap();

    store.begin();
    engine.txn_begin();
    engine.write_point(sid, BASE + 5 * 60 + 1, 7.0);
    engine.flush_all().unwrap();
    assert!(plan(&engine, sid, BASE, BASE + 3600).unwrap().late);
    store.rollback();
    engine.txn_rollback();

    assert!(
        !plan(&engine, sid, BASE, BASE + 3600).unwrap().late,
        "a rolled-back late write leaves no mark"
    );
}

#[test]
fn another_writer_sees_rollups_it_did_not_write() {
    // The frontier is per process: one engine that never rolled anything
    // up must still find the coverage another wrote and mark against it.
    let store = MemStore::new();
    let first = engine_over(&store);
    let sid = first.resolve_cached("cpu", &HashMap::new()).unwrap();
    write_minutes(&first, sid, 0, 120);
    first.rollup().unwrap();

    let second = engine_over(&store);
    second.write_point(sid, BASE + 20 * 60 + 1, 3.0);
    second.flush_all().unwrap();
    assert!(plan(&second, sid, BASE, BASE + 3600).unwrap().late);
}

#[test]
fn marks_end_with_their_raw_samples_and_with_the_rollups() {
    let store = MemStore::new();
    let engine = engine_over(&store);
    let sid = engine.resolve_cached("cpu", &HashMap::new()).unwrap();
    write_minutes(&engine, sid, 0, 120);
    engine.rollup().unwrap();
    engine.write_point(sid, BASE + 5 * 60 + 1, 7.0);
    engine.flush_all().unwrap();
    assert!(plan(&engine, sid, BASE, BASE + 3600).unwrap().late);

    // A prune that keeps the late sample keeps the mark.
    let (_, _, errors) = engine.delete_before(BASE);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(plan(&engine, sid, BASE, BASE + 3600).unwrap().late);

    // A cutoff inside the series' first chunk keeps the mark: the store
    // cannot tell which surviving chunk holds the late sample, and a kept
    // mark only means reading raw samples, which are still there.
    let (_, _, errors) = engine.delete_before(BASE + 30 * 60);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(plan(&engine, sid, BASE, BASE + 3600).unwrap().late);

    // Once no raw chunk could hold it the rollup is all there is to read.
    let (_, _, errors) = engine.delete_before(BASE + 120 * 60);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(!plan(&engine, sid, BASE, BASE + 3600).unwrap().late);

    // A new late write, then every rollup cleared: the next pass rolls up
    // all the raw there is, so nothing is stale.
    engine.write_point(sid, BASE + 40 * 60 + 1, 8.0);
    // A newer sample, so the late one's bucket is not the open newest one.
    engine.write_point(sid, BASE + 130 * 60, 1.0);
    engine.flush_all().unwrap();
    assert!(plan(&engine, sid, BASE, BASE + 3600).unwrap().late);
    loop {
        let (_, more, errors) = engine.clear_rollups_bounded(16);
        assert!(errors.is_empty(), "{errors:?}");
        if !more {
            break;
        }
    }
    engine.rollup().unwrap();
    assert!(!plan(&engine, sid, BASE, BASE + 3600).unwrap().late);
}

#[test]
fn a_window_starting_mid_bucket_sees_a_late_write_earlier_in_that_bucket() {
    // A rollup read returns whole buckets overlapping the window, so a late
    // sample before `start` but inside the first bucket still makes it stale.
    let store = MemStore::new();
    let engine = engine_over(&store);
    let sid = engine.resolve_cached("cpu", &HashMap::new()).unwrap();
    write_minutes(&engine, sid, 0, 120);
    engine.rollup().unwrap();
    let bucket = BASE + 10 * 60;
    engine.write_point(sid, bucket + 5, 999.0);
    engine.flush_all().unwrap();
    assert!(plan(&engine, sid, bucket + 30, bucket + 3600).unwrap().late);
    assert!(plan(&engine, sid, bucket + 59, bucket + 59).unwrap().late);
    assert!(!plan(&engine, sid, bucket + 60, bucket + 3600).unwrap().late);
}

#[test]
fn a_mark_survives_retention_while_its_late_sample_does() {
    // Retention drops whole chunks that end before the cutoff. A late sample
    // flushed in one chunk with a newer one survives a cutoff past the rolled
    // coverage, so its mark must survive too.
    let store = MemStore::new();
    let engine = engine_over(&store);
    let sid = engine.resolve_cached("cpu", &HashMap::new()).unwrap();
    write_minutes(&engine, sid, 0, 120);
    engine.rollup().unwrap();
    // Raw chunks of the rolled span are gone, so only the straddling one is left.
    let (_, _, errors) = engine.delete_before(BASE + 120 * 60);
    assert!(errors.is_empty(), "{errors:?}");
    engine.write_point(sid, BASE + 5 * 60 + 1, 999.0);
    engine.write_point(sid, BASE + 200 * 60, 1.0);
    engine.flush_all().unwrap();
    assert!(plan(&engine, sid, BASE, BASE + 3600).unwrap().late);

    let (_, _, errors) = engine.delete_before(BASE + 150 * 60);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(
        plan(&engine, sid, BASE, BASE + 3600).unwrap().late,
        "the chunk holding the late sample survived, so the bucket is still stale"
    );
    let (_, _, errors) = engine.delete_before(BASE + 201 * 60);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(!plan(&engine, sid, BASE, BASE + 3600).unwrap().late);
}
