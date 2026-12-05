//! F3 rollup lifecycle at the engine level: produce/query/watermark,
//! recovery on reopen, per-tier retention, and rollback (FEATURE_PLAN.md F3).

use std::collections::HashMap;

use timeless_core::{
    ChunkStore, EncodedChunk, Engine, MemStore, MetricsCompactionBudget, RollupTier,
};

fn new_engine(store: Box<dyn ChunkStore>) -> Engine {
    Engine::with_store(store, 1_000_000, 0, 3, 64 << 20, false).unwrap()
}

fn labels() -> HashMap<String, String> {
    HashMap::new()
}

fn compressed_chunk(series_id: i64, start_ts: i64, point_count: usize) -> EncodedChunk {
    let timestamps: Vec<i64> = (0..point_count)
        .map(|offset| start_ts + offset as i64)
        .collect();
    let values: Vec<f64> = timestamps
        .iter()
        .map(|timestamp| *timestamp as f64)
        .collect();
    let config = pco::ChunkConfig::default();
    EncodedChunk {
        series_id,
        min_ts: timestamps[0],
        max_ts: *timestamps.last().unwrap(),
        max_ts_val: *values.last().unwrap(),
        point_count: point_count as u32,
        min_val: values[0],
        max_val: *values.last().unwrap(),
        sum_val: values.iter().sum(),
        encoding: timeless_core::store::ENC_PCO,
        ts_bytes: pco::standalone::simple_compress(&timestamps, &config).unwrap(),
        val_bytes: pco::standalone::simple_compress(&values, &config).unwrap(),
    }
}

#[test]
fn rollup_produce_query_watermark_retention() {
    let store = MemStore::new();
    let engine = new_engine(Box::new(store.clone()));
    engine.set_rollups(vec![
        RollupTier {
            resolution: 60,
            retention: 0,
        },
        RollupTier {
            resolution: 300,
            retention: 500,
        },
    ]);
    let sid = engine.resolve_cached("cpu", &labels()).unwrap();
    for i in 0..100 {
        engine.write_point(sid, 1000 + i * 10, i as f64);
    }
    engine.flush_all().unwrap();
    let (chunks, buckets) = engine.rollup().unwrap();
    assert!(chunks >= 2 && buckets > 0, "both tiers produced");

    // Query matches naive bucket math over the raw samples.
    let raw = engine.query_range_by_id(sid, i64::MIN, i64::MAX).unwrap();
    let rolled = engine
        .query_rollup_by_id(sid, 60, i64::MIN, i64::MAX)
        .unwrap();
    assert!(!rolled.is_empty());
    for b in &rolled {
        let members: Vec<f64> = raw
            .iter()
            .filter(|&&(ts, _)| ts.div_euclid(60) * 60 == b.bucket_ts)
            .map(|&(_, v)| v)
            .collect();
        assert_eq!(b.count as usize, members.len(), "bucket {}", b.bucket_ts);
        let sum = members.iter().fold(0.0f64, |a, &v| a + v);
        assert_eq!(b.sum.to_bits(), sum.to_bits(), "bucket {}", b.bucket_ts);
    }

    // Idempotent: nothing new on re-run.
    assert_eq!(engine.rollup().unwrap(), (0, 0));

    // Recovery: a fresh engine over the same store sees the same buckets.
    let engine2 = new_engine(Box::new(store.clone()));
    assert_eq!(
        engine2.info().rollup_chunk_count,
        chunks,
        "all persisted rollup entries recovered"
    );
    let rolled2 = engine2
        .query_rollup_by_id(sid, 60, i64::MIN, i64::MAX)
        .unwrap();
    assert_eq!(rolled.len(), rolled2.len(), "rollup index recovered");

    // The packed-TVF primitive retains requested series order and exactly
    // matches the established single-series read, including empty ids.
    let batch = engine2
        .query_rollup_batch_by_id(&[sid + 10_000, sid], 60, i64::MIN, i64::MAX)
        .unwrap();
    assert_eq!(batch[0], (sid + 10_000, Vec::new()));
    assert_eq!(batch[1], (sid, rolled2.clone()));

    // Per-tier retention: advance raw far enough that the 300s tier's
    // 500-unit retention prunes its old chunk, while the 60s tier
    // (retention 0 = forever) keeps everything.
    engine2.set_rollups(vec![
        RollupTier {
            resolution: 60,
            retention: 0,
        },
        RollupTier {
            resolution: 300,
            retention: 500,
        },
    ]);
    engine2.write_point(sid, 5000, 1.0);
    engine2.flush_all().unwrap();
    let r300 = engine2
        .query_rollup_by_id(sid, 300, i64::MIN, i64::MAX)
        .unwrap();
    assert!(
        r300.is_empty(),
        "300s tier pruned by its 500-unit retention (cutoff 4500)"
    );
    let r60 = engine2
        .query_rollup_by_id(sid, 60, i64::MIN, i64::MAX)
        .unwrap();
    assert_eq!(r60.len(), rolled.len(), "keep-forever tier untouched");

    let indexed = engine2.info().rollup_chunk_count;
    engine2.set_rollups(Vec::new());
    let mut deleted_total = 0;
    loop {
        let (deleted, more, errors) = engine2.clear_rollups_bounded(1);
        assert!(errors.is_empty(), "clear errors: {errors:?}");
        assert!(deleted <= 1, "bounded cleanup exceeded its chunk budget");
        deleted_total += deleted;
        if !more {
            break;
        }
    }
    assert_eq!(deleted_total, indexed);
    assert_eq!(engine2.info().rollup_chunk_count, 0);
}

#[test]
fn bounded_metrics_maintenance_drains_across_commit_sized_steps() {
    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_ids: Vec<i64> = (0..3)
        .map(|number| {
            engine
                .resolve_cached(&format!("bounded_{number}"), &labels())
                .unwrap()
        })
        .collect();

    // Two flushes leave two raw chunks per series. Raw conversion is always
    // actionable even though these tiny groups are intentionally too small
    // for a later compressed merge.
    for epoch in 0..2 {
        for &series_id in &series_ids {
            for offset in 0..10 {
                engine.write_point(series_id, epoch * 1_000 + offset * 10, offset as f64);
            }
        }
        engine.flush_all().unwrap();
    }

    let mut compacted = 0;
    let mut compact_steps = 0;
    loop {
        let (series, _chunks, more) = engine.compact_partitions_bounded(i64::MAX, 1).unwrap();
        assert!(series <= 1, "one step exceeded its series budget");
        compacted += series;
        compact_steps += 1;
        if !more {
            break;
        }
    }
    assert_eq!(compacted, 3);
    assert_eq!(compact_steps, 3);
    for &series_id in &series_ids {
        assert_eq!(
            engine
                .query_range_by_id(series_id, i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            20,
            "bounded compaction preserves every raw point"
        );
    }

    let tier = RollupTier {
        resolution: 60,
        retention: 0,
    };
    engine.set_rollups(vec![tier]);
    let (first_chunks, _first_buckets, first_more) = engine.rollup_bounded(1).unwrap();
    assert_eq!(first_chunks, 1);
    assert!(first_more);

    // Opening another connection reapplies the same persisted ladder. That
    // idempotent setup must not rewind an in-progress shared-engine cycle.
    engine.set_rollups(vec![tier]);
    let mut rolled = first_chunks;
    let mut rollup_steps = 1;
    loop {
        let (chunks, _buckets, more) = engine.rollup_bounded(1).unwrap();
        assert!(chunks <= 1, "one step exceeded its group budget");
        rolled += chunks;
        rollup_steps += 1;
        if !more {
            break;
        }
    }
    assert_eq!(rolled, 3);
    assert_eq!(rollup_steps, 3);
    for &series_id in &series_ids {
        assert!(
            !engine
                .query_rollup_by_id(series_id, 60, i64::MIN, i64::MAX)
                .unwrap()
                .is_empty(),
            "each series is visited across the bounded rollup cycle"
        );
    }
}

#[test]
fn repeated_raw_arrivals_merge_by_size_tier_without_rewriting_the_growing_tail() {
    const ROUNDS: usize = 64;
    // A thirty-second of the target, so the tiers below fall where the
    // comment at the end says whatever the target is.
    const POINTS_PER_ROUND: usize = timeless_core::METRICS_COMPACTION_TARGET_POINTS / 32;

    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_id = engine.resolve_cached("tiered", &labels()).unwrap();
    let mut previous_merge_points = 0u64;

    for round in 0..ROUNDS {
        for offset in 0..POINTS_PER_ROUND {
            let ts = (round * POINTS_PER_ROUND + offset) as i64;
            engine.write_point(series_id, ts, ts as f64);
        }
        engine.flush_all().unwrap();

        loop {
            let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
            if !more {
                break;
            }
        }

        let expected = (round + 1) * POINTS_PER_ROUND;
        let points = engine
            .query_range_by_id(series_id, i64::MIN, i64::MAX)
            .unwrap();
        assert_eq!(points.len(), expected);
        assert_eq!(points.first().unwrap().0, 0);
        assert_eq!(points.last().unwrap().0, expected as i64 - 1);

        let info = engine.info();
        let merge_points = info
            .compaction_merge_points
            .saturating_sub(previous_merge_points);
        assert!(
            merge_points <= timeless_core::METRICS_COMPACTION_TARGET_POINTS as u64,
            "one fixed append rewrote {merge_points} compressed points"
        );
        previous_merge_points = info.compaction_merge_points;
    }

    let ingested = (ROUNDS * POINTS_PER_ROUND) as u64;
    let info = engine.info();
    assert_eq!(info.compaction_raw_points, ingested);
    assert_eq!(info.compaction_raw_input_bytes, ingested * 16);
    assert!(info.compaction_raw_output_bytes < info.compaction_raw_input_bytes);
    // In rounds' worth of points: four 1s merge at every fourth round; the 4
    // joins four more at the eighth, and 4 + 8 + 4 at the sixteenth; 4 + 8
    // + 16 at the thirty-second makes the target. Over 32 rounds that is 4 +
    // 8 + 4 + 16 + 4 + 8 + 4 + 32 = 80 rewritten for 32 ingested.
    assert_eq!(info.compaction_merge_points, ingested * 5 / 2);
    assert!(info.compaction_merge_input_bytes > 0);
    assert!(info.compaction_merge_output_bytes > 0);
    assert_eq!(
        engine
            .query_range_by_id(series_id, i64::MIN, i64::MAX)
            .unwrap()
            .len(),
        ingested as usize
    );
}

/// A tier a cycle has looked at all of is not looked at again while its
/// coverage end stands, and anything that could give it work makes it
/// looked at again: here, a series whose samples are older than what the
/// tier is settled to, arriving after it settled.
#[test]
fn a_settled_tier_is_rolled_up_again_when_older_samples_arrive() {
    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);
    let mut first = labels();
    first.insert("host".to_string(), "first".to_string());
    let mut late = labels();
    late.insert("host".to_string(), "late".to_string());
    let first_id = engine.resolve_cached("cpu", &first).unwrap();
    for i in 0..100 {
        engine.write_point(first_id, 1_000 + i * 10, i as f64);
    }
    engine.flush_all().unwrap();
    let (chunks, _) = engine.rollup().unwrap();
    assert_eq!(chunks, 1);
    // Settled: the same pass again has nothing to do, twice over.
    assert_eq!(engine.rollup().unwrap(), (0, 0));
    assert_eq!(engine.rollup().unwrap(), (0, 0));

    // The high water does not move, so the tier's coverage end stands;
    // only the arrival itself can say there is work.
    let late_id = engine.resolve_cached("cpu", &late).unwrap();
    for i in 0..30 {
        engine.write_point(late_id, 1_000 + i * 10, 1.0);
    }
    engine.flush_all().unwrap();
    let (chunks, buckets) = engine.rollup().unwrap();
    assert_eq!(chunks, 1, "the late series is rolled up");
    assert!(buckets > 0);
    assert!(!engine
        .query_rollup_by_id(late_id, 60, i64::MIN, i64::MAX)
        .unwrap()
        .is_empty());
    assert_eq!(engine.rollup().unwrap(), (0, 0));

    // A newer sample moves the coverage end: the first series' last
    // buckets are now due, and the late one's were all rolled up already.
    engine.write_point(first_id, 5_000, 1.0);
    engine.flush_all().unwrap();
    let (chunks, _) = engine.rollup().unwrap();
    assert_eq!(chunks, 1, "the first series' last buckets settled");
    assert_eq!(engine.rollup().unwrap(), (0, 0));
}

/// A chunk written under an earlier, larger target is cut down to the
/// target, once: a read decodes a chunk whole, so an oversized chunk makes
/// every read of its series pay for all of it (#145).
#[test]
fn an_oversized_compressed_chunk_is_cut_down_to_the_target_once() {
    const TARGET: usize = timeless_core::METRICS_COMPACTION_TARGET_POINTS;
    const POINTS: usize = TARGET * 5 + TARGET / 2;
    let store = MemStore::new();
    let registry_engine =
        Engine::with_store(Box::new(store.clone()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_id = registry_engine
        .resolve_cached("oversized", &labels())
        .unwrap();
    registry_engine.flush_all().unwrap();
    drop(registry_engine);
    store
        .put_chunks(&[compressed_chunk(series_id, 0, POINTS)])
        .unwrap();
    let engine = Engine::with_store(Box::new(store), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    assert_eq!(engine.info().chunk_count, 1);

    let (_, sources, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    assert_eq!(sources, 1, "the oversized chunk is rewritten on its own");
    assert!(!more, "five full chunks and a half are nothing to merge");
    assert_eq!(engine.info().chunk_count, 6);

    // Full chunks are left alone, and the half has no peer to join.
    let (_, sources, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    assert_eq!((sources, more), (0, false));
    assert_eq!(engine.info().chunk_count, 6);

    let points = engine
        .query_range_by_id(series_id, i64::MIN, i64::MAX)
        .unwrap();
    assert_eq!(points.len(), POINTS);
    assert_eq!(points.first().unwrap().0, 0);
    assert_eq!(points.last().unwrap().0, POINTS as i64 - 1);
}

#[test]
fn compressed_merge_reports_a_newly_unlocked_next_tier() {
    const CHUNKS: usize = 6;
    const POINTS_PER_CHUNK: usize = timeless_core::METRICS_COMPACTION_TARGET_POINTS / 4;
    // Five equal peers, a quarter of the target each, fill the planner's
    // 125%-of-target group. Its replacement splits into a full chunk and a
    // quarter; that remainder and the sixth source form a newly actionable
    // tier only after the first swap commits.
    let store = MemStore::new();
    let registry_engine =
        Engine::with_store(Box::new(store.clone()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_id = registry_engine
        .resolve_cached("cascade", &labels())
        .unwrap();
    registry_engine.flush_all().unwrap();
    drop(registry_engine);
    let chunks: Vec<_> = (0..CHUNKS)
        .map(|chunk| {
            compressed_chunk(
                series_id,
                (chunk * POINTS_PER_CHUNK) as i64,
                POINTS_PER_CHUNK,
            )
        })
        .collect();
    store.put_chunks(&chunks).unwrap();
    let engine = Engine::with_store(Box::new(store), 1_000_000, 0, 3, 64 << 20, true).unwrap();

    let (_, first_sources, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    assert_eq!(first_sources, 5);
    assert!(more, "the committed remainder unlocks another tier");

    let (_, second_sources, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    assert_eq!(second_sources, 2);
    assert!(!more);
    let info = engine.info();
    assert_eq!(info.compaction_merge_steps, 2);
    assert_eq!(
        info.compaction_merge_points,
        (5 * POINTS_PER_CHUNK + 2 * POINTS_PER_CHUNK) as u64
    );
    assert_eq!(
        engine
            .query_range_by_id(series_id, i64::MIN, i64::MAX)
            .unwrap()
            .len(),
        CHUNKS * POINTS_PER_CHUNK
    );
}

#[test]
fn a_bounded_rollup_step_passes_over_groups_with_nothing_to_roll_up() {
    // Most groups of a store whose series come and go have nothing to roll
    // up. A step that stopped at its budget of groups looked at took a
    // transaction for every one of them; it now looks past them for the
    // ones that have something.
    const SERIES: usize = 130;
    let engine = new_engine(Box::new(MemStore::new()));
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);
    let series_ids: Vec<_> = (0..SERIES)
        .map(|number| {
            engine
                .resolve_cached(&format!("idle_{number:03}"), &labels())
                .unwrap()
        })
        .collect();
    for &series_id in &series_ids {
        engine.write_point(series_id, 10, 1.0);
    }
    engine.write_point(series_ids[0], 200, 1.0);
    engine.flush_all().unwrap();
    engine.rollup().unwrap();

    // Two series at the far end of the cycle have a new settled bucket, and
    // the first has the sample that settles it.
    for &series_id in &series_ids[SERIES - 2..] {
        engine.write_point(series_id, 250, 2.0);
    }
    engine.write_point(series_ids[0], 500, 2.0);
    engine.flush_all().unwrap();

    let mut rolled = 0;
    let mut steps = 0;
    loop {
        let (chunks, _buckets, more) = engine.rollup_bounded(1).unwrap();
        assert!(
            chunks <= 1,
            "one step exceeded its budget of chunks written"
        );
        rolled += chunks;
        steps += 1;
        if !more {
            break;
        }
    }
    assert_eq!(rolled, 3);
    assert!(
        steps <= 5,
        "{steps} steps for three groups with work among {SERIES}"
    );
    for &series_id in &series_ids[SERIES - 2..] {
        assert_eq!(
            engine
                .query_rollup_by_id(series_id, 60, 240, 299)
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn small_compressed_chunks_merge_by_count_in_tiers() {
    // A series written a few points a flush and compressed once a sweep
    // makes a chunk of a few points a sweep. Counted rather than measured,
    // those are merged as they come, in tiers, so the series stays a
    // handful of chunks and a point is rewritten a few times, not at
    // every round.
    const ROUNDS: usize = 96;
    const POINTS_PER_ROUND: usize = 30;

    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_id = engine.resolve_cached("churn", &labels()).unwrap();
    let mut most_chunks = 0;

    for round in 0..ROUNDS {
        for offset in 0..POINTS_PER_ROUND {
            let ts = (round * POINTS_PER_ROUND + offset) as i64;
            engine.write_point(series_id, ts, ts as f64);
        }
        engine.flush_all().unwrap();
        loop {
            let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
            if !more {
                break;
            }
        }
        most_chunks = most_chunks.max(engine.info().chunk_count);
        let points = engine
            .query_range_by_id(series_id, i64::MIN, i64::MAX)
            .unwrap();
        assert_eq!(points.len(), (round + 1) * POINTS_PER_ROUND);
        assert_eq!(
            points.last().unwrap().0,
            ((round + 1) * POINTS_PER_ROUND) as i64 - 1
        );
    }

    let info = engine.info();
    let ingested = (ROUNDS * POINTS_PER_ROUND) as u64;
    assert!(info.compaction_merge_steps > 0);
    assert!(most_chunks <= 8, "{most_chunks} chunks at the most");
    assert!(
        info.chunk_count <= 6,
        "{} chunks at the end",
        info.chunk_count
    );
    assert!(
        info.compaction_merge_points <= ingested * 8,
        "{} points rewritten for {ingested} ingested",
        info.compaction_merge_points
    );
}

#[test]
fn a_series_that_has_ended_has_its_pieces_put_together_once() {
    // Two small chunks of a series still being written are left to grow
    // into a run of four. Reopened, nothing has been written lately: the
    // series may have ended, as a process's does, and its two chunks are
    // put together once.
    const POINTS_PER_ROUND: usize = 30;
    let store = MemStore::new();
    let engine =
        Engine::with_store(Box::new(store.clone()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_id = engine.resolve_cached("ended", &labels()).unwrap();
    for round in 0..2 {
        for offset in 0..POINTS_PER_ROUND {
            let ts = (round * POINTS_PER_ROUND + offset) as i64;
            engine.write_point(series_id, ts, ts as f64);
        }
        engine.flush_all().unwrap();
        loop {
            let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
            if !more {
                break;
            }
        }
    }
    assert_eq!(engine.info().chunk_count, 2);
    assert_eq!(engine.info().compaction_merge_steps, 0);
    drop(engine);

    let engine = Engine::with_store(Box::new(store), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    loop {
        let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
        if !more {
            break;
        }
    }
    let info = engine.info();
    assert_eq!(info.chunk_count, 1);
    assert_eq!(info.compaction_merge_steps, 1);
    assert_eq!(
        engine
            .query_range_by_id(series_id, i64::MIN, i64::MAX)
            .unwrap()
            .len(),
        2 * POINTS_PER_ROUND
    );
}

#[test]
fn a_sweep_is_planned_once_and_leaves_what_arrives_after_its_cutoff() {
    const SERIES: usize = 150;

    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_ids: Vec<_> = (0..SERIES)
        .map(|number| {
            engine
                .resolve_cached(&format!("sweep_{number}"), &labels())
                .unwrap()
        })
        .collect();
    for epoch in 0..2i64 {
        for &series_id in &series_ids {
            engine.write_point(series_id, 1_000 + epoch * 100, epoch as f64);
        }
        engine.flush_all().unwrap();
    }

    let cutoff = 2_000;
    let (series, _, more) = engine.compact_partitions_bounded(cutoff, 64).unwrap();
    assert_eq!(series, 64);
    assert!(more);
    let info = engine.info();
    assert_eq!(info.compaction_plans, 1);
    assert_eq!(info.compaction_planned_groups, (SERIES - 64) as u64);

    // Flushed while the sweep is under way and past its cutoff: the next
    // sweep's, so that this one ends.
    for &series_id in &series_ids {
        engine.write_point(series_id, 5_000, 9.0);
    }
    engine.flush_all().unwrap();

    let (series, _, more) = engine.compact_partitions_bounded(cutoff, 64).unwrap();
    assert_eq!(series, 64);
    assert!(more);
    let (series, _, more) = engine.compact_partitions_bounded(cutoff, 64).unwrap();
    assert_eq!(series, SERIES - 128);
    assert!(!more);
    let info = engine.info();
    // One plan for the sweep, read as the sweep went.
    assert_eq!(info.compaction_plans, 1);
    assert_eq!(info.compaction_planned_groups, 0);
    assert_eq!(info.compaction_raw_chunks, (SERIES * 2) as u64);

    // Asked again for the same sweep with nothing added since, there is no
    // planning to do; a chunk added makes it worth looking once more.
    let (_, _, more) = engine.compact_partitions_bounded(cutoff, 64).unwrap();
    assert!(!more);
    assert_eq!(engine.info().compaction_plans, 1);
    engine.write_point(series_ids[0], 1_500, 4.0);
    engine.flush_all().unwrap();
    let (series, _, more) = engine.compact_partitions_bounded(cutoff, 64).unwrap();
    assert_eq!(series, 1);
    assert!(!more);
    assert_eq!(engine.info().compaction_plans, 2);

    // A sweep with a later cutoff takes the late chunks.
    let (series, _, _) = engine
        .compact_partitions_bounded(i64::MAX, usize::MAX)
        .unwrap();
    assert_eq!(series, SERIES);
    assert_eq!(engine.info().compaction_raw_chunks, (SERIES * 3 + 1) as u64);
    for (number, &series_id) in series_ids.iter().enumerate() {
        assert_eq!(
            engine
                .query_range_by_id(series_id, i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            if number == 0 { 4 } else { 3 }
        );
    }
}

/// A sweep reads the index a stretch of series at a time (#148): its first
/// step plans the first stretch, not every series there is, and the sweep
/// still reaches them all with the one plan.
#[test]
fn a_sweep_plans_a_stretch_of_series_at_a_time() {
    const SERIES: usize = 20_000;
    const STRETCH: usize = 16 * 1024;

    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_ids: Vec<_> = (0..SERIES)
        .map(|number| {
            engine
                .resolve_cached(&format!("stretch_{number}"), &labels())
                .unwrap()
        })
        .collect();
    for epoch in 0..2i64 {
        for &series_id in &series_ids {
            engine.write_point(series_id, 1_000 + epoch * 100, epoch as f64);
        }
        engine.flush_all().unwrap();
    }

    let (series, _, more) = engine.compact_partitions_bounded(2_000, 64).unwrap();
    assert_eq!(series, 64);
    assert!(more);
    assert_eq!(
        engine.info().compaction_planned_groups,
        (STRETCH - 64) as u64,
        "the first stretch, less what the step did"
    );

    let mut compacted = series;
    loop {
        let (series, _, more) = engine.compact_partitions_bounded(2_000, 4_096).unwrap();
        compacted += series;
        if !more {
            break;
        }
    }
    assert_eq!(compacted, SERIES);
    let info = engine.info();
    assert_eq!(info.compaction_plans, 1);
    assert_eq!(info.compaction_raw_chunks, (SERIES * 2) as u64);
    assert_eq!(info.chunk_count, SERIES);
}

#[test]
fn a_planned_group_whose_chunks_retention_took_is_passed_over() {
    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_ids: Vec<_> = (0..3)
        .map(|number| {
            engine
                .resolve_cached(&format!("gone_{number}"), &labels())
                .unwrap()
        })
        .collect();
    for &series_id in &series_ids {
        engine.write_point(series_id, 1_000, 1.0);
    }
    engine.flush_all().unwrap();

    // The sweep is planned for three series and does one.
    let (series, _, more) = engine.compact_partitions_bounded(i64::MAX, 1).unwrap();
    assert_eq!(series, 1);
    assert!(more);
    assert_eq!(engine.info().compaction_planned_groups, 2);

    // Retention takes every chunk the plan was made of before the sweep
    // reaches them; the flush that applies it leaves a new raw chunk each.
    engine.set_retention(Some(100));
    for &series_id in &series_ids {
        engine.write_point(series_id, 10_000, 3.0);
    }
    engine.flush_all().unwrap();

    let mut compacted = 0;
    loop {
        let (series, _, more) = engine.compact_partitions_bounded(i64::MAX, 1).unwrap();
        compacted += series;
        if !more {
            break;
        }
    }
    // The two stale groups were passed over, not counted, and the sweep
    // went on to the chunks that are there.
    assert_eq!(compacted, 3);
    assert_eq!(engine.info().compaction_raw_chunks, 4);
    for &series_id in &series_ids {
        assert_eq!(
            engine
                .query_range_by_id(series_id, i64::MIN, i64::MAX)
                .unwrap(),
            vec![(10_000, 3.0)]
        );
    }
}

/// A sweep's plan names chunks by where they are stored. What a rolled-back
/// transaction wrote is gone and its row ids are free to be given to other
/// chunks, so a plan does not outlive a rollback: the next step plans
/// again from what is there.
#[test]
fn a_rollback_discards_the_sweep_plan() {
    const SERIES: usize = 9;
    const POINTS: usize = timeless_core::METRICS_COMPACTION_STEP_INPUT_POINTS / 8;
    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 128 << 20, true).unwrap();
    for number in 0..SERIES {
        let series_id = engine
            .resolve_cached(&format!("planned_{number}"), &labels())
            .unwrap();
        for offset in 0..POINTS {
            engine.write_point(series_id, offset as i64, offset as f64);
        }
    }
    engine.flush_all().unwrap();
    // One step of a sweep that needs two: the rest of the plan is kept.
    let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    assert!(more);
    assert!(engine.info().compaction_planned_groups > 0);

    engine.txn_begin();
    engine.txn_rollback();
    assert_eq!(engine.info().compaction_planned_groups, 0);

    // And the sweep still finishes, from a new plan.
    let plans = engine.info().compaction_plans;
    loop {
        let (_, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
        if !more {
            break;
        }
    }
    assert!(engine.info().compaction_plans > plans);
    for number in 0..SERIES {
        let series_id = engine
            .resolve_cached(&format!("planned_{number}"), &labels())
            .unwrap();
        assert_eq!(
            engine
                .query_range_by_id(series_id, i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            POINTS
        );
    }
}

#[test]
fn bounded_metrics_compaction_caps_each_transaction_by_input_points_and_bytes() {
    const SERIES: usize = 9;
    // An eighth of a step's point budget a series, so eight fit a step.
    const POINTS: usize = timeless_core::METRICS_COMPACTION_STEP_INPUT_POINTS / 8;

    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 128 << 20, true).unwrap();
    let series_ids: Vec<_> = (0..SERIES)
        .map(|number| {
            engine
                .resolve_cached(&format!("budget_{number}"), &labels())
                .unwrap()
        })
        .collect();
    for &series_id in &series_ids {
        for offset in 0..POINTS {
            engine.write_point(series_id, offset as i64, offset as f64);
        }
    }
    engine.flush_all().unwrap();

    let before = engine.info();
    let (series, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    let after = engine.info();
    assert_eq!(series, 8, "point budget should admit eight groups");
    assert!(more);
    assert_eq!(
        after.compaction_raw_points - before.compaction_raw_points,
        timeless_core::METRICS_COMPACTION_STEP_INPUT_POINTS as u64
    );
    assert_eq!(
        after.compaction_raw_input_bytes - before.compaction_raw_input_bytes,
        timeless_core::METRICS_COMPACTION_STEP_INPUT_BYTES
    );

    let before = after;
    let (series, _, more) = engine.compact_partitions_bounded(i64::MAX, 64).unwrap();
    let after = engine.info();
    assert_eq!(series, 1);
    assert!(!more);
    assert_eq!(
        after.compaction_raw_points - before.compaction_raw_points,
        POINTS as u64
    );
    for series_id in series_ids {
        assert_eq!(
            engine
                .query_range_by_id(series_id, i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            POINTS
        );
    }
}

/// THE LADDER'S PURPOSE: raw ages out, coarse survives. Raw retention
/// prunes the old epoch; the keep-forever tier still answers for it.
#[test]
fn rollups_survive_raw_retention() {
    let engine = new_engine(Box::new(MemStore::new()));
    engine.set_retention(Some(1_000));
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);
    let sid = engine.resolve_cached("cpu", &labels()).unwrap();

    // Three raw windows, rolled as they settle.
    for epoch in 0..3i64 {
        for i in 0..100 {
            engine.write_point(sid, epoch * 2_000 + i * 10, i as f64);
        }
        engine.flush_all().unwrap();
        engine.rollup().unwrap();
    }
    // Advance far enough that ALL earlier raw is pruned.
    engine.write_point(sid, 10_000, 0.0);
    engine.flush_all().unwrap();

    let raw = engine.query_range_by_id(sid, 0, 5_000).unwrap();
    assert!(
        raw.is_empty(),
        "old raw pruned by retention ({} left)",
        raw.len()
    );

    let rolled = engine.query_rollup_by_id(sid, 60, 0, 5_000).unwrap();
    assert!(
        !rolled.is_empty(),
        "rollups still answer for the pruned raw window"
    );
    // Epoch 0's first bucket is fully intact in the rollup.
    let b0 = rolled.iter().find(|b| b.bucket_ts == 0).expect("bucket 0");
    assert_eq!(b0.count, 6, "ts 0..50 (6 samples) in bucket 0");
    assert_eq!(b0.sum, 15.0);
}

#[test]
fn a_rolled_back_rollup_is_not_read() {
    let store = MemStore::new();
    let engine = new_engine(Box::new(store.clone()));
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);
    let sid = engine.resolve_cached("cpu", &labels()).unwrap();
    for i in 0..50 {
        engine.write_point(sid, 1000 + i * 10, i as f64);
    }
    engine.flush_all().unwrap();

    // Rollup inside a transaction, then roll back: the rows go with the
    // store's transaction, and the engine keeps nothing of them.
    store.begin();
    engine.txn_begin();
    let (chunks, _) = engine.rollup().unwrap();
    assert!(chunks > 0);
    assert!(!engine
        .query_rollup_by_id(sid, 60, i64::MIN, i64::MAX)
        .unwrap()
        .is_empty());
    store.rollback();
    engine.txn_rollback();
    assert!(
        engine
            .query_rollup_by_id(sid, 60, i64::MIN, i64::MAX)
            .unwrap()
            .is_empty(),
        "a rolled-back rollup is not read"
    );
    // And what it would have produced is produced again.
    let (chunks, _) = engine.rollup().unwrap();
    assert!(chunks > 0);
}

#[test]
fn rollup_configuration_rollback_restores_the_previous_ladder() {
    let engine = new_engine(Box::new(MemStore::new()));
    let original = vec![RollupTier {
        resolution: 60,
        retention: 3_600,
    }];
    engine.set_rollups(original.clone());

    engine.txn_begin();
    engine.set_rollups_transactional(Vec::new());
    assert!(engine.rollup_tiers().is_empty());
    engine.txn_rollback();

    assert_eq!(engine.rollup_tiers(), original);
}

/// One rollup cycle per maintenance sweep (#123): once a sweep's cycle
/// has wrapped, its later steps do no rollup work, even when there is new
/// data; the next sweep's first step begins a cycle that rolls it.
#[test]
fn bounded_rollup_runs_one_cycle_per_sweep() {
    let engine = new_engine(Box::new(MemStore::new()));
    let series_ids: Vec<i64> = (0..3)
        .map(|number| {
            engine
                .resolve_cached(&format!("sweep_{number}"), &labels())
                .unwrap()
        })
        .collect();
    let write_epoch = |epoch: i64| {
        for &series_id in &series_ids {
            for offset in 0..10 {
                engine.write_point(series_id, epoch * 1_000 + offset * 10, offset as f64);
            }
        }
        engine.flush_all().unwrap();
    };
    write_epoch(0);
    write_epoch(1);
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);
    assert!(engine.rollup_bounded_for_sweep(1, 0).is_err());

    let drain = |sweep: u64| {
        let mut rolled = 0;
        loop {
            let (chunks, _buckets, more) = engine.rollup_bounded_for_sweep(1, sweep).unwrap();
            rolled += chunks;
            if !more {
                return rolled;
            }
        }
    };
    assert_eq!(drain(1), 3, "the first sweep's cycle rolls every series");

    // New settled data arrives while sweep 1 is still stepping.
    write_epoch(5);
    for _ in 0..4 {
        assert_eq!(
            engine.rollup_bounded_for_sweep(1, 1).unwrap(),
            (0, 0, false),
            "a sweep whose cycle completed starts no other"
        );
    }
    assert_eq!(drain(2), 3, "the next sweep rolls the new data");
}

/// With a raw-compression minimum (#122), a series still being written
/// keeps its one-point raw chunks until there are enough of them, then
/// compresses them together in one rewrite; a dense raw chunk does not wait.
#[test]
fn raw_chunks_wait_for_a_run_before_they_are_compressed() {
    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let sparse = engine.resolve_cached("sparse", &labels()).unwrap();
    let dense = engine.resolve_cached("dense", &labels()).unwrap();
    let budget = MetricsCompactionBudget {
        raw_min_chunks: 4,
        ..MetricsCompactionBudget::for_series(64)
    };
    let sweep = |engine: &Engine| loop {
        let (_, _, more) = engine
            .compact_partitions_budgeted(i64::MAX, budget)
            .unwrap();
        if !more {
            break;
        }
    };

    // A dense series' single raw chunk is worth compressing at once.
    for offset in 0..2_000 {
        engine.write_point(dense, offset, offset as f64);
    }
    for slot in 0..3 {
        engine.write_point(sparse, slot * 300, slot as f64);
        engine.flush_all().unwrap();
        sweep(&engine);
    }
    let info = engine.info();
    assert_eq!(info.compaction_raw_steps, 1, "only the dense series");
    assert_eq!(info.compaction_raw_points, 2_000);
    assert_eq!(info.chunk_count, 4, "three sparse raw chunks wait");

    // The fourth makes a run: one rewrite into one chunk, no merge.
    engine.write_point(sparse, 900, 3.0);
    engine.flush_all().unwrap();
    sweep(&engine);
    let info = engine.info();
    assert_eq!(info.compaction_raw_steps, 2);
    assert_eq!(info.compaction_raw_chunks, 5);
    assert_eq!(info.compaction_merge_steps, 0);
    assert_eq!(info.chunk_count, 2);
    assert_eq!(
        engine
            .query_range_by_id(sparse, i64::MIN, i64::MAX)
            .unwrap(),
        vec![(0, 0.0), (300, 1.0), (600, 2.0), (900, 3.0)]
    );
}

/// The rollup merges a sweep's cycle finds are done a bounded batch of
/// groups per step, not all in the step that completed the cycle (#123),
/// and what they put together still reads back whole.
#[test]
fn rollup_merges_are_stepped_through_within_a_sweep() {
    const SERIES: usize = 3;
    let engine = new_engine(Box::new(MemStore::new()));
    let series_ids: Vec<i64> = (0..SERIES)
        .map(|number| {
            engine
                .resolve_cached(&format!("merge_{number}"), &labels())
                .unwrap()
        })
        .collect();
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);

    // Each sweep settles one more minute of every series, so each group
    // gains one rollup chunk per sweep until a run is worth merging.
    let mut merge_steps = 0;
    let mut merging_sweeps = 0;
    for sweep in 1..=6u64 {
        for &series_id in &series_ids {
            for offset in 0..6 {
                engine.write_point(series_id, sweep as i64 * 60 + offset * 10, 1.0);
            }
        }
        engine.flush_all().unwrap();
        let removed_before = engine.info().rollup_merge_chunks_removed;
        let mut steps_merging = 0;
        loop {
            let before = engine.info().rollup_merge_chunks_written;
            let (_, _, more) = engine.rollup_bounded_for_sweep(1, sweep).unwrap();
            let written = engine.info().rollup_merge_chunks_written - before;
            assert!(written <= 1, "a merge step exceeded its group budget");
            steps_merging += written as usize;
            if !more {
                break;
            }
        }
        if engine.info().rollup_merge_chunks_removed > removed_before {
            merging_sweeps += 1;
            assert_eq!(steps_merging, SERIES, "one merge step per group");
        }
        merge_steps += steps_merging;
    }
    assert!(merging_sweeps >= 1, "a run became worth merging");
    assert_eq!(
        engine.info().rollup_merge_chunks_written,
        merge_steps as u64
    );
    for &series_id in &series_ids {
        let buckets = engine
            .query_rollup_by_id(series_id, 60, i64::MIN, i64::MAX)
            .unwrap();
        let minutes: Vec<i64> = buckets.iter().map(|bucket| bucket.bucket_ts).collect();
        // Settled minutes only: the newest is one bucket short of the last
        // sample, as rollup eligibility has it.
        assert_eq!(minutes, (60..=240).step_by(60).collect::<Vec<_>>());
    }
}

/// A step that runs out of time leaves the groups it selected but did not
/// begin at the front of the plan, and the next step takes them up, with
/// no new plan between (#121).
#[test]
fn a_step_out_of_time_leaves_its_remaining_groups_for_the_next() {
    let engine =
        Engine::with_store(Box::new(MemStore::new()), 1_000_000, 0, 3, 64 << 20, true).unwrap();
    let series_ids: Vec<i64> = (0..5)
        .map(|number| {
            engine
                .resolve_cached(&format!("timed_{number}"), &labels())
                .unwrap()
        })
        .collect();
    for epoch in 0..2i64 {
        for &series_id in &series_ids {
            engine.write_point(series_id, 1_000 + epoch, epoch as f64);
        }
        engine.flush_all().unwrap();
    }

    let budget = MetricsCompactionBudget {
        max_duration: Some(std::time::Duration::ZERO),
        ..MetricsCompactionBudget::for_series(usize::MAX)
    };
    let mut steps = 0;
    loop {
        let (series, _, more) = engine
            .compact_partitions_budgeted(i64::MAX, budget)
            .unwrap();
        assert_eq!(
            series, 1,
            "a step always does one group, and no more past its time"
        );
        steps += 1;
        if !more {
            break;
        }
    }
    assert_eq!(steps, series_ids.len());
    // One plan for the whole sweep.
    assert_eq!(engine.info().compaction_plans, 1);
    for &series_id in &series_ids {
        assert_eq!(
            engine
                .query_range_by_id(series_id, i64::MIN, i64::MAX)
                .unwrap(),
            vec![(1_000, 0.0), (1_001, 1.0)]
        );
    }
}

/// A group still being rolled up holds O(log buckets) chunks: new
/// one-bucket chunks merge among themselves instead of waiting behind the
/// group's largest chunk (#137). Under the old single-run rule this series
/// reached 60 and more chunks.
#[test]
fn rollup_chunks_per_group_stay_logarithmic_as_buckets_accumulate() {
    const SERIES: usize = 3;
    const SWEEPS: u64 = 200;
    let engine = new_engine(Box::new(MemStore::new()));
    let series_ids: Vec<i64> = (0..SERIES)
        .map(|number| {
            engine
                .resolve_cached(&format!("tiered_{number}"), &labels())
                .unwrap()
        })
        .collect();
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);

    let mut most_chunks_per_group = 0;
    for sweep in 1..=SWEEPS {
        for &series_id in &series_ids {
            engine.write_point(series_id, sweep as i64 * 60, sweep as f64);
        }
        engine.flush_all().unwrap();
        loop {
            let (_, _, more) = engine.rollup_bounded_for_sweep(64, sweep).unwrap();
            if !more {
                break;
            }
        }
        most_chunks_per_group =
            most_chunks_per_group.max(engine.info().rollup_chunk_count.div_ceil(SERIES));
    }
    assert!(
        most_chunks_per_group <= 16,
        "a group reached {most_chunks_per_group} chunks over {SWEEPS} buckets"
    );
    assert!(engine.info().rollup_merge_chunks_written > 0);
    // Unmerged one-bucket chunks are counted, and few: fewer than a run's
    // worth per group.
    let info = engine.info();
    assert!(info.rollup_single_bucket_chunks <= info.rollup_chunk_count);
    assert!(
        info.rollup_single_bucket_chunks < 4 * SERIES,
        "{} one-bucket chunks",
        info.rollup_single_bucket_chunks
    );
    for &series_id in &series_ids {
        let buckets = engine
            .query_rollup_by_id(series_id, 60, i64::MIN, i64::MAX)
            .unwrap();
        let minutes: Vec<i64> = buckets.iter().map(|bucket| bucket.bucket_ts).collect();
        // Every settled minute, once, in order. The last sample's own
        // bucket and the one before it are not settled yet.
        assert_eq!(
            minutes,
            (60..=(SWEEPS as i64 - 2) * 60)
                .step_by(60)
                .collect::<Vec<_>>()
        );
    }
}

/// A sample at i64::MIN has no bucket at a resolution above 1; it stays
/// raw, and every other series still rolls up (#179: the bucket overflow
/// error stopped rollups for the whole table).
#[test]
fn a_sample_with_no_bucket_does_not_stop_rollups() {
    let engine = new_engine(Box::new(MemStore::new()));
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 0,
    }]);
    let a = engine
        .resolve_cached("a", &HashMap::from([("s".to_string(), "a".to_string())]))
        .unwrap();
    let b = engine
        .resolve_cached("b", &HashMap::from([("s".to_string(), "b".to_string())]))
        .unwrap();
    engine.write_point(a, i64::MIN, 1.0);
    engine.write_point(a, 1_000, 2.0);
    for i in 0..100 {
        engine.write_point(b, 1_000 + i * 10, i as f64);
    }
    engine.flush_all().unwrap();
    let (chunks, buckets) = engine.rollup().unwrap();
    assert!(
        chunks >= 2 && buckets > 0,
        "{chunks} chunks, {buckets} buckets"
    );
    assert!(!engine
        .query_rollup_by_id(b, 60, i64::MIN, i64::MAX)
        .unwrap()
        .is_empty());
    let a_rolled = engine
        .query_rollup_by_id(a, 60, i64::MIN, i64::MAX)
        .unwrap();
    assert_eq!(a_rolled.len(), 1, "{a_rolled:?}");
    assert_eq!(a_rolled[0].bucket_ts, 960);
    assert_eq!(
        engine.query_range_by_id(a, i64::MIN, 0).unwrap(),
        vec![(i64::MIN, 1.0)],
        "the sample stays raw"
    );
}

/// A tier does not roll up what its own retention would delete at once:
/// an idle series whose rollups expired was rolled up and deleted again
/// every cycle (#185).
#[test]
fn an_idle_series_is_not_rerolled_past_its_tier_retention() {
    let engine = new_engine(Box::new(MemStore::new()));
    engine.set_rollups(vec![RollupTier {
        resolution: 60,
        retention: 600,
    }]);
    let idle = engine
        .resolve_cached("idle", &HashMap::from([("s".to_string(), "i".to_string())]))
        .unwrap();
    let busy = engine
        .resolve_cached("busy", &HashMap::from([("s".to_string(), "b".to_string())]))
        .unwrap();
    for i in 0..20 {
        engine.write_point(idle, 1_000 + i * 10, 1.0);
    }
    for i in 0..100 {
        engine.write_point(busy, 100_000 + i * 10, 1.0);
    }
    engine.flush_all().unwrap();
    engine.rollup().unwrap();
    engine.apply_retention().unwrap();
    assert!(engine
        .query_rollup_by_id(idle, 60, i64::MIN, i64::MAX)
        .unwrap()
        .is_empty());
    assert!(!engine
        .query_rollup_by_id(busy, 60, i64::MIN, i64::MAX)
        .unwrap()
        .is_empty());
    // Nothing for either series to roll up again.
    engine.write_point(busy, 100_000 + 100 * 10, 1.0);
    engine.flush_all().unwrap();
    let (_, buckets) = engine.rollup().unwrap();
    assert!(buckets <= 1, "only the newly settled bucket, got {buckets}");
    assert!(engine
        .query_rollup_by_id(idle, 60, i64::MIN, i64::MAX)
        .unwrap()
        .is_empty());
}
