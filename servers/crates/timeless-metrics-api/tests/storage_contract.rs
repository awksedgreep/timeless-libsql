use std::path::{Path, PathBuf};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use rusqlite::Connection;
use serde_json::Value;
use tempfile::TempDir;
use timeless_metrics_api::{
    router, router_with_limits, PromQueryLimits, Storage, DEFAULT_RAW_RETENTION,
};
use tower::ServiceExt;

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn native_range_automatically_uses_rollups_and_keeps_raw_tail() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("range-rollups.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch(
        "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(rollups='60s@0');",
    )
    .unwrap();
    let base = 1_700_000_040_i64;
    for index in 0..120_i64 {
        conn.execute(
            "INSERT INTO metric_samples(name,ts,value,labels) VALUES ('range_rollup',?1,?2,'{\"host\":\"a\"}')",
            rusqlite::params![base + index * 60, index as f64],
        ).unwrap();
    }
    conn.execute(
        "INSERT INTO metric_samples(name,ts,value,labels) VALUES ('range_rollup',?1,0,'{\"host\":\"a\"}')",
        [base + 10 * 60 + 30],
    ).unwrap();
    for index in [0_i64, 60] {
        conn.execute(
            "INSERT INTO metric_samples(name,ts,value,labels) VALUES ('range_rollup',?1,0,'{\"host\":\"b\"}')",
            [base + index * 60],
        ).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO metric_samples(metric_samples) VALUES ('flush');
                        INSERT INTO metric_samples(metric_samples) VALUES ('compact');",
    )
    .unwrap();
    let rollup_chunks: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM metric_samples_chunks WHERE resolution=60",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(rollup_chunks > 0);
    drop(conn);

    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let end = base + 119 * 60;
    let path = format!(
        "/api/v1/query_range?metric=range_rollup&host=a&start={base}&end={end}&aggregate=last"
    );
    let (status, body) = get_json(&app, &path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["resolution"], 60);
    assert_eq!(body["effective_step"], 60);
    let data = body["series"][0]["data"].as_array().unwrap();
    assert_eq!(data.first().unwrap(), &serde_json::json!([base, 0.0]));
    assert_eq!(data.last().unwrap(), &serde_json::json!([end, 119.0]));
    assert_eq!(data.len(), 120);
    assert!(body["coverage"]["rollup_buckets"].as_u64().unwrap() > 0);
    let (status, explicit) = get_json(
        &app,
        &format!("{path}&step=60&range_source=rollup&rollup_resolution=60"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{explicit}");
    assert_eq!(explicit["series"], body["series"]);
    let (status, unsupported) = get_json(
        &app,
        &format!(
            "{}&range_source=rollup&rollup_resolution=60",
            path.replace("aggregate=last", "aggregate=rate")
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unsupported}");

    let avg_path = format!(
        "/api/v1/query_range?metric=range_rollup&host=a&start={base}&end={end}&aggregate=avg"
    );
    let (status, avg) = get_json(&app, &avg_path).await;
    assert_eq!(status, StatusCode::OK, "{avg}");
    assert_eq!(
        avg["series"][0]["data"][10],
        serde_json::json!([base + 600, 5.0])
    );
    let count_path = avg_path.replace("aggregate=avg", "aggregate=count");
    let (status, count) = get_json(&app, &count_path).await;
    assert_eq!(status, StatusCode::OK, "{count}");
    assert_eq!(
        count["series"][0]["data"][10],
        serde_json::json!([base + 600, 2])
    );

    let sparse_path = path.replace("host=a", "host=b");
    let (status, sparse) = get_json(&app, &sparse_path).await;
    assert_eq!(status, StatusCode::OK, "{sparse}");
    assert_eq!(
        sparse["series"][0]["data"],
        serde_json::json!([[base, 0.0], [base + 60 * 60, 0.0]])
    );

    let raw_path = format!(
        "/api/v1/query_range?metric=range_rollup&host=a&start={base}&end={end}&step=60&aggregate=last&range_source=raw"
    );
    let (status, raw) = get_json(&app, &raw_path).await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    assert_eq!(raw["series"][0]["data"].as_array().unwrap().len(), 120);
    let (status, aligned) = get_json(&app, &format!("{path}&step=60")).await;
    assert_eq!(status, StatusCode::OK, "{aligned}");
    assert_eq!(aligned["effective_step"], 60);
    assert_eq!(aligned["series"], body["series"]);
    let (status, exact) = get_json(&app, &format!("{path}&step=61")).await;
    assert_eq!(status, StatusCode::OK, "{exact}");
    assert!(exact.get("resolution").is_none());
    assert_eq!(exact["series"][0]["data"][1][0], base + 61);
    let (status, fine) = get_json(&app, &format!("{path}&step=1")).await;
    assert_eq!(status, StatusCode::OK, "{fine}");
    assert_eq!(fine["series"][0]["data"].as_array().unwrap().len(), 121);
    let (status, invalid) = get_json(&app, &format!("{path}&step=garbage")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    let wide_raw = format!(
        "/api/v1/query_range?metric=range_rollup&host=a&start={}&end={end}&range_source=raw",
        base - 7 * 86_400
    );
    let (status, inferred) = get_json(&app, &wide_raw).await;
    assert_eq!(status, StatusCode::OK, "{inferred}");
    assert!(inferred["effective_step"].as_i64().unwrap() >= 600);
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_points_per_series: 125,
            max_result_points: 125,
            ..PromQueryLimits::default()
        },
    );
    let (status, bounded) = get_json(&limited, &path).await;
    assert_eq!(status, StatusCode::OK, "{bounded}");
    assert_eq!(bounded["series"][0]["data"].as_array().unwrap().len(), 120);
    let (status, _) = get_json(&limited, &format!("{path}&step=1")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let result_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 10,
            ..PromQueryLimits::default()
        },
    );
    let (status, rejected) = get_json(&result_limited, &format!("{path}&step=60")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert!(
        rejected.to_string().contains("result-point limit"),
        "{rejected}"
    );

    drop(app);
    storage.shutdown().await.unwrap();
    let conn = open_with_extension(&database, &extension);
    let late_ts = base + 30 * 60 + 1;
    conn.execute(
        "INSERT INTO metric_samples(name,ts,value,labels) VALUES ('range_rollup',?1,999,'{\"host\":\"a\"}')",
        [late_ts],
    ).unwrap();
    conn.execute_batch("INSERT INTO metric_samples(metric_samples) VALUES ('flush');")
        .unwrap();
    drop(conn);
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());
    // The late sample is missing from the stored 60s bucket. The default
    // answers from raw, late sample included; asking for the tier by name
    // is refused rather than answered stale.
    let (status, late) = get_json(&app, &path).await;
    assert_eq!(status, StatusCode::OK, "{late}");
    assert_eq!(late["source"], "raw", "{late}");
    assert!(late["series"][0]["data"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!([base + 30 * 60, 999.0])));
    let (status, refused) = get_json(
        &app,
        &format!("{path}&step=60&range_source=rollup&rollup_resolution=60"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert!(refused.to_string().contains("stale"), "{refused}");
    let (status, raw) = get_json(&app, &raw_path).await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    assert!(raw["series"][0]["data"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!([base + 30 * 60, 999.0])));
    storage.shutdown().await.unwrap();
}

/// Batch ingest is the server's normal write shape: the batch's rollup is
/// written at flush and compaction then rewrites the raw chunk into a newer
/// row. 0.11.0 read that row order as a late write and refused every
/// default range over the window; a rewrite is not a write.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn native_range_uses_rollups_after_batched_ingest_and_compaction() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("batched.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch(
        "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(rollups='60s@0');
         WITH RECURSIVE i(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM i WHERE n<119)
         INSERT INTO metric_samples(name,ts,value,labels)
           SELECT 'batched', 1700000040+n*60, n, '{\"source\":\"nginx\"}' FROM i;
         WITH RECURSIVE i(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM i WHERE n<119)
         INSERT INTO metric_samples(name,ts,value,labels)
           SELECT 'batched', 1700000040+n*60, -n, '{\"source\":\"envoy\"}' FROM i;
         INSERT INTO metric_samples(metric_samples) VALUES ('flush');
         INSERT INTO metric_samples(metric_samples) VALUES ('compact');",
    )
    .unwrap();
    drop(conn);
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let base = 1_700_000_040_i64;
    let end = base + 119 * 60;

    // `source` is a label again: it filters, it does not pick a path.
    let path = format!(
        "/api/v1/query_range?metric=batched&source=nginx&start={base}&end={end}&aggregate=avg"
    );
    let (status, body) = get_json(&app, &path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["source"], "mixed",
        "rollups answer, raw fills the tail: {body}"
    );
    let series = body["series"].as_array().unwrap();
    assert_eq!(series.len(), 1, "{body}");
    assert_eq!(series[0]["labels"]["source"], "nginx");
    let data = series[0]["data"].as_array().unwrap();
    assert_eq!(data.len(), 120);
    for (index, point) in data.iter().enumerate() {
        assert_eq!(
            point,
            &serde_json::json!([base + index as i64 * 60, index as f64])
        );
    }
    let (status, raw) = get_json(&app, &format!("{path}&range_source=raw")).await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    assert_eq!(raw["series"], body["series"]);

    // Every rollup bucket fills the work budget exactly, and the raw tail
    // still needs reading: a limit error, a client's to fix, not a 500.
    let buckets = body["coverage"]["rollup_buckets"].as_u64().unwrap() as usize;
    let exact = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: buckets,
            ..PromQueryLimits::default()
        },
    );
    let (status, limited) = get_json(&exact, &path).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{limited}");
    assert!(
        limited
            .to_string()
            .contains("rollup range raw fill exceeded the work point limit"),
        "{limited}"
    );
    drop(exact);
    drop(app);
    storage.shutdown().await.unwrap();
}

/// The tiered and raw paths must agree, timestamps AND values, even when the
/// request's start is NOT on the tier's resolution grid. Rollup buckets are
/// epoch-aligned, so a start-anchored output grid would split each one across
/// two output buckets and shift every value by a bucket. With an inferred
/// step the server owns the grid, so both paths anchor it to the epoch.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn native_range_tiered_and_raw_agree_on_an_unaligned_start() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("range-unaligned.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch(
        "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(rollups='60s@0');",
    )
    .unwrap();
    // 1_700_000_037 is NOT a multiple of 60, so the tier's epoch-aligned
    // resolution grid and the request's start grid deliberately disagree.
    let base = 1_700_000_037_i64;
    for index in 0..120_i64 {
        conn.execute(
            "INSERT INTO metric_samples(name,ts,value,labels) VALUES ('unaligned',?1,?2,'{\"host\":\"a\"}')",
            rusqlite::params![base + index * 60, index as f64],
        ).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO metric_samples(metric_samples) VALUES ('flush');
                         INSERT INTO metric_samples(metric_samples) VALUES ('compact');",
    )
    .unwrap();
    let rollup_chunks: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM metric_samples_chunks WHERE resolution=60",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(rollup_chunks > 0);
    drop(conn);

    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let end = base + 119 * 60;
    // No step: the route infers one (>= 60s here, since the window is wide).
    // range_source=auto selects the tier; range_source=raw forces raw. Both
    // must report the same per-series timestamps and values.
    let auto_path =
        format!("/api/v1/query_range?metric=unaligned&host=a&start={base}&end={end}&aggregate=avg");
    let raw_path = format!(
        "/api/v1/query_range?metric=unaligned&host=a&start={base}&end={end}&aggregate=avg&range_source=raw"
    );
    let (status, auto) = get_json(&app, &auto_path).await;
    assert_eq!(status, StatusCode::OK, "{auto}");
    let (status, raw) = get_json(&app, &raw_path).await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    assert_eq!(
        auto["series"], raw["series"],
        "tiered and raw output must agree on an unaligned start"
    );
    // The tiered response must still report the grid it actually used.
    assert_eq!(auto["effective_step"], 60);
    let timestamps: Vec<i64> = auto["series"][0]["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|point| point[0].as_i64().unwrap())
        .collect();
    assert_eq!(timestamps.len(), 120);
    assert_eq!(
        timestamps.first().copied(),
        Some(base - base.rem_euclid(60))
    );
    assert_eq!(timestamps.last().copied(), Some(end - end.rem_euclid(60)));
    // Every timestamp sits on the epoch-aligned grid, and each bucket holds
    // exactly the one sample inserted into it.
    for (index, point) in auto["series"][0]["data"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let ts = point[0].as_i64().unwrap();
        assert_eq!(ts.rem_euclid(60), 0, "timestamp {ts} is not epoch-aligned");
        assert_eq!(point[1].as_f64().unwrap(), index as f64, "bucket {ts}");
    }
    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn series_discovery_windows_are_exact_bounded_and_reopenable() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("series-windows.db");
    let connection = open_with_extension(&database, &extension);
    connection
        .execute_batch(
            "CREATE VIRTUAL TABLE metrics USING timeless_metrics;
         INSERT INTO metrics(name,ts,value,labels) VALUES
           ('m',-10,1,'{\"host\":\"a\"}'),('m',10,1,'{\"host\":\"a\"}'),
           ('m',0,1,'{\"host\":\"b\"}'),('m',20,1,'{\"host\":\"b\"}'),
           ('m',-10,1,'{\"host\":\"gap\"}'),('m',20,1,'{\"host\":\"gap\"}'),
           ('m',-10,1,'{\"host\":\"inside\"}'),('m',5,1,'{\"host\":\"inside\"}'),
           ('m',20,1,'{\"host\":\"inside\"}');
         INSERT INTO metrics(metrics) VALUES('flush');",
        )
        .unwrap();
    drop(connection);
    for reopened in [false, true] {
        let storage = Storage::start(
            database.clone(),
            extension.clone(),
            1,
            8,
            DEFAULT_RAW_RETENTION,
        )
        .unwrap();
        if !reopened {
            storage
                .submit_named_batch(named_series_batch("live", &[(15, 1.0)]), 1)
                .await
                .unwrap();
        }
        let app = router(storage.clone());
        for route in ["/api/v1/series", "/prometheus/api/v1/series"] {
            for (window, expected) in [
                ("", vec!["a", "b", "gap", "inside"]),
                ("&start=10&end=10", vec!["a"]),
                ("&start=0&end=0", vec!["b"]),
                ("&start=4&end=6", vec!["inside"]),
                ("&start=11&end=19", vec![]),
                ("&start=10.001&end=19.999", vec![]),
                ("&start=-10.001&end=-9.999", vec!["a", "gap", "inside"]),
                ("&start=20", vec!["b", "gap", "inside"]),
                ("&end=-10", vec!["a", "gap", "inside"]),
                (
                    "&start=1970-01-01T00:00:04Z&end=1970-01-01T00:00:06Z",
                    vec!["inside"],
                ),
                ("&start=5.1&end=5.2", vec![]),
            ] {
                let (status, body) =
                    get_json(&app, &format!("{route}?match%5B%5D=m{window}")).await;
                assert_eq!(status, StatusCode::OK, "{route}{window}: {body}");
                let hosts: Vec<_> = body["data"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["host"].as_str().unwrap())
                    .collect();
                assert_eq!(hosts, expected, "{route}{window}: {body}");
            }
            for window in ["&start=bad", "&end=NaN", "&start=20&end=10"] {
                assert_eq!(
                    get_json(&app, &format!("{route}?match%5B%5D=m{window}"))
                        .await
                        .0,
                    StatusCode::BAD_REQUEST
                );
            }
        }
        let (_, body) = get_json(&app, "/api/v1/series?metric=m&start=4&end=6").await;
        assert_eq!(
            body,
            serde_json::json!({"status":"success","data":[{"labels":{"host":"inside"}}]})
        );
        let (_, body) = get_json(
            &app,
            "/api/v1/series?match%5B%5D=m&match%5B%5D=m&start=4&end=6",
        )
        .await;
        assert_eq!(body["data"].as_array().unwrap().len(), 1);
        let limited = router_with_limits(
            storage.clone(),
            PromQueryLimits {
                max_storage_points: 1,
                ..PromQueryLimits::default()
            },
        );
        // Catalog proofs succeed even though nine stored points exceed the
        // decode budget. Gap probes share a single conservative allowance.
        let (status, body) = get_json(&limited, "/api/v1/series?metric=m&start=10").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"].as_array().unwrap().len(), 4);
        let (status, body) = get_json(&limited, "/api/v1/series?metric=m&start=4&end=6").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.to_string().contains("storage point limit"));
        let (status, body) = get_json(&app, "/api/v1/series?metric=live&start=15&end=15").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"].as_array().unwrap().len(), 1);
        storage.flush().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn series_discovery_pages_deterministically_via_after_series_id() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("after_series_id.db");
    let connection = open_with_extension(&database, &extension);
    connection
        .execute_batch(
            "CREATE VIRTUAL TABLE metrics USING timeless_metrics;
             INSERT INTO metrics(name,ts,value,labels) VALUES
               ('m',100,1,'{\"host\":\"a\"}'),
               ('m',101,2,'{\"host\":\"b\"}'),
               ('m',102,3,'{\"host\":\"c\"}'),
               ('m',103,4,'{\"host\":\"d\"}');
             INSERT INTO metrics(metrics) VALUES('flush');",
        )
        .unwrap();
    drop(connection);

    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // The full catalog is a deterministic order: label names sorted by the
    // route's canonical ordering.
    let full = get_json(&app, "/api/v1/series?metric=m").await;
    let hosts: Vec<String> = full.1["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["labels"]["host"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(hosts, vec!["a", "b", "c", "d"]);

    // Page by series id — the keyset cursor that needs no materialization
    // of the skipped rows (#78).
    let page = get_json(&app, "/api/v1/series?metric=m&after_series_id=2").await;
    let hosts: Vec<String> = page.1["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["labels"]["host"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(hosts, vec!["c", "d"]);

    // The same filter applies to the PromQL series alias.
    let alias = get_json(
        &app,
        "/prometheus/api/v1/series?match%5B%5D=m&after_series_id=1",
    )
    .await;
    let hosts: Vec<String> = alias.1["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["host"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(hosts, vec!["b", "c", "d"]);

    // A nonsense cursor is a 400, not an empty page.
    let bad = get_json(&app, "/api/v1/series?metric=m&after_series_id=nope").await;
    assert_eq!(bad.0, StatusCode::BAD_REQUEST);
    let negative = get_json(&app, "/api/v1/series?metric=m&after_series_id=-1").await;
    assert_eq!(negative.0, StatusCode::BAD_REQUEST);

    // An out-of-range cursor returns an empty page, not an error.
    let empty = get_json(&app, "/api/v1/series?metric=m&after_series_id=999").await;
    assert_eq!(empty.0, StatusCode::OK);
    assert_eq!(empty.1["data"].as_array().unwrap().len(), 0);

    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn default_retention_preserves_declared_windows_and_historical_backfills() {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    for (case, arguments, window) in [
        ("thirty_days", "retention='30d'", Some(30 * 86_400)),
        ("unlimited", "", None),
    ] {
        let database = directory.path().join(format!("{case}.db"));
        let connection = open_with_extension(&database, &extension);
        let arguments = if arguments.is_empty() {
            String::new()
        } else {
            format!("({arguments})")
        };
        connection
            .execute_batch(&format!(
                "CREATE VIRTUAL TABLE metrics USING timeless_metrics{arguments};
             INSERT INTO metrics(name,ts,value) VALUES ('history',{},42);
             INSERT INTO metrics(metrics) VALUES ('flush');",
                now - 10 * 86_400,
            ))
            .unwrap();
        drop(connection);

        let storage = Storage::start(
            database.clone(),
            extension.clone(),
            1,
            8,
            DEFAULT_RAW_RETENTION,
        )
        .unwrap();
        storage.schedule_retention().await.unwrap();
        storage.flush().await.unwrap();
        storage.schedule_compact().await.unwrap();
        let stats = storage.stats().await.unwrap();
        assert_eq!(stats.table_retention_seconds, window);
        assert_eq!(stats.raw_retention_seconds, 0);
        assert_eq!(stats.total_points, 1, "{case}");
        assert_eq!(stats.prune_count, 0);
        storage.shutdown().await.unwrap();

        // Explicitly opting into wall-clock expiry remains available and
        // never silently rewrites the table's persisted data-time policy.
        let storage = Storage::start(
            database.clone(),
            extension.clone(),
            1,
            8,
            Duration::from_secs(7 * 86_400),
        )
        .unwrap();
        storage.schedule_retention().await.unwrap();
        let stats = storage.stats().await.unwrap();
        assert_eq!(stats.total_points, 0, "{case}");
        assert_eq!(stats.table_retention_seconds, window);
        assert_eq!(stats.raw_retention_seconds, 7 * 86_400);
        storage.shutdown().await.unwrap();
        let connection = open_with_extension(&database, &extension);
        assert_eq!(
            connection
                .query_row("SELECT count(*) FROM metrics", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn default_retention_keeps_extension_data_time_expiry_active() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("data-time.db");
    let connection = open_with_extension(&database, &extension);
    connection
        .execute_batch(
            "CREATE VIRTUAL TABLE metrics USING timeless_metrics(retention='1d');
         INSERT INTO metrics(name,ts,value) VALUES ('history',1000000,1);
         INSERT INTO metrics(metrics) VALUES ('flush');",
        )
        .unwrap();
    drop(connection);
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    storage
        .submit_named_batch(
            named_series_batch("history", &[(1_000_000 + 2 * 86_400, 2.0)]),
            1,
        )
        .await
        .unwrap();
    storage.flush().await.unwrap();
    storage.schedule_retention().await.unwrap();
    assert_eq!(storage.stats().await.unwrap().total_points, 1);
    storage.shutdown().await.unwrap();
    let connection = open_with_extension(&database, &extension);
    assert_eq!(
        connection
            .query_row("SELECT ts FROM metrics", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1_000_000 + 2 * 86_400
    );
}

/// More series than the production compaction step takes (1,024), so a
/// sweep over one small chunk per series needs at least two transactions.
const OVER_STEP_SERIES: usize = 1_100;
/// Flushes it takes for a series still being written to have raw chunks
/// worth compressing: the extension leaves fewer to grow into a run (#122).
const RAW_RUN: i64 = 4;

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn scheduled_compaction_commits_in_bounded_steps_and_keeps_discovery_available() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let storage = Storage::start_with_queue_bytes_and_rollups(
        directory.path().join("bounded-compact.db"),
        extension,
        2,
        128,
        DEFAULT_RAW_RETENTION,
        Storage::DEFAULT_QUEUE_BYTES,
        Some("60s@0"),
    )
    .unwrap();

    // A run of durable small chunks for each of more series than the
    // production step budget force at least two SQLite transactions.
    for epoch in 0..RAW_RUN {
        for series in 0..OVER_STEP_SERIES {
            let batch = named_series_batch(
                &format!("bounded_compact_{series}"),
                &[(1_700_000_000 + epoch * 120, series as f64)],
            );
            storage.submit_named_batch(batch, 1).await.unwrap();
        }
        storage.flush().await.unwrap();
    }

    let app = router(storage.clone());
    let compact_storage = storage.clone();
    let compact = tokio::spawn(async move { compact_storage.schedule_compact().await });

    // A continuation always pauses for reader admission before the next
    // transaction. Exercise the real discovery route while that sweep is
    // still in progress rather than only checking it afterward.
    let discovery = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        get_json(&app, "/api/v1/label/__name__/values"),
    )
    .await
    .expect("discovery remains responsive during bounded compaction");
    assert_eq!(discovery.0, StatusCode::OK, "{}", discovery.1);
    compact.await.unwrap().unwrap();

    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.compact_count, 1);
    assert!(stats.compact_step_count >= 2, "{stats:?}");
    assert!(stats.compact_step_max_ns > 0);
    assert!(stats.compact_step_max_ns <= stats.compact_total_ns);
    // The distributions agree with the totals they break down (#141).
    let steps = stats.compact_step_histogram;
    assert_eq!(steps.count(), stats.compact_step_count, "{steps:?}");
    assert_eq!(steps.sum_ns, stats.compact_total_ns, "{steps:?}");
    assert_eq!(steps.max_ns, stats.compact_step_max_ns, "{steps:?}");
    assert!(steps.cpu_ns <= steps.sum_ns, "{steps:?}");
    assert_eq!(stats.compact_last_steps, stats.compact_step_count);
    assert_eq!(stats.compact_last_total_ns, stats.compact_total_ns);
    assert_eq!(stats.compact_last_step_max_ns, stats.compact_step_max_ns);
    assert!(stats.compact_last_finished_unix > 1_700_000_000);
    assert_eq!(
        stats.api_read_histogram.count(),
        stats.api_read_requests,
        "{:?}",
        stats.api_read_histogram
    );
    assert_eq!(stats.api_read_histogram.sum_ns, stats.api_read_total_ns);
    assert!(stats.api_read_wait_ns <= stats.api_read_total_ns);
    let series = OVER_STEP_SERIES as i64;
    assert_eq!(stats.extension_compaction_raw_steps, series);
    assert_eq!(stats.extension_compaction_raw_chunks, RAW_RUN * series);
    assert_eq!(stats.extension_compaction_raw_points, RAW_RUN * series);
    assert_eq!(
        stats.extension_compaction_raw_input_bytes,
        RAW_RUN * series * 16
    );
    assert!(stats.extension_compaction_raw_output_bytes > 0);
    assert!(stats.extension_compaction_raw_total_ns > 0);
    assert_eq!(stats.extension_compaction_merge_steps, 0);
    assert_eq!(stats.extension_compaction_merge_chunks, 0);
    assert_eq!(stats.extension_compaction_merge_points, 0);
    assert_eq!(stats.extension_compaction_merge_input_bytes, 0);
    assert_eq!(stats.extension_compaction_merge_output_bytes, 0);
    assert_eq!(stats.extension_compaction_merge_total_ns, 0);
    assert_eq!(stats.api_read_errors, 0);
    assert_eq!(stats.admitted_points, stats.completed_points);
    assert_eq!(stats.queued_points, 0);

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn a_scheduled_sweep_is_planned_once_and_leaves_what_is_newer_than_its_cutoff() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let storage = Storage::start_with_queue_bytes_and_rollups(
        directory.path().join("sweep-cutoff.db"),
        extension,
        2,
        128,
        DEFAULT_RAW_RETENTION,
        Storage::DEFAULT_QUEUE_BYTES,
        Some("none"),
    )
    .unwrap();

    // More series than one step takes, each with a run of samples in the
    // past, and one stamped an hour ahead of the sweep: a chunk whose newest
    // sample is past the sweep's cutoff is the next sweep's, as a chunk
    // flushed during the sweep is.
    let ahead = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        + 3_600;
    for epoch in 0..RAW_RUN {
        for series in 0..OVER_STEP_SERIES {
            let batch = named_series_batch(
                &format!("sweep_cutoff_{series}"),
                &[(1_700_000_000 + epoch * 60, series as f64)],
            );
            storage.submit_named_batch(batch, 1).await.unwrap();
        }
        storage.flush().await.unwrap();
    }
    storage
        .submit_named_batch(named_series_batch("sweep_cutoff_ahead", &[(ahead, 1.0)]), 1)
        .await
        .unwrap();
    storage.flush().await.unwrap();

    storage.schedule_compact().await.unwrap();

    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.compact_count, 1);
    assert!(stats.compact_step_count >= 2, "{stats:?}");
    assert_eq!(
        stats.extension_compaction_raw_chunks,
        RAW_RUN * OVER_STEP_SERIES as i64
    );
    // One plan for the sweep, read from the index as the sweep goes; not
    // one at every step.
    assert_eq!(stats.extension_compaction_plans, 1);
    assert_eq!(stats.extension_compaction_planned_groups, 0);
    assert_eq!(stats.raw_chunk_index_entries, OVER_STEP_SERIES as i64 + 1);

    // The chunk ahead of the cutoff is still raw, and still read.
    let app = router(storage.clone());
    let (status, body) = get_json(
        &app,
        &format!(
            "/api/v1/query_range?metric=sweep_cutoff_ahead&start={}&end={}&step=60",
            ahead - 60,
            ahead + 60
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["series"].as_array().map(Vec::len), Some(1), "{body}");

    drop(app);
    storage.shutdown().await.unwrap();
}

/// A read does not wait for a writer (#143): while another connection
/// holds a write transaction open on the table, the API answers from what
/// is committed, at once and without a retry, and sees the transaction
/// only once it has committed.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn a_read_answers_while_another_connection_holds_a_write_transaction() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("writer-held.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let names = |body: &serde_json::Value| -> Vec<String> {
        body["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect()
    };

    let writer = open_with_extension(&database, &extension);
    writer
        .execute_batch(
            "BEGIN;
             INSERT INTO metric_samples(name, ts, value, labels)
             VALUES ('held_writer', 1700000000, 1.0, '{}');
             INSERT INTO metric_samples(metric_samples) VALUES ('flush');",
        )
        .unwrap();
    let during = get_json(&app, "/api/v1/label/__name__/values").await;
    assert_eq!(during.0, StatusCode::OK, "{}", during.1);
    assert!(names(&during.1).is_empty(), "{}", during.1);
    writer.execute_batch("COMMIT;").unwrap();

    let after = get_json(&app, "/api/v1/label/__name__/values").await;
    assert_eq!(after.0, StatusCode::OK, "{}", after.1);
    assert_eq!(names(&after.1), ["held_writer"]);
    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.api_read_errors, 0);
    assert_eq!(stats.api_read_retries, 0);
    assert_eq!(stats.api_stats_retries, 0);
    assert_eq!(stats.last_error, None);

    drop(writer);
    drop(app);
    storage.shutdown().await.unwrap();
}

/// A backup occupies the single writer for its whole duration — flush,
/// the entire optimize backlog, a WAL checkpoint, then the copy — so
/// every queued ingest waits behind it. Overlapping requests must be
/// refused outright rather than queued, or an authorized caller stalls
/// ingest for as long as it keeps calling (issue #46).
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn concurrent_backups_are_refused_rather_than_queued() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("metrics.db");
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    storage
        .submit_named_batch(named_batch(3, 1_700_000_000), 3)
        .await
        .unwrap();

    // The slot is claimed before the first await, so joining two backups
    // on one task is deterministic: the first poll of `a` takes it, and
    // `b` is refused the moment it is polled.
    let (a, b) = tokio::join!(
        storage.backup(directory.path().join("backups/a.db")),
        storage.backup(directory.path().join("backups/b.db")),
    );
    let first = a.expect("the first backup runs");
    assert_eq!(first.signal, "metrics");
    let refused = b.expect_err("the overlapping backup is refused");
    assert_eq!(refused, "a backup is already running", "{refused}");

    // Refusal is not a wedged endpoint: the slot released with the guard,
    // so the next request succeeds.
    let after = storage
        .backup(directory.path().join("backups/c.db"))
        .await
        .expect("the slot is free once the first backup finished");
    assert!(after.bytes > 0);

    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn release_backup_is_ordered_verified_no_clobber_and_cold_reopenable() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("metrics.db");
    let backup = directory.path().join("backups/backup-metrics.db");
    let storage = Storage::start(database, extension.clone(), 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    storage
        .submit_named_batch(named_batch(3, 1_700_000_000), 3)
        .await
        .unwrap();

    let report = storage.backup(backup.clone()).await.unwrap();
    assert_eq!(report.signal, "metrics");
    assert_eq!(
        report.destination,
        backup.canonicalize().unwrap().to_string_lossy()
    );
    assert_eq!(report.schema_version, 1);
    assert!(report.bytes > 0);
    assert!(report.pages > 0);
    let unchanged_bytes = std::fs::read(&backup).unwrap();
    let error = storage.backup(backup.clone()).await.unwrap_err();
    assert!(error.contains("refusing to overwrite"), "{error}");
    assert_eq!(std::fs::read(&backup).unwrap(), unchanged_bytes);
    let live_stats = storage.stats().await.unwrap();
    assert_eq!(live_stats.backup_count, 2);
    assert_eq!(live_stats.backup_errors, 1);
    assert_eq!(live_stats.checkpoint_count, 2);
    assert_eq!(live_stats.checkpoint_errors, 0);
    assert!(live_stats.backup_total_ns > 0);
    assert!(live_stats.checkpoint_total_ns > 0);

    let restored = Storage::start(backup, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let stats = restored.stats().await.unwrap();
    assert_eq!(stats.total_points, 3);
    assert_eq!(stats.buffered_points, 0);
    assert_eq!(stats.series, 1);
    restored.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[test]
#[ignore = "requires a built timeless_ext shared library"]
fn future_metrics_schema_fails_before_vtab_initialization() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("future-metrics.db");
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "CREATE TABLE _timeless_schema_migrations(
           signal TEXT NOT NULL, version INTEGER NOT NULL,
           applied_at_unix INTEGER NOT NULL, server_version TEXT NOT NULL,
           extension_version TEXT NOT NULL, extension_data_abi INTEGER NOT NULL,
           PRIMARY KEY(signal, version));
         INSERT INTO _timeless_schema_migrations VALUES
           ('metrics',999,0,'future','future',1);",
    )
    .unwrap();
    drop(conn);
    let error = match Storage::start(database.clone(), extension, 1, 1, DEFAULT_RAW_RETENTION) {
        Ok(_) => panic!("future metrics database unexpectedly opened"),
        Err(error) => error,
    };
    assert!(error.contains("supports at most 1"), "{error}");
    let conn = Connection::open(database).unwrap();
    let created: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name IN ('metric_samples','metrics')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(created, 0, "downgrade refusal must precede vtab creation");
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn migrated_canonical_metrics_table_is_the_only_store_and_is_queried_in_place() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("migrated-metrics.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch(
        "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(
           rollups='3600s@2592000s,86400s@31536000s,2592000s@0');",
    )
    .unwrap();
    let batch = named_batch(2, 1_700_000_000);
    conn.execute(
        "INSERT INTO metric_samples(metric_samples) VALUES (?1)",
        [&batch],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO metric_samples(metric_samples) VALUES ('flush')",
        [],
    )
    .unwrap();
    drop(conn);

    let storage = Storage::start(database.clone(), extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.total_points, 2);
    assert_eq!(stats.series, 1);
    let app = router(storage.clone());
    let latest = get_json(&app, "/api/v1/query?metric=session_one_metric").await;
    assert_eq!(latest.0, StatusCode::OK);
    assert_eq!(latest.1["timestamp"], 1_700_000_001_i64);
    assert_eq!(latest.1["value"], 1.0);
    drop(app);
    storage.shutdown().await.unwrap();

    let conn = Connection::open(database).unwrap();
    let names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_schema
              WHERE type='table' AND name IN ('metric_samples','metrics')
              ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(names, ["metric_samples"]);
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn explicit_none_disables_and_boundedly_clears_existing_rollups() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("disable-rollups.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch(
        "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics(rollups='60s@0');",
    )
    .unwrap();
    let batch = named_batch(4_096, 1_700_000_000);
    conn.execute(
        "INSERT INTO metric_samples(metric_samples) VALUES (?1)",
        [&batch],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO metric_samples(metric_samples) VALUES ('compact')",
        [],
    )
    .unwrap();
    conn.execute_batch(
        "BEGIN;
         INSERT INTO metric_samples(metric_samples) VALUES ('rollups:none');
         INSERT INTO metric_samples(metric_samples) VALUES ('clear-rollups');
         ROLLBACK;",
    )
    .unwrap();
    let after_rollback: (String, i64) = conn
        .query_row(
            "SELECT CAST((SELECT v FROM metric_samples_meta WHERE k='rollups') AS TEXT),
                    (SELECT COUNT(*) FROM metric_samples_chunks WHERE resolution > 0)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(after_rollback, ("60:0".to_string(), 1));
    drop(conn);

    let storage = Storage::start_with_queue_bytes_and_rollups(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
        Storage::DEFAULT_QUEUE_BYTES,
        Some("none"),
    )
    .unwrap();
    let disabled = storage.stats().await.unwrap();
    assert_eq!(disabled.rollup_tiers, None);
    assert!(disabled.rollup_chunks > 0);

    storage.schedule_compact().await.unwrap();
    assert_eq!(storage.stats().await.unwrap().rollup_chunks, 0);
    storage.shutdown().await.unwrap();

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let recovered = reopened.stats().await.unwrap();
    assert_eq!(recovered.rollup_tiers, None);
    assert_eq!(recovered.rollup_chunks, 0);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn single_poc_metrics_table_remains_compatible_without_copying_storage() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("poc-metrics.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch("CREATE VIRTUAL TABLE metrics USING timeless_metrics;")
        .unwrap();
    drop(conn);

    let storage = Storage::start(database.clone(), extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    storage
        .submit_named_batch(named_batch(1, 1_700_000_000), 1)
        .await
        .unwrap();
    storage.flush().await.unwrap();
    assert_eq!(storage.stats().await.unwrap().total_points, 1);
    storage.shutdown().await.unwrap();

    let conn = Connection::open(database).unwrap();
    let names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_schema
              WHERE type='table' AND name IN ('metric_samples','metrics')
              ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(names, ["metrics"]);
}

#[test]
#[ignore = "requires a built timeless_ext shared library"]
fn ambiguous_metrics_virtual_tables_fail_closed() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("ambiguous-metrics.db");
    let conn = open_with_extension(&database, &extension);
    conn.execute_batch(
        "CREATE VIRTUAL TABLE metric_samples USING timeless_metrics;
         CREATE VIRTUAL TABLE metrics USING timeless_metrics;",
    )
    .unwrap();
    drop(conn);

    let error = match Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION) {
        Ok(_) => panic!("ambiguous metrics database unexpectedly opened"),
        Err(error) => error,
    };
    assert!(error.contains("both metric_samples and metrics"), "{error}");
    assert!(error.contains("refuse to choose"), "{error}");
}

/// This is intentionally an extension contract test, not an API-owned storage
/// implementation. Build `timeless_ext` first, then run ignored tests.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_one_pins_the_existing_storage_lifecycle() {
    let extension = extension_path();
    assert!(
        extension.is_file(),
        "build timeless_ext or set TIMELESS_EXT_PATH; missing {}",
        extension.display()
    );
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("metrics.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        32,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    let invalid_backup = post_json(&app, "/api/v1/backup").await;
    assert_eq!(invalid_backup.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        invalid_backup.1,
        serde_json::json!({
            "error": "invalid_request",
            "reason": "invalid_json_body"
        })
    );

    let owner_error = match Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    ) {
        Ok(second) => {
            second.shutdown().await.unwrap();
            panic!("a second API owner unexpectedly acquired the database")
        }
        Err(error) => error,
    };
    assert!(owner_error.contains("already owned"), "{owner_error}");

    let ready = get_json(&app, "/ready").await;
    assert_eq!(ready.0, StatusCode::OK);
    assert_eq!(ready.1["status"], "ready");
    assert!(ready.1.get("points").is_none());

    let health = get_json(&app, "/health").await;
    assert_eq!(health.0, StatusCode::OK);
    assert_eq!(health.1["status"], "ok");
    assert_eq!(health.1["points"], 0);

    storage
        .submit_named_batch(named_batch(4_095, 1_700_000_000), 4_095)
        .await
        .unwrap();
    storage.barrier().await.unwrap();
    // A batch is stored when its transaction commits: nothing is left in
    // a buffer once the write has been acknowledged.
    let before_threshold = storage.stats().await.unwrap();
    assert_eq!(before_threshold.series, 1);
    assert_eq!(before_threshold.buffered_points, 0);
    assert_eq!(before_threshold.disk_points, 4_095);
    assert_eq!(before_threshold.raw_tier_chunks, 1);

    storage
        .submit_named_batch(named_batch(1, 1_700_004_095), 1)
        .await
        .unwrap();
    storage.barrier().await.unwrap();
    let at_threshold = storage.stats().await.unwrap();
    assert_eq!(at_threshold.buffered_points, 0);
    assert_eq!(at_threshold.disk_points, 4_096);
    assert_eq!(at_threshold.raw_tier_chunks, 2);
    assert_eq!(at_threshold.admitted_batches, 2);
    assert_eq!(at_threshold.admitted_points, 4_096);
    assert_eq!(at_threshold.completed_batches, 2);
    assert_eq!(at_threshold.completed_points, 4_096);
    assert_eq!(at_threshold.failed_batches, 0);
    assert_eq!(at_threshold.queued_batches, 0);
    assert_eq!(at_threshold.in_flight_batches, 0);
    assert_eq!(at_threshold.series_index_entries, 1);
    assert_eq!(
        at_threshold.raw_chunk_index_entries,
        at_threshold.raw_tier_chunks
    );
    assert_eq!(at_threshold.sqlite_index_bytes, 0);

    storage
        .submit_named_batch(named_batch(10, 1_700_004_096), 10)
        .await
        .unwrap();
    let flush = post_json(&app, "/api/v1/flush").await;
    assert_eq!(flush.0, StatusCode::OK);
    assert_eq!(flush.1["status"], "ok");
    assert_eq!(flush.1["through_batches"], 3);
    assert_eq!(flush.1["through_points"], 4_106);
    assert_eq!(flush.1["completed_batches"], 3);
    assert_eq!(flush.1["completed_points"], 4_106);
    assert_eq!(flush.1["queued_batches"], 0);

    let flushed = get_json(&app, "/select/metrics/stats").await;
    assert_eq!(flushed.0, StatusCode::OK);
    assert_eq!(flushed.1["disk_points"], 4_106);
    assert_eq!(flushed.1["buffered_points"], 0);
    assert_eq!(flushed.1["raw_retention_seconds"], 0);
    assert_eq!(flushed.1["writer_connections"], 1);
    assert_eq!(flushed.1["reader_connections"], 2);
    assert_eq!(flushed.1["api_flush_count"], 1);
    assert!(flushed.1["database_file_bytes"].as_u64().unwrap() > 0);
    assert!(flushed.1["sqlite_page_bytes"].as_i64().unwrap() > 0);

    let empty_query = get_json(&app, "/api/v1/query?metric=missing").await;
    assert_eq!(empty_query.0, StatusCode::OK);
    assert_eq!(empty_query.1, serde_json::json!({"data": []}));

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let recovered = reopened.stats().await.unwrap();
    assert_eq!(recovered.series, 1);
    assert_eq!(recovered.disk_points, 4_106);
    assert_eq!(recovered.buffered_points, 0);
    assert_eq!(recovered.total_points, 4_106);
    assert_eq!(recovered.raw_tier_chunks, 3);
    assert_eq!(recovered.sqlite_index_bytes, 0);
    assert_eq!(recovered.rollup_tiers, None);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_preserves_native_ingest_and_partial_success_contracts() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let base_ms = 1_700_000_000_000_i64;
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"contract_vm\",\"host\":\"edge\",\"env\":\"test\"}},",
            "\"values\":[1.5,2.5],\"timestamps\":[{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"contract_vm\",\"host\":\"edge\",\"env\":\"test\"}},",
            "\"values\":[3.5],\"timestamps\":[{}]}}\n",
            "{{\"metric\":"
        ),
        base_ms,
        base_ms + 1_000,
        base_ms + 2_000,
    );
    let prometheus = format!(
        concat!(
            "contract_prom{{host=\"edge\",env=\"test\"}} 4.5 {}\n",
            "contract_prom{{host=\"edge\",env=\"test\"}} NaN {}\n",
            "contract_prom{{host=\"edge\",env=\"test\"}} +Inf {}\n",
            "malformed line\n"
        ),
        base_ms,
        base_ms + 1_000,
        base_ms + 2_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    let (status, body) = post_body(&app, "/api/v1/import/prometheus", prometheus.as_bytes()).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["points"], 3);
    assert_eq!(body["errors"], 1, "one malformed line in the body");
    assert_no_content(post_body(&app, "/api/v1/import", br#"{"metric":"#).await);
    let (status, body) = post_body(
        &app,
        "/api/v1/import/prometheus",
        b"garbage one\ngarbage two\n",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["points"], 0);
    assert_eq!(body["errors"], 2);
    let reserved_prometheus = b"\x01not an HTTP batch protocol";
    let (status, body) = post_body(&app, "/api/v1/import/prometheus", reserved_prometheus).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["points"], 0);
    assert_eq!(body["errors"], 1);

    let oversized = vec![b'x'; 10 * 1024 * 1024 + 1];
    let too_large = post_body(&app, "/api/v1/import", &oversized).await;
    assert_eq!(too_large.0, StatusCode::PAYLOAD_TOO_LARGE);

    let flush = post_json(&app, "/api/v1/flush").await;
    assert_eq!(flush.0, StatusCode::OK);
    assert_eq!(flush.1["through_batches"], 5);
    assert_eq!(flush.1["through_points"], 6);
    assert_eq!(flush.1["completed_batches"], 5);
    assert_eq!(flush.1["completed_points"], 6);
    assert_eq!(flush.1["failed_batches"], 0);
    assert_eq!(flush.1["queued_batches"], 0);
    assert_eq!(flush.1["in_flight_batches"], 0);

    let health = get_json(&app, "/health").await;
    assert_eq!(health.1["points"], 6);
    assert_eq!(health.1["series"], 2);
    assert_eq!(health.1["import_errors"], 6);
    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.admitted_batches, 5);
    assert_eq!(stats.admitted_points, 6);
    assert_eq!(stats.completed_batches, 5);
    assert_eq!(stats.completed_points, 6);
    assert_eq!(stats.import_errors, 6);
    assert_eq!(stats.api_ingest_requests, 5);
    assert_eq!(stats.api_victoria_requests, 2);
    assert_eq!(stats.api_prometheus_requests, 3);
    let expected_body_bytes = victoria.len()
        + prometheus.len()
        + br#"{"metric":"#.len()
        + b"garbage one\ngarbage two\n".len()
        + reserved_prometheus.len();
    assert_eq!(stats.admitted_body_bytes, expected_body_bytes as u64);
    assert_eq!(stats.completed_body_bytes, expected_body_bytes as u64);
    assert!(stats.api_parse_ns > 0);
    assert!(stats.api_batch_encode_ns > 0);
    assert_eq!(stats.extension_prometheus_ingest_batches, 2);
    assert_eq!(stats.extension_prometheus_ingest_points, 3);
    assert_eq!(stats.extension_prometheus_ingest_errors, 3);
    assert!(stats.extension_prometheus_ingest_total_ns > 0);
    assert_eq!(stats.queued_unknown_point_batches, 0);
    assert_eq!(stats.queued_body_bytes, 0);
    assert_eq!(stats.in_flight_body_bytes, 0);

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let rows = persisted_rows(&database, &extension);
    assert_eq!(
        rows,
        vec![
            ("contract_prom".into(), 1_700_000_000, Some(4.5)),
            ("contract_prom".into(), 1_700_000_001, None),
            ("contract_prom".into(), 1_700_000_002, Some(f64::INFINITY),),
            ("contract_vm".into(), 1_700_000_000, Some(1.5)),
            ("contract_vm".into(), 1_700_000_001, Some(2.5)),
            ("contract_vm".into(), 1_700_000_002, Some(3.5)),
        ]
    );

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let recovered = reopened.stats().await.unwrap();
    assert_eq!(recovered.series, 2);
    assert_eq!(recovered.disk_points, 6);
    assert_eq!(recovered.buffered_points, 0);
    let reopened_app = router(reopened.clone());
    let ieee = prom_query_range(
        &reopened_app,
        "contract_prom",
        1_700_000_000,
        1_700_000_002,
        1,
    )
    .await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"][0]["values"],
        serde_json::json!([
            [1_700_000_000, "4.5"],
            [1_700_000_001, "NaN"],
            [1_700_000_002, "+Inf"]
        ])
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn a_body_sent_twice_is_kept_once() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("resent_body.db");
    let base = 1_700_000_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // The same sample, sent twice — a client re-sending its body because the
    // reply was lost. The second send must not double the count.
    let body = format!("twice_metric{{host=\"h\"}} 5 {}\n", base * 1_000);
    for _ in 0..2 {
        let (status, _) = post_body(&app, "/api/v1/import/prometheus", body.as_bytes()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let counted = prom_query(&app, "count_over_time(twice_metric[1m])", base).await;
    assert_eq!(counted.0, StatusCode::OK, "{}", counted.1);
    assert_eq!(
        counted.1["data"]["result"],
        serde_json::json!([{"metric": {"host": "h"}, "value": [base, "1"]}])
    );
    let read = prom_query(&app, "twice_metric", base).await;
    assert_eq!(read.0, StatusCode::OK, "{}", read.1);
    assert_eq!(
        read.1["data"]["result"],
        serde_json::json!([{"metric": {"__name__": "twice_metric", "host": "h"}, "value": [base, "5"]}])
    );

    // The plain range answers the same single point at its timestamp.
    let range = prom_query_range(&app, "twice_metric", base, base, 1).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "5"]])
    );

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn grouped_aggregates_go_through_match_and_promql_by_grouping() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("grouped_aggregates.db");
    let base = 1_700_300_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // Two cm_mac groups, each with a couple of interface series.
    let mut fixture = String::new();
    for (mac, series) in [("aa", 0..3), ("bb", 0..2)] {
        for index in series {
            for offset in 0..5 {
                fixture.push_str(&format!(
                    "majordomo_wifi_radio_errors_sent{{cm_mac=\"{mac}\",iface=\"{index}\"}} 1 {}\n",
                    (base + offset) * 1_000
                ));
            }
        }
    }
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    // The native range route rejects group_by with a message naming both
    // supported equivalents.
    let (status, body) = get_json(
        &app,
        &format!(
            "/api/v1/query_range?metric=majordomo_wifi_radio_errors_sent&from={}&to={}&step=60&group_by=cm_mac",
            base,
            base + 30
        ),
    )
    .await;
    assert!(
        status == StatusCode::UNPROCESSABLE_ENTITY || status == StatusCode::BAD_REQUEST,
        "{status} {:?}",
        body
    );
    let message = body["message"].as_str().unwrap().to_string();
    assert!(
        message.contains("group_by") || message.contains("match[]"),
        "{message}"
    );

    // Equivalent 1: bounded per-label-value filtered aggregate.
    let per_mac = get_json(
        &app,
        &format!(
            "/api/v1/query_range?metric=majordomo_wifi_radio_errors_sent&from={}&to={}&step=60&aggregate=sum&cm_mac=aa",
            base,
            base + 30
        ),
    )
    .await;
    assert_eq!(per_mac.0, StatusCode::OK, "{}", per_mac.1);
    assert_eq!(per_mac.1["metric"], "majordomo_wifi_radio_errors_sent");
    let series = per_mac.1["series"].as_array().unwrap();
    assert_eq!(series.len(), 3, "three aa interfaces");

    // Equivalent 2: PromQL grouped instant query over the same window.
    let grouped = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=sum%20by%20%28cm_mac%29%28majordomo_wifi_radio_errors_sent%29&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(grouped.0, StatusCode::OK, "{}", grouped.1);
    let mut groups: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for item in grouped.1["data"]["result"].as_array().unwrap() {
        let mac = item["metric"]["cm_mac"].as_str().unwrap().to_string();
        let value = item["value"][1].as_str().unwrap().to_string();
        groups.insert(mac, value);
    }
    assert_eq!(groups.get("aa").map(String::as_str), Some("3"));
    assert_eq!(groups.get("bb").map(String::as_str), Some("2"));

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn the_stale_marker_is_written_over_text_import_and_honored_by_promql() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("stale_marker.db");
    let base = 1_700_900_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // Two series: one ends with the marker, the other has a fresh sample.
    let fixture = format!(
        concat!(
            "stale_test{{host=\"a\"}} 1 {}\n",
            "stale_test{{host=\"a\"}} StaleNaN {}\n",
            "stale_test{{host=\"b\"}} 7 {}\n",
            "stale_test{{host=\"c\"}} 9 {}\n",
            "stale_test{{host=\"c\"}} StaleNaN {}\n",
            "stale_test{{host=\"c\"}} 3 {}\n"
        ),
        (base - 10) * 1_000,
        (base - 5) * 1_000,
        (base - 1) * 1_000,
        (base - 20) * 1_000,
        (base - 3) * 1_000,
        (base - 2) * 1_000,
    );
    let (status, body) = post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    // Instant: the series with the marker as its newest sample is not in
    // the vector; the marker of host "c" is superseded by a later sample.
    let instant = prom_query(&app, "stale_test", base).await;
    assert_eq!(instant.0, StatusCode::OK, "{}", instant.1);
    let by_host: std::collections::HashMap<String, String> = instant.1["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["metric"]["host"].as_str().unwrap().to_string(),
                item["value"][1].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(by_host.get("a").map(String::as_str), None);
    assert_eq!(by_host.get("b").map(String::as_str), Some("7"));
    assert_eq!(by_host.get("c").map(String::as_str), Some("3"));

    // count() excludes the stale series, exactly as the issue's repro did.
    let count = prom_query(&app, "count(stale_test)", base).await;
    assert_eq!(count.0, StatusCode::OK, "{}", count.1);
    assert_eq!(
        count.1["data"]["result"][0]["value"],
        serde_json::json!([base, "2"])
    );

    // Range: no points after the marker until the next sample arrives, and
    // the pre-marker point is unaffected.
    let range = prom_query_range(&app, "stale_test{host=\"a\"}", base - 12, base, 2).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    let values = range.1["data"]["result"][0]["values"].as_array().unwrap();
    // The pre-marker sample (at base-10) answers for grid points up to
    // the marker at base-5; the marker produces no point.
    assert_eq!(
        values,
        &vec![
            serde_json::json!([base - 10, "1"]),
            serde_json::json!([base - 8, "1"]),
            serde_json::json!([base - 6, "1"]),
        ],
        "no point after the marker"
    );

    // Window functions agree between the exact-name window kernel and the
    // regex (raw) path: the marker is not a sample. Host "c" holds 9, the
    // marker, then 3 (#173).
    for (function, expected) in [
        ("count_over_time", "2"),
        ("sum_over_time", "12"),
        ("avg_over_time", "6"),
        ("max_over_time", "9"),
        ("min_over_time", "3"),
    ] {
        for selector in [
            "stale_test{host=\"c\"}",
            "{__name__=~\"stale_test\",host=\"c\"}",
        ] {
            let query = format!("{function}({selector}[1m])");
            let answer = prom_query(&app, &query, base).await;
            assert_eq!(answer.0, StatusCode::OK, "{query}: {}", answer.1);
            assert_eq!(
                answer.1["data"]["result"][0]["value"][1],
                serde_json::json!(expected),
                "{query}: {}",
                answer.1
            );
        }
    }
    // A range selector does not return the marker as a sample.
    let matrix = prom_query(&app, "stale_test{host=\"c\"}[1m]", base).await;
    assert_eq!(matrix.0, StatusCode::OK, "{}", matrix.1);
    assert_eq!(
        matrix.1["data"]["result"][0]["values"],
        serde_json::json!([[base - 20, "9"], [base - 2, "3"]]),
        "{}",
        matrix.1
    );

    // The marker round-trips through a restart.
    drop(app);
    storage.shutdown().await.unwrap();
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let restarted = prom_query(&app, "stale_test", base).await;
    assert_eq!(restarted.0, StatusCode::OK, "{}", restarted.1);
    assert_eq!(restarted.1["data"]["result"].as_array().unwrap().len(), 2);

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn admin_delete_removes_the_scope_window_only() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("admin_delete.db");
    let base = 1_700_400_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // One matched series (node=ohm), one unrelated series (node=wall).
    let fixture = format!(
        concat!(
            "recorded_metric{{node=\"ohm\",iface=\"0\"}} 1 {}\n",
            "recorded_metric{{node=\"ohm\",iface=\"0\"}} 1 {}\n",
            "recorded_metric{{node=\"wall\",iface=\"1\"}} 1 {}\n"
        ),
        (base - 10) * 1_000,
        (base + 10) * 1_000,
        (base - 5) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    // The scope: series with node="ohm" between base-1 and base+20.
    let delete = post_query(
        &app,
        &format!(
            "/api/v1/admin/delete?match%5B%5D={{node%3D%22ohm%22}}&start={}&end={}",
            base - 1,
            base + 20
        ),
    )
    .await;
    assert_eq!(delete.0, StatusCode::OK, "{}", delete.1);
    assert_eq!(delete.1["status"], "ok");
    assert_eq!(delete.1["chunks_deleted"], 1);

    // The matched series is gone; an unrelated one survives.
    let series = get_json(&app, "/api/v1/series?metric=recorded_metric").await;
    assert_eq!(series.0, StatusCode::OK, "{}", series.1);
    let labels: Vec<_> = series.1["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["labels"]["node"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(labels, vec!["wall"]);
    let remaining = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=recorded_metric&time={}",
            base
        ),
    )
    .await;
    assert_eq!(remaining.0, StatusCode::OK, "{}", remaining.1);
    assert_eq!(remaining.1["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(
        remaining.1["data"]["result"][0]["metric"]["node"],
        serde_json::json!("wall")
    );

    // Re-running the delete reports nothing to remove.
    let again = post_query(
        &app,
        &format!(
            "/api/v1/admin/delete?match%5B%5D={{node%3D%22ohm%22}}&start={}&end={}",
            base - 1,
            base + 20
        ),
    )
    .await;
    assert_eq!(again.0, StatusCode::OK, "{}", again.1);
    assert_eq!(again.1["chunks_deleted"], 0);

    // An RFC 3339 bound is a bound: a window after every sample deletes
    // nothing. It used to read as the epoch and delete everything (#162).
    let later = post_query(
        &app,
        "/api/v1/admin/delete?match%5B%5D={node%3D%22wall%22}&start=2026-01-01T00:00:00Z",
    )
    .await;
    assert_eq!(later.0, StatusCode::OK, "{}", later.1);
    assert_eq!(later.1["chunks_deleted"], 0);
    // An unreadable bound is refused, not taken for the epoch.
    for bad_start in ["yesterday", "-xyz", "1700000000abc"] {
        let refused = post_query(
            &app,
            &format!("/api/v1/admin/delete?match%5B%5D={{node%3D%22wall%22}}&start={bad_start}"),
        )
        .await;
        assert_eq!(
            refused.0,
            StatusCode::BAD_REQUEST,
            "{bad_start}: {}",
            refused.1
        );
    }
    let kept = get_json(&app, "/api/v1/series?metric=recorded_metric").await;
    assert_eq!(kept.1["data"].as_array().unwrap().len(), 1, "{}", kept.1);

    // A second selector is rejected: the scope is one match[].
    let bad = post_query(
        &app,
        &format!(
            "/api/v1/admin/delete?match%5B%5D={{node%3D%22ohm%22}}&match%5B%5D={{node%3D%22wall%22}}&start={}&end={}",
            base - 1,
            base + 20
        ),
    )
    .await;
    assert_eq!(bad.0, StatusCode::BAD_REQUEST);

    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn an_instant_selector_is_charged_one_point_a_series() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("instant_selector.db");
    let base = 1_700_200_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // 60 series, 10 points a series — 600 stored points in the lookback.
    let mut fixture = String::new();
    for series in 0..60 {
        for offset in 0..10 {
            fixture.push_str(&format!(
                "instant_metric{{series=\"{series}\"}} 1 {}\n",
                (base - 30 + offset * 3) * 1_000
            ));
        }
    }
    let (status, body) = post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    // A query that would refuse on window size must answer: the charge is
    // one point a series, not every point in the lookback (#90).
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 100,
            ..PromQueryLimits::default()
        },
    );
    let bare = get_json(
        &limited,
        &format!(
            "/prometheus/api/v1/query?query=instant_metric&time={}",
            base
        ),
    )
    .await;
    assert_eq!(bare.0, StatusCode::OK, "{}", bare.1);
    assert_eq!(bare.1["data"]["resultType"], "vector");
    assert_eq!(bare.1["data"]["result"].as_array().unwrap().len(), 60);

    let count = get_json(
        &limited,
        &format!(
            "/prometheus/api/v1/query?query=count%28instant_metric%29&time={}",
            base
        ),
    )
    .await;
    assert_eq!(count.0, StatusCode::OK, "{}", count.1);
    assert_eq!(
        count.1["data"]["result"][0]["value"],
        serde_json::json!([base, "60"])
    );

    // An aggregate over the same selector answers the same way.
    let sum = get_json(
        &limited,
        &format!(
            "/prometheus/api/v1/query?query=sum%28instant_metric%29&time={}",
            base
        ),
    )
    .await;
    assert_eq!(sum.0, StatusCode::OK, "{}", sum.1);

    // And a small limit still refuses: the work charge is 60 points, not
    // 600 — work-point accounting must still bound a selector.
    let tight = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 50,
            ..PromQueryLimits::default()
        },
    );
    let rejected = get_json(
        &tight,
        &format!(
            "/prometheus/api/v1/query?query=instant_metric&time={}",
            base
        ),
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit"));

    drop(tight);
    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_three_pins_mechanical_reads_discovery_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_three.db");
    let base = 1_700_000_000_i64;
    let base_ms = base * 1_000;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"contract_vm\",\"host\":\"edge\",\"env\":\"test\"}},",
            "\"values\":[1.5,2.5,3.5],\"timestamps\":[{},{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"contract_vm\",\"host\":\"west\",\"env\":\"prod\"}},",
            "\"values\":[8.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"contract_sparse\",\"host\":\"edge\"}},",
            "\"values\":[9.0],\"timestamps\":[{}]}}"
        ),
        base_ms,
        base_ms + 1_000,
        base_ms + 2_000,
        base_ms + 1_000,
        base_ms,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let latest = get_json(&app, "/api/v1/query?metric=contract_vm&host=edge&env=test").await;
    assert_eq!(latest.0, StatusCode::OK);
    assert_eq!(
        latest.1,
        serde_json::json!({
            "labels": {"env": "test", "host": "edge"},
            "timestamp": base + 2,
            "value": 3.5
        })
    );

    let posted = post_form(
        &app,
        "/api/v1/query?metric=wrong&host=wrong",
        "metric=contract_vm&host=edge&env=test",
    )
    .await;
    assert_eq!(posted.0, StatusCode::OK);
    assert_eq!(posted.1, latest.1);

    let export = get_body(
        &app,
        &format!(
            "/api/v1/export?metric=contract_vm&host=edge&env=test&from={base}&to={}",
            base + 2
        ),
    )
    .await;
    assert_eq!(export.0, StatusCode::OK);
    assert_eq!(
        String::from_utf8(export.1).unwrap(),
        format!(
            concat!(
                "{{\"metric\":{{\"__name__\":\"contract_vm\",\"env\":\"test\",\"host\":\"edge\"}},",
                "\"timestamps\":[{},{},{}],\"values\":[1.5,2.5,3.5]}}"
            ),
            base_ms,
            base_ms + 1_000,
            base_ms + 2_000
        )
    );
    let empty_export = get_body(
        &app,
        &format!(
            "/api/v1/export?metric=contract_vm&host=missing&from={base}&to={}",
            base + 2
        ),
    )
    .await;
    assert_eq!(empty_export, (StatusCode::OK, Vec::new()));

    let range = get_json(
        &app,
        &format!(
            "/api/v1/query_range?metric=contract_vm&host=edge&env=test&from={base}&to={}&step=1&aggregate=avg",
            base + 2
        ),
    )
    .await;
    assert_eq!(range.0, StatusCode::OK);
    assert_eq!(
        range.1,
        serde_json::json!({
            "metric": "contract_vm",
            "series": [{
                "labels": {"env": "test", "host": "edge"},
                "data": [[base, 1.5], [base + 1, 2.5], [base + 2, 3.5]]
            }]
        })
    );
    let partial = get_json(
        &app,
        &format!(
            "/api/v1/query_range?metric=contract_vm&host=edge&env=test&from={base}&to={}&step=2&aggregate=avg",
            base + 2
        ),
    )
    .await;
    assert_eq!(
        partial.1,
        serde_json::json!({
            "metric": "contract_vm",
            "series": [{
                "labels": {"env": "test", "host": "edge"},
                "data": [[base, 2.0], [base + 2, 3.5]]
            }]
        })
    );

    assert_eq!(
        get_json(&app, "/api/v1/labels").await.1,
        serde_json::json!({"status": "success", "data": ["__name__", "env", "host"]})
    );
    assert_eq!(
        get_json(&app, "/api/v1/label/host/values?metric=contract_vm")
            .await
            .1,
        serde_json::json!({"status": "success", "data": ["edge", "west"]})
    );
    assert_eq!(
        get_json(&app, "/api/v1/label/__name__/values").await.1,
        serde_json::json!({"status": "success", "data": ["contract_sparse", "contract_vm"]})
    );
    assert_eq!(
        get_json(&app, "/prometheus/api/v1/labels").await.1,
        serde_json::json!({"status": "success", "data": ["__name__", "env", "host"]})
    );
    assert_eq!(
        get_json(
            &app,
            "/prometheus/api/v1/label/host/values?metric=contract_vm"
        )
        .await
        .1,
        serde_json::json!({"status": "success", "data": ["edge", "west"]})
    );
    assert_eq!(
        get_json(&app, "/api/v1/series?metric=contract_vm").await.1,
        serde_json::json!({
            "status": "success",
            "data": [
                {"labels": {"env": "prod", "host": "west"}},
                {"labels": {"env": "test", "host": "edge"}}
            ]
        })
    );

    let selector = "%7B__name__%3D~%22contract_.%2A%22%2Cenv%21%3D%22prod%22%2Chost%3D~%22edge%7Cwest%22%2Chost%21%3D%22west%22%7D";
    assert_eq!(
        get_json(
            &app,
            &format!("/prometheus/api/v1/series?match%5B%5D={selector}")
        )
        .await
        .1,
        serde_json::json!({
            "status": "success",
            "data": [
                {"__name__": "contract_sparse", "host": "edge"},
                {"__name__": "contract_vm", "env": "test", "host": "edge"}
            ]
        })
    );
    let absent_env = "%7B__name__%3D%22contract_sparse%22%2Cenv%3D%22%22%7D";
    assert_eq!(
        get_json(&app, &format!("/api/v1/series?match%5B%5D={absent_env}"))
            .await
            .1,
        serde_json::json!({
            "status": "success",
            "data": [{"__name__": "contract_sparse", "host": "edge"}]
        })
    );
    let prometheus_error = get_json(&app, "/prometheus/api/v1/series").await;
    assert_eq!(prometheus_error.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        prometheus_error.1,
        serde_json::json!({
            "status": "error",
            "errorType": "bad_data",
            "error": "missing required parameter: match[]"
        })
    );
    let native_error = get_json(&app, "/api/v1/series?match%5B%5D=%7Bbad%3D~%22%5B%22%7D").await;
    assert_eq!(native_error.0, StatusCode::BAD_REQUEST);
    assert_eq!(native_error.1["error"], "invalid_query");
    assert_eq!(native_error.1["reason"], "query_validation");
    assert!(native_error.1["message"]
        .as_str()
        .unwrap()
        .contains("regex"));
    assert!(native_error.1.get("status").is_none());
    let promql = get_json(&app, "/api/v1/query?query=contract_vm").await;
    assert_eq!(promql.0, StatusCode::OK);
    assert_eq!(promql.1["data"]["resultType"], "vector");
    assert_eq!(promql.1["data"]["result"], serde_json::json!([]));

    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.api_read_errors, 0);
    assert_eq!(stats.api_latest_requests, 2);
    assert_eq!(stats.api_export_requests, 2);
    assert_eq!(stats.api_range_requests, 2);
    assert_eq!(stats.api_discovery_requests, 8);
    assert_eq!(stats.api_promql_requests, 1);
    assert_eq!(stats.api_read_requests, 15);
    assert!(stats.api_read_total_ns > 0);
    assert!(stats.api_read_frame_bytes > 0);
    assert!(stats.api_read_response_bytes > 0);
    assert!(stats.api_read_result_series > 0);
    assert!(stats.api_read_result_points > 0);

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        get_json(
            &reopened_app,
            "/api/v1/query?metric=contract_vm&host=edge&env=test"
        )
        .await
        .1,
        latest.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_pins_promql_selector_window_errors_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four.db");
    let base = 1_700_000_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"prom_cpu\",\"host\":\"a\",\"env\":\"prod\"}},",
            "\"values\":[10.0,20.0,30.0,50.0],\"timestamps\":[{},{},{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"prom_cpu\",\"host\":\"b\"}},",
            "\"values\":[80.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"prom_stale\",\"host\":\"excluded\"}},",
            "\"values\":[1.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"prom_stale\",\"host\":\"included\"}},",
            "\"values\":[2.0],\"timestamps\":[{}]}}"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 60) * 1_000,
        base * 1_000,
        (base - 300) * 1_000,
        (base - 299) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let selector = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=prom_cpu%7Bhost%3D%22a%22%7D&start={base}&end={}&step=10",
            base + 20
        ),
    )
    .await;
    assert_eq!(selector.0, StatusCode::OK);
    assert_eq!(
        selector.1,
        serde_json::json!({
            "status": "success",
            "data": {
                "resultType": "matrix",
                "result": [{
                    "metric": {"__name__": "prom_cpu", "env": "prod", "host": "a"},
                    "values": [[base, "10"], [base + 10, "20"], [base + 20, "30"]]
                }]
            }
        })
    );

    let rfc3339 = get_json(
        &app,
        "/prometheus/api/v1/query_range?query=prom_cpu%7Bhost%3D%22a%22%7D&start=2023-11-14T22%3A13%3A20Z&end=1700000020.9&step=10s",
    )
    .await;
    assert_eq!(rfc3339.0, StatusCode::OK);
    assert_eq!(rfc3339.1, selector.1);

    let partial_grid = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=prom_cpu%7Bhost%3D%22a%22%7D&start={base}&end={}&step=10",
            base + 15
        ),
    )
    .await;
    assert_eq!(
        partial_grid.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "10"], [base + 10, "20"]])
    );

    let average = get_json(
        &app,
        &format!(
            "/api/v1/query_range?query=avg_over_time%28prom_cpu%7Bhost%3D%22a%22%7D%5B20s%5D%29&start={base}&end={}&step=10",
            base + 20
        ),
    )
    .await;
    assert_eq!(average.0, StatusCode::OK);
    assert_eq!(
        average.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "10"], [base + 10, "15"], [base + 20, "25"]])
    );
    assert_eq!(
        average.1["data"]["result"][0]["metric"],
        serde_json::json!({"env": "prod", "host": "a"})
    );

    let range_vector = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=prom_cpu%7Bhost%3D%22a%22%7D%5B20s%5D&time={}",
            base + 20
        ),
    )
    .await;
    assert_eq!(range_vector.0, StatusCode::OK);
    assert_eq!(range_vector.1["data"]["resultType"], "matrix");
    assert_eq!(
        range_vector.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "prom_cpu", "env": "prod", "host": "a"},
            "values": [[base + 10, "20"], [base + 20, "30"]]
        }])
    );

    let range_vector_over_grid = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=prom_cpu%5B20s%5D&start={base}&end={}&step=10",
            base + 20
        ),
    )
    .await;
    assert_eq!(range_vector_over_grid.0, StatusCode::BAD_REQUEST);
    assert_eq!(range_vector_over_grid.1["status"], "error");
    assert_eq!(range_vector_over_grid.1["errorType"], "bad_data");
    assert!(range_vector_over_grid.1["error"]
        .as_str()
        .unwrap()
        .contains("range vector"));

    let instant = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=prom_cpu%7Bhost%3D%22a%22%7D&time={}",
            base + 20
        ),
    )
    .await;
    assert_eq!(instant.0, StatusCode::OK);
    assert_eq!(instant.1["data"]["resultType"], "vector");
    assert_eq!(
        instant.1["data"]["result"][0]["value"],
        serde_json::json!([base + 20, "30"])
    );

    let stale = get_json(&app, &format!("/api/v1/query?query=prom_stale&time={base}")).await;
    assert_eq!(stale.0, StatusCode::OK);
    assert_eq!(stale.1["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(stale.1["data"]["result"][0]["metric"]["host"], "included");

    let duplicate = get_json(
        &app,
        &format!(
            "/api/v1/query_range?query=prom_cpu%7Bhost%3D%22nope%22%2Chost%3D%22a%22%7D&start={base}&end={base}&step=10"
        ),
    )
    .await;
    assert_eq!(duplicate.0, StatusCode::OK);
    assert_eq!(duplicate.1["data"]["result"], serde_json::json!([]));

    let posted = post_form(
        &app,
        "/prometheus/api/v1/query_range?query=wrong&start=0&end=0&step=1",
        &format!("query=prom_cpu%7Bhost%3D%22a%22%7D&start={base}&end={base}&step=10"),
    )
    .await;
    assert_eq!(posted.0, StatusCode::OK);
    assert_eq!(posted.1["data"]["result"][0]["values"][0][1], "10");

    for path in [
        "/prometheus/api/v1/query_range?start=0&end=10&step=1",
        "/prometheus/api/v1/query_range?query=rate%28prom_cpu%29&start=0&end=10&step=1",
    ] {
        let error = get_json(&app, path).await;
        assert_eq!(error.0, StatusCode::BAD_REQUEST);
        assert_eq!(error.1["status"], "error");
        assert_eq!(error.1["errorType"], "bad_data");
        assert!(error.1["error"].as_str().unwrap().len() > 8);
    }
    let sum = get_json(
        &app,
        "/prometheus/api/v1/query_range?query=sum%28prom_cpu%29&start=0&end=10&step=1",
    )
    .await;
    assert_eq!(sum.0, StatusCode::OK, "{}", sum.1);
    assert_eq!(sum.1["data"]["result"], serde_json::json!([]));

    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.api_promql_requests, 10);
    assert_eq!(stats.api_read_errors, 0);
    assert!(stats.api_read_frame_bytes > 0);
    assert!(stats.api_read_result_points >= 9);

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=prom_cpu%7Bhost%3D%22a%22%7D&time={}",
            base + 20
        ),
    )
    .await;
    assert_eq!(recovered.1, instant.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_three_promql_nameless_selectors_expand_before_reads_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_three_nameless.db");
    let base = 1_700_100_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"nameless_alpha\",\"job\":\"api\",\"host\":\"a\"}},",
            "\"values\":[1.0,2.0],\"timestamps\":[{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"nameless_beta\",\"job\":\"api\",\"host\":\"b\"}},",
            "\"values\":[3.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"nameless_gamma\",\"job\":\"db\"}},",
            "\"values\":[4.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"nameless_no_job\",\"host\":\"z\"}},",
            "\"values\":[5.0],\"timestamps\":[{}]}}"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let instant = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=%7Bjob%3D%22api%22%7D&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(instant.0, StatusCode::OK);
    assert_eq!(
        instant.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "nameless_alpha", "host": "a", "job": "api"},
                "value": [base + 10, "2"]
            },
            {
                "metric": {"__name__": "nameless_beta", "host": "b", "job": "api"},
                "value": [base + 10, "3"]
            }
        ])
    );

    let missing_as_empty = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=%7Bjob%3D%22api%22%2Cregion%3D%22%22%7D&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(missing_as_empty.0, StatusCode::OK);
    assert_eq!(
        missing_as_empty.1["data"]["result"],
        instant.1["data"]["result"]
    );

    let range = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=%7Bjob%3D%22api%22%7D&start={base}&end={}&step=10",
            base + 10
        ),
    )
    .await;
    assert_eq!(range.0, StatusCode::OK);
    assert_eq!(range.1["data"]["result"].as_array().unwrap().len(), 2);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 10, "2"]])
    );

    let average = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28%7Bjob%3D%22api%22%7D%5B20s%5D%29&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(average.0, StatusCode::OK);
    assert_eq!(
        average.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "job": "api"}, "value": [base + 10, "1.5"]},
            {"metric": {"host": "b", "job": "api"}, "value": [base + 10, "3"]}
        ])
    );

    let empty_matching_only = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=%7Bjob%3D~%22.%2A%22%7D&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(empty_matching_only.0, StatusCode::BAD_REQUEST);
    assert_eq!(empty_matching_only.1["errorType"], "bad_data");
    assert!(empty_matching_only.1["error"]
        .as_str()
        .unwrap()
        .contains("at least one non-empty matcher"));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = get_json(
        &limited,
        &format!(
            "/prometheus/api/v1/query?query=%7Bjob%3D%22api%22%7D&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum result-point limit of 1"));

    let catalog_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_catalog_series: 3,
            ..PromQueryLimits::default()
        },
    );
    let rejected = get_json(
        &catalog_limited,
        &format!(
            "/prometheus/api/v1/query?query=%7Bjob%3D%22api%22%7D&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    let catalog_message = rejected.1["error"].as_str().unwrap();
    assert!(
        catalog_message.contains("catalog work point limit"),
        "{catalog_message}"
    );
    assert!(
        catalog_message.contains("TIMELESS_METRICS_PROMQL_MAX_CATALOG_SERIES"),
        "catalog rejection must name the setting to raise: {catalog_message}"
    );

    drop(catalog_limited);
    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=%7Bjob%3D%22api%22%7D&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(recovered.1, instant.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_three_promql_metric_name_matchers_prune_before_reads_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_three_name_matchers.db");
    let base = 1_700_200_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"name_alpha\",\"job\":\"api\"}},\"values\":[1.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"name_beta\",\"job\":\"api\"}},\"values\":[2.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"name_gamma\",\"job\":\"db\"}},\"values\":[3.0],\"timestamps\":[{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"other_delta\",\"job\":\"api\"}},\"values\":[4.0],\"timestamps\":[{}]}}"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let regex = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=%7B__name__%3D~%22name_.%2A%22%2Cjob%3D%22api%22%7D&time={base}"
        ),
    )
    .await;
    assert_eq!(regex.0, StatusCode::OK);
    assert_eq!(
        regex.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "name_alpha", "job": "api"}, "value": [base, "1"]},
            {"metric": {"__name__": "name_beta", "job": "api"}, "value": [base, "2"]}
        ])
    );

    let negative = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=%7B__name__%21%3D%22name_beta%22%2Cjob%3D%22api%22%7D&time={base}"
        ),
    )
    .await;
    assert_eq!(negative.0, StatusCode::OK);
    assert_eq!(
        negative.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "name_alpha", "job": "api"}, "value": [base, "1"]},
            {"metric": {"__name__": "other_delta", "job": "api"}, "value": [base, "4"]}
        ])
    );

    let duplicate = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=%7B__name__%3D~%22name_.%2A%22%2C__name__%21~%22name_beta%22%2Cjob%3D%22api%22%7D&time={base}"
        ),
    )
    .await;
    assert_eq!(duplicate.0, StatusCode::OK);
    assert_eq!(
        duplicate.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "name_alpha", "job": "api"}, "value": [base, "1"]}
        ])
    );

    let all_names = get_json(
        &app,
        &format!("/prometheus/api/v1/query?query=%7B__name__%21%3D%22%22%7D&time={base}"),
    )
    .await;
    assert_eq!(all_names.0, StatusCode::OK);
    assert_eq!(all_names.1["data"]["result"].as_array().unwrap().len(), 4);

    let matches_empty = get_json(
        &app,
        &format!("/prometheus/api/v1/query?query=%7B__name__%21%3D%22missing%22%7D&time={base}"),
    )
    .await;
    assert_eq!(matches_empty.0, StatusCode::BAD_REQUEST);
    assert!(matches_empty.1["error"]
        .as_str()
        .unwrap()
        .contains("at least one non-empty matcher"));

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=%7B__name__%3D~%22name_.%2A%22%2Cjob%3D%22api%22%7D&time={base}"
        ),
    )
    .await;
    assert_eq!(recovered.1, regex.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_three_promql_temporal_modifiers_preserve_selection_and_output_time() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_three_temporal.db");
    let base = 1_700_300_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"temporal_metric\",\"host\":\"a\"}},",
            "\"values\":[1,2,3,4,5,6,7],\"timestamps\":[{},{},{},{},{},{},{}]}}"
        ),
        (base - 30) * 1_000,
        (base - 20) * 1_000,
        (base - 10) * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let positive = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=temporal_metric%20offset%2020s&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(positive.0, StatusCode::OK);
    assert_eq!(
        positive.1["data"]["result"][0]["value"],
        serde_json::json!([base + 30, "5"])
    );

    let negative = get_json(
        &app,
        &format!("/prometheus/api/v1/query?query=temporal_metric%20offset%20-20s&time={base}"),
    )
    .await;
    assert_eq!(negative.0, StatusCode::OK);
    assert_eq!(
        negative.1["data"]["result"][0]["value"],
        serde_json::json!([base, "6"])
    );

    let at_timestamp = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=temporal_metric%20%40%20{}&time={}",
            base + 10,
            base + 30
        ),
    )
    .await;
    assert_eq!(at_timestamp.0, StatusCode::OK);
    assert_eq!(
        at_timestamp.1["data"]["result"][0]["value"],
        serde_json::json!([base + 30, "5"])
    );

    let offset_then_at = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=temporal_metric%20offset%2010s%20%40%20{}&time={}",
            base + 20,
            base + 30
        ),
    )
    .await;
    assert_eq!(offset_then_at.0, StatusCode::OK);
    assert_eq!(
        offset_then_at.1["data"]["result"][0]["value"],
        serde_json::json!([base + 30, "5"])
    );

    let positive_range = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=temporal_metric%20offset%2010s&start={base}&end={}&step=10",
            base + 30
        ),
    )
    .await;
    assert_eq!(positive_range.0, StatusCode::OK);
    assert_eq!(
        positive_range.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "3"],
            [base + 10, "4"],
            [base + 20, "5"],
            [base + 30, "6"]
        ])
    );

    for (modifier, value) in [("start%28%29", "4"), ("end%28%29", "7")] {
        let fixed = get_json(
            &app,
            &format!(
                "/prometheus/api/v1/query_range?query=temporal_metric%20%40%20{modifier}&start={base}&end={}&step=10",
                base + 30
            ),
        )
        .await;
        assert_eq!(fixed.0, StatusCode::OK);
        assert_eq!(
            fixed.1["data"]["result"][0]["values"],
            serde_json::json!([
                [base, value],
                [base + 10, value],
                [base + 20, value],
                [base + 30, value]
            ])
        );
    }

    let range_root = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=temporal_metric%5B20s%5D%20%40%20{}&time={}",
            base + 10,
            base + 30
        ),
    )
    .await;
    assert_eq!(range_root.0, StatusCode::OK);
    assert_eq!(
        range_root.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "4"], [base + 10, "5"]])
    );

    let fixed_average = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=avg_over_time%28temporal_metric%5B20s%5D%20%40%20end%28%29%20offset%2010s%29&start={base}&end={}&step=10",
            base + 30
        ),
    )
    .await;
    assert_eq!(fixed_average.0, StatusCode::OK);
    assert_eq!(
        fixed_average.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "5.5"],
            [base + 10, "5.5"],
            [base + 20, "5.5"],
            [base + 30, "5.5"]
        ])
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=temporal_metric%20offset%2020s&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(recovered.1, positive.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_three_promql_subqueries_align_bound_cancel_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_three_subqueries.db");
    // A minute-aligned base makes the pinned 15-second default-resolution
    // expectations readable without weakening global-alignment coverage.
    let base = 1_700_300_040_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        2,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"subquery_metric\",\"host\":\"a\"}},",
            "\"values\":[1,2,3,4,5,6,7],\"timestamps\":[{},{},{},{},{},{},{}]}}"
        ),
        (base - 30) * 1_000,
        (base - 20) * 1_000,
        (base - 10) * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let aligned = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=subquery_metric%5B30s%3A10s%5D&time={}",
            base + 25
        ),
    )
    .await;
    assert_eq!(aligned.0, StatusCode::OK, "{}", aligned.1);
    assert_eq!(aligned.1["data"]["resultType"], "matrix");
    assert_eq!(
        aligned.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "4"], [base + 10, "5"], [base + 20, "6"]])
    );

    let default_resolution = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=subquery_metric%5B30s%3A%5D&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(
        default_resolution.0,
        StatusCode::OK,
        "{}",
        default_resolution.1
    );
    assert_eq!(
        default_resolution.1["data"]["result"][0]["values"],
        serde_json::json!([[base + 15, "5"], [base + 30, "7"]])
    );

    let offset = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=subquery_metric%5B20s%3A10s%5D%20offset%2010s&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(
        offset.1["data"]["result"][0]["values"],
        serde_json::json!([[base + 10, "5"], [base + 20, "6"]])
    );

    let fixed = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=subquery_metric%5B20s%3A10s%5D%20%40%20{}&time={}",
            base + 20,
            base + 30
        ),
    )
    .await;
    assert_eq!(fixed.0, StatusCode::OK, "{}", fixed.1);
    assert_eq!(fixed.1["data"]["result"], offset.1["data"]["result"]);

    let average = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28subquery_metric%5B20s%3A10s%5D%29&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(average.0, StatusCode::OK, "{}", average.1);
    assert_eq!(
        average.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a"},
            "value": [base + 30, "6.5"]
        }])
    );

    let average_range = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=avg_over_time%28subquery_metric%5B20s%3A10s%5D%29&start={base}&end={}&step=10",
            base + 30
        ),
    )
    .await;
    assert_eq!(average_range.0, StatusCode::OK, "{}", average_range.1);
    assert_eq!(
        average_range.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "3.5"],
            [base + 10, "4.5"],
            [base + 20, "5.5"],
            [base + 30, "6.5"]
        ])
    );

    for (anchor, value) in [("start%28%29", "3.5"), ("end%28%29", "6.5")] {
        let fixed_range = get_json(
            &app,
            &format!(
                "/prometheus/api/v1/query_range?query=avg_over_time%28subquery_metric%5B20s%3A10s%5D%20%40%20{anchor}%29&start={base}&end={}&step=10",
                base + 30
            ),
        )
        .await;
        assert_eq!(fixed_range.0, StatusCode::OK, "{}", fixed_range.1);
        assert_eq!(
            fixed_range.1["data"]["result"][0]["values"],
            serde_json::json!([
                [base, value],
                [base + 10, value],
                [base + 20, value],
                [base + 30, value]
            ])
        );
    }

    let nested_root = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28subquery_metric%5B20s%3A10s%5D%29%5B20s%3A10s%5D&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(nested_root.0, StatusCode::OK, "{}", nested_root.1);
    assert_eq!(
        nested_root.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a"},
            "values": [[base + 20, "5.5"], [base + 30, "6.5"]]
        }])
    );

    let nested_average = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28avg_over_time%28subquery_metric%5B20s%3A10s%5D%29%5B20s%3A10s%5D%29&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(nested_average.0, StatusCode::OK, "{}", nested_average.1);
    assert_eq!(nested_average.1["data"]["result"][0]["value"][1], "6");
    let query_stats = storage.stats().await.unwrap();
    assert!(
        query_stats.api_promql_intermediate_points > 0,
        "subquery intermediate accounting stayed zero: {query_stats:?}"
    );

    let range_root = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=subquery_metric%5B20s%3A10s%5D&start={base}&end={}&step=10",
            base + 30
        ),
    )
    .await;
    assert_eq!(range_root.0, StatusCode::BAD_REQUEST);
    assert_eq!(range_root.1["errorType"], "bad_data");
    assert!(range_root.1["error"]
        .as_str()
        .unwrap()
        .contains("range vector"));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = get_json(
        &limited,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28subquery_metric%5B30s%3A10s%5D%29&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 2 points"));

    let nested_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 7,
            ..PromQueryLimits::default()
        },
    );
    let nested_rejected = get_json(
        &nested_limited,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28avg_over_time%28subquery_metric%5B40s%3A10s%5D%29%5B40s%3A10s%5D%29&time={}",
            base + 30
        ),
    )
    .await;
    assert_eq!(nested_rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        nested_rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("maximum intermediate-work limit of 7 points"),
        "{}",
        nested_rejected.1
    );

    drop(nested_limited);
    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=subquery_metric%5B30s%3A10s%5D&time={}",
            base + 25
        ),
    )
    .await;
    assert_eq!(recovered.1, aligned.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_promql_unary_minus_preserves_types_labels_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_unary.db");
    let base = 1_700_400_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        "{{\"metric\":{{\"__name__\":\"unary_metric\",\"host\":\"a\"}},\"values\":[1,-2],\"timestamps\":[{},{}]}}\n",
        base * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let instant = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=-unary_metric&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(instant.0, StatusCode::OK, "{}", instant.1);
    assert_eq!(instant.1["data"]["resultType"], "vector");
    assert_eq!(
        instant.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a"},
            "value": [base + 10, "2"]
        }])
    );

    let range = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query_range?query=-unary_metric&start={base}&end={}&step=10",
            base + 10
        ),
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "-1"], [base + 10, "2"]])
    );

    let nested = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=-avg_over_time%28unary_metric%5B20s%5D%29&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"][0]["metric"],
        serde_json::json!({"host": "a"})
    );
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0.5");

    let inside_subquery = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=avg_over_time%28%28-unary_metric%29%5B20s%3A10s%5D%29&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(inside_subquery.0, StatusCode::OK, "{}", inside_subquery.1);
    assert_eq!(
        inside_subquery.1["data"]["result"][0]["metric"],
        serde_json::json!({"host": "a"})
    );
    assert_eq!(inside_subquery.1["data"]["result"][0]["value"][1], "0.5");

    let double = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=-%28-unary_metric%29&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(double.0, StatusCode::OK, "{}", double.1);
    assert_eq!(double.1["data"]["result"][0]["value"][1], "-2");

    for (query, expected) in [
        ("-%281%29", "-1"),
        ("-%28NaN%29", "NaN"),
        ("-%28Inf%29", "-Inf"),
        ("-%28-Inf%29", "+Inf"),
    ] {
        let scalar = get_json(
            &app,
            &format!("/prometheus/api/v1/query?query={query}&time={base}"),
        )
        .await;
        assert_eq!(scalar.0, StatusCode::OK, "{query}: {}", scalar.1);
        assert_eq!(scalar.1["data"]["resultType"], "scalar");
        assert_eq!(scalar.1["data"]["result"][1], expected);
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = get_json(
        &limited,
        "/prometheus/api/v1/query_range?query=-%281%29&start=0&end=1&step=1",
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 1 points"));

    for (query, error) in [
        (
            "-%28%22text%22%29",
            "unary expression only allowed on expressions of type scalar or vector",
        ),
        (
            "-%28unary_metric%5B20s%5D%29",
            "unary expression only allowed on expressions of type scalar or vector",
        ),
    ] {
        let rejected_type = get_json(
            &app,
            &format!("/prometheus/api/v1/query?query={query}&time={base}"),
        )
        .await;
        assert_eq!(
            rejected_type.0,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            rejected_type.1
        );
        assert!(
            rejected_type.1["error"].as_str().unwrap().contains(error),
            "{query}: {}",
            rejected_type.1
        );
    }

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=-unary_metric&time={}",
            base + 10
        ),
    )
    .await;
    assert_eq!(recovered.1, instant.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_promql_arithmetic_and_one_to_one_match_oracle_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_arithmetic.db");
    let base = 1_700_410_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut victoria = String::new();
    for (metric, host, zone, first, second) in [
        ("arithmetic_lhs", "a", "east", 8.0, 10.0),
        ("arithmetic_lhs", "b", "west", 10.0, 12.0),
        ("arithmetic_lhs", "c", "north", 12.0, 14.0),
        ("arithmetic_rhs", "a", "east", 2.0, 4.0),
        ("arithmetic_rhs", "b", "west", 5.0, 7.0),
        ("arithmetic_rhs", "d", "south", 4.0, 6.0),
        ("arithmetic_rhs_duplicate", "a", "east", 3.0, 5.0),
    ] {
        use std::fmt::Write;
        writeln!(
            victoria,
            "{{\"metric\":{{\"__name__\":\"{metric}\",\"host\":\"{host}\",\"zone\":\"{zone}\"}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}",
            base * 1_000,
            (base + 10) * 1_000,
        )
        .unwrap();
    }
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (query, expected) in [
        ("1 + 2 * 3", "7"),
        ("5 - 8", "-3"),
        ("3 * 4", "12"),
        ("5 / 2", "2.5"),
        ("5 % 2", "1"),
        ("2 ^ 3", "8"),
        ("1 / 0", "+Inf"),
        ("0 / 0", "NaN"),
        ("5 % 0", "NaN"),
        ("(-1) ^ 0.5", "NaN"),
    ] {
        let scalar = prom_query(&app, query, base).await;
        assert_eq!(scalar.0, StatusCode::OK, "{query}: {}", scalar.1);
        assert_eq!(scalar.1["data"]["resultType"], "scalar", "{query}");
        assert_eq!(scalar.1["data"]["result"][1], expected, "{query}");
    }

    for (operator, expected) in [
        ("+", "14"),
        ("-", "6"),
        ("*", "40"),
        ("/", "2.5"),
        ("%", "2"),
        ("^", "10000"),
    ] {
        let query = format!("arithmetic_lhs{{host=\"a\"}} {operator} arithmetic_rhs{{host=\"a\"}}");
        let result = prom_query(&app, &query, base + 10).await;
        assert_eq!(result.0, StatusCode::OK, "{query}: {}", result.1);
        assert_eq!(
            result.1["data"]["result"],
            serde_json::json!([{
                "metric": {"host": "a", "zone": "east"},
                "value": [base + 10, expected]
            }]),
            "{query}"
        );
    }

    let scalar_left = prom_query(&app, "20 - arithmetic_lhs{host=\"a\"}", base + 10).await;
    assert_eq!(scalar_left.0, StatusCode::OK, "{}", scalar_left.1);
    assert_eq!(scalar_left.1["data"]["result"][0]["value"][1], "10");
    assert_eq!(
        scalar_left.1["data"]["result"][0]["metric"],
        serde_json::json!({"host": "a", "zone": "east"})
    );

    let divide_zero = prom_query(&app, "arithmetic_lhs{host=\"a\"} / 0", base + 10).await;
    assert_eq!(divide_zero.0, StatusCode::OK, "{}", divide_zero.1);
    assert_eq!(divide_zero.1["data"]["result"][0]["value"][1], "+Inf");

    let matched = prom_query(&app, "arithmetic_lhs + arithmetic_rhs", base + 10).await;
    assert_eq!(matched.0, StatusCode::OK, "{}", matched.1);
    assert_eq!(
        matched.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "zone": "east"}, "value": [base + 10, "14"]},
            {"metric": {"host": "b", "zone": "west"}, "value": [base + 10, "19"]}
        ])
    );

    let range =
        prom_query_range(&app, "arithmetic_lhs + arithmetic_rhs", base, base + 10, 10).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "zone": "east"}, "values": [[base, "10"], [base + 10, "14"]]},
            {"metric": {"host": "b", "zone": "west"}, "values": [[base, "15"], [base + 10, "19"]]}
        ])
    );

    let duplicate = prom_query(
        &app,
        "arithmetic_lhs + {__name__=~\"arithmetic_rhs(_duplicate)?\"}",
        base + 10,
    )
    .await;
    assert_eq!(
        duplicate.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        duplicate.1
    );
    assert_eq!(duplicate.1["errorType"], "execution");
    assert!(duplicate.1["error"]
        .as_str()
        .unwrap()
        .contains("many-to-many matching not allowed"));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 3,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "arithmetic_lhs{host=\"a\"} + arithmetic_rhs{host=\"a\"}",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 3 points"));

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = prom_query(&reopened_app, "arithmetic_lhs + arithmetic_rhs", base + 10).await;
    assert_eq!(recovered.1, matched.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_promql_comparisons_filter_bool_bound_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_comparisons.db");
    let base = 1_700_420_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        concat!(
            "{{\"metric\":{{\"__name__\":\"comparison_lhs\",\"host\":\"a\",\"zone\":\"east\"}},\"values\":[1,3],\"timestamps\":[{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"comparison_lhs\",\"host\":\"b\",\"zone\":\"west\"}},\"values\":[4,2],\"timestamps\":[{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"comparison_rhs\",\"host\":\"a\",\"zone\":\"east\"}},\"values\":[2,3],\"timestamps\":[{},{}]}}\n",
            "{{\"metric\":{{\"__name__\":\"comparison_rhs\",\"host\":\"b\",\"zone\":\"west\"}},\"values\":[3,5],\"timestamps\":[{},{}]}}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (query, expected) in [
        ("1 < bool 2", "1"),
        ("2 < bool 1", "0"),
        ("NaN != bool NaN", "1"),
        ("Inf >= bool Inf", "1"),
    ] {
        let scalar = prom_query(&app, query, base).await;
        assert_eq!(scalar.0, StatusCode::OK, "{query}: {}", scalar.1);
        assert_eq!(scalar.1["data"]["resultType"], "scalar");
        assert_eq!(scalar.1["data"]["result"][1], expected, "{query}");
    }

    let scalar_without_bool = prom_query(&app, "1 < 2", base).await;
    assert_eq!(scalar_without_bool.0, StatusCode::BAD_REQUEST);
    assert_eq!(scalar_without_bool.1["errorType"], "bad_data");

    let filtered = prom_query(&app, "comparison_lhs{host=\"a\"} == 3", base + 10).await;
    assert_eq!(filtered.0, StatusCode::OK, "{}", filtered.1);
    assert_eq!(
        filtered.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "comparison_lhs", "host": "a", "zone": "east"},
            "value": [base + 10, "3"]
        }])
    );

    for operator in ["!=", ">", ">="] {
        let query = format!("comparison_lhs{{host=\"a\"}} {operator} 2");
        let result = prom_query(&app, &query, base + 10).await;
        assert_eq!(result.0, StatusCode::OK, "{query}: {}", result.1);
        assert_eq!(result.1["data"]["result"][0]["value"][1], "3");
        assert_eq!(
            result.1["data"]["result"][0]["metric"]["__name__"],
            "comparison_lhs"
        );
    }
    for operator in ["<", "<="] {
        let query = format!("comparison_lhs{{host=\"a\"}} {operator} 2");
        let result = prom_query(&app, &query, base + 10).await;
        assert_eq!(result.0, StatusCode::OK, "{query}: {}", result.1);
        assert_eq!(result.1["data"]["result"], serde_json::json!([]));
    }

    let bool_false = prom_query(&app, "comparison_lhs{host=\"a\"} < bool 3", base + 10).await;
    assert_eq!(bool_false.0, StatusCode::OK, "{}", bool_false.1);
    assert_eq!(
        bool_false.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a", "zone": "east"},
            "value": [base + 10, "0"]
        }])
    );

    let scalar_left = prom_query(&app, "3 <= comparison_lhs{host=\"a\"}", base + 10).await;
    assert_eq!(scalar_left.0, StatusCode::OK, "{}", scalar_left.1);
    assert_eq!(scalar_left.1["data"]["result"][0]["value"][1], "3");
    assert_eq!(
        scalar_left.1["data"]["result"][0]["metric"]["__name__"],
        "comparison_lhs"
    );

    let vector_filter = prom_query(&app, "comparison_lhs == comparison_rhs", base + 10).await;
    assert_eq!(vector_filter.0, StatusCode::OK, "{}", vector_filter.1);
    assert_eq!(
        vector_filter.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "comparison_lhs", "host": "a", "zone": "east"},
            "value": [base + 10, "3"]
        }])
    );

    let vector_bool = prom_query(&app, "comparison_lhs > bool comparison_rhs", base + 10).await;
    assert_eq!(vector_bool.0, StatusCode::OK, "{}", vector_bool.1);
    assert_eq!(
        vector_bool.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "zone": "east"}, "value": [base + 10, "0"]},
            {"metric": {"host": "b", "zone": "west"}, "value": [base + 10, "0"]}
        ])
    );

    let sparse = prom_query_range(&app, "comparison_lhs > 2", base, base + 10, 10).await;
    assert_eq!(sparse.0, StatusCode::OK, "{}", sparse.1);
    assert_eq!(
        sparse.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "comparison_lhs", "host": "a", "zone": "east"}, "values": [[base + 10, "3"]]},
            {"metric": {"__name__": "comparison_lhs", "host": "b", "zone": "west"}, "values": [[base, "4"]]}
        ])
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 3,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "comparison_lhs{host=\"a\"} == comparison_rhs{host=\"a\"}",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 3 points"));

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = prom_query(&reopened_app, "comparison_lhs == comparison_rhs", base + 10).await;
    assert_eq!(recovered.1, vector_filter.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_promql_set_operators_are_many_to_many_stepwise_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_set_operators.db");
    let base = 1_700_430_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut victoria = String::new();
    for (metric, host, zone, first, second) in [
        ("set_lhs", "a", "east", 1.0, 10.0),
        ("set_lhs", "b", "west", 2.0, 20.0),
        ("set_lhs", "c", "north", 3.0, 30.0),
        ("set_lhs_alt", "a", "east", 100.0, 110.0),
        ("set_rhs", "a", "east", 4.0, 40.0),
        ("set_rhs", "b", "west", 5.0, 50.0),
        ("set_rhs_alt", "a", "east", 400.0, 410.0),
    ] {
        use std::fmt::Write;
        writeln!(
            victoria,
            "{{\"metric\":{{\"__name__\":\"{metric}\",\"host\":\"{host}\",\"zone\":\"{zone}\"}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}",
            base * 1_000,
            (base + 10) * 1_000,
        )
        .unwrap();
    }
    use std::fmt::Write;
    writeln!(
        victoria,
        "{{\"metric\":{{\"__name__\":\"set_rhs\",\"host\":\"d\",\"zone\":\"south\"}},\"values\":[60],\"timestamps\":[{}]}}",
        (base + 10) * 1_000,
    )
    .unwrap();
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let and = prom_query(&app, "set_lhs and set_rhs", base + 10).await;
    assert_eq!(and.0, StatusCode::OK, "{}", and.1);
    assert_eq!(
        and.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "set_lhs", "host": "a", "zone": "east"}, "value": [base + 10, "10"]},
            {"metric": {"__name__": "set_lhs", "host": "b", "zone": "west"}, "value": [base + 10, "20"]}
        ])
    );

    let unless = prom_query(&app, "set_lhs unless set_rhs", base + 10).await;
    assert_eq!(unless.0, StatusCode::OK, "{}", unless.1);
    assert_eq!(
        unless.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "set_lhs", "host": "c", "zone": "north"},
            "value": [base + 10, "30"]
        }])
    );

    let or = prom_query(&app, "set_lhs or set_rhs", base + 10).await;
    assert_eq!(or.0, StatusCode::OK, "{}", or.1);
    assert_eq!(
        or.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "set_lhs", "host": "a", "zone": "east"}, "value": [base + 10, "10"]},
            {"metric": {"__name__": "set_lhs", "host": "b", "zone": "west"}, "value": [base + 10, "20"]},
            {"metric": {"__name__": "set_lhs", "host": "c", "zone": "north"}, "value": [base + 10, "30"]},
            {"metric": {"__name__": "set_rhs", "host": "d", "zone": "south"}, "value": [base + 10, "60"]}
        ])
    );

    let many = prom_query(
        &app,
        "{__name__=~\"set_lhs(_alt)?\"} and {__name__=~\"set_rhs(_alt)?\"}",
        base + 10,
    )
    .await;
    assert_eq!(many.0, StatusCode::OK, "{}", many.1);
    assert_eq!(many.1["data"]["result"].as_array().unwrap().len(), 3);
    assert_eq!(
        many.1["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .map(|sample| sample["metric"]["__name__"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["set_lhs", "set_lhs", "set_lhs_alt"]
    );

    let range = prom_query_range(&app, "set_lhs or set_rhs", base, base + 10, 10).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    let rhs_d = range.1["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|series| series["metric"]["host"] == "d")
        .unwrap();
    assert_eq!(rhs_d["metric"]["__name__"], "set_rhs");
    assert_eq!(rhs_d["values"], serde_json::json!([[base + 10, "60"]]));

    let invalid = prom_query(&app, "1 and set_lhs", base).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 3,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "set_lhs{host=\"a\"} and set_rhs{host=\"a\"}",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 3 points"));

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = prom_query(&reopened_app, "set_lhs or set_rhs", base + 10).await;
    assert_eq!(recovered.1, or.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_promql_on_ignoring_match_labels_names_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_on_ignoring.db");
    let base = 1_700_440_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut victoria = String::new();
    for (metric, zone, first, second) in [
        ("match_lhs", "east", 8.0, 18.0),
        ("match_rhs", "west", 2.0, 12.0),
        ("match_rhs_duplicate", "north", 3.0, 13.0),
    ] {
        use std::fmt::Write;
        writeln!(
            victoria,
            "{{\"metric\":{{\"__name__\":\"{metric}\",\"host\":\"a\",\"shared\":\"x\",\"zone\":\"{zone}\"}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}",
            base * 1_000,
            (base + 10) * 1_000,
        )
        .unwrap();
    }
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let on = prom_query(&app, "match_lhs + on(host) match_rhs", base + 10).await;
    assert_eq!(on.0, StatusCode::OK, "{}", on.1);
    assert_eq!(
        on.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a"},
            "value": [base + 10, "30"]
        }])
    );

    let ignoring = prom_query(&app, "match_lhs + ignoring(zone) match_rhs", base + 10).await;
    assert_eq!(ignoring.0, StatusCode::OK, "{}", ignoring.1);
    assert_eq!(
        ignoring.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a", "shared": "x"},
            "value": [base + 10, "30"]
        }])
    );

    let comparison = prom_query(&app, "match_lhs == on(host) match_lhs", base + 10).await;
    assert_eq!(comparison.0, StatusCode::OK, "{}", comparison.1);
    assert_eq!(
        comparison.1["data"]["result"][0]["metric"],
        serde_json::json!({"host": "a"})
    );

    let set = prom_query(&app, "match_lhs and on(host) match_rhs", base + 10).await;
    assert_eq!(set.0, StatusCode::OK, "{}", set.1);
    assert_eq!(
        set.1["data"]["result"][0]["metric"],
        serde_json::json!({
            "__name__": "match_lhs", "host": "a", "shared": "x", "zone": "east"
        })
    );

    for query in [
        "match_lhs + on(missing) match_rhs",
        "match_lhs + on() match_rhs",
    ] {
        let empty_key = prom_query(&app, query, base + 10).await;
        assert_eq!(empty_key.0, StatusCode::OK, "{}", empty_key.1);
        assert_eq!(
            empty_key.1["data"]["result"][0]["metric"],
            serde_json::json!({})
        );
        assert_eq!(empty_key.1["data"]["result"][0]["value"][1], "30");
    }

    let duplicate = prom_query(
        &app,
        "match_lhs + on(host) {__name__=~\"match_rhs(_duplicate)?\"}",
        base + 10,
    )
    .await;
    assert_eq!(duplicate.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(duplicate.1["errorType"], "execution");
    assert!(duplicate.1["error"]
        .as_str()
        .unwrap()
        .contains("many-to-many matching not allowed"));

    let range = prom_query_range(
        &app,
        "match_lhs + ignoring(zone) match_rhs",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0],
        serde_json::json!({
            "metric": {"host": "a", "shared": "x"},
            "values": [[base, "10"], [base + 10, "30"]]
        })
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 3,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "match_lhs + on(host) match_rhs",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 3 points"));

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = prom_query(
        &reopened_app,
        "match_lhs + ignoring(zone) match_rhs",
        base + 10,
    )
    .await;
    assert_eq!(recovered.1, ignoring.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_promql_group_matching_direction_labels_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_group_matching.db");
    let base = 1_700_450_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut victoria = String::new();
    for (metric, labels, first, second) in [
        (
            "group_many_lhs",
            "\"host\":\"a\",\"owner\":\"old\",\"pod\":\"p1\",\"zone\":\"east\"",
            8.0,
            18.0,
        ),
        (
            "group_many_lhs",
            "\"host\":\"a\",\"owner\":\"old\",\"pod\":\"p2\",\"zone\":\"west\"",
            9.0,
            19.0,
        ),
        (
            "group_collision_many",
            "\"host\":\"a\",\"team\":\"red\"",
            4.0,
            14.0,
        ),
        (
            "group_collision_many",
            "\"host\":\"a\",\"team\":\"blue\"",
            5.0,
            15.0,
        ),
        (
            "group_one_rhs",
            "\"host\":\"a\",\"team\":\"core\"",
            2.0,
            12.0,
        ),
        (
            "group_one_rhs_duplicate",
            "\"host\":\"a\",\"team\":\"ops\"",
            3.0,
            13.0,
        ),
        (
            "group_one_lhs",
            "\"host\":\"a\",\"team\":\"core\"",
            8.0,
            18.0,
        ),
        (
            "group_one_lhs_duplicate",
            "\"host\":\"a\",\"team\":\"ops\"",
            9.0,
            19.0,
        ),
        (
            "group_many_rhs",
            "\"host\":\"a\",\"pod\":\"p1\",\"zone\":\"east\"",
            2.0,
            12.0,
        ),
        (
            "group_many_rhs",
            "\"host\":\"a\",\"pod\":\"p2\",\"zone\":\"west\"",
            3.0,
            13.0,
        ),
    ] {
        use std::fmt::Write;
        writeln!(
            victoria,
            "{{\"metric\":{{\"__name__\":\"{metric}\",{labels}}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}",
            base * 1_000,
            (base + 10) * 1_000,
        )
        .unwrap();
    }
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let group_left = prom_query(
        &app,
        "group_many_lhs + on(host) group_left(team) group_one_rhs",
        base + 10,
    )
    .await;
    assert_eq!(group_left.0, StatusCode::OK, "{}", group_left.1);
    assert_eq!(
        group_left.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "owner": "old", "pod": "p1", "team": "core", "zone": "east"}, "value": [base + 10, "30"]},
            {"metric": {"host": "a", "owner": "old", "pod": "p2", "team": "core", "zone": "west"}, "value": [base + 10, "31"]}
        ])
    );

    let missing_include = prom_query(
        &app,
        "group_many_lhs + on(host) group_left(owner) group_one_rhs",
        base + 10,
    )
    .await;
    assert_eq!(missing_include.0, StatusCode::OK, "{}", missing_include.1);
    for sample in missing_include.1["data"]["result"].as_array().unwrap() {
        assert!(sample["metric"].get("owner").is_none(), "{sample}");
    }

    let group_right = prom_query(
        &app,
        "group_one_lhs - on(host) group_right(team) group_many_rhs",
        base + 10,
    )
    .await;
    assert_eq!(group_right.0, StatusCode::OK, "{}", group_right.1);
    assert_eq!(
        group_right.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "pod": "p1", "team": "core", "zone": "east"}, "value": [base + 10, "6"]},
            {"metric": {"host": "a", "pod": "p2", "team": "core", "zone": "west"}, "value": [base + 10, "5"]}
        ])
    );

    let comparison = prom_query(
        &app,
        "group_one_lhs > on(host) group_right(team) group_many_rhs",
        base + 10,
    )
    .await;
    assert_eq!(comparison.0, StatusCode::OK, "{}", comparison.1);
    for sample in comparison.1["data"]["result"].as_array().unwrap() {
        assert_eq!(sample["metric"]["__name__"], "group_many_rhs");
        assert_eq!(sample["metric"]["team"], "core");
        assert_eq!(sample["value"][1], "18");
    }

    for query in [
        "group_many_lhs + on(host) group_left(team) {__name__=~\"group_one_rhs(_duplicate)?\"}",
        "{__name__=~\"group_one_lhs(_duplicate)?\"} - on(host) group_right(team) group_many_rhs",
    ] {
        let duplicate = prom_query(&app, query, base + 10).await;
        assert_eq!(duplicate.0, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(duplicate.1["errorType"], "execution");
        assert!(duplicate.1["error"]
            .as_str()
            .unwrap()
            .contains("many-to-many matching not allowed"));
    }

    let collision = prom_query(
        &app,
        "group_collision_many + on(host) group_left(team) group_one_rhs",
        base + 10,
    )
    .await;
    assert_eq!(collision.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(collision.1["errorType"], "execution");
    assert!(collision.1["error"]
        .as_str()
        .unwrap()
        .contains("grouping labels must ensure unique matches"));

    let range = prom_query_range(
        &app,
        "group_many_lhs + on(host) group_left(team) group_one_rhs",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "10"], [base + 10, "30"]])
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "group_many_lhs + on(host) group_left(team) group_one_rhs",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(rejected.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 5 points"));

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = prom_query(
        &reopened_app,
        "group_one_lhs - on(host) group_right(team) group_many_rhs",
        base + 10,
    )
    .await;
    assert_eq!(recovered.1, group_right.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_sum_groups_labels_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_sum.db");
    let base = 1_700_500_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = [
        ("a", "east", 1.0, 3.0),
        ("b", "east", 2.0, 4.0),
        ("c", "west", 5.0, 6.0),
    ]
    .into_iter()
    .map(|(host, region, first, second)| {
        format!(
            "{{\"metric\":{{\"__name__\":\"aggregate_metric\",\"host\":\"{host}\",\"region\":\"{region}\"}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}\n",
            base * 1_000,
            (base + 10) * 1_000,
        )
    })
    .collect::<String>();
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    let ieee = format!(
        concat!(
            "aggregate_ieee{{case=\"nan\",host=\"a\"}} NaN {}\n",
            "aggregate_ieee{{case=\"nan\",host=\"b\"}} 1 {}\n",
            "aggregate_ieee{{case=\"positive\",host=\"a\"}} +Inf {}\n",
            "aggregate_ieee{{case=\"positive\",host=\"b\"}} 1 {}\n",
            "aggregate_ieee{{case=\"mixed\",host=\"a\"}} +Inf {}\n",
            "aggregate_ieee{{case=\"mixed\",host=\"b\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", ieee.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let by = prom_query(&app, "sum by (region) (aggregate_metric)", base + 10).await;
    assert_eq!(by.0, StatusCode::OK, "{}", by.1);
    assert_eq!(
        by.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base + 10, "7"]},
            {"metric": {"region": "west"}, "value": [base + 10, "6"]}
        ])
    );

    let without = prom_query(
        &app,
        "sum without (__name__, host) (aggregate_metric)",
        base + 10,
    )
    .await;
    assert_eq!(without.0, StatusCode::OK, "{}", without.1);
    assert_eq!(without.1["data"]["result"], by.1["data"]["result"]);

    let empty = prom_query(&app, "sum(aggregate_metric)", base + 10).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(
        empty.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 10, "13"]}])
    );

    let missing = prom_query(&app, "sum by (missing) (aggregate_metric)", base + 10).await;
    assert_eq!(missing.0, StatusCode::OK, "{}", missing.1);
    assert_eq!(missing.1["data"]["result"], empty.1["data"]["result"]);

    let named = prom_query(&app, "sum by (__name__) (aggregate_metric)", base + 10).await;
    assert_eq!(named.0, StatusCode::OK, "{}", named.1);
    assert_eq!(
        named.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "aggregate_metric"},
            "value": [base + 10, "13"]
        }])
    );

    let ieee = prom_query(&app, "sum by (case) (aggregate_ieee)", base + 10).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "mixed"}, "value": [base + 10, "NaN"]},
            {"metric": {"case": "nan"}, "value": [base + 10, "NaN"]},
            {"metric": {"case": "positive"}, "value": [base + 10, "+Inf"]}
        ])
    );

    let range = prom_query_range(
        &app,
        "sum by (region) (aggregate_metric)",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "values": [[base, "3"], [base + 10, "7"]]},
            {"metric": {"region": "west"}, "values": [[base, "5"], [base + 10, "6"]]}
        ])
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            max_storage_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "sum(aggregate_metric)", base + 10).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("raw batch work point limit 2 exceeded"),
        "{}",
        rejected.1
    );

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let recovered = prom_query(
        &reopened_app,
        "sum by (region) (aggregate_metric)",
        base + 10,
    )
    .await;
    assert_eq!(recovered.1, by.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_avg_is_compensated_grouped_and_reopenable() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_avg.db");
    let base = 1_700_510_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = [
        ("a", "east", 1.0, 3.0),
        ("b", "east", 2.0, 4.0),
        ("c", "west", 5.0, 6.0),
    ]
    .into_iter()
    .map(|(host, region, first, second)| {
        format!(
            "{{\"metric\":{{\"__name__\":\"aggregate_avg\",\"host\":\"{host}\",\"region\":\"{region}\"}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}\n",
            base * 1_000,
            (base + 10) * 1_000,
        )
    })
    .collect::<String>();
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    let edge = format!(
        concat!(
            "aggregate_avg_precision{{host=\"a\"}} 1e16 {}\n",
            "aggregate_avg_precision{{host=\"b\"}} 1 {}\n",
            "aggregate_avg_precision{{host=\"c\"}} -1e16 {}\n",
            "aggregate_avg_overflow{{host=\"a\"}} 1.7976931348623157e308 {}\n",
            "aggregate_avg_overflow{{host=\"b\"}} 1.7976931348623157e308 {}\n",
            "aggregate_avg_ieee{{case=\"nan\",host=\"a\"}} NaN {}\n",
            "aggregate_avg_ieee{{case=\"nan\",host=\"b\"}} 1 {}\n",
            "aggregate_avg_ieee{{case=\"positive\",host=\"a\"}} +Inf {}\n",
            "aggregate_avg_ieee{{case=\"positive\",host=\"b\"}} 1 {}\n",
            "aggregate_avg_ieee{{case=\"mixed\",host=\"a\"}} +Inf {}\n",
            "aggregate_avg_ieee{{case=\"mixed\",host=\"b\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", edge.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let grouped = prom_query(&app, "avg by (region) (aggregate_avg)", base + 10).await;
    assert_eq!(grouped.0, StatusCode::OK, "{}", grouped.1);
    assert_eq!(
        grouped.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base + 10, "3.5"]},
            {"metric": {"region": "west"}, "value": [base + 10, "6"]}
        ])
    );
    let all = prom_query(&app, "avg(aggregate_avg)", base + 10).await;
    assert_eq!(all.0, StatusCode::OK, "{}", all.1);
    assert_eq!(all.1["data"]["result"][0]["value"][1], "4.333333333333333");

    let precision = prom_query(&app, "avg(aggregate_avg_precision)", base + 10).await;
    assert_eq!(precision.0, StatusCode::OK, "{}", precision.1);
    assert_eq!(
        precision.1["data"]["result"][0]["value"][1],
        "0.3333333333333333"
    );
    let overflow = prom_query(&app, "avg(aggregate_avg_overflow)", base + 10).await;
    assert_eq!(overflow.0, StatusCode::OK, "{}", overflow.1);
    assert_eq!(
        overflow.1["data"]["result"][0]["value"][1]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap()
            .to_bits(),
        f64::MAX.to_bits()
    );
    let ieee = prom_query(&app, "avg by (case) (aggregate_avg_ieee)", base + 10).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "mixed"}, "value": [base + 10, "NaN"]},
            {"metric": {"case": "nan"}, "value": [base + 10, "NaN"]},
            {"metric": {"case": "positive"}, "value": [base + 10, "+Inf"]}
        ])
    );
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "avg by (region) (aggregate_avg)", base + 10)
            .await
            .1,
        grouped.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_min_max_group_ieee_range_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_min_max.db");
    let base = 1_700_520_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let victoria = [
        ("a", "east", 1.0, 3.0),
        ("b", "east", 2.0, 4.0),
        ("c", "west", 5.0, 6.0),
    ]
    .into_iter()
    .map(|(host, region, first, second)| {
        format!(
            "{{\"metric\":{{\"__name__\":\"aggregate_min_max\",\"host\":\"{host}\",\"region\":\"{region}\"}},\"values\":[{first},{second}],\"timestamps\":[{},{}]}}\n",
            base * 1_000,
            (base + 10) * 1_000,
        )
    })
    .collect::<String>();
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    let ieee = format!(
        concat!(
            "aggregate_min_max_ieee{{case=\"all_nan\",host=\"a\"}} NaN {}\n",
            "aggregate_min_max_ieee{{case=\"all_nan\",host=\"b\"}} NaN {}\n",
            "aggregate_min_max_ieee{{case=\"mixed\",host=\"a\"}} NaN {}\n",
            "aggregate_min_max_ieee{{case=\"mixed\",host=\"b\"}} 2 {}\n",
            "aggregate_min_max_ieee{{case=\"mixed\",host=\"c\"}} 4 {}\n",
            "aggregate_min_max_ieee{{case=\"infinite\",host=\"a\"}} -Inf {}\n",
            "aggregate_min_max_ieee{{case=\"infinite\",host=\"b\"}} +Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", ieee.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let min = prom_query(&app, "min by (region) (aggregate_min_max)", base + 10).await;
    assert_eq!(min.0, StatusCode::OK, "{}", min.1);
    assert_eq!(
        min.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base + 10, "3"]},
            {"metric": {"region": "west"}, "value": [base + 10, "6"]}
        ])
    );
    let max = prom_query(&app, "max by (region) (aggregate_min_max)", base + 10).await;
    assert_eq!(max.0, StatusCode::OK, "{}", max.1);
    assert_eq!(
        max.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base + 10, "4"]},
            {"metric": {"region": "west"}, "value": [base + 10, "6"]}
        ])
    );
    let min_ieee = prom_query(&app, "min by (case) (aggregate_min_max_ieee)", base + 10).await;
    assert_eq!(min_ieee.0, StatusCode::OK, "{}", min_ieee.1);
    assert_eq!(
        min_ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "all_nan"}, "value": [base + 10, "NaN"]},
            {"metric": {"case": "infinite"}, "value": [base + 10, "-Inf"]},
            {"metric": {"case": "mixed"}, "value": [base + 10, "2"]}
        ])
    );
    let max_ieee = prom_query(&app, "max by (case) (aggregate_min_max_ieee)", base + 10).await;
    assert_eq!(max_ieee.0, StatusCode::OK, "{}", max_ieee.1);
    assert_eq!(
        max_ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "all_nan"}, "value": [base + 10, "NaN"]},
            {"metric": {"case": "infinite"}, "value": [base + 10, "+Inf"]},
            {"metric": {"case": "mixed"}, "value": [base + 10, "4"]}
        ])
    );
    let range = prom_query_range(
        &app,
        "min by (region) (aggregate_min_max)",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 10, "3"]])
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "max by (region) (aggregate_min_max)",
            base + 10,
        )
        .await
        .1,
        max.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_count_group_include_all_values_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_count_group.db");
    let base = 1_700_530_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let values = format!(
        concat!(
            "aggregate_count_group{{host=\"a\",region=\"east\"}} NaN {}\n",
            "aggregate_count_group{{host=\"b\",region=\"east\"}} +Inf {}\n",
            "aggregate_count_group{{host=\"c\",region=\"west\"}} -Inf {}\n",
            "aggregate_count_group{{host=\"a\",region=\"east\"}} 1 {}\n",
            "aggregate_count_group{{host=\"b\",region=\"east\"}} 2 {}\n",
            "aggregate_count_group{{host=\"c\",region=\"west\"}} 3 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", values.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let count = prom_query(&app, "count by (region) (aggregate_count_group)", base).await;
    assert_eq!(count.0, StatusCode::OK, "{}", count.1);
    assert_eq!(
        count.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base, "2"]},
            {"metric": {"region": "west"}, "value": [base, "1"]}
        ])
    );
    let group = prom_query(
        &app,
        "group without (__name__, host) (aggregate_count_group)",
        base,
    )
    .await;
    assert_eq!(group.0, StatusCode::OK, "{}", group.1);
    assert_eq!(
        group.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base, "1"]},
            {"metric": {"region": "west"}, "value": [base, "1"]}
        ])
    );
    let empty = prom_query(&app, "count(aggregate_count_group)", base).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(
        empty.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base, "3"]}])
    );
    let range = prom_query_range(
        &app,
        "count by (region) (aggregate_count_group)",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "2"], [base + 10, "2"]])
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "group without (__name__, host) (aggregate_count_group)",
            base,
        )
        .await
        .1,
        group.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_stddev_stdvar_are_population_grouped_and_reopenable() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_stddev_stdvar.db");
    let base = 1_700_540_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let values = format!(
        concat!(
            "aggregate_dispersion{{host=\"a\",region=\"east\"}} 3 {}\n",
            "aggregate_dispersion{{host=\"b\",region=\"east\"}} 4 {}\n",
            "aggregate_dispersion{{host=\"c\",region=\"west\"}} 7 {}\n",
            "aggregate_dispersion{{host=\"n1\",region=\"nan\"}} NaN {}\n",
            "aggregate_dispersion{{host=\"n2\",region=\"nan\"}} 1 {}\n",
            "aggregate_dispersion{{host=\"i1\",region=\"inf\"}} +Inf {}\n",
            "aggregate_dispersion{{host=\"i2\",region=\"inf\"}} +Inf {}\n",
            "aggregate_dispersion{{host=\"a\",region=\"east\"}} 5 {}\n",
            "aggregate_dispersion{{host=\"b\",region=\"east\"}} 9 {}\n",
            "aggregate_dispersion{{host=\"c\",region=\"west\"}} 8 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", values.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let variance = prom_query(&app, "stdvar by (region) (aggregate_dispersion)", base).await;
    assert_eq!(variance.0, StatusCode::OK, "{}", variance.1);
    assert_eq!(
        variance.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base, "0.25"]},
            {"metric": {"region": "inf"}, "value": [base, "NaN"]},
            {"metric": {"region": "nan"}, "value": [base, "NaN"]},
            {"metric": {"region": "west"}, "value": [base, "0"]}
        ])
    );
    let deviation = prom_query(
        &app,
        "stddev without (__name__, host) (aggregate_dispersion)",
        base,
    )
    .await;
    assert_eq!(deviation.0, StatusCode::OK, "{}", deviation.1);
    assert_eq!(
        deviation.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base, "0.5"]},
            {"metric": {"region": "inf"}, "value": [base, "NaN"]},
            {"metric": {"region": "nan"}, "value": [base, "NaN"]},
            {"metric": {"region": "west"}, "value": [base, "0"]}
        ])
    );
    let range = prom_query_range(
        &app,
        "stdvar by (region) (aggregate_dispersion{region=~\"east|west\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "values": [[base, "0.25"], [base + 10, "4"]]},
            {"metric": {"region": "west"}, "values": [[base, "0"], [base + 10, "0"]]}
        ])
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "stddev without (__name__, host) (aggregate_dispersion)",
            base,
        )
        .await
        .1,
        deviation.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_topk_bottomk_rank_per_step_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_topk_bottomk.db");
    let base = 1_700_550_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let values = format!(
        concat!(
            "aggregate_rank{{host=\"a\",region=\"east\"}} 10 {}\n",
            "aggregate_rank{{host=\"b\",region=\"east\"}} 9 {}\n",
            "aggregate_rank{{host=\"c\",region=\"east\"}} NaN {}\n",
            "aggregate_rank{{host=\"d\",region=\"west\"}} 8 {}\n",
            "aggregate_rank{{host=\"e\",region=\"west\"}} 7 {}\n",
            "aggregate_rank{{host=\"a\",region=\"east\"}} 1 {}\n",
            "aggregate_rank{{host=\"b\",region=\"east\"}} 20 {}\n",
            "aggregate_rank{{host=\"d\",region=\"west\"}} 30 {}\n",
            "aggregate_rank{{host=\"e\",region=\"west\"}} 2 {}\n",
            "aggregate_rank_limit{{host=\"a\"}} 1 {}\n",
            "aggregate_rank_limit{{host=\"b\"}} 2 {}\n",
            "aggregate_rank_limit{{host=\"c\"}} 3 {}\n",
            "aggregate_rank_limit{{host=\"d\"}} 4 {}\n",
            "aggregate_rank_limit{{host=\"e\"}} 5 {}\n",
            "aggregate_rank_tie{{host=\"a\"}} 5 {}\n",
            "aggregate_rank_tie{{host=\"b\"}} 5 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", values.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let top = prom_query(&app, "topk by (region) (1 + 1, aggregate_rank)", base).await;
    assert_eq!(top.0, StatusCode::OK, "{}", top.1);
    assert_eq!(
        top.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "aggregate_rank", "host": "a", "region": "east"}, "value": [base, "10"]},
            {"metric": {"__name__": "aggregate_rank", "host": "b", "region": "east"}, "value": [base, "9"]},
            {"metric": {"__name__": "aggregate_rank", "host": "d", "region": "west"}, "value": [base, "8"]},
            {"metric": {"__name__": "aggregate_rank", "host": "e", "region": "west"}, "value": [base, "7"]}
        ])
    );
    let bottom = prom_query(&app, "bottomk by (region) (1, aggregate_rank)", base).await;
    assert_eq!(bottom.0, StatusCode::OK, "{}", bottom.1);
    assert_eq!(
        bottom.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "aggregate_rank", "host": "b", "region": "east"}, "value": [base, "9"]},
            {"metric": {"__name__": "aggregate_rank", "host": "e", "region": "west"}, "value": [base, "7"]}
        ])
    );
    assert_eq!(
        prom_query(&app, "topk(0, aggregate_rank)", base).await.1["data"]["result"],
        serde_json::json!([])
    );
    let nan = prom_query(&app, "topk(NaN, aggregate_rank)", base).await;
    assert_eq!(nan.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", nan.1);
    assert!(nan.1["error"].as_str().unwrap().contains("NaN"));
    let overflow = prom_query(&app, "topk(+Inf, aggregate_rank)", base).await;
    assert_eq!(
        overflow.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        overflow.1
    );
    assert!(overflow.1["error"]
        .as_str()
        .unwrap()
        .contains("Scalar value +Inf overflows int64"));
    let with_nan = prom_query(&app, "topk by (region) (3, aggregate_rank)", base).await;
    assert_eq!(with_nan.0, StatusCode::OK, "{}", with_nan.1);
    assert_eq!(
        with_nan.1["data"]["result"][2]["value"][1],
        serde_json::json!("NaN")
    );
    for operation in ["topk", "bottomk"] {
        let tied = prom_query(&app, &format!("{operation}(1, aggregate_rank_tie)"), base).await;
        assert_eq!(tied.0, StatusCode::OK, "{}: {}", operation, tied.1);
        assert_eq!(tied.1["data"]["result"].as_array().unwrap().len(), 1);
        assert_eq!(tied.1["data"]["result"][0]["metric"]["host"], "a");
        assert_eq!(tied.1["data"]["result"][0]["value"][1], "5");
    }

    let range = prom_query_range(
        &app,
        "topk by (region) (1, aggregate_rank)",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "aggregate_rank", "host": "a", "region": "east"}, "values": [[base, "10"]]},
            {"metric": {"__name__": "aggregate_rank", "host": "b", "region": "east"}, "values": [[base + 10, "20"]]},
            {"metric": {"__name__": "aggregate_rank", "host": "d", "region": "west"}, "values": [[base, "8"], [base + 10, "30"]]}
        ])
    );
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "topk(1, aggregate_rank_limit)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("maximum intermediate-work limit of 5 points"),
        "{}",
        rejected.1
    );

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "bottomk by (region) (1, aggregate_rank)",
            base
        )
        .await
        .1,
        bottom.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_quantile_interpolates_per_step_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_quantile.db");
    let base = 1_700_560_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let values = format!(
        concat!(
            "aggregate_quantile{{host=\"a\",region=\"east\"}} 1 {}\n",
            "aggregate_quantile{{host=\"b\",region=\"east\"}} 2 {}\n",
            "aggregate_quantile{{host=\"c\",region=\"east\"}} 3 {}\n",
            "aggregate_quantile{{host=\"d\",region=\"east\"}} 4 {}\n",
            "aggregate_quantile{{host=\"w\",region=\"west\"}} 7 {}\n",
            "aggregate_quantile{{host=\"n1\",region=\"nan\"}} NaN {}\n",
            "aggregate_quantile{{host=\"n2\",region=\"nan\"}} 1 {}\n",
            "aggregate_quantile{{host=\"n3\",region=\"nan\"}} 3 {}\n",
            "aggregate_quantile{{host=\"a\",region=\"east\"}} 2 {}\n",
            "aggregate_quantile{{host=\"b\",region=\"east\"}} 4 {}\n",
            "aggregate_quantile{{host=\"c\",region=\"east\"}} 6 {}\n",
            "aggregate_quantile{{host=\"d\",region=\"east\"}} 8 {}\n",
            "aggregate_quantile_limit{{host=\"a\"}} 1 {}\n",
            "aggregate_quantile_limit{{host=\"b\"}} 2 {}\n",
            "aggregate_quantile_limit{{host=\"c\"}} 3 {}\n",
            "aggregate_quantile_limit{{host=\"d\"}} 4 {}\n",
            "aggregate_quantile_limit{{host=\"e\"}} 5 {}\n",
            "aggregate_quantile_zero{{host=\"a\"}} 0 {}\n",
            "aggregate_quantile_zero{{host=\"b\"}} -0 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", values.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let median = prom_query(
        &app,
        "quantile by (region) (1 / 2, aggregate_quantile{region!=\"nan\"})",
        base,
    )
    .await;
    assert_eq!(median.0, StatusCode::OK, "{}", median.1);
    assert_eq!(
        median.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "value": [base, "2.5"]},
            {"metric": {"region": "west"}, "value": [base, "7"]}
        ])
    );
    let ieee = prom_query(
        &app,
        "quantile by (region) (0.75, aggregate_quantile{region=\"nan\"})",
        base,
    )
    .await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(ieee.1["data"]["result"][0]["value"][1], "2");
    for (parameter, expected) in [("NaN", "NaN"), ("-1", "-Inf"), ("2", "+Inf")] {
        let response = prom_query(
            &app,
            &format!("quantile({parameter}, aggregate_quantile{{region=\"east\"}})"),
            base,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{}: {}", parameter, response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert_eq!(
            response.1["warnings"],
            serde_json::json!([format!(
                "PromQL warning: quantile value should be between 0 and 1, got {parameter} (1:10)"
            )])
        );
    }
    for (parameter, expected) in [("0", "0"), ("1", "-0")] {
        let response = prom_query(
            &app,
            &format!("quantile({parameter}, aggregate_quantile_zero)"),
            base,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let range = prom_query_range(
        &app,
        "quantile by (region) (0.5, aggregate_quantile{region=\"east\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east"}, "values": [[base, "2.5"], [base + 10, "5"]]}
        ])
    );
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "quantile(0.5, aggregate_quantile_limit)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum intermediate-work limit of 5 points"));

    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "quantile by (region) (1 / 2, aggregate_quantile{region!=\"nan\"})",
            base,
        )
        .await
        .1,
        median.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_five_promql_count_values_formats_groups_ranges_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_five_count_values.db");
    let base = 1_700_570_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let values = format!(
        concat!(
            "aggregate_values{{host=\"a\",region=\"east\",value=\"old\"}} 1 {}\n",
            "aggregate_values{{host=\"b\",region=\"east\",value=\"old\"}} 1 {}\n",
            "aggregate_values{{host=\"c\",region=\"east\",value=\"old\"}} 2 {}\n",
            "aggregate_values{{host=\"d\",region=\"west\",value=\"old\"}} -0 {}\n",
            "aggregate_values{{host=\"e\",region=\"west\",value=\"old\"}} +Inf {}\n",
            "aggregate_values{{host=\"f\",region=\"west\",value=\"old\"}} NaN {}\n",
            "aggregate_values{{host=\"g\",region=\"west\",value=\"old\"}} 1e-20 {}\n",
            "aggregate_values{{host=\"h\",region=\"west\",value=\"old\"}} 1e20 {}\n",
            "aggregate_values{{host=\"a\",region=\"east\",value=\"old\"}} 2 {}\n",
            "aggregate_values{{host=\"b\",region=\"east\",value=\"old\"}} 1 {}\n",
            "aggregate_values{{host=\"c\",region=\"east\",value=\"old\"}} 2 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", values.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let grouped = prom_query(
        &app,
        "count_values by (region) (\"value\", aggregate_values)",
        base,
    )
    .await;
    assert_eq!(grouped.0, StatusCode::OK, "{}", grouped.1);
    assert_eq!(
        grouped.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east", "value": "1"}, "value": [base, "2"]},
            {"metric": {"region": "east", "value": "2"}, "value": [base, "1"]},
            {"metric": {"region": "west", "value": "+Inf"}, "value": [base, "1"]},
            {"metric": {"region": "west", "value": "-0"}, "value": [base, "1"]},
            {"metric": {"region": "west", "value": "0.00000000000000000001"}, "value": [base, "1"]},
            {"metric": {"region": "west", "value": "100000000000000000000"}, "value": [base, "1"]},
            {"metric": {"region": "west", "value": "NaN"}, "value": [base, "1"]}
        ])
    );
    let result_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 4,
            ..PromQueryLimits::default()
        },
    );
    let too_many = prom_query(
        &result_limited,
        "count_values by (region) (\"value\", aggregate_values)",
        base,
    )
    .await;
    assert_eq!(
        too_many.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        too_many.1
    );
    assert!(too_many.1["error"]
        .as_str()
        .unwrap()
        .contains("maximum result-point limit of 4"));
    let without = prom_query(
        &app,
        "count_values without (__name__, host) (\"sample\", aggregate_values{region=\"east\"})",
        base,
    )
    .await;
    assert_eq!(without.0, StatusCode::OK, "{}", without.1);
    assert_eq!(
        without.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east", "sample": "1", "value": "old"}, "value": [base, "2"]},
            {"metric": {"region": "east", "sample": "2", "value": "old"}, "value": [base, "1"]}
        ])
    );
    let invalid = prom_query(&app, "count_values(\"\", aggregate_values)", base).await;
    assert_eq!(invalid.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", invalid.1);
    assert!(invalid.1["error"]
        .as_str()
        .unwrap()
        .contains("invalid label name"));
    let utf8 = prom_query(
        &app,
        "count_values(\"value label\", aggregate_values{host=\"a\"})",
        base,
    )
    .await;
    assert_eq!(utf8.0, StatusCode::OK, "{}", utf8.1);
    assert_eq!(utf8.1["data"]["result"][0]["metric"]["value label"], "1");
    for query in [
        "sum(aggregate_values{host=\"missing\"})",
        "avg(aggregate_values{host=\"missing\"})",
        "min(aggregate_values{host=\"missing\"})",
        "max(aggregate_values{host=\"missing\"})",
        "count(aggregate_values{host=\"missing\"})",
        "group(aggregate_values{host=\"missing\"})",
        "stddev(aggregate_values{host=\"missing\"})",
        "stdvar(aggregate_values{host=\"missing\"})",
        "topk(1, aggregate_values{host=\"missing\"})",
        "bottomk(1, aggregate_values{host=\"missing\"})",
        "quantile(0.5, aggregate_values{host=\"missing\"})",
        "count_values(\"value\", aggregate_values{host=\"missing\"})",
    ] {
        let empty = prom_query(&app, query, base).await;
        assert_eq!(empty.0, StatusCode::OK, "{}: {}", query, empty.1);
        assert_eq!(empty.1["data"]["result"], serde_json::json!([]));
    }
    for query in [
        "topk(\"wrong\", aggregate_values)",
        "count_values(1, aggregate_values)",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(
            invalid.0,
            StatusCode::BAD_REQUEST,
            "{}: {}",
            query,
            invalid.1
        );
    }

    let range = prom_query_range(
        &app,
        "count_values by (region) (\"value\", aggregate_values{region=\"east\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"region": "east", "value": "1"}, "values": [[base, "2"], [base + 10, "1"]]},
            {"metric": {"region": "east", "value": "2"}, "values": [[base, "1"], [base + 10, "2"]]}
        ])
    );

    drop(result_limited);
    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "count_values by (region) (\"value\", aggregate_values)",
            base,
        )
        .await
        .1,
        grouped.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_scalar_literals_match_prometheus() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_scalars.db");
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());

    for (query, expected) in [
        ("1", "1"),
        ("1.5", "1.5"),
        ("NaN", "NaN"),
        ("Inf", "+Inf"),
        ("%2BInf", "+Inf"),
        ("-Inf", "-Inf"),
        ("0x_12", "18"),
        ("00_1_23_4.56_7_8", "1234.5678"),
        ("1e2_3", "100000000000000000000000"),
    ] {
        let response = get_json(&app, &format!("/api/v1/query?query={query}&time=2")).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "scalar");
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([2, expected])
        );
    }

    let range = get_json(&app, "/api/v1/query_range?query=NaN&start=0&end=2&step=1").await;
    assert_eq!(range.0, StatusCode::OK);
    assert_eq!(range.1["data"]["resultType"], "matrix");
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[0, "NaN"], [1, "NaN"], [2, "NaN"]]
        }])
    );

    for query in ["1__2", "1_", "1._2"] {
        let error = get_json(&app, &format!("/api/v1/query?query={query}&time=2")).await;
        assert_eq!(error.0, StatusCode::BAD_REQUEST);
        assert_eq!(error.1["errorType"], "bad_data");
    }

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_duration_literals_preserve_milliseconds() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_durations.db");
    let base = 1_700_000_000_i64;
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        "{{\"metric\":{{\"__name__\":\"duration_metric\",\"host\":\"a\"}},\"values\":[10.0,20.0,30.0],\"timestamps\":[{},{},{}]}}\n",
        base * 1_000,
        (base + 1) * 1_000,
        (base + 2) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (query, expected) in [("1m30s", "90"), ("500ms", "0.5")] {
        let scalar = get_json(
            &app,
            &format!("/api/v1/query?query={query}&time={}", base + 1),
        )
        .await;
        assert_eq!(scalar.0, StatusCode::OK, "{query}: {}", scalar.1);
        assert_eq!(scalar.1["data"]["resultType"], "scalar");
        assert_eq!(
            scalar.1["data"]["result"],
            serde_json::json!([base + 1, expected])
        );
    }

    let range_vector = get_json(
        &app,
        &format!(
            "/api/v1/query?query=duration_metric%5B1500ms%5D&time={}",
            base + 1
        ),
    )
    .await;
    assert_eq!(range_vector.0, StatusCode::OK, "{}", range_vector.1);
    assert_eq!(
        range_vector.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "10"], [base + 1, "20"]])
    );

    let average = get_json(
        &app,
        &format!(
            "/api/v1/query?query=avg_over_time%28duration_metric%5B1s500ms%5D%29&time={}",
            base + 1
        ),
    )
    .await;
    assert_eq!(average.0, StatusCode::OK, "{}", average.1);
    assert_eq!(
        average.1["data"]["result"][0]["metric"],
        serde_json::json!({"host":"a"})
    );
    assert_eq!(
        average.1["data"]["result"][0]["value"],
        serde_json::json!([base + 1, "15"])
    );

    let half_second_grid = get_json(
        &app,
        &format!(
            "/api/v1/query_range?query=1&start={base}&end={}&step=500ms",
            base + 1
        ),
    )
    .await;
    assert_eq!(half_second_grid.0, StatusCode::OK, "{}", half_second_grid.1);
    assert_eq!(
        half_second_grid.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base as f64 + 0.5, "1"], [base + 1, "1"]])
    );

    for path in [
        "/api/v1/query?query=duration_metric%5B1m1h%5D&time=2",
        "/api/v1/query_range?query=1&start=0&end=2&step=1m1h",
    ] {
        let error = get_json(&app, path).await;
        assert_eq!(error.0, StatusCode::BAD_REQUEST, "{path}: {}", error.1);
        assert_eq!(error.1["errorType"], "bad_data");
    }

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_string_literals_match_prometheus() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_strings.db");
    let base = 1_700_000_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    let escaped = get_json(
        &app,
        &format!("/api/v1/query?query=%22hello%5Cn%5C%22world%5C%22%22&time={base}.0005"),
    )
    .await;
    assert_eq!(escaped.0, StatusCode::OK, "{}", escaped.1);
    assert_eq!(escaped.1["data"]["resultType"], "string");
    assert_eq!(
        escaped.1["data"]["result"],
        serde_json::json!([base as f64 + 0.001, "hello\n\"world\""])
    );

    let raw = get_json(
        &app,
        &format!("/api/v1/query?query=%60hello%5Cnworld%60&time={base}"),
    )
    .await;
    assert_eq!(raw.0, StatusCode::OK, "{}", raw.1);
    assert_eq!(
        raw.1["data"]["result"],
        serde_json::json!([base, "hello\\nworld"])
    );

    let range = get_json(
        &app,
        "/api/v1/query_range?query=%22hello%22&start=0&end=1&step=500ms",
    )
    .await;
    assert_eq!(range.0, StatusCode::BAD_REQUEST, "{}", range.1);
    assert_eq!(
        range.1["error"],
        "invalid parameter \"query\": invalid expression type \"string\" for range query, must be Scalar or instant Vector"
    );

    let invalid = get_json(
        &app,
        &format!("/api/v1/query?query=%22bad%5Cq%22&time={base}"),
    )
    .await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    drop(app);
    storage.shutdown().await.unwrap();

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let response = get_json(
        &reopened_app,
        &format!("/api/v1/query?query=%22reopened%22&time={base}"),
    )
    .await;
    assert_eq!(response.0, StatusCode::OK, "{}", response.1);
    assert_eq!(
        response.1["data"]["result"],
        serde_json::json!([base, "reopened"])
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_grid_and_lookback_match_prometheus() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_grid.db");
    let base = 1_700_000_000_i64;
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        "{{\"metric\":{{\"__name__\":\"grid_metric\",\"host\":\"a\"}},\"values\":[10.0],\"timestamps\":[{}]}}\n",
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let default_lookback = get_json(
        &app,
        &format!("/api/v1/query?query=grid_metric&time={}", base + 10),
    )
    .await;
    assert_eq!(default_lookback.0, StatusCode::OK, "{}", default_lookback.1);
    assert_eq!(
        default_lookback.1["data"]["result"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let excluded = get_json(
        &app,
        &format!(
            "/api/v1/query?query=grid_metric&time={}&lookback_delta=10s",
            base + 10
        ),
    )
    .await;
    assert_eq!(excluded.0, StatusCode::OK, "{}", excluded.1);
    assert_eq!(excluded.1["data"]["result"], serde_json::json!([]));

    let included = get_json(
        &app,
        &format!(
            "/api/v1/query?query=grid_metric&time={}&lookback_delta=10001ms",
            base + 10
        ),
    )
    .await;
    assert_eq!(included.0, StatusCode::OK, "{}", included.1);
    assert_eq!(included.1["data"]["result"].as_array().unwrap().len(), 1);

    let zero_uses_default = get_json(
        &app,
        &format!(
            "/api/v1/query?query=grid_metric&time={}&lookback_delta=0",
            base + 10
        ),
    )
    .await;
    assert_eq!(
        zero_uses_default.0,
        StatusCode::OK,
        "{}",
        zero_uses_default.1
    );
    assert_eq!(
        zero_uses_default.1["data"]["result"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let range = get_json(
        &app,
        &format!(
            "/api/v1/query_range?query=grid_metric&start={base}.5&end={}&step=500ms&lookback_delta=10s",
            base + 11
        ),
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base as f64 + 0.5, "10"],
            [base + 1, "10"],
            [base as f64 + 1.5, "10"],
            [base + 2, "10"],
            [base as f64 + 2.5, "10"],
            [base + 3, "10"],
            [base as f64 + 3.5, "10"],
            [base + 4, "10"],
            [base as f64 + 4.5, "10"],
            [base + 5, "10"],
            [base as f64 + 5.5, "10"],
            [base + 6, "10"],
            [base as f64 + 6.5, "10"],
            [base + 7, "10"],
            [base as f64 + 7.5, "10"],
            [base + 8, "10"],
            [base as f64 + 8.5, "10"],
            [base + 9, "10"],
            [base as f64 + 9.5, "10"]
        ])
    );

    let scalar_grid = get_json(
        &app,
        "/api/v1/query_range?query=1&start=0&end=1.1&step=500ms&lookback_delta=1s",
    )
    .await;
    assert_eq!(scalar_grid.0, StatusCode::OK, "{}", scalar_grid.1);
    assert_eq!(
        scalar_grid.1["data"]["result"][0]["values"],
        serde_json::json!([[0, "1"], [0.5, "1"], [1, "1"]])
    );

    let invalid = get_json(
        &app,
        "/api/v1/query?query=grid_metric&time=2&lookback_delta=1.5s",
    )
    .await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_value_types_match_prometheus() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_types.db");
    let base = 1_700_000_000_i64;
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());
    let victoria = format!(
        "{{\"metric\":{{\"__name__\":\"type_metric\",\"host\":\"a\"}},\"values\":[10.0],\"timestamps\":[{}]}}\n",
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (path, result_type, result_len) in [
        (
            format!("/api/v1/query?query=type_metric&time={base}"),
            "vector",
            1,
        ),
        (
            format!("/api/v1/query?query=missing_metric&time={base}"),
            "vector",
            0,
        ),
        (
            format!("/api/v1/query?query=type_metric%5B1s%5D&time={base}"),
            "matrix",
            1,
        ),
        (
            format!("/api/v1/query?query=missing_metric%5B1s%5D&time={base}"),
            "matrix",
            0,
        ),
    ] {
        let response = get_json(&app, &path).await;
        assert_eq!(response.0, StatusCode::OK, "{path}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], result_type);
        assert_eq!(
            response.1["data"]["result"].as_array().unwrap().len(),
            result_len
        );
    }

    let scalar = get_json(&app, &format!("/api/v1/query?query=1&time={base}")).await;
    assert_eq!(scalar.0, StatusCode::OK, "{}", scalar.1);
    assert_eq!(scalar.1["data"]["resultType"], "scalar");
    assert_eq!(scalar.1["data"]["result"], serde_json::json!([base, "1"]));

    let string = get_json(
        &app,
        &format!("/api/v1/query?query=%22value%22&time={base}"),
    )
    .await;
    assert_eq!(string.0, StatusCode::OK, "{}", string.1);
    assert_eq!(string.1["data"]["resultType"], "string");
    assert_eq!(
        string.1["data"]["result"],
        serde_json::json!([base, "value"])
    );

    let range_scalar = get_json(&app, "/api/v1/query_range?query=1&start=0&end=1&step=1").await;
    assert_eq!(range_scalar.0, StatusCode::OK, "{}", range_scalar.1);
    assert_eq!(range_scalar.1["data"]["resultType"], "matrix");

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_errors_match_the_documented_contract() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_errors.db");
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());

    for (path, expected) in [
        (
            "/prometheus/api/v1/query",
            "invalid parameter \"query\": unknown position: parse error: no expression found in input",
        ),
        (
            "/prometheus/api/v1/query?query=up&time=bad",
            "invalid parameter \"time\": invalid time value for 'time': cannot parse \"bad\" to a valid timestamp",
        ),
        (
            "/prometheus/api/v1/query?query=up&lookback_delta=1.5s",
            "error parsing lookback delta duration: cannot parse \"1.5s\" to a valid duration",
        ),
        (
            "/prometheus/api/v1/query_range?query=1",
            "invalid parameter \"start\": cannot parse \"\" to a valid timestamp",
        ),
        (
            "/prometheus/api/v1/query_range?query=1&start=0",
            "invalid parameter \"end\": cannot parse \"\" to a valid timestamp",
        ),
        (
            "/prometheus/api/v1/query_range?query=1&start=0&end=1",
            "invalid parameter \"step\": cannot parse \"\" to a valid duration",
        ),
        (
            "/prometheus/api/v1/query_range?query=1&start=bad&end=1&step=1",
            "invalid parameter \"start\": cannot parse \"bad\" to a valid timestamp",
        ),
        (
            "/prometheus/api/v1/query_range?query=1&start=0&end=bad&step=1",
            "invalid parameter \"end\": cannot parse \"bad\" to a valid timestamp",
        ),
        (
            "/prometheus/api/v1/query_range?query=1&start=0&end=1&step=bad",
            "invalid parameter \"step\": cannot parse \"bad\" to a valid duration",
        ),
        (
            "/prometheus/api/v1/query_range?query=1&start=2&end=1&step=1",
            "invalid parameter \"end\": end timestamp must not be before start time",
        ),
        (
            "/prometheus/api/v1/query_range?query=up%5B1m%5D&start=0&end=1&step=1",
            "invalid parameter \"query\": invalid expression type \"range vector\" for range query, must be Scalar or instant Vector",
        ),
        (
            "/prometheus/api/v1/query_range?query=%22value%22&start=0&end=1&step=1",
            "invalid parameter \"query\": invalid expression type \"string\" for range query, must be Scalar or instant Vector",
        ),
        (
            "/prometheus/api/v1/query?query=rate%28up%29",
            "invalid parameter \"query\": parse error: expected type matrix in call to function 'rate', got vector",
        ),
        (
            "/prometheus/api/v1/query?query=up&extra=x",
            "invalid parameter \"extra\": unsupported query parameter",
        ),
    ] {
        let response = get_json(&app, path).await;
        assert_eq!(response.0, StatusCode::BAD_REQUEST, "{path}: {}", response.1);
        assert_eq!(response.1["status"], "error", "{path}");
        assert_eq!(response.1["errorType"], "bad_data", "{path}");
        assert_eq!(response.1["error"], expected, "{path}");
        assert_eq!(response.1.as_object().unwrap().len(), 3, "{path}");
    }

    let post = post_form(
        &app,
        "/prometheus/api/v1/query_range",
        "query=1&start=0&end=1&step=bad",
    )
    .await;
    assert_eq!(post.0, StatusCode::BAD_REQUEST, "{}", post.1);
    assert_eq!(
        post.1["error"],
        "invalid parameter \"step\": cannot parse \"bad\" to a valid duration"
    );

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_four_cancels_dropped_promql_requests_and_reuses_the_reader() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_four_cancel.db");
    let storage = Storage::start(database, extension, 1, 16, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());
    let base = 1_700_000_000_i64;
    let mut victoria = String::new();
    for series in 0..4_000 {
        use std::fmt::Write;
        writeln!(
            victoria,
            "{{\"metric\":{{\"__name__\":\"cancel_metric\",\"host\":\"h{series}\"}},\"values\":[{series}.0],\"timestamps\":[{}]}}",
            base * 1_000
        )
        .unwrap();
    }
    assert_no_content(post_body(&app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let slow_app = app.clone();
    let request = format!(
        "/prometheus/api/v1/query_range?query=avg_over_time%28cancel_metric%5B5m%3A1s%5D%29&start={base}&end={}&step=1",
        base + 10_999
    );
    let task = tokio::spawn(async move {
        slow_app
            .oneshot(Request::get(request).body(Body::empty()).unwrap())
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    task.abort();
    let _ = task.await;

    let stats = tokio::time::timeout(std::time::Duration::from_secs(2), storage.stats())
        .await
        .expect("cancelled query kept the sole reader busy")
        .unwrap();
    assert_eq!(stats.api_read_cancelled, 1);
    assert_eq!(stats.api_read_in_flight, 0);
    assert_eq!(stats.api_read_errors, 0);

    let fresh = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        get_json(
            &app,
            &format!(
                "/prometheus/api/v1/query?query=cancel_metric%7Bhost%3D%22h0%22%7D&time={base}"
            ),
        ),
    )
    .await
    .expect("reader did not recover after cancellation");
    assert_eq!(fresh.0, StatusCode::OK);
    assert_eq!(fresh.1["data"]["result"][0]["value"][1], "0");

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_two_promql_limits_bound_grid_work_results_response_and_deadline() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_two_promql_limits.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let base = 1_700_000_000_i64;
    let victoria = format!(
        "{{\"metric\":{{\"__name__\":\"limit_metric\",\"host\":\"a\"}},\"values\":[1,2,3],\"timestamps\":[{},{},{}]}}\n",
        base * 1_000,
        (base + 1) * 1_000,
        (base + 2) * 1_000
    );
    let ingest_app = router(storage.clone());
    assert_no_content(post_body(&ingest_app, "/api/v1/import", victoria.as_bytes()).await);
    assert_eq!(
        post_json(&ingest_app, "/api/v1/flush").await.0,
        StatusCode::OK
    );

    let grid_app = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_points_per_series: 2,
            ..PromQueryLimits::default()
        },
    );
    let grid = get_json(
        &grid_app,
        &format!(
            "/prometheus/api/v1/query_range?query=1&start={base}&end={}&step=1",
            base + 2
        ),
    )
    .await;
    assert_eq!(grid.0, StatusCode::BAD_REQUEST, "{}", grid.1);
    assert_eq!(grid.1["errorType"], "bad_data");
    assert!(grid.1["error"].as_str().unwrap().contains("2 points"));

    let result_app = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let result = get_json(
        &result_app,
        &format!(
            "/prometheus/api/v1/query_range?query=1&start={base}&end={}&step=1",
            base + 2
        ),
    )
    .await;
    assert_eq!(result.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", result.1);
    assert_eq!(result.1["errorType"], "execution");
    assert!(result.1["error"]
        .as_str()
        .unwrap()
        .contains("result-point limit of 2"));

    let work_app = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            max_storage_points: 2,
            ..PromQueryLimits::default()
        },
    );
    for query in [
        "limit_metric%5B10s%5D",
        "avg_over_time%28limit_metric%5B10s%5D%29",
    ] {
        let work = get_json(
            &work_app,
            &format!("/prometheus/api/v1/query?query={query}&time={}", base + 2),
        )
        .await;
        assert_eq!(work.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", work.1);
        assert_eq!(work.1["errorType"], "execution");
        assert!(work.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 2 exceeded"));
    }

    let response_app = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_response_bytes: 32,
            ..PromQueryLimits::default()
        },
    );
    let response = get_json(
        &response_app,
        "/prometheus/api/v1/query?query=%22a-long-string%22&time=1",
    )
    .await;
    assert_eq!(
        response.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        response.1
    );
    assert!(response.1["error"]
        .as_str()
        .unwrap()
        .contains("response-size limit of 32 bytes"));

    let mut deadline_fixture = String::new();
    for series in 0..2_000 {
        use std::fmt::Write;
        writeln!(
            deadline_fixture,
            "{{\"metric\":{{\"__name__\":\"deadline_metric\",\"host\":\"h{series}\"}},\"values\":[{series}],\"timestamps\":[{}]}}",
            base * 1_000
        )
        .unwrap();
    }
    assert_no_content(post_body(&ingest_app, "/api/v1/import", deadline_fixture.as_bytes()).await);
    assert_eq!(
        post_json(&ingest_app, "/api/v1/flush").await.0,
        StatusCode::OK
    );

    let deadline_app = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_millis(1),
            ..PromQueryLimits::default()
        },
    );
    let deadline = get_json(
        &deadline_app,
        &format!(
            "/prometheus/api/v1/query_range?query=deadline_metric&start={base}&end={}&step=1",
            base + 49
        ),
    )
    .await;
    assert_eq!(deadline.0, StatusCode::GATEWAY_TIMEOUT, "{}", deadline.1);
    assert_eq!(deadline.1["errorType"], "timeout");

    let recovered = get_json(
        &ingest_app,
        &format!(
            "/prometheus/api/v1/query?query=limit_metric&time={}",
            base + 2
        ),
    )
    .await;
    assert_eq!(recovered.0, StatusCode::OK, "{}", recovered.1);
    assert_eq!(recovered.1["data"]["result"][0]["value"][1], "3");

    drop((
        grid_app,
        result_app,
        work_app,
        response_app,
        deadline_app,
        ingest_app,
    ));
    storage.shutdown().await.unwrap();
    drop(storage);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let durable = get_json(
        &reopened_app,
        &format!(
            "/prometheus/api/v1/query?query=limit_metric&time={}",
            base + 2
        ),
    )
    .await;
    assert_eq!(durable.0, StatusCode::OK, "{}", durable.1);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_avg_over_time_is_compensated_ieee_bounded_and_reopenable() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_avg_over_time.db");
    let base = 1_700_600_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_avg_precision 1e16 {}\n",
            "range_avg_precision 1 {}\n",
            "range_avg_precision -1e16 {}\n",
            "range_avg_overflow 1.7976931348623157e308 {}\n",
            "range_avg_overflow 1.7976931348623157e308 {}\n",
            "range_avg_ieee{{case=\"nan\"}} NaN {}\n",
            "range_avg_ieee{{case=\"nan\"}} 1 {}\n",
            "range_avg_ieee{{case=\"positive\"}} +Inf {}\n",
            "range_avg_ieee{{case=\"positive\"}} 1 {}\n",
            "range_avg_ieee{{case=\"mixed\"}} +Inf {}\n",
            "range_avg_ieee{{case=\"mixed\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "avg_over_time(range_avg_precision[30s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "value": [base + 30, "0.3333333333333333"]
        }])
    );

    let subquery = prom_query(
        &app,
        "avg_over_time(range_avg_precision[30s:10s])",
        base + 30,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);

    let overflow = prom_query(&app, "avg_over_time(range_avg_overflow[20s])", base + 30).await;
    assert_eq!(overflow.0, StatusCode::OK, "{}", overflow.1);
    assert_eq!(
        overflow.1["data"]["result"][0]["value"][1]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap()
            .to_bits(),
        f64::MAX.to_bits()
    );

    let ieee = prom_query(&app, "avg_over_time(range_avg_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "mixed"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "positive"}, "value": [base + 30, "+Inf"]}
        ])
    );

    let empty = prom_query(
        &app,
        "avg_over_time(range_avg_precision[30s])",
        base + 1_000,
    )
    .await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            max_storage_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "avg_over_time(range_avg_precision[30s])",
        base + 30,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 2 exceeded"),
        "{}",
        rejected.1
    );
    let stats = storage.stats().await.unwrap();
    assert_eq!(stats.extension_window_batch_query_count, 5);
    assert_eq!(stats.extension_window_batch_query_series_considered, 7);
    assert_eq!(stats.extension_window_batch_query_candidate_chunks, 6);
    assert_eq!(stats.extension_window_batch_query_decoded_points, 14);
    assert_eq!(stats.extension_window_batch_query_returned_points, 5);
    assert!(stats.extension_window_batch_query_payload_bytes_read > 0);
    assert!(stats.extension_window_batch_query_total_ns > 0);

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "avg_over_time(range_avg_precision[30s])",
            base + 30,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_min_over_time_boundaries_ieee_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_min_over_time.db");
    let base = 1_700_610_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_min 5 {}\n",
            "range_min 3 {}\n",
            "range_min 4 {}\n",
            "range_min_ieee{{case=\"all_nan\"}} NaN {}\n",
            "range_min_ieee{{case=\"all_nan\"}} NaN {}\n",
            "range_min_ieee{{case=\"mixed\"}} NaN {}\n",
            "range_min_ieee{{case=\"mixed\"}} 2 {}\n",
            "range_min_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_min_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_min_ieee{{case=\"zero\"}} 0 {}\n",
            "range_min_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "min_over_time(range_min[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "3"]}])
    );
    let subquery = prom_query(&app, "min_over_time(range_min[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "min_over_time(range_min[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "3"], [base + 30, "3"], [base + 40, "4"]]
        }])
    );
    let ieee = prom_query(&app, "min_over_time(range_min_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "all_nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "infinite"}, "value": [base + 30, "-Inf"]},
            {"metric": {"case": "mixed"}, "value": [base + 30, "2"]},
            {"metric": {"case": "zero"}, "value": [base + 30, "0"]}
        ])
    );
    let empty = prom_query(&app, "min_over_time(range_min[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "min_over_time(range_min[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "min_over_time(range_min[20s])", base + 30)
            .await
            .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_max_over_time_boundaries_ieee_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_max_over_time.db");
    let base = 1_700_620_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_max 5 {}\n",
            "range_max 3 {}\n",
            "range_max 4 {}\n",
            "range_max_ieee{{case=\"all_nan\"}} NaN {}\n",
            "range_max_ieee{{case=\"all_nan\"}} NaN {}\n",
            "range_max_ieee{{case=\"mixed\"}} NaN {}\n",
            "range_max_ieee{{case=\"mixed\"}} 2 {}\n",
            "range_max_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_max_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_max_ieee{{case=\"zero\"}} 0 {}\n",
            "range_max_ieee{{case=\"zero\"}} -0 {}\n",
            "range_max_ieee{{case=\"zero_reverse\"}} -0 {}\n",
            "range_max_ieee{{case=\"zero_reverse\"}} 0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "max_over_time(range_max[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "4"]}])
    );
    let subquery = prom_query(&app, "max_over_time(range_max[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "max_over_time(range_max[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "5"], [base + 30, "4"], [base + 40, "4"]]
        }])
    );
    let ieee = prom_query(&app, "max_over_time(range_max_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "all_nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "infinite"}, "value": [base + 30, "+Inf"]},
            {"metric": {"case": "mixed"}, "value": [base + 30, "2"]},
            {"metric": {"case": "zero"}, "value": [base + 30, "0"]},
            {"metric": {"case": "zero_reverse"}, "value": [base + 30, "-0"]}
        ])
    );
    let empty = prom_query(&app, "max_over_time(range_max[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "max_over_time(range_max[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "max_over_time(range_max[20s])", base + 30)
            .await
            .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_sum_over_time_is_compensated_ieee_bounded_and_reopenable() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_sum_over_time.db");
    let base = 1_700_630_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_sum 5 {}\n",
            "range_sum 3 {}\n",
            "range_sum 4 {}\n",
            "range_sum_precision 1e16 {}\n",
            "range_sum_precision 1 {}\n",
            "range_sum_precision -1e16 {}\n",
            "range_sum_overflow 1.7976931348623157e308 {}\n",
            "range_sum_overflow 1.7976931348623157e308 {}\n",
            "range_sum_ieee{{case=\"nan\"}} NaN {}\n",
            "range_sum_ieee{{case=\"nan\"}} 1 {}\n",
            "range_sum_ieee{{case=\"positive\"}} +Inf {}\n",
            "range_sum_ieee{{case=\"positive\"}} 1 {}\n",
            "range_sum_ieee{{case=\"mixed\"}} +Inf {}\n",
            "range_sum_ieee{{case=\"mixed\"}} -Inf {}\n",
            "range_sum_zero{{case=\"forward\"}} 0 {}\n",
            "range_sum_zero{{case=\"forward\"}} -0 {}\n",
            "range_sum_zero{{case=\"reverse\"}} -0 {}\n",
            "range_sum_zero{{case=\"reverse\"}} 0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "sum_over_time(range_sum[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "7"]}])
    );
    let subquery = prom_query(&app, "sum_over_time(range_sum[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "sum_over_time(range_sum[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "8"], [base + 30, "7"], [base + 40, "4"]]
        }])
    );
    let precision = prom_query(&app, "sum_over_time(range_sum_precision[30s])", base + 30).await;
    assert_eq!(precision.0, StatusCode::OK, "{}", precision.1);
    assert_eq!(precision.1["data"]["result"][0]["value"][1], "1");
    let overflow = prom_query(&app, "sum_over_time(range_sum_overflow[20s])", base + 30).await;
    assert_eq!(overflow.0, StatusCode::OK, "{}", overflow.1);
    assert_eq!(overflow.1["data"]["result"][0]["value"][1], "+Inf");
    let ieee = prom_query(&app, "sum_over_time(range_sum_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "mixed"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "positive"}, "value": [base + 30, "+Inf"]}
        ])
    );
    let zero = prom_query(&app, "sum_over_time(range_sum_zero[20s])", base + 30).await;
    assert_eq!(zero.0, StatusCode::OK, "{}", zero.1);
    assert_eq!(
        zero.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "forward"}, "value": [base + 30, "0"]},
            {"metric": {"case": "reverse"}, "value": [base + 30, "0"]}
        ])
    );
    let empty = prom_query(&app, "sum_over_time(range_sum[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "sum_over_time(range_sum[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "sum_over_time(range_sum[20s])", base + 30)
            .await
            .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_count_over_time_includes_ieee_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_count_over_time.db");
    let base = 1_700_640_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_count 5 {}\n",
            "range_count 3 {}\n",
            "range_count 4 {}\n",
            "range_count_ieee{{case=\"nan\"}} NaN {}\n",
            "range_count_ieee{{case=\"nan\"}} 1 {}\n",
            "range_count_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_count_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_count_ieee{{case=\"zero\"}} 0 {}\n",
            "range_count_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "count_over_time(range_count[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "2"]}])
    );
    let subquery = prom_query(&app, "count_over_time(range_count[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "count_over_time(range_count[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "2"], [base + 30, "2"], [base + 40, "1"]]
        }])
    );
    let ieee = prom_query(&app, "count_over_time(range_count_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "infinite"}, "value": [base + 30, "2"]},
            {"metric": {"case": "nan"}, "value": [base + 30, "2"]},
            {"metric": {"case": "zero"}, "value": [base + 30, "2"]}
        ])
    );
    let empty = prom_query(&app, "count_over_time(range_count[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "count_over_time(range_count[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "count_over_time(range_count[20s])",
            base + 30,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_last_over_time_preserves_name_ieee_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_last_over_time.db");
    let base = 1_700_650_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_last 5 {}\n",
            "range_last 3 {}\n",
            "range_last 4 {}\n",
            "range_last_ieee{{case=\"nan\"}} 1 {}\n",
            "range_last_ieee{{case=\"nan\"}} NaN {}\n",
            "range_last_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_last_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_last_ieee{{case=\"zero\"}} 0 {}\n",
            "range_last_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "last_over_time(range_last[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "range_last"},
            "value": [base + 30, "4"]
        }])
    );
    let subquery = prom_query(&app, "last_over_time(range_last[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "last_over_time(range_last[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "range_last"},
            "values": [[base + 20, "3"], [base + 30, "4"], [base + 40, "4"]]
        }])
    );
    let ieee = prom_query(&app, "last_over_time(range_last_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "range_last_ieee", "case": "infinite"}, "value": [base + 30, "+Inf"]},
            {"metric": {"__name__": "range_last_ieee", "case": "nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"__name__": "range_last_ieee", "case": "zero"}, "value": [base + 30, "-0"]}
        ])
    );
    let empty = prom_query(&app, "last_over_time(range_last[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "last_over_time(range_last[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "last_over_time(range_last[20s])", base + 30)
            .await
            .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_first_over_time_is_explicitly_experimental() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_six_first_over_time_experimental.db");
    let storage = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let app = router(storage.clone());

    let response = prom_query(&app, "first_over_time(vector(1)[1m:])", 2).await;
    assert_eq!(response.0, StatusCode::BAD_REQUEST, "{}", response.1);
    assert_eq!(response.1["status"], "error");
    assert_eq!(response.1["errorType"], "bad_data");
    assert_eq!(
        response.1["error"],
        "invalid parameter \"query\": first_over_time is experimental and is not enabled in the stable PromQL compatibility tier"
    );
    assert_eq!(response.1.as_object().unwrap().len(), 3);

    drop(app);
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_present_over_time_tracks_presence_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_present_over_time.db");
    let base = 1_700_660_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_present 5 {}\n",
            "range_present 3 {}\n",
            "range_present 4 {}\n",
            "range_present_ieee{{case=\"nan\"}} NaN {}\n",
            "range_present_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_present_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "present_over_time(range_present[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "1"]}])
    );
    let subquery = prom_query(&app, "present_over_time(range_present[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "present_over_time(range_present[20s])",
        base + 20,
        base + 50,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "1"], [base + 30, "1"], [base + 40, "1"]]
        }])
    );
    let ieee = prom_query(
        &app,
        "present_over_time(range_present_ieee[20s])",
        base + 30,
    )
    .await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "infinite"}, "value": [base + 30, "1"]},
            {"metric": {"case": "nan"}, "value": [base + 30, "1"]},
            {"metric": {"case": "zero"}, "value": [base + 30, "1"]}
        ])
    );
    let empty = prom_query(&app, "present_over_time(range_present[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "present_over_time(range_present[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "present_over_time(range_present[20s])",
            base + 30,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_quantile_over_time_interpolates_ieee_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_quantile_over_time.db");
    let base = 1_700_670_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_quantile 5 {}\n",
            "range_quantile 3 {}\n",
            "range_quantile 4 {}\n",
            "range_quantile_ieee{{case=\"mixed\"}} NaN {}\n",
            "range_quantile_ieee{{case=\"mixed\"}} 2 {}\n",
            "range_quantile_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_quantile_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_quantile_ieee{{case=\"zero\"}} 0 {}\n",
            "range_quantile_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(
        &app,
        "quantile_over_time(1 / 2, range_quantile[20s])",
        base + 30,
    )
    .await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "3.5"]}])
    );
    let subquery = prom_query(
        &app,
        "quantile_over_time(0.5, range_quantile[20s:10s])",
        base + 30,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "quantile_over_time(0.5, range_quantile[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "4"], [base + 30, "3.5"], [base + 40, "4"]]
        }])
    );

    for (parameter, case, expected) in [
        ("0", "mixed", "NaN"),
        ("1", "mixed", "2"),
        ("0.5", "infinite", "NaN"),
        ("0", "zero", "0"),
        ("1", "zero", "-0"),
    ] {
        let query =
            format!("quantile_over_time({parameter}, range_quantile_ieee{{case=\"{case}\"}}[20s])");
        let result = prom_query(&app, &query, base + 30).await;
        assert_eq!(result.0, StatusCode::OK, "{query}: {}", result.1);
        assert_eq!(
            result.1["data"]["result"][0]["value"][1], expected,
            "{query}"
        );
    }
    for (parameter, expected) in [("NaN", "NaN"), ("-1", "-Inf"), ("2", "+Inf")] {
        let query = format!("quantile_over_time({parameter}, range_quantile[20s])");
        let result = prom_query(&app, &query, base + 30).await;
        assert_eq!(result.0, StatusCode::OK, "{query}: {}", result.1);
        assert_eq!(
            result.1["data"]["result"][0]["value"][1], expected,
            "{query}"
        );
        assert_eq!(
            result.1["warnings"],
            serde_json::json!([format!(
                "PromQL warning: quantile value should be between 0 and 1, got {parameter} (1:20)"
            )])
        );
    }
    let empty = prom_query(
        &app,
        "quantile_over_time(0.5, range_quantile[20s])",
        base + 1_000,
    )
    .await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    for (query, expected) in [
        (
            "quantile_over_time(range_quantile[20s])",
            "invalid parameter \"query\": 1:1: parse error: expected 2 argument(s) in call to \"quantile_over_time\", got 1",
        ),
        (
            "quantile_over_time(range_quantile, range_quantile[20s])",
            "invalid parameter \"query\": 1:20: parse error: expected type scalar in call to function \"quantile_over_time\", got instant vector",
        ),
    ] {
        let invalid = prom_query(&app, query, base + 30).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data", "{query}");
        assert_eq!(invalid.1["error"], expected, "{query}");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "quantile_over_time(0.5, range_quantile[20s])",
        base + 30,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "quantile_over_time(1 / 2, range_quantile[20s])",
            base + 30,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_stddev_over_time_is_population_ieee_and_reopenable() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_stddev_over_time.db");
    let base = 1_700_680_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_stddev 5 {}\n",
            "range_stddev 3 {}\n",
            "range_stddev 4 {}\n",
            "range_stddev_wide 10000000000000000 {}\n",
            "range_stddev_wide 1 {}\n",
            "range_stddev_wide -10000000000000000 {}\n",
            "range_stddev_ieee{{case=\"nan\"}} NaN {}\n",
            "range_stddev_ieee{{case=\"nan\"}} 2 {}\n",
            "range_stddev_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_stddev_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_stddev_ieee{{case=\"zero\"}} 0 {}\n",
            "range_stddev_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "stddev_over_time(range_stddev[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "0.5"]}])
    );
    let subquery = prom_query(&app, "stddev_over_time(range_stddev[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "stddev_over_time(range_stddev[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "1"], [base + 30, "0.5"], [base + 40, "0"]]
        }])
    );
    let wide = prom_query(&app, "stddev_over_time(range_stddev_wide[30s])", base + 30).await;
    assert_eq!(wide.0, StatusCode::OK, "{}", wide.1);
    assert_eq!(wide.1["data"]["result"][0]["value"][1], "8164965809277260");
    let ieee = prom_query(&app, "stddev_over_time(range_stddev_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "infinite"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "zero"}, "value": [base + 30, "0"]}
        ])
    );
    let empty = prom_query(&app, "stddev_over_time(range_stddev[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));
    let invalid = prom_query(&app, "stddev_over_time(range_stddev)", base + 30).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "stddev_over_time(range_stddev[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "stddev_over_time(range_stddev[20s])",
            base + 30,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_six_promql_stdvar_over_time_is_population_ieee_and_reopenable() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_six_stdvar_over_time.db");
    let base = 1_700_690_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_stdvar 5 {}\n",
            "range_stdvar 3 {}\n",
            "range_stdvar 4 {}\n",
            "range_stdvar_wide 10000000000000000 {}\n",
            "range_stdvar_wide 1 {}\n",
            "range_stdvar_wide -10000000000000000 {}\n",
            "range_stdvar_ieee{{case=\"nan\"}} NaN {}\n",
            "range_stdvar_ieee{{case=\"nan\"}} 2 {}\n",
            "range_stdvar_ieee{{case=\"infinite\"}} -Inf {}\n",
            "range_stdvar_ieee{{case=\"infinite\"}} +Inf {}\n",
            "range_stdvar_ieee{{case=\"zero\"}} 0 {}\n",
            "range_stdvar_ieee{{case=\"zero\"}} -0 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let direct = prom_query(&app, "stdvar_over_time(range_stdvar[20s])", base + 30).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 30, "0.25"]}])
    );
    let subquery = prom_query(&app, "stdvar_over_time(range_stdvar[20s:10s])", base + 30).await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1, direct.1);
    let range = prom_query_range(
        &app,
        "stdvar_over_time(range_stdvar[20s])",
        base + 20,
        base + 40,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base + 20, "1"], [base + 30, "0.25"], [base + 40, "0"]]
        }])
    );
    let wide = prom_query(&app, "stdvar_over_time(range_stdvar_wide[30s])", base + 30).await;
    assert_eq!(wide.0, StatusCode::OK, "{}", wide.1);
    assert_eq!(
        wide.1["data"]["result"][0]["value"][1],
        "6.666666666666666e+31"
    );
    let ieee = prom_query(&app, "stdvar_over_time(range_stdvar_ieee[20s])", base + 30).await;
    assert_eq!(ieee.0, StatusCode::OK, "{}", ieee.1);
    assert_eq!(
        ieee.1["data"]["result"],
        serde_json::json!([
            {"metric": {"case": "infinite"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "nan"}, "value": [base + 30, "NaN"]},
            {"metric": {"case": "zero"}, "value": [base + 30, "0"]}
        ])
    );
    let empty = prom_query(&app, "stdvar_over_time(range_stdvar[20s])", base + 1_000).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));
    let invalid = prom_query(&app, "stdvar_over_time(range_stdvar)", base + 30).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "stdvar_over_time(range_stdvar[20s])", base + 30).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "stdvar_over_time(range_stdvar[20s])",
            base + 30,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_rate_extrapolates_resets_bounds_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_rate.db");
    let base = 1_700_700_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_rate{{case=\"steady\"}} 100 {}\n",
            "range_rate{{case=\"steady\"}} 300 {}\n",
            "range_rate{{case=\"steady\"}} 500 {}\n",
            "range_rate{{case=\"reset\"}} 100 {}\n",
            "range_rate{{case=\"reset\"}} 150 {}\n",
            "range_rate{{case=\"reset\"}} 20 {}\n",
            "range_rate{{case=\"sparse\"}} 100 {}\n",
            "range_rate{{case=\"sparse\"}} 200 {}\n",
            "range_rate{{case=\"zero\"}} 1 {}\n",
            "range_rate{{case=\"zero\"}} 101 {}\n",
            "range_rate{{case=\"singleton\"}} 5 {}\n",
            "range_rate{{case=\"nan\"}} NaN {}\n",
            "range_rate{{case=\"nan\"}} 2 {}\n",
            "range_rate{{case=\"pos_inf\"}} 1 {}\n",
            "range_rate{{case=\"pos_inf\"}} +Inf {}\n",
            "range_rate{{case=\"neg_inf\"}} 1 {}\n",
            "range_rate{{case=\"neg_inf\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(&app, "rate(range_rate{case=\"steady\"}[60s])", base + 60).await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "10"]}])
    );
    assert_eq!(
        steady.1["infos"],
        serde_json::json!([
            "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"range_rate\" (1:6)"
        ])
    );
    let posted_steady = post_form(
        &app,
        "/prometheus/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "rate(range_rate{case=\"steady\"}[60s])")
            .append_pair("time", &(base + 60).to_string())
            .finish(),
    )
    .await;
    assert_eq!(posted_steady, steady);

    for (case, window, at, expected) in [
        ("reset", 60, 60, "1.75"),
        ("sparse", 60, 60, "3.3333333333333335"),
        ("zero", 40, 40, "3.775"),
    ] {
        let response = prom_query(
            &app,
            &format!("rate(range_rate{{case=\"{case}\"}}[{window}s])"),
            base + at,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([{
                "metric": {"case": case},
                "value": [base + at, expected]
            }])
        );
    }
    let boundary = prom_query(&app, "rate(range_rate{case=\"steady\"}[40s])", base + 50).await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(
        boundary.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 50, "10"]}])
    );
    let offset = prom_query(
        &app,
        "rate(range_rate{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(offset.1, steady.1);
    let subquery = prom_query(
        &app,
        "rate(range_rate{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "value": [base + 60, "6.666666666666667"]
        }])
    );
    assert_eq!(
        subquery.1["infos"],
        serde_json::json!([
            "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"range_rate\" (1:1)"
        ])
    );
    let nan = prom_query(&app, "rate(range_rate{case=\"nan\"}[60s])", base + 60).await;
    assert_eq!(nan.0, StatusCode::OK, "{}", nan.1);
    assert_eq!(nan.1["data"]["result"][0]["value"][1], "NaN");
    for (case, expected) in [("pos_inf", "+Inf"), ("neg_inf", "-Inf")] {
        let response = prom_query(
            &app,
            &format!("rate(range_rate{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let singleton = prom_query(&app, "rate(range_rate{case=\"singleton\"}[60s])", base + 60).await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    assert!(singleton.1.get("infos").is_none(), "{}", singleton.1);
    let range = prom_query_range(
        &app,
        "rate(range_rate{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "10"], [base + 60, "10"]]
        }])
    );
    assert_eq!(range.1["infos"], steady.1["infos"]);
    let invalid = prom_query(&app, "rate(range_rate)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "rate(range_rate{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "rate(range_rate{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_irate_uses_last_two_samples_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_irate.db");
    let base = 1_700_710_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_irate{{case=\"steady\"}} 100 {}\n",
            "range_irate{{case=\"steady\"}} 300 {}\n",
            "range_irate{{case=\"steady\"}} 500 {}\n",
            "range_irate{{case=\"reset\"}} 100 {}\n",
            "range_irate{{case=\"reset\"}} 150 {}\n",
            "range_irate{{case=\"reset\"}} 20 {}\n",
            "range_irate{{case=\"sparse\"}} 100 {}\n",
            "range_irate{{case=\"sparse\"}} 200 {}\n",
            "range_irate{{case=\"singleton\"}} 5 {}\n",
            "range_irate{{case=\"nan\"}} NaN {}\n",
            "range_irate{{case=\"nan\"}} 2 {}\n",
            "range_irate{{case=\"pos_inf\"}} 1 {}\n",
            "range_irate{{case=\"pos_inf\"}} +Inf {}\n",
            "range_irate{{case=\"neg_inf\"}} 1 {}\n",
            "range_irate{{case=\"neg_inf\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(&app, "irate(range_irate{case=\"steady\"}[60s])", base + 60).await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "10"]}])
    );
    for (case, expected) in [("reset", "1"), ("sparse", "10")] {
        let response = prom_query(
            &app,
            &format!("irate(range_irate{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([{
                "metric": {"case": case},
                "value": [base + 60, expected]
            }])
        );
    }
    let boundary = prom_query(&app, "irate(range_irate{case=\"steady\"}[40s])", base + 50).await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(
        boundary.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 50, "10"]}])
    );
    let offset = prom_query(
        &app,
        "irate(range_irate{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(offset.1, steady.1);
    let subquery = prom_query(
        &app,
        "irate(range_irate{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "value": [base + 60, "0"]
        }])
    );
    let nan = prom_query(&app, "irate(range_irate{case=\"nan\"}[60s])", base + 60).await;
    assert_eq!(nan.0, StatusCode::OK, "{}", nan.1);
    assert_eq!(nan.1["data"]["result"][0]["value"][1], "NaN");
    for (case, expected) in [("pos_inf", "+Inf"), ("neg_inf", "-Inf")] {
        let response = prom_query(
            &app,
            &format!("irate(range_irate{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let singleton = prom_query(
        &app,
        "irate(range_irate{case=\"singleton\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    let range = prom_query_range(
        &app,
        "irate(range_irate{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "10"], [base + 60, "10"]]
        }])
    );
    let invalid = prom_query(&app, "irate(range_irate)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "irate(range_irate{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "irate(range_irate{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_increase_extrapolates_without_rate_normalization() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_increase.db");
    let base = 1_700_720_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_increase{{case=\"steady\"}} 100 {}\n",
            "range_increase{{case=\"steady\"}} 300 {}\n",
            "range_increase{{case=\"steady\"}} 500 {}\n",
            "range_increase{{case=\"reset\"}} 100 {}\n",
            "range_increase{{case=\"reset\"}} 150 {}\n",
            "range_increase{{case=\"reset\"}} 20 {}\n",
            "range_increase{{case=\"sparse\"}} 100 {}\n",
            "range_increase{{case=\"sparse\"}} 200 {}\n",
            "range_increase{{case=\"zero\"}} 1 {}\n",
            "range_increase{{case=\"zero\"}} 101 {}\n",
            "range_increase{{case=\"singleton\"}} 5 {}\n",
            "range_increase{{case=\"nan\"}} NaN {}\n",
            "range_increase{{case=\"nan\"}} 2 {}\n",
            "range_increase{{case=\"pos_inf\"}} 1 {}\n",
            "range_increase{{case=\"pos_inf\"}} +Inf {}\n",
            "range_increase{{case=\"neg_inf\"}} 1 {}\n",
            "range_increase{{case=\"neg_inf\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(
        &app,
        "increase(range_increase{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "600"]}])
    );
    for (case, window, at, expected) in [
        ("reset", 60, 60, "105"),
        ("sparse", 60, 60, "200"),
        ("zero", 40, 40, "151"),
    ] {
        let response = prom_query(
            &app,
            &format!("increase(range_increase{{case=\"{case}\"}}[{window}s])"),
            base + at,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([{
                "metric": {"case": case},
                "value": [base + at, expected]
            }])
        );
    }
    let boundary = prom_query(
        &app,
        "increase(range_increase{case=\"steady\"}[40s])",
        base + 50,
    )
    .await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(
        boundary.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 50, "400"]}])
    );
    let offset = prom_query(
        &app,
        "increase(range_increase{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(
        offset.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "400"]}])
    );
    let subquery = prom_query(
        &app,
        "increase(range_increase{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"][0]["value"],
        serde_json::json!([base + 60, "266.66666666666663"])
    );
    for (case, expected) in [("nan", "NaN"), ("pos_inf", "+Inf"), ("neg_inf", "-Inf")] {
        let response = prom_query(
            &app,
            &format!("increase(range_increase{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let singleton = prom_query(
        &app,
        "increase(range_increase{case=\"singleton\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    let range = prom_query_range(
        &app,
        "increase(range_increase{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "400"], [base + 60, "400"]]
        }])
    );
    let invalid = prom_query(&app, "increase(range_increase)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "increase(range_increase{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "increase(range_increase{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_delta_extrapolates_gauges_without_counter_correction() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_delta.db");
    let base = 1_700_730_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_delta{{case=\"steady\"}} 100 {}\n",
            "range_delta{{case=\"steady\"}} 300 {}\n",
            "range_delta{{case=\"steady\"}} 500 {}\n",
            "range_delta{{case=\"decrease\"}} 100 {}\n",
            "range_delta{{case=\"decrease\"}} 150 {}\n",
            "range_delta{{case=\"decrease\"}} 20 {}\n",
            "range_delta{{case=\"sparse\"}} 100 {}\n",
            "range_delta{{case=\"sparse\"}} 200 {}\n",
            "range_delta{{case=\"zero\"}} 1 {}\n",
            "range_delta{{case=\"zero\"}} 101 {}\n",
            "range_delta{{case=\"singleton\"}} 5 {}\n",
            "range_delta{{case=\"nan\"}} NaN {}\n",
            "range_delta{{case=\"nan\"}} 2 {}\n",
            "range_delta{{case=\"pos_inf\"}} 1 {}\n",
            "range_delta{{case=\"pos_inf\"}} +Inf {}\n",
            "range_delta{{case=\"neg_inf\"}} 1 {}\n",
            "range_delta{{case=\"neg_inf\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(&app, "delta(range_delta{case=\"steady\"}[60s])", base + 60).await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "600"]}])
    );
    for (case, window, at, expected) in [
        ("decrease", 60, 60, "-120"),
        ("sparse", 60, 60, "200"),
        ("zero", 40, 40, "200"),
    ] {
        let response = prom_query(
            &app,
            &format!("delta(range_delta{{case=\"{case}\"}}[{window}s])"),
            base + at,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([{
                "metric": {"case": case},
                "value": [base + at, expected]
            }])
        );
    }
    let boundary = prom_query(&app, "delta(range_delta{case=\"steady\"}[40s])", base + 50).await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(
        boundary.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 50, "400"]}])
    );
    let offset = prom_query(
        &app,
        "delta(range_delta{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(
        offset.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "400"]}])
    );
    let subquery = prom_query(
        &app,
        "delta(range_delta{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"][0]["value"],
        serde_json::json!([base + 60, "266.66666666666663"])
    );
    for (case, expected) in [("nan", "NaN"), ("pos_inf", "+Inf"), ("neg_inf", "-Inf")] {
        let response = prom_query(
            &app,
            &format!("delta(range_delta{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let singleton = prom_query(
        &app,
        "delta(range_delta{case=\"singleton\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    let range = prom_query_range(
        &app,
        "delta(range_delta{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "400"], [base + 60, "400"]]
        }])
    );
    let invalid = prom_query(&app, "delta(range_delta)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "delta(range_delta{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "delta(range_delta{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_idelta_uses_only_the_final_gauge_pair() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_idelta.db");
    let base = 1_700_740_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_idelta{{case=\"steady\"}} 100 {}\n",
            "range_idelta{{case=\"steady\"}} 300 {}\n",
            "range_idelta{{case=\"steady\"}} 500 {}\n",
            "range_idelta{{case=\"decrease\"}} 100 {}\n",
            "range_idelta{{case=\"decrease\"}} 150 {}\n",
            "range_idelta{{case=\"decrease\"}} 20 {}\n",
            "range_idelta{{case=\"sparse\"}} 100 {}\n",
            "range_idelta{{case=\"sparse\"}} 200 {}\n",
            "range_idelta{{case=\"singleton\"}} 5 {}\n",
            "range_idelta{{case=\"nan\"}} NaN {}\n",
            "range_idelta{{case=\"nan\"}} 2 {}\n",
            "range_idelta{{case=\"pos_inf\"}} 1 {}\n",
            "range_idelta{{case=\"pos_inf\"}} +Inf {}\n",
            "range_idelta{{case=\"neg_inf\"}} 1 {}\n",
            "range_idelta{{case=\"neg_inf\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(
        &app,
        "idelta(range_idelta{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "200"]}])
    );
    for (case, expected) in [("decrease", "-130"), ("sparse", "100")] {
        let response = prom_query(
            &app,
            &format!("idelta(range_idelta{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([{
                "metric": {"case": case},
                "value": [base + 60, expected]
            }])
        );
    }
    let boundary = prom_query(
        &app,
        "idelta(range_idelta{case=\"steady\"}[40s])",
        base + 50,
    )
    .await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(
        boundary.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 50, "200"]}])
    );
    let offset = prom_query(
        &app,
        "idelta(range_idelta{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(offset.1, steady.1);
    let subquery = prom_query(
        &app,
        "idelta(range_idelta{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"][0]["value"],
        serde_json::json!([base + 60, "0"])
    );
    for (case, expected) in [("nan", "NaN"), ("pos_inf", "+Inf"), ("neg_inf", "-Inf")] {
        let response = prom_query(
            &app,
            &format!("idelta(range_idelta{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let singleton = prom_query(
        &app,
        "idelta(range_idelta{case=\"singleton\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    let range = prom_query_range(
        &app,
        "idelta(range_idelta{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "200"], [base + 60, "200"]]
        }])
    );
    let invalid = prom_query(&app, "idelta(range_idelta)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "idelta(range_idelta{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "idelta(range_idelta{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_deriv_matches_centered_compensated_regression() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_deriv.db");
    let base = 1_700_750_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_deriv{{case=\"steady\"}} 100 {}\n",
            "range_deriv{{case=\"steady\"}} 300 {}\n",
            "range_deriv{{case=\"steady\"}} 500 {}\n",
            "range_deriv{{case=\"decrease\"}} 100 {}\n",
            "range_deriv{{case=\"decrease\"}} 150 {}\n",
            "range_deriv{{case=\"decrease\"}} 20 {}\n",
            "range_deriv{{case=\"sparse\"}} 100 {}\n",
            "range_deriv{{case=\"sparse\"}} 200 {}\n",
            "range_deriv{{case=\"constant\"}} 7 {}\n",
            "range_deriv{{case=\"constant\"}} 7 {}\n",
            "range_deriv{{case=\"constant\"}} 7 {}\n",
            "range_deriv{{case=\"singleton\"}} 5 {}\n",
            "range_deriv{{case=\"nan\"}} NaN {}\n",
            "range_deriv{{case=\"nan\"}} 2 {}\n",
            "range_deriv{{case=\"pos_inf\"}} 1 {}\n",
            "range_deriv{{case=\"pos_inf\"}} +Inf {}\n",
            "range_deriv{{case=\"neg_inf\"}} 1 {}\n",
            "range_deriv{{case=\"neg_inf\"}} -Inf {}\n",
            "range_deriv{{case=\"constant_inf\"}} +Inf {}\n",
            "range_deriv{{case=\"constant_inf\"}} +Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(&app, "deriv(range_deriv{case=\"steady\"}[60s])", base + 60).await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "10"]}])
    );
    for (case, expected) in [("decrease", "-2"), ("sparse", "10"), ("constant", "0")] {
        let response = prom_query(
            &app,
            &format!("deriv(range_deriv{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert_eq!(
            response.1["data"]["result"][0]["metric"]["__name__"],
            Value::Null
        );
    }
    let boundary = prom_query(&app, "deriv(range_deriv{case=\"steady\"}[40s])", base + 50).await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(boundary.1["data"]["result"][0]["value"][1], "10");
    let offset = prom_query(
        &app,
        "deriv(range_deriv{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(offset.1, steady.1);
    let subquery = prom_query(
        &app,
        "deriv(range_deriv{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1["data"]["result"][0]["value"][1], "8");
    for case in ["nan", "pos_inf", "neg_inf", "constant_inf"] {
        let response = prom_query(
            &app,
            &format!("deriv(range_deriv{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], "NaN");
    }
    let singleton = prom_query(
        &app,
        "deriv(range_deriv{case=\"singleton\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    let range = prom_query_range(
        &app,
        "deriv(range_deriv{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "10"], [base + 60, "10"]]
        }])
    );
    let invalid = prom_query(&app, "deriv(range_deriv)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "deriv(range_deriv{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "deriv(range_deriv{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_predict_linear_anchors_at_evaluation_time() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_predict_linear.db");
    let base = 1_700_760_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_predict{{case=\"steady\"}} 100 {}\n",
            "range_predict{{case=\"steady\"}} 300 {}\n",
            "range_predict{{case=\"steady\"}} 500 {}\n",
            "range_predict{{case=\"nonlinear\"}} 100 {}\n",
            "range_predict{{case=\"nonlinear\"}} 150 {}\n",
            "range_predict{{case=\"nonlinear\"}} 20 {}\n",
            "range_predict{{case=\"constant\"}} 7 {}\n",
            "range_predict{{case=\"constant\"}} 7 {}\n",
            "range_predict{{case=\"constant\"}} 7 {}\n",
            "range_predict{{case=\"constant_inf\"}} +Inf {}\n",
            "range_predict{{case=\"constant_inf\"}} +Inf {}\n",
            "range_predict{{case=\"singleton\"}} 5 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 50) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(
        &app,
        "predict_linear(range_predict{case=\"steady\"}[60s], 10)",
        base + 60,
    )
    .await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "700"]}])
    );
    for (case, horizon, expected) in [
        ("steady", "0", "600"),
        ("steady", "-10", "500"),
        ("nonlinear", "10", "10"),
        ("constant", "10", "7"),
    ] {
        let response = prom_query(
            &app,
            &format!("predict_linear(range_predict{{case=\"{case}\"}}[60s], {horizon})"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert_eq!(
            response.1["data"]["result"][0]["metric"]["__name__"],
            Value::Null
        );
    }
    for query in [
        "predict_linear(range_predict{case=\"steady\"}[60s], 5 + 5)",
        "predict_linear(range_predict{case=\"steady\"}[60s] offset 10s, 10)",
        "predict_linear(range_predict{case=\"steady\"}[60s] @ end(), 10)",
    ] {
        let response = prom_query(&app, query, base + 60).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1, steady.1, "{query}");
    }
    let subquery = prom_query(
        &app,
        "predict_linear(range_predict{case=\"steady\"}[40s:10s], 10)",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1["data"]["result"][0]["value"][1], "600");
    for (horizon, expected) in [("NaN", "NaN"), ("Inf", "+Inf"), ("-Inf", "-Inf")] {
        let response = prom_query(
            &app,
            &format!("predict_linear(range_predict{{case=\"steady\"}}[60s], {horizon})"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{horizon}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    let constant_inf = prom_query(
        &app,
        "predict_linear(range_predict{case=\"constant_inf\"}[60s], 10)",
        base + 60,
    )
    .await;
    assert_eq!(constant_inf.0, StatusCode::OK, "{}", constant_inf.1);
    assert_eq!(constant_inf.1["data"]["result"][0]["value"][1], "NaN");
    let singleton = prom_query(
        &app,
        "predict_linear(range_predict{case=\"singleton\"}[60s], 10)",
        base + 60,
    )
    .await;
    assert_eq!(singleton.0, StatusCode::OK, "{}", singleton.1);
    assert_eq!(singleton.1["data"]["result"], serde_json::json!([]));
    let range = prom_query_range(
        &app,
        "predict_linear(range_predict{case=\"steady\"}[40s], 10)",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "600"], [base + 60, "700"]]
        }])
    );
    for query in [
        "predict_linear(range_predict, 10)",
        "predict_linear(range_predict[60s])",
        "predict_linear(range_predict[60s], range_predict)",
    ] {
        let invalid = prom_query(&app, query, base + 60).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "predict_linear(range_predict{case=\"steady\"}[60s], 10)",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "predict_linear(range_predict{case=\"steady\"}[60s], 10)",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_changes_counts_float_transitions() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_changes.db");
    let base = 1_700_770_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_changes{{case=\"steady\"}} 100 {}\n",
            "range_changes{{case=\"steady\"}} 300 {}\n",
            "range_changes{{case=\"steady\"}} 500 {}\n",
            "range_changes{{case=\"repeated\"}} 1 {}\n",
            "range_changes{{case=\"repeated\"}} 1 {}\n",
            "range_changes{{case=\"repeated\"}} 2 {}\n",
            "range_changes{{case=\"repeated\"}} 2 {}\n",
            "range_changes{{case=\"repeated\"}} 1 {}\n",
            "range_changes{{case=\"constant\"}} 7 {}\n",
            "range_changes{{case=\"constant\"}} 7 {}\n",
            "range_changes{{case=\"singleton\"}} 5 {}\n",
            "range_changes{{case=\"nan\"}} NaN {}\n",
            "range_changes{{case=\"nan\"}} 2 {}\n",
            "range_changes{{case=\"nan_repeat\"}} NaN {}\n",
            "range_changes{{case=\"nan_repeat\"}} NaN {}\n",
            "range_changes{{case=\"zero_sign\"}} 0 {}\n",
            "range_changes{{case=\"zero_sign\"}} -0 {}\n",
            "range_changes{{case=\"infinity\"}} 1 {}\n",
            "range_changes{{case=\"infinity\"}} +Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let steady = prom_query(
        &app,
        "changes(range_changes{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(steady.0, StatusCode::OK, "{}", steady.1);
    assert_eq!(
        steady.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "steady"}, "value": [base + 60, "2"]}])
    );
    for (case, expected) in [
        ("repeated", "2"),
        ("constant", "0"),
        ("singleton", "0"),
        ("nan", "1"),
        ("nan_repeat", "0"),
        ("zero_sign", "0"),
        ("infinity", "1"),
    ] {
        let response = prom_query(
            &app,
            &format!("changes(range_changes{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert_eq!(
            response.1["data"]["result"][0]["metric"]["__name__"],
            Value::Null
        );
    }
    let boundary = prom_query(
        &app,
        "changes(range_changes{case=\"steady\"}[40s])",
        base + 50,
    )
    .await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(boundary.1["data"]["result"][0]["value"][1], "1");
    let offset = prom_query(
        &app,
        "changes(range_changes{case=\"steady\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(offset.1["data"]["result"][0]["value"][1], "1");
    let subquery = prom_query(
        &app,
        "changes(range_changes{case=\"steady\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1["data"]["result"][0]["value"][1], "1");
    let range = prom_query_range(
        &app,
        "changes(range_changes{case=\"steady\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "steady"},
            "values": [[base + 50, "1"], [base + 60, "1"]]
        }])
    );
    let invalid = prom_query(&app, "changes(range_changes)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "changes(range_changes{case=\"steady\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "changes(range_changes{case=\"steady\"}[60s])",
            base + 60,
        )
        .await
        .1,
        steady.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_seven_promql_resets_counts_strict_float_decreases() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_seven_resets.db");
    let base = 1_700_780_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "range_resets{{case=\"steady\"}} 100 {}\n",
            "range_resets{{case=\"steady\"}} 300 {}\n",
            "range_resets{{case=\"steady\"}} 500 {}\n",
            "range_resets{{case=\"reset\"}} 100 {}\n",
            "range_resets{{case=\"reset\"}} 150 {}\n",
            "range_resets{{case=\"reset\"}} 20 {}\n",
            "range_resets{{case=\"repeated\"}} 1 {}\n",
            "range_resets{{case=\"repeated\"}} 1 {}\n",
            "range_resets{{case=\"repeated\"}} 2 {}\n",
            "range_resets{{case=\"repeated\"}} 2 {}\n",
            "range_resets{{case=\"repeated\"}} 1 {}\n",
            "range_resets{{case=\"singleton\"}} 5 {}\n",
            "range_resets{{case=\"nan\"}} NaN {}\n",
            "range_resets{{case=\"nan\"}} 2 {}\n",
            "range_resets{{case=\"zero_sign\"}} 0 {}\n",
            "range_resets{{case=\"zero_sign\"}} -0 {}\n",
            "range_resets{{case=\"pos_inf\"}} 1 {}\n",
            "range_resets{{case=\"pos_inf\"}} +Inf {}\n",
            "range_resets{{case=\"inf_drop\"}} +Inf {}\n",
            "range_resets{{case=\"inf_drop\"}} 1 {}\n",
            "range_resets{{case=\"neg_inf\"}} 1 {}\n",
            "range_resets{{case=\"neg_inf\"}} -Inf {}\n"
        ),
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 30) * 1_000,
        (base + 50) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 40) * 1_000,
        (base + 50) * 1_000,
        (base + 50) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
        (base + 20) * 1_000,
        (base + 40) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let reset = prom_query(&app, "resets(range_resets{case=\"reset\"}[60s])", base + 60).await;
    assert_eq!(reset.0, StatusCode::OK, "{}", reset.1);
    assert_eq!(
        reset.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "reset"}, "value": [base + 60, "1"]}])
    );
    for (case, expected) in [
        ("steady", "0"),
        ("repeated", "1"),
        ("singleton", "0"),
        ("nan", "0"),
        ("zero_sign", "0"),
        ("pos_inf", "0"),
        ("inf_drop", "1"),
        ("neg_inf", "1"),
    ] {
        let response = prom_query(
            &app,
            &format!("resets(range_resets{{case=\"{case}\"}}[60s])"),
            base + 60,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert_eq!(
            response.1["data"]["result"][0]["metric"]["__name__"],
            Value::Null
        );
    }
    let boundary = prom_query(&app, "resets(range_resets{case=\"reset\"}[40s])", base + 50).await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(boundary.1["data"]["result"][0]["value"][1], "1");
    let offset = prom_query(
        &app,
        "resets(range_resets{case=\"reset\"}[40s] offset 10s)",
        base + 60,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(offset.1, reset.1);
    let subquery = prom_query(
        &app,
        "resets(range_resets{case=\"reset\"}[40s:10s])",
        base + 60,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(subquery.1["data"]["result"][0]["value"][1], "1");
    let range = prom_query_range(
        &app,
        "resets(range_resets{case=\"reset\"}[40s])",
        base + 50,
        base + 60,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "reset"},
            "values": [[base + 50, "1"], [base + 60, "1"]]
        }])
    );
    let invalid = prom_query(&app, "resets(range_resets)", base + 60).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "resets(range_resets{case=\"reset\"}[60s])",
        base + 60,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 1 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "resets(range_resets{case=\"reset\"}[60s])",
            base + 60,
        )
        .await
        .1,
        reset.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_abs_transforms_float_vectors_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_abs.db");
    let base = 1_700_800_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_abs{{case=\"positive\"}} 2 {}\n",
            "transform_abs{{case=\"negative\"}} -3 {}\n",
            "transform_abs{{case=\"negative\"}} -4 {}\n",
            "transform_abs{{case=\"negative_zero\"}} -0 {}\n",
            "transform_abs{{case=\"nan\"}} NaN {}\n",
            "transform_abs{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_abs{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (case, expected) in [
        ("positive", "2"),
        ("negative", "3"),
        ("negative_zero", "0"),
        ("nan", "NaN"),
        ("positive_inf", "+Inf"),
        ("negative_inf", "+Inf"),
    ] {
        let response = prom_query(
            &app,
            &format!("abs(transform_abs{{case=\"{case}\"}})"),
            base,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "vector");
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(
            response.1["data"]["result"][0]["value"],
            serde_json::json!([base, expected])
        );
    }

    let range = prom_query_range(
        &app,
        "abs(transform_abs{case=\"negative\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "negative"},
            "values": [[base, "3"], [base + 10, "4"]]
        }])
    );

    let nested = prom_query(
        &app,
        "avg_over_time(abs(transform_abs{case=\"negative\"})[20s:10s])",
        base + 10,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"],
        serde_json::json!([{"metric": {"case": "negative"}, "value": [base + 10, "3.5"]}])
    );

    for query in ["abs(1)", "abs(transform_abs[1m])"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "abs(transform_abs)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit 1 exceeded"));

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result =
        prom_query(&reopened_app, "abs(transform_abs{case=\"negative\"})", base).await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "3");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_rounding_functions_match_float_and_step_semantics() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_rounding.db");
    let base = 1_700_810_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_round{{case=\"negative\"}} -1.6 {}\n",
            "transform_round{{case=\"negative\"}} -2.6 {}\n",
            "transform_round{{case=\"negative_tie\"}} -1.5 {}\n",
            "transform_round{{case=\"negative_zero\"}} -0 {}\n",
            "transform_round{{case=\"positive\"}} 1.6 {}\n",
            "transform_round{{case=\"positive_tie\"}} 1.5 {}\n",
            "transform_round{{case=\"nan\"}} NaN {}\n",
            "transform_round{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_round{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (function, case, expected) in [
        ("ceil", "negative", "-1"),
        ("floor", "negative", "-2"),
        ("round", "negative", "-2"),
        ("round", "negative_tie", "-1"),
        ("ceil", "positive", "2"),
        ("floor", "positive", "1"),
        ("round", "positive", "2"),
        ("round", "positive_tie", "2"),
        ("ceil", "negative_zero", "-0"),
        ("floor", "negative_zero", "-0"),
        ("round", "negative_zero", "0"),
        ("ceil", "nan", "NaN"),
        ("floor", "positive_inf", "+Inf"),
        ("round", "negative_inf", "-Inf"),
    ] {
        let response = prom_query(
            &app,
            &format!("{function}(transform_round{{case=\"{case}\"}})"),
            base,
        )
        .await;
        assert_eq!(
            response.0,
            StatusCode::OK,
            "{function}/{case}: {}",
            response.1
        );
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    for (case, expected) in [("negative", "-1.5"), ("positive", "1.5")] {
        let response = prom_query(
            &app,
            &format!("round(transform_round{{case=\"{case}\"}}, 1 / 2)"),
            base,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{case}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }
    for (step, expected) in [
        ("0", "NaN"),
        ("-0", "NaN"),
        ("NaN", "NaN"),
        ("Inf", "NaN"),
        ("-0.5", "1.5"),
    ] {
        let response = prom_query(
            &app,
            &format!("round(transform_round{{case=\"positive\"}}, {step})"),
            base,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{step}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let range = prom_query_range(
        &app,
        "ceil(transform_round{case=\"negative\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "negative"},
            "values": [[base, "-1"], [base + 10, "-2"]]
        }])
    );
    let nested = prom_query(
        &app,
        "round(abs(transform_round{case=\"negative\"}), 0.5)",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "1.5");

    for query in [
        "ceil(1)",
        "floor(transform_round[1m])",
        "round(transform_round, transform_round)",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "round(transform_round, 0.5)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "round(transform_round{case=\"negative_tie\"})",
        base,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "-1");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_clamp_functions_bound_ieee_vectors_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_clamp.db");
    let base = 1_700_820_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_clamp{{case=\"below\"}} -2 {}\n",
            "transform_clamp{{case=\"below\"}} -3 {}\n",
            "transform_clamp{{case=\"inside\"}} 2 {}\n",
            "transform_clamp{{case=\"above\"}} 8 {}\n",
            "transform_clamp{{case=\"negative_zero\"}} -0 {}\n",
            "transform_clamp{{case=\"positive_zero\"}} 0 {}\n",
            "transform_clamp{{case=\"nan\"}} NaN {}\n",
            "transform_clamp{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_clamp{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (function, case, expected) in [
        ("clamp", "below", "0"),
        ("clamp", "inside", "2"),
        ("clamp", "above", "5"),
        ("clamp", "negative_zero", "0"),
        ("clamp", "nan", "NaN"),
        ("clamp", "positive_inf", "5"),
        ("clamp", "negative_inf", "0"),
        ("clamp_min", "below", "0"),
        ("clamp_min", "negative_zero", "0"),
        ("clamp_min", "positive_inf", "+Inf"),
        ("clamp_max", "above", "5"),
        ("clamp_max", "negative_inf", "-Inf"),
    ] {
        let expression = if function == "clamp" {
            format!("clamp(transform_clamp{{case=\"{case}\"}}, 0, 5)")
        } else if function == "clamp_min" {
            format!("clamp_min(transform_clamp{{case=\"{case}\"}}, 0)")
        } else {
            format!("clamp_max(transform_clamp{{case=\"{case}\"}}, 5)")
        };
        let response = prom_query(&app, &expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let negative_zero = prom_query(
        &app,
        "clamp_max(transform_clamp{case=\"positive_zero\"}, -0)",
        base,
    )
    .await;
    assert_eq!(negative_zero.0, StatusCode::OK, "{}", negative_zero.1);
    assert_eq!(negative_zero.1["data"]["result"][0]["value"][1], "-0");

    let empty = prom_query(&app, "clamp(transform_clamp, 5, 0)", base).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let range = prom_query_range(
        &app,
        "clamp(transform_clamp{case=\"below\"}, -2.5, -1)",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "below"},
            "values": [[base, "-2"], [base + 10, "-2.5"]]
        }])
    );
    let nested = prom_query(
        &app,
        "clamp_max(abs(transform_clamp{case=\"below\"}), 1 + 1)",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "2");

    for query in [
        "clamp(1, 0, 5)",
        "clamp_min(transform_clamp[1m], 0)",
        "clamp_max(transform_clamp, transform_clamp)",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "clamp(transform_clamp, 0, 5)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "clamp(transform_clamp{case=\"above\"}, 0, 5)",
        base,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "5");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_math_transforms_match_domains_ieee_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_math.db");
    let base = 1_700_830_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_math{{case=\"sqrt\"}} 4 {}\n",
            "transform_math{{case=\"sqrt\"}} 9 {}\n",
            "transform_math{{case=\"zero\"}} 0 {}\n",
            "transform_math{{case=\"negative_zero\"}} -0 {}\n",
            "transform_math{{case=\"one\"}} 1 {}\n",
            "transform_math{{case=\"eight\"}} 8 {}\n",
            "transform_math{{case=\"hundred\"}} 100 {}\n",
            "transform_math{{case=\"negative\"}} -4 {}\n",
            "transform_math{{case=\"nan\"}} NaN {}\n",
            "transform_math{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_math{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (expression, case, expected) in [
        ("sqrt(transform_math{case=\"sqrt\"})", "sqrt", "2"),
        ("exp(transform_math{case=\"zero\"})", "zero", "1"),
        ("ln(transform_math{case=\"one\"})", "one", "0"),
        ("log2(transform_math{case=\"eight\"})", "eight", "3"),
        ("log10(transform_math{case=\"hundred\"})", "hundred", "2"),
        ("sqrt(transform_math{case=\"negative\"})", "negative", "NaN"),
        (
            "sqrt(transform_math{case=\"negative_zero\"})",
            "negative_zero",
            "-0",
        ),
        (
            "sqrt(transform_math{case=\"positive_inf\"})",
            "positive_inf",
            "+Inf",
        ),
        (
            "sqrt(transform_math{case=\"negative_inf\"})",
            "negative_inf",
            "NaN",
        ),
        (
            "exp(transform_math{case=\"negative_inf\"})",
            "negative_inf",
            "0",
        ),
        ("ln(transform_math{case=\"zero\"})", "zero", "-Inf"),
        (
            "ln(transform_math{case=\"negative_zero\"})",
            "negative_zero",
            "-Inf",
        ),
        ("log2(transform_math{case=\"negative\"})", "negative", "NaN"),
        ("log10(transform_math{case=\"nan\"})", "nan", "NaN"),
    ] {
        let response = prom_query(&app, expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let range = prom_query_range(
        &app,
        "sqrt(transform_math{case=\"sqrt\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "sqrt"},
            "values": [[base, "2"], [base + 10, "3"]]
        }])
    );
    let nested = prom_query(&app, "ln(exp(transform_math{case=\"zero\"}))", base).await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0");

    for query in [
        "sqrt(1)",
        "exp(transform_math[1m])",
        "ln(transform_math, 1)",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "sqrt(transform_math)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "log10(transform_math{case=\"hundred\"})",
        base,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "2");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_sgn_preserves_ieee_signs_ranges_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_sgn.db");
    let base = 1_700_840_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_sgn{{case=\"negative\"}} -2 {}\n",
            "transform_sgn{{case=\"negative\"}} -3 {}\n",
            "transform_sgn{{case=\"positive\"}} 2 {}\n",
            "transform_sgn{{case=\"negative_zero\"}} -0 {}\n",
            "transform_sgn{{case=\"positive_zero\"}} 0 {}\n",
            "transform_sgn{{case=\"nan\"}} NaN {}\n",
            "transform_sgn{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_sgn{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (case, expected) in [
        ("negative", "-1"),
        ("positive", "1"),
        ("negative_zero", "-0"),
        ("positive_zero", "0"),
        ("nan", "NaN"),
        ("positive_inf", "1"),
        ("negative_inf", "-1"),
    ] {
        let expression = format!("sgn(transform_sgn{{case=\"{case}\"}})");
        let response = prom_query(&app, &expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let range = prom_query_range(
        &app,
        "sgn(transform_sgn{case=\"negative\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "negative"},
            "values": [[base, "-1"], [base + 10, "-1"]]
        }])
    );
    let nested = prom_query(&app, "abs(sgn(transform_sgn{case=\"negative\"}))", base).await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "1");

    for query in ["sgn(1)", "sgn(transform_sgn[1m])", "sgn(transform_sgn, 1)"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "sgn(transform_sgn)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "sgn(transform_sgn{case=\"negative_inf\"})",
        base,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "-1");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_inverse_transforms_pin_domains_ieee_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_inverse.db");
    let base = 1_700_850_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_inverse{{case=\"range\"}} 0 {}\n",
            "transform_inverse{{case=\"range\"}} 1 {}\n",
            "transform_inverse{{case=\"negative_one\"}} -1 {}\n",
            "transform_inverse{{case=\"negative_zero\"}} -0 {}\n",
            "transform_inverse{{case=\"zero\"}} 0 {}\n",
            "transform_inverse{{case=\"half\"}} 0.5 {}\n",
            "transform_inverse{{case=\"one\"}} 1 {}\n",
            "transform_inverse{{case=\"two\"}} 2 {}\n",
            "transform_inverse{{case=\"nan\"}} NaN {}\n",
            "transform_inverse{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_inverse{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (expression, case, expected) in [
        ("acos(transform_inverse{case=\"one\"})", "one", "0"),
        ("acosh(transform_inverse{case=\"one\"})", "one", "0"),
        (
            "asin(transform_inverse{case=\"one\"})",
            "one",
            "1.5707963267948966",
        ),
        (
            "asinh(transform_inverse{case=\"negative_zero\"})",
            "negative_zero",
            "-0",
        ),
        (
            "atan(transform_inverse{case=\"negative_inf\"})",
            "negative_inf",
            "-1.5707963267948966",
        ),
        ("atanh(transform_inverse{case=\"one\"})", "one", "+Inf"),
        ("acos(transform_inverse{case=\"two\"})", "two", "NaN"),
        ("acosh(transform_inverse{case=\"zero\"})", "zero", "NaN"),
        ("asin(transform_inverse{case=\"two\"})", "two", "NaN"),
        ("atanh(transform_inverse{case=\"two\"})", "two", "NaN"),
        (
            "asinh(transform_inverse{case=\"positive_inf\"})",
            "positive_inf",
            "+Inf",
        ),
        ("atan(transform_inverse{case=\"nan\"})", "nan", "NaN"),
    ] {
        let response = prom_query(&app, expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let range = prom_query_range(
        &app,
        "asin(transform_inverse{case=\"range\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "range"},
            "values": [[base, "0"], [base + 10, "1.5707963267948966"]]
        }])
    );
    let nested = prom_query(
        &app,
        "abs(asin(transform_inverse{case=\"negative_zero\"}))",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0");

    for query in [
        "acos(1)",
        "asinh(transform_inverse[1m])",
        "atan(transform_inverse, 1)",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "atan(transform_inverse)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "acosh(transform_inverse{case=\"one\"})",
        base,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "0");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_trig_transforms_pin_ieee_ranges_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_trig.db");
    let base = 1_700_860_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_trig{{case=\"range\"}} 0 {}\n",
            "transform_trig{{case=\"range\"}} 1.5707963267948966 {}\n",
            "transform_trig{{case=\"negative_zero\"}} -0 {}\n",
            "transform_trig{{case=\"zero\"}} 0 {}\n",
            "transform_trig{{case=\"one\"}} 1 {}\n",
            "transform_trig{{case=\"nan\"}} NaN {}\n",
            "transform_trig{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_trig{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (expression, case, expected) in [
        ("cos(transform_trig{case=\"zero\"})", "zero", "1"),
        (
            "cosh(transform_trig{case=\"negative_zero\"})",
            "negative_zero",
            "1",
        ),
        (
            "sin(transform_trig{case=\"negative_zero\"})",
            "negative_zero",
            "-0",
        ),
        (
            "sinh(transform_trig{case=\"negative_zero\"})",
            "negative_zero",
            "-0",
        ),
        (
            "tan(transform_trig{case=\"negative_zero\"})",
            "negative_zero",
            "-0",
        ),
        (
            "tanh(transform_trig{case=\"positive_inf\"})",
            "positive_inf",
            "1",
        ),
        (
            "tanh(transform_trig{case=\"negative_inf\"})",
            "negative_inf",
            "-1",
        ),
        (
            "cos(transform_trig{case=\"positive_inf\"})",
            "positive_inf",
            "NaN",
        ),
        (
            "sin(transform_trig{case=\"negative_inf\"})",
            "negative_inf",
            "NaN",
        ),
        (
            "tan(transform_trig{case=\"positive_inf\"})",
            "positive_inf",
            "NaN",
        ),
        (
            "cosh(transform_trig{case=\"positive_inf\"})",
            "positive_inf",
            "+Inf",
        ),
        (
            "sinh(transform_trig{case=\"negative_inf\"})",
            "negative_inf",
            "-Inf",
        ),
        ("tanh(transform_trig{case=\"nan\"})", "nan", "NaN"),
    ] {
        let response = prom_query(&app, expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let range = prom_query_range(
        &app,
        "sin(transform_trig{case=\"range\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "range"},
            "values": [[base, "0"], [base + 10, "1"]]
        }])
    );
    let nested = prom_query(
        &app,
        "abs(sin(transform_trig{case=\"negative_zero\"}))",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0");

    for query in [
        "cos(1)",
        "sinh(transform_trig[1m])",
        "tanh(transform_trig, 1)",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "sin(transform_trig)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "tanh(transform_trig{case=\"positive_inf\"})",
        base,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][0]["value"][1], "1");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_angle_transforms_and_pi_preserve_types_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_angles.db");
    let base = 1_700_870_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "transform_angle{{case=\"range\"}} 0 {}\n",
            "transform_angle{{case=\"range\"}} 3.141592653589793 {}\n",
            "transform_angle{{case=\"negative_zero\"}} -0 {}\n",
            "transform_angle{{case=\"degrees\"}} 180 {}\n",
            "transform_angle{{case=\"nan\"}} NaN {}\n",
            "transform_angle{{case=\"positive_inf\"}} +Inf {}\n",
            "transform_angle{{case=\"negative_inf\"}} -Inf {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (expression, case, expected) in [
        ("deg(transform_angle{case=\"range\"})", "range", "0"),
        (
            "rad(transform_angle{case=\"degrees\"})",
            "degrees",
            "3.141592653589793",
        ),
        (
            "deg(transform_angle{case=\"negative_zero\"})",
            "negative_zero",
            "-0",
        ),
        ("deg(transform_angle{case=\"nan\"})", "nan", "NaN"),
        (
            "rad(transform_angle{case=\"positive_inf\"})",
            "positive_inf",
            "+Inf",
        ),
        (
            "deg(transform_angle{case=\"negative_inf\"})",
            "negative_inf",
            "-Inf",
        ),
    ] {
        let response = prom_query(&app, expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({"case": case})
        );
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
    }

    let scalar = prom_query(&app, "pi()", base).await;
    assert_eq!(scalar.0, StatusCode::OK, "{}", scalar.1);
    assert_eq!(scalar.1["data"]["resultType"], "scalar");
    assert_eq!(
        scalar.1["data"]["result"],
        serde_json::json!([base, "3.141592653589793"])
    );
    let scalar_range = prom_query_range(&app, "pi()", base, base + 10, 10).await;
    assert_eq!(scalar_range.0, StatusCode::OK, "{}", scalar_range.1);
    assert_eq!(scalar_range.1["data"]["resultType"], "matrix");
    assert_eq!(
        scalar_range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base, "3.141592653589793"], [base + 10, "3.141592653589793"]]
        }])
    );

    let range = prom_query_range(
        &app,
        "deg(transform_angle{case=\"range\"})",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "range"},
            "values": [[base, "0"], [base + 10, "180"]]
        }])
    );
    let nested = prom_query(
        &app,
        "abs(rad(deg(transform_angle{case=\"negative_zero\"})))",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0");

    for query in ["deg(1)", "rad(transform_angle[1m])", "pi(1)"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "deg(transform_angle)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(&reopened_app, "pi()", base).await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(reopened_result.1["data"]["result"][1], "3.141592653589793");
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_label_replace_pins_regex_labels_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_label_replace.db");
    let base = 1_700_880_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "label_replace_metric{{case=\"capture\",service=\"api:west\",zone=\"old\"}} 1 {}\n",
            "label_replace_metric{{case=\"capture\",service=\"api:west\",zone=\"old\"}} 6 {}\n",
            "label_replace_metric{{case=\"missing\"}} 2 {}\n",
            "label_replace_metric{{case=\"empty\",service=\"\"}} 3 {}\n",
            "label_replace_metric{{case=\"unmatched\",service=\"api\"}} 4 {}\n",
            "label_replace_metric{{case=\"named\",service=\"west-api\"}} 5 {}\n",
            "label_replace_metric{{case=\"newline\",service=\"api\\nwest\"}} 7 {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let capture = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"zone\", \"$2-$1\", \"service\", \"([^:]+):([^:]+)\")",
        base,
    )
    .await;
    assert_eq!(capture.0, StatusCode::OK, "{}", capture.1);
    assert_eq!(
        capture.1["data"]["result"],
        serde_json::json!([{
            "metric": {
                "__name__": "label_replace_metric",
                "case": "capture",
                "service": "api:west",
                "zone": "west-api"
            },
            "value": [base, "1"]
        }])
    );

    for (case, source_regex, replacement, expected) in [
        (
            "missing",
            "^$",
            "missing",
            serde_json::json!({
                "__name__": "label_replace_metric", "case": "missing", "zone": "missing"
            }),
        ),
        (
            "empty",
            "^$",
            "empty",
            serde_json::json!({
                "__name__": "label_replace_metric", "case": "empty", "service": "", "zone": "empty"
            }),
        ),
        (
            "unmatched",
            "([^:]+):([^:]+)",
            "$2-$1",
            serde_json::json!({
                "__name__": "label_replace_metric", "case": "unmatched", "service": "api"
            }),
        ),
    ] {
        let expression = format!(
            "label_replace(label_replace_metric{{case=\"{case}\"}}, \"zone\", \"{replacement}\", \"service\", \"{source_regex}\")"
        );
        let response = prom_query(&app, &expression, base).await;
        assert_eq!(response.0, StatusCode::OK, "{expression}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["metric"], expected);
    }

    let deleted = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"zone\", \"\", \"service\", \".*\")",
        base,
    )
    .await;
    assert_eq!(deleted.0, StatusCode::OK, "{}", deleted.1);
    assert_eq!(
        deleted.1["data"]["result"][0]["metric"],
        serde_json::json!({
            "__name__": "label_replace_metric", "case": "capture", "service": "api:west"
        })
    );
    let renamed = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"__name__\", \"renamed_$1\", \"case\", \"(.*)\")",
        base,
    )
    .await;
    assert_eq!(renamed.0, StatusCode::OK, "{}", renamed.1);
    assert_eq!(
        renamed.1["data"]["result"][0]["metric"]["__name__"],
        "renamed_capture"
    );
    let from_name = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"original\", \"${1}_copy\", \"__name__\", \"(.*)\")",
        base,
    )
    .await;
    assert_eq!(from_name.0, StatusCode::OK, "{}", from_name.1);
    assert_eq!(
        from_name.1["data"]["result"][0]["metric"]["original"],
        "label_replace_metric_copy"
    );
    let replacement_escapes = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"expanded\", \"$$$1-${missing}-$\", \"service\", \"(.*)\")",
        base,
    )
    .await;
    assert_eq!(
        replacement_escapes.0,
        StatusCode::OK,
        "{}",
        replacement_escapes.1
    );
    assert_eq!(
        replacement_escapes.1["data"]["result"][0]["metric"]["expanded"],
        "$api:west--$"
    );
    let named = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"named\"}, \"region\", \"$region\", \"service\", \"(?P<region>[^-]+)-.*\")",
        base,
    )
    .await;
    assert_eq!(named.0, StatusCode::OK, "{}", named.1);
    assert_eq!(named.1["data"]["result"][0]["metric"]["region"], "west");
    let dot_all = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"newline\"}, \"region\", \"$1\", \"service\", \"api.(.*)\")",
        base,
    )
    .await;
    assert_eq!(dot_all.0, StatusCode::OK, "{}", dot_all.1);
    assert_eq!(dot_all.1["data"]["result"][0]["metric"]["region"], "west");
    let nested = prom_query(
        &app,
        "label_replace(label_replace(label_replace_metric{case=\"capture\"}, \"node\", \"$1\", \"service\", \"(.*)\"), \"region\", \"$1\", \"node\", \"[^:]+:(.*)\")",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["metric"]["region"], "west");
    let utf8_name = prom_query(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"bad-name\", \"accepted\", \"service\", \".*\")",
        base,
    )
    .await;
    assert_eq!(utf8_name.0, StatusCode::OK, "{}", utf8_name.1);
    assert_eq!(
        utf8_name.1["data"]["result"][0]["metric"]["bad-name"],
        "accepted"
    );

    let range = prom_query_range(
        &app,
        "label_replace(label_replace_metric{case=\"capture\"}, \"zone\", \"$2-$1\", \"service\", \"([^:]+):([^:]+)\")",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0],
        serde_json::json!({
            "metric": {
                "__name__": "label_replace_metric",
                "case": "capture",
                "service": "api:west",
                "zone": "west-api"
            },
            "values": [[base, "1"], [base + 10, "6"]]
        })
    );

    for query in [
        "label_replace(1, \"zone\", \"x\", \"service\", \".*\")",
        "label_replace(label_replace_metric[1m], \"zone\", \"x\", \"service\", \".*\")",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    for query in [
        "label_replace(label_replace_metric, \"zone\", \"x\", \"service\", \"(\")",
        "label_replace(label_replace_metric, \"\", \"x\", \"service\", \".*\")",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(
            invalid.0,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{query}: {}",
            invalid.1
        );
        assert_eq!(invalid.1["errorType"], "execution");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "label_replace(label_replace_metric, \"zone\", \"x\", \"service\", \".*\")",
        base,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    let response_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_response_bytes: 256,
            ..PromQueryLimits::default()
        },
    );
    let repeated_captures = "$1".repeat(100);
    let inflated = prom_query(
        &response_limited,
        &format!(
            "label_replace(label_replace_metric{{case=\"capture\"}}, \"expanded\", \"{repeated_captures}\", \"service\", \"(.*)\")"
        ),
        base,
    )
    .await;
    assert_eq!(
        inflated.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        inflated.1
    );
    assert!(
        inflated.1["error"]
            .as_str()
            .unwrap()
            .contains("response-size limit"),
        "{}",
        inflated.1
    );

    drop((response_limited, limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "label_replace(label_replace_metric{case=\"capture\"}, \"zone\", \"$2-$1\", \"service\", \"([^:]+):([^:]+)\")",
            base,
        )
        .await
        .1,
        capture.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_label_join_pins_sources_names_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_label_join.db");
    let base = 1_700_890_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "label_join_metric{{case=\"both\",service=\"api\",zone=\"west\",joined=\"old\"}} 1 {}\n",
            "label_join_metric{{case=\"both\",service=\"api\",zone=\"west\",joined=\"old\"}} 6 {}\n",
            "label_join_metric{{case=\"missing\",service=\"api\"}} 2 {}\n",
            "label_join_metric{{case=\"empty\",service=\"\",zone=\"\"}} 3 {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let joined = prom_query(
        &app,
        "label_join(label_join_metric{case=\"both\"}, \"joined\", \"/\", \"service\", \"zone\")",
        base,
    )
    .await;
    assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
    assert_eq!(
        joined.1["data"]["result"],
        serde_json::json!([{
            "metric": {
                "__name__": "label_join_metric",
                "case": "both",
                "joined": "api/west",
                "service": "api",
                "zone": "west"
            },
            "value": [base, "1"]
        }])
    );

    for (query, expected) in [
        (
            "label_join(label_join_metric{case=\"missing\"}, \"joined\", \"/\", \"service\", \"zone\")",
            serde_json::json!({
                "__name__": "label_join_metric", "case": "missing", "joined": "api/", "service": "api"
            }),
        ),
        (
            "label_join(label_join_metric{case=\"empty\"}, \"joined\", \"/\", \"service\", \"zone\")",
            serde_json::json!({
                "__name__": "label_join_metric", "case": "empty", "joined": "/", "service": "", "zone": ""
            }),
        ),
        (
            "label_join(label_join_metric{case=\"both\"}, \"joined\", \"/\", \"service\", \"service\")",
            serde_json::json!({
                "__name__": "label_join_metric", "case": "both", "joined": "api/api", "service": "api", "zone": "west"
            }),
        ),
        (
            "label_join(label_join_metric{case=\"both\"}, \"original\", \":\", \"__name__\", \"case\")",
            serde_json::json!({
                "__name__": "label_join_metric", "case": "both", "joined": "old", "original": "label_join_metric:both", "service": "api", "zone": "west"
            }),
        ),
        (
            "label_join(label_join_metric{case=\"both\"}, \"__name__\", \":\", \"case\", \"service\")",
            serde_json::json!({
                "__name__": "both:api", "case": "both", "joined": "old", "service": "api", "zone": "west"
            }),
        ),
        (
            "label_join(label_join_metric{case=\"both\"}, \"zone\", \":\", \"zone\", \"service\")",
            serde_json::json!({
                "__name__": "label_join_metric", "case": "both", "joined": "old", "service": "api", "zone": "west:api"
            }),
        ),
        (
            "label_join(label_join_metric{case=\"both\"}, \"joined\", \"\")",
            serde_json::json!({
                "__name__": "label_join_metric", "case": "both", "service": "api", "zone": "west"
            }),
        ),
        (
            "label_join(label_join_metric{case=\"both\"}, \"bad-name\", \"\", \"service\", \"zone\")",
            serde_json::json!({
                "__name__": "label_join_metric", "bad-name": "apiwest", "case": "both", "joined": "old", "service": "api", "zone": "west"
            }),
        ),
    ] {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["metric"], expected);
    }

    let nested = prom_query(
        &app,
        "label_replace(label_join(label_join_metric{case=\"both\"}, \"node\", \"-\", \"service\", \"zone\"), \"region\", \"$1\", \"node\", \"[^-]+-(.*)\")",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["metric"]["region"], "west");

    let range = prom_query_range(
        &app,
        "label_join(label_join_metric{case=\"both\"}, \"joined\", \"/\", \"service\", \"zone\")",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0],
        serde_json::json!({
            "metric": {
                "__name__": "label_join_metric", "case": "both", "joined": "api/west", "service": "api", "zone": "west"
            },
            "values": [[base, "1"], [base + 10, "6"]]
        })
    );

    for query in [
        "label_join(1, \"joined\", \"/\", \"service\")",
        "label_join(label_join_metric[1m], \"joined\", \"/\", \"service\")",
        "label_join(label_join_metric, \"joined\", 1, \"service\")",
    ] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let invalid = prom_query(
        &app,
        "label_join(label_join_metric, \"\", \"/\", \"service\")",
        base,
    )
    .await;
    assert_eq!(invalid.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "execution");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "label_join(label_join_metric, \"joined\", \"/\", \"service\", \"zone\")",
        base,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );

    let response_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_response_bytes: 256,
            ..PromQueryLimits::default()
        },
    );
    let sources = (0..100)
        .map(|_| "\"service\"")
        .collect::<Vec<_>>()
        .join(",");
    let inflated = prom_query(
        &response_limited,
        &format!("label_join(label_join_metric{{case=\"both\"}}, \"joined\", \"/\", {sources})"),
        base,
    )
    .await;
    assert_eq!(
        inflated.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        inflated.1
    );
    assert!(
        inflated.1["error"]
            .as_str()
            .unwrap()
            .contains("response-size limit"),
        "{}",
        inflated.1
    );
    assert_eq!(
        prom_query(
            &response_limited,
            "label_join(label_join_metric{case=\"both\"}, \"joined\", \"/\", \"service\", \"zone\")",
            base,
        )
        .await
        .0,
        StatusCode::OK
    );

    drop((response_limited, limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "label_join(label_join_metric{case=\"both\"}, \"joined\", \"/\", \"service\", \"zone\")",
            base,
        )
        .await
        .1,
        joined.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_absent_derives_labels_per_step_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_absent.db");
    let base = 1_700_900_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "absent_metric{{case=\"present\",service=\"api\"}} 1 {}\n",
            "absent_metric{{case=\"late\",service=\"api\"}} NaN {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let present = prom_query(&app, "absent(absent_metric{case=\"present\"})", base).await;
    assert_eq!(present.0, StatusCode::OK, "{}", present.1);
    assert_eq!(present.1["data"]["result"], serde_json::json!([]));

    let missing = prom_query(
        &app,
        "absent(absent_metric{case=\"missing\",service=\"worker\",zone!=\"east\",host=~\"web.*\"})",
        base,
    )
    .await;
    assert_eq!(missing.0, StatusCode::OK, "{}", missing.1);
    assert_eq!(
        missing.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "missing", "service": "worker"},
            "value": [base, "1"]
        }])
    );

    for (query, expected) in [
        (
            "absent({__name__=\"does_not_exist\",service=\"api\"})",
            serde_json::json!({"service": "api"}),
        ),
        (
            "absent(absent_metric{case=~\"missing\"})",
            serde_json::json!({}),
        ),
        (
            "absent({__name__=\"does_not_exist\",service=\"\"})",
            serde_json::json!({}),
        ),
        (
            "absent((absent_metric{case=\"missing\",service=\"api\"}))",
            serde_json::json!({"case": "missing", "service": "api"}),
        ),
        (
            "absent(abs(absent_metric{case=\"missing\"}))",
            serde_json::json!({}),
        ),
        (
            "absent(absent_metric{case=\"missing\",case!=\"other\"})",
            serde_json::json!({}),
        ),
    ] {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["metric"], expected);
        assert_eq!(
            response.1["data"]["result"][0]["value"],
            serde_json::json!([base, "1"])
        );
    }

    let nan_present = prom_query(&app, "absent(absent_metric{case=\"late\"})", base + 10).await;
    assert_eq!(nan_present.0, StatusCode::OK, "{}", nan_present.1);
    assert_eq!(nan_present.1["data"]["result"], serde_json::json!([]));

    let sparse = prom_query_range(
        &app,
        "absent(absent_metric{case=\"late\",service=\"api\"})",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(sparse.0, StatusCode::OK, "{}", sparse.1);
    assert_eq!(
        sparse.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "late", "service": "api"},
            "values": [[base, "1"]]
        }])
    );
    let absent_range = prom_query_range(
        &app,
        "absent(absent_metric{case=\"missing\",service=\"worker\"})",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(absent_range.0, StatusCode::OK, "{}", absent_range.1);
    assert_eq!(
        absent_range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 10, "1"], [base + 20, "1"]])
    );

    for query in ["absent(1)", "absent(absent_metric[1m])"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "absent(absent_metric{case=\"missing\"})",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("intermediate-work limit"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "absent(absent_metric{case=\"missing\",service=\"worker\"})",
            base,
        )
        .await
        .1,
        missing.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_absent_over_time_pins_windows_subqueries_limits_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_absent_over_time.db");
    let base = 1_700_910_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "absent_window{{case=\"boundary\",service=\"api\"}} 9 {}\n",
            "absent_window{{case=\"nan\",service=\"api\"}} NaN {}\n"
        ),
        base * 1_000,
        (base + 20) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let boundary = prom_query(
        &app,
        "absent_over_time(absent_window{case=\"boundary\",service=\"api\"}[10s])",
        base + 10,
    )
    .await;
    assert_eq!(boundary.0, StatusCode::OK, "{}", boundary.1);
    assert_eq!(
        boundary.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "boundary", "service": "api"},
            "value": [base + 10, "1"]
        }])
    );
    let included = prom_query(
        &app,
        "absent_over_time(absent_window{case=\"boundary\"}[10001ms])",
        base + 10,
    )
    .await;
    assert_eq!(included.0, StatusCode::OK, "{}", included.1);
    assert_eq!(included.1["data"]["result"], serde_json::json!([]));

    let missing = prom_query(
        &app,
        "absent_over_time(absent_window{case=\"missing\",service=\"worker\",zone!=\"east\",host=~\"web.*\"}[10s])",
        base + 20,
    )
    .await;
    assert_eq!(missing.0, StatusCode::OK, "{}", missing.1);
    assert_eq!(
        missing.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "missing", "service": "worker"},
            "value": [base + 20, "1"]
        }])
    );
    let nan_present = prom_query(
        &app,
        "absent_over_time(absent_window{case=\"nan\"}[10s])",
        base + 20,
    )
    .await;
    assert_eq!(nan_present.0, StatusCode::OK, "{}", nan_present.1);
    assert_eq!(nan_present.1["data"]["result"], serde_json::json!([]));

    let sparse = prom_query_range(
        &app,
        "absent_over_time(absent_window{case=\"boundary\"}[10s])",
        base,
        base + 30,
        10,
    )
    .await;
    assert_eq!(sparse.0, StatusCode::OK, "{}", sparse.1);
    assert_eq!(
        sparse.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "boundary"},
            "values": [[base + 10, "1"], [base + 20, "1"], [base + 30, "1"]]
        }])
    );

    let subquery = prom_query(
        &app,
        "absent_over_time((abs(absent_window{case=\"missing\"}))[20s:10s])",
        base + 20,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"][0]["metric"],
        serde_json::json!({})
    );

    for query in ["absent_over_time(absent_window)", "absent_over_time(1)"] {
        let invalid = prom_query(&app, query, base + 20).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            max_storage_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "absent_over_time(absent_window{case=\"missing\"}[10s])",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("intermediate-work limit"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "absent_over_time(absent_window{case=\"missing\",service=\"worker\"}[10s])",
            base + 20,
        )
        .await
        .1,
        missing.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_sort_orders_ieee_instants_not_range_matrices_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_sort.db");
    let base = 1_700_920_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "sort_metric{{case=\"negative_inf\"}} -Inf {}\n",
            "sort_metric{{case=\"negative\"}} -4 {}\n",
            "sort_metric{{case=\"negative_zero\"}} -0 {}\n",
            "sort_metric{{case=\"positive\"}} 2 {}\n",
            "sort_metric{{case=\"positive_inf\"}} +Inf {}\n",
            "sort_metric{{case=\"nan\"}} NaN {}\n",
            "sort_range{{host=\"a\"}} 1 {}\n",
            "sort_range{{host=\"a\"}} 10 {}\n",
            "sort_range{{host=\"b\"}} 2 {}\n",
            "sort_range{{host=\"b\"}} 0 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let selector = "sort_metric{case=~\"negative|positive|nan|negative_inf|positive_inf\"}";
    let ascending = prom_query(&app, &format!("sort({selector})"), base).await;
    assert_eq!(ascending.0, StatusCode::OK, "{}", ascending.1);
    assert_eq!(
        ascending.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "sort_metric", "case": "negative_inf"}, "value": [base, "-Inf"]},
            {"metric": {"__name__": "sort_metric", "case": "negative"}, "value": [base, "-4"]},
            {"metric": {"__name__": "sort_metric", "case": "positive"}, "value": [base, "2"]},
            {"metric": {"__name__": "sort_metric", "case": "positive_inf"}, "value": [base, "+Inf"]},
            {"metric": {"__name__": "sort_metric", "case": "nan"}, "value": [base, "NaN"]}
        ])
    );
    let descending = prom_query(&app, &format!("sort_desc({selector})"), base).await;
    assert_eq!(descending.0, StatusCode::OK, "{}", descending.1);
    assert_eq!(
        descending.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "sort_metric", "case": "positive_inf"}, "value": [base, "+Inf"]},
            {"metric": {"__name__": "sort_metric", "case": "positive"}, "value": [base, "2"]},
            {"metric": {"__name__": "sort_metric", "case": "negative"}, "value": [base, "-4"]},
            {"metric": {"__name__": "sort_metric", "case": "negative_inf"}, "value": [base, "-Inf"]},
            {"metric": {"__name__": "sort_metric", "case": "nan"}, "value": [base, "NaN"]}
        ])
    );

    let negative_zero = prom_query(&app, "sort(sort_metric{case=\"negative_zero\"})", base).await;
    assert_eq!(negative_zero.0, StatusCode::OK, "{}", negative_zero.1);
    assert_eq!(negative_zero.1["data"]["result"][0]["value"][1], "-0");
    let nested = prom_query(&app, "sort(abs(sort_metric{case=\"negative\"}))", base).await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"][0],
        serde_json::json!({"metric": {"case": "negative"}, "value": [base, "4"]})
    );
    let empty = prom_query(&app, "sort(sort_metric{case=\"missing\"})", base).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let range = prom_query_range(&app, "sort_desc(sort_range)", base, base + 10, 10).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([
            {"metric": {"__name__": "sort_range", "host": "a"}, "values": [[base, "1"], [base + 10, "10"]]},
            {"metric": {"__name__": "sort_range", "host": "b"}, "values": [[base, "2"], [base + 10, "0"]]}
        ])
    );
    assert_eq!(
        range.1["warnings"],
        serde_json::json!([
            "PromQL warning: sort is ineffective for range queries since results are always ordered by labels (1:1)"
        ])
    );
    let posted_range = post_form(
        &app,
        "/prometheus/api/v1/query_range",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "sort_desc(sort_range)")
            .append_pair("start", &base.to_string())
            .append_pair("end", &(base + 10).to_string())
            .append_pair("step", "10")
            .finish(),
    )
    .await;
    assert_eq!(posted_range, range);

    for query in ["sort(1)", "sort_desc(sort_metric[1m])"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 4,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, &format!("sort({selector})"), base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, &format!("sort({selector})"), base)
            .await
            .1,
        ascending.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_scalar_vector_convert_types_cardinality_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_scalar_vector.db");
    let base = 1_700_930_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "scalar_metric{{case=\"single\"}} 7 {}\n",
            "scalar_metric{{case=\"single\"}} 8 {}\n",
            "scalar_metric{{case=\"single\"}} 9 {}\n",
            "scalar_metric{{case=\"multi\",host=\"a\"}} 1 {}\n",
            "scalar_metric{{case=\"multi\",host=\"b\"}} 2 {}\n",
            "scalar_metric{{case=\"nan\"}} NaN {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 20) * 1_000,
        (base + 20) * 1_000,
        (base + 20) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let single = prom_query(&app, "scalar(scalar_metric{case=\"single\"})", base + 20).await;
    assert_eq!(single.0, StatusCode::OK, "{}", single.1);
    assert_eq!(
        single.1,
        serde_json::json!({
            "status": "success",
            "data": {"resultType": "scalar", "result": [base + 20, "9"]}
        })
    );
    for (query, value) in [
        ("scalar(scalar_metric{case=\"missing\"})", "NaN"),
        ("scalar(scalar_metric{case=\"multi\"})", "NaN"),
        ("scalar(scalar_metric{case=\"nan\"})", "NaN"),
    ] {
        let response = prom_query(&app, query, base + 20).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "scalar");
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([base + 20, value])
        );
    }

    let scalar_range = prom_query_range(
        &app,
        "scalar(scalar_metric{case=\"single\"})",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(scalar_range.0, StatusCode::OK, "{}", scalar_range.1);
    assert_eq!(
        scalar_range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base, "7"], [base + 10, "8"], [base + 20, "9"]]
        }])
    );

    let vector = prom_query(&app, "vector(2 + 3)", base + 20).await;
    assert_eq!(vector.0, StatusCode::OK, "{}", vector.1);
    assert_eq!(
        vector.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 20, "5"]}])
    );
    let vector_range = prom_query_range(&app, "vector(2)", base, base + 20, 10).await;
    assert_eq!(vector_range.0, StatusCode::OK, "{}", vector_range.1);
    assert_eq!(
        vector_range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base, "2"], [base + 10, "2"], [base + 20, "2"]]
        }])
    );
    let nested = prom_query(&app, "scalar(abs(vector(-2)))", base + 20).await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"],
        serde_json::json!([base + 20, "2"])
    );

    for query in ["scalar(1)", "vector(scalar_metric)"] {
        let invalid = prom_query(&app, query, base + 20).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            max_storage_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query_range(
        &limited,
        "scalar(scalar_metric{case=\"missing\"})",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("intermediate-work limit"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "scalar(scalar_metric{case=\"single\"})",
            base + 20,
        )
        .await
        .1,
        single.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_time_timestamp_pin_clock_provenance_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_time_timestamp.db");
    let base = 1_700_940_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "timestamp_metric{{case=\"direct\",host=\"a\"}} 7 {}\n",
            "timestamp_metric{{case=\"direct\",host=\"a\"}} 8 {}\n",
            "timestamp_metric{{case=\"direct\",host=\"a\"}} NaN {}\n",
            "timestamp_metric{{case=\"multi\",host=\"a\"}} 1 {}\n",
            "timestamp_metric{{case=\"multi\",host=\"b\"}} 2 {}\n"
        ),
        base * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 20) * 1_000,
        (base + 20) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let clock = prom_query(&app, "time()", base + 15).await;
    assert_eq!(clock.0, StatusCode::OK, "{}", clock.1);
    assert_eq!(
        clock.1,
        serde_json::json!({
            "status": "success",
            "data": {"resultType": "scalar", "result": [base + 15, (base + 15).to_string()]}
        })
    );

    let direct = prom_query(
        &app,
        "timestamp(timestamp_metric{case=\"direct\"})",
        base + 15,
    )
    .await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"],
        serde_json::json!([{
            "metric": {"case": "direct", "host": "a"},
            "value": [base + 15, (base + 10).to_string()]
        }])
    );
    let offset = prom_query(
        &app,
        "timestamp(timestamp_metric{case=\"direct\"} offset 10s)",
        base + 20,
    )
    .await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(
        offset.1["data"]["result"][0]["value"][1],
        (base + 10).to_string()
    );
    let anchored = prom_query(
        &app,
        &format!(
            "timestamp(timestamp_metric{{case=\"direct\"}} @ {})",
            base + 10
        ),
        base + 20,
    )
    .await;
    assert_eq!(anchored.0, StatusCode::OK, "{}", anchored.1);
    assert_eq!(
        anchored.1["data"]["result"][0]["value"][1],
        (base + 10).to_string()
    );

    let composed = prom_query(
        &app,
        "timestamp(abs(timestamp_metric{case=\"direct\"}))",
        base + 15,
    )
    .await;
    assert_eq!(composed.0, StatusCode::OK, "{}", composed.1);
    assert_eq!(
        composed.1["data"]["result"][0]["value"][1],
        (base + 15).to_string()
    );
    assert!(composed.1["data"]["result"][0]["metric"]["__name__"].is_null());
    let aggregated = prom_query(
        &app,
        "timestamp(sum(timestamp_metric{case=\"multi\"}))",
        base + 20,
    )
    .await;
    assert_eq!(aggregated.0, StatusCode::OK, "{}", aggregated.1);
    assert_eq!(
        aggregated.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "value": [base + 20, (base + 20).to_string()]
        }])
    );

    let range = prom_query_range(
        &app,
        "timestamp(timestamp_metric{case=\"direct\"})",
        base + 5,
        base + 20,
        5,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base + 5, base.to_string()],
            [base + 10, (base + 10).to_string()],
            [base + 15, (base + 10).to_string()],
            [base + 20, (base + 20).to_string()]
        ])
    );

    for query in ["time(1)", "timestamp(1)"] {
        let invalid = prom_query(&app, query, base + 20).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "timestamp(timestamp_metric{case=\"multi\"})",
        base + 20,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit"));

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "timestamp(timestamp_metric{case=\"direct\"})",
            base + 15,
        )
        .await
        .1,
        direct.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_calendar_part_one_uses_utc_defaults_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_calendar_part_one.db");
    // 2024-01-02 00:04:05 UTC (Tuesday).
    let base = 1_704_153_845_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "calendar_metric{{case=\"date\",host=\"a\"}} 90061.9 {}\n",
            "calendar_metric{{case=\"nan\",host=\"a\"}} NaN {}\n",
            "calendar_metric{{case=\"infinity\",host=\"a\"}} +Inf {}\n",
            "calendar_metric{{case=\"multi\",host=\"a\"}} 1 {}\n",
            "calendar_metric{{case=\"multi\",host=\"b\"}} 2 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let expected = [
        ("minute(calendar_metric{case=\"date\"})", "1"),
        ("hour(calendar_metric{case=\"date\"})", "1"),
        ("day_of_week(calendar_metric{case=\"date\"})", "5"),
        ("day_of_month(calendar_metric{case=\"date\"})", "2"),
        ("hour(vector(-0.1))", "0"),
        ("hour(calendar_metric{case=\"nan\"})", "15"),
        ("day_of_month(calendar_metric{case=\"infinity\"})", "4"),
        ("hour(vector(1e20))", "15"),
        ("day_of_month(vector(-1e20))", "4"),
        ("day_of_month(vector(-9223372036854775808))", "4"),
    ];
    let mut date_response = Value::Null;
    for (query, value) in expected {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["value"][1], value,
            "{query}"
        );
        assert!(response.1["data"]["result"][0]["metric"]["__name__"].is_null());
        if query.starts_with("minute(calendar_metric") {
            assert_eq!(
                response.1["data"]["result"][0]["metric"],
                serde_json::json!({"case": "date", "host": "a"})
            );
            date_response = response.1;
        }
    }

    for (query, value) in [
        ("minute()", "4"),
        ("hour()", "0"),
        ("day_of_week()", "2"),
        ("day_of_month()", "2"),
    ] {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({})
        );
        assert_eq!(
            response.1["data"]["result"][0]["value"][1], value,
            "{query}"
        );
    }

    let range = prom_query_range(
        &app,
        "abs(day_of_week(calendar_metric{case=\"date\"}))",
        base,
        base + 10,
        5,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "5"], [base + 5, "5"], [base + 10, "5"]])
    );

    for query in ["minute(1)", "hour(vector(1), vector(2))"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "minute(calendar_metric{case=\"multi\"})", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit"));

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "minute(calendar_metric{case=\"date\"})",
            base,
        )
        .await
        .1,
        date_response
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eight_promql_calendar_part_two_pins_leap_years_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eight_calendar_part_two.db");
    // 2024-01-02 00:04:05 UTC.
    let base = 1_704_153_845_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "calendar_two{{case=\"date\",host=\"a\"}} 90061.9 {}\n",
            "calendar_two{{case=\"leap\",host=\"a\"}} 1709208000 {}\n",
            "calendar_two{{case=\"multi\",host=\"a\"}} 1 {}\n",
            "calendar_two{{case=\"multi\",host=\"b\"}} 2 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let expected = [
        ("day_of_year(calendar_two{case=\"date\"})", "2"),
        ("day_of_year(calendar_two{case=\"leap\"})", "60"),
        ("days_in_month(calendar_two{case=\"leap\"})", "29"),
        ("month(calendar_two{case=\"date\"})", "1"),
        ("year(calendar_two{case=\"date\"})", "1970"),
        ("year(vector(-0.1))", "1970"),
        ("day_of_year(vector(NaN))", "339"),
        ("days_in_month(vector(+Inf))", "31"),
        ("month(vector(-Inf))", "12"),
        ("year(vector(-1e20))", "292277026596"),
    ];
    let mut date_response = Value::Null;
    for (query, value) in expected {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["value"][1], value,
            "{query}"
        );
        assert!(response.1["data"]["result"][0]["metric"]["__name__"].is_null());
        if query.starts_with("year(calendar_two{case=\"date\"") {
            assert_eq!(
                response.1["data"]["result"][0]["metric"],
                serde_json::json!({"case": "date", "host": "a"})
            );
            date_response = response.1;
        }
    }

    for (query, value) in [
        ("day_of_year()", "2"),
        ("days_in_month()", "31"),
        ("month()", "1"),
        ("year()", "2024"),
    ] {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({})
        );
        assert_eq!(
            response.1["data"]["result"][0]["value"][1], value,
            "{query}"
        );
    }

    let range = prom_query_range(
        &app,
        "abs(month(calendar_two{case=\"date\"}))",
        base,
        base + 10,
        5,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 5, "1"], [base + 10, "1"]])
    );

    for query in ["year(1)", "month(vector(1), vector(2))"] {
        let invalid = prom_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "year(calendar_two{case=\"multi\"})", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit"));

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "year(calendar_two{case=\"date\"})", base)
            .await
            .1,
        date_response
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_nine_promql_classic_histogram_quantile_matches_oracle_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_nine_histogram_quantile.db");
    let base = 1_700_900_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut fixture = format!(
        concat!(
            "contract_hist_bucket{{host=\"a\",le=\"0.1\"}} 5 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"0.1\"}} 8 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"0.1\"}} 10 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"0.5\"}} 10 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"0.5\"}} 16 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"0.5\"}} 20 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"1\"}} 15 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"1\"}} 24 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"1\"}} 30 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"+Inf\"}} 20 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"+Inf\"}} 32 {}\n",
            "contract_hist_bucket{{host=\"a\",le=\"+Inf\"}} 40 {}\n",
            "contract_hist_bucket{{host=\"b\",le=\"0.1\"}} 3 {}\n",
            "contract_hist_bucket{{host=\"b\",le=\"0.5\"}} 6 {}\n",
            "contract_hist_bucket{{host=\"b\",le=\"1\"}} 9 {}\n",
            "contract_hist_bucket{{host=\"b\",le=\"+Inf\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"missing\",le=\"1\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"missing\",le=\"2\"}} 20 {}\n",
            "contract_hist_special_bucket{{case=\"negative\",le=\"-5\"}} 2 {}\n",
            "contract_hist_special_bucket{{case=\"negative\",le=\"-1\"}} 4 {}\n",
            "contract_hist_special_bucket{{case=\"negative\",le=\"+Inf\"}} 4 {}\n",
            "contract_hist_special_bucket{{case=\"positive\",le=\"10\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"positive\",le=\"+Inf\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"decrease\",le=\"1\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"decrease\",le=\"2\"}} 9 {}\n",
            "contract_hist_special_bucket{{case=\"decrease\",le=\"+Inf\"}} 20 {}\n",
            "contract_hist_special_bucket{{case=\"duplicate\",le=\"1\"}} 3 {}\n",
            "contract_hist_special_bucket{{case=\"duplicate\",le=\"1.0\"}} 4 {}\n",
            "contract_hist_special_bucket{{case=\"duplicate\",le=\"2\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"duplicate\",le=\"+Inf\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"malformed\",le=\"bogus\"}} 9 {}\n",
            "contract_hist_special_bucket{{case=\"malformed\",le=\"1\"}} 5 {}\n",
            "contract_hist_special_bucket{{case=\"malformed\",le=\"+Inf\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"absent\"}} 123 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
    );
    fixture.push_str(&format!(
        concat!(
            "contract_hist_special_bucket{{case=\"tiny\",le=\"1\"}} 1000000000000 {}\n",
            "contract_hist_special_bucket{{case=\"tiny\",le=\"2\"}} 1000000000000.5 {}\n",
            "contract_hist_special_bucket{{case=\"tiny\",le=\"3\"}} 2000000000000 {}\n",
            "contract_hist_special_bucket{{case=\"tiny\",le=\"+Inf\"}} 3000000000000 {}\n",
            "contract_hist_special_bucket{{case=\"only_inf\",le=\"+Inf\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"zero\",le=\"1\"}} 0 {}\n",
            "contract_hist_special_bucket{{case=\"zero\",le=\"+Inf\"}} 0 {}\n",
            "contract_hist_special_bucket{{case=\"nan_count\",le=\"1\"}} NaN {}\n",
            "contract_hist_special_bucket{{case=\"nan_count\",le=\"2\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"nan_count\",le=\"+Inf\"}} 20 {}\n",
            "contract_hist_special_bucket{{case=\"infinite_total\",le=\"1\"}} 10 {}\n",
            "contract_hist_special_bucket{{case=\"infinite_total\",le=\"+Inf\"}} +Inf {}\n",
            "contract_hist_special_bucket{{case=\"infinite_finite\",le=\"1\"}} +Inf {}\n",
            "contract_hist_special_bucket{{case=\"infinite_finite\",le=\"+Inf\"}} +Inf {}\n",
            "contract_hist_other_bucket{{host=\"a\",le=\"10\"}} 10 {}\n",
            "contract_hist_other_bucket{{host=\"a\",le=\"+Inf\"}} 10 {}\n"
        ),
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
    ));
    for index in 0..12 {
        fixture.push_str(&format!(
            "contract_hist_special_bucket{{case=\"many_malformed\",le=\"bad{index:02}\"}} {index} {}\n",
            (base + 30) * 1_000
        ));
    }
    for source in ["a", "b"] {
        fixture.push_str(&format!(
            "contract_hist_special_bucket{{case=\"duplicate_malformed\",le=\"duplicate\",source=\"{source}\"}} 1 {}\n",
            (base + 30) * 1_000
        ));
    }
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let grouped = prom_query(
        &app,
        "histogram_quantile(0.5, contract_hist_bucket)",
        base + 30,
    )
    .await;
    assert_eq!(grouped.0, StatusCode::OK, "{}", grouped.1);
    assert_eq!(
        grouped.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a"}, "value": [base + 30, "0.5"]},
            {"metric": {"host": "b"}, "value": [base + 30, "0.3666666666666667"]}
        ])
    );
    let collision = prom_query(
        &app,
        "histogram_quantile(0.5, {__name__=~\"contract_hist(_other)?_bucket\",host=\"a\"})",
        base + 30,
    )
    .await;
    assert_eq!(
        collision.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        collision.1
    );
    assert_eq!(collision.1["errorType"], "execution");
    assert!(collision.1["error"]
        .as_str()
        .unwrap()
        .contains("vector cannot contain metrics with the same labelset"));

    for (case, quantile, expected) in [
        ("missing", "0.5", "NaN"),
        ("negative", "0.5", "-5"),
        ("positive", "0.5", "5"),
        ("decrease", "0.4", "0.8"),
        ("tiny", "0.5", "2.5"),
        ("duplicate", "0.5", "0.7142857142857143"),
        ("malformed", "0.5", "1"),
        ("only_inf", "0.5", "NaN"),
        ("zero", "0.5", "NaN"),
        ("nan_count", "0.5", "NaN"),
        ("infinite_total", "0.5", "1"),
        ("infinite_finite", "0.5", "NaN"),
    ] {
        let query = format!(
            "histogram_quantile({quantile}, contract_hist_special_bucket{{case=\"{case}\"}})"
        );
        let response = prom_query(&app, &query, base + 30).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        match case {
            "decrease" => assert_eq!(
                response.1["infos"],
                serde_json::json!([
                    "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets 2 to 2, with a max diff of 1, over 1 samples from 2023-11-25T08:13:50Z to 2023-11-25T08:13:50Z (1:25)"
                ])
            ),
            "malformed" => assert_eq!(
                response.1["warnings"],
                serde_json::json!([
                    "PromQL warning: bucket label \"le\" is missing or has a malformed value of \"bogus\" (1:25)"
                ])
            ),
            _ => {
                assert!(response.1.get("warnings").is_none(), "{query}: {}", response.1);
                assert!(response.1.get("infos").is_none(), "{query}: {}", response.1);
            }
        }
    }
    let absent = prom_query(
        &app,
        "histogram_quantile(0.5, contract_hist_special_bucket{case=\"absent\"})",
        base + 30,
    )
    .await;
    assert_eq!(absent.0, StatusCode::OK, "{}", absent.1);
    assert_eq!(absent.1["data"]["result"], serde_json::json!([]));
    assert_eq!(
        absent.1["warnings"],
        serde_json::json!([
            "PromQL warning: bucket label \"le\" is missing or has a malformed value of \"\" (1:25)"
        ])
    );

    let deduplicated = prom_query(
        &app,
        "histogram_quantile(0.5, contract_hist_special_bucket{case=\"duplicate_malformed\"})",
        base + 30,
    )
    .await;
    assert_eq!(deduplicated.0, StatusCode::OK, "{}", deduplicated.1);
    assert_eq!(deduplicated.1["data"]["result"], serde_json::json!([]));
    assert_eq!(
        deduplicated.1["warnings"],
        serde_json::json!([
            "PromQL warning: bucket label \"le\" is missing or has a malformed value of \"duplicate\" (1:25)"
        ])
    );

    let capped = prom_query(
        &app,
        "histogram_quantile(0.5, contract_hist_special_bucket{case=\"many_malformed\"})",
        base + 30,
    )
    .await;
    assert_eq!(capped.0, StatusCode::OK, "{}", capped.1);
    assert_eq!(capped.1["data"]["result"], serde_json::json!([]));
    let mut expected_capped: Vec<String> = (0..10)
        .map(|index| {
            format!(
                "PromQL warning: bucket label \"le\" is missing or has a malformed value of \"bad{index:02}\" (1:25)"
            )
        })
        .collect();
    expected_capped.push("2 more warning annotations omitted".into());
    assert_eq!(capped.1["warnings"], serde_json::json!(expected_capped));

    let range = prom_query_range(
        &app,
        "histogram_quantile(0.5, contract_hist_bucket{host=\"a\"})",
        base + 10,
        base + 30,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base + 10, "0.5"], [base + 20, "0.5"], [base + 30, "0.5"]])
    );
    let composed = prom_query(
        &app,
        "histogram_quantile(0.5, sum by (host, le) (rate(contract_hist_bucket[20s])))",
        base + 30,
    )
    .await;
    assert_eq!(composed.0, StatusCode::OK, "{}", composed.1);
    assert_eq!(
        composed.1["data"]["result"],
        serde_json::json!([{"metric": {"host": "a"}, "value": [base + 30, "0.5"]}])
    );
    let nested = prom_query(
        &app,
        "abs(histogram_quantile(0.5, contract_hist_bucket{host=\"a\"}))",
        base + 30,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0.5");

    for (quantile, expected) in [("-1", "-Inf"), ("2", "+Inf"), ("NaN", "NaN")] {
        let query = format!("histogram_quantile({quantile}, contract_hist_bucket{{host=\"a\"}})");
        let response = prom_query(&app, &query, base + 30).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert_eq!(
            response.1["warnings"],
            serde_json::json!([format!(
                "PromQL warning: quantile value should be between 0 and 1, got {quantile} (1:20)"
            )])
        );
    }
    let posted_invalid = post_form(
        &app,
        "/prometheus/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair(
                "query",
                "histogram_quantile(-1, contract_hist_bucket{host=\"a\"})",
            )
            .append_pair("time", &(base + 30).to_string())
            .finish(),
    )
    .await;
    assert_eq!(
        posted_invalid,
        prom_query(
            &app,
            "histogram_quantile(-1, contract_hist_bucket{host=\"a\"})",
            base + 30,
        )
        .await
    );
    for query in [
        "histogram_quantile(vector(0.5), contract_hist_bucket)",
        "histogram_quantile(0.5, 1)",
        "histogram_quantile(0.5)",
    ] {
        let invalid = prom_query(&app, query, base + 30).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "histogram_quantile(0.5, contract_hist_bucket{host=\"a\"})",
        base + 30,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit"));

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(
            &reopened_app,
            "histogram_quantile(0.5, contract_hist_bucket)",
            base + 30,
        )
        .await
        .1,
        grouped.1
    );
    assert_eq!(
        prom_query(
            &reopened_app,
            "histogram_quantile(0.5, contract_hist_special_bucket{case=\"duplicate_malformed\"})",
            base + 30,
        )
        .await,
        deduplicated
    );
    assert_eq!(
        prom_query(
            &reopened_app,
            "histogram_quantile(0.5, contract_hist_special_bucket{case=\"many_malformed\"})",
            base + 30,
        )
        .await,
        capped
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

async fn get_json(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn post_query(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(Request::post(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn post_json(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(Request::post(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn post_body(app: &axum::Router, path: &str, body: &[u8]) -> (StatusCode, Vec<u8>) {
    let response = app
        .clone()
        .oneshot(Request::post(path).body(Body::from(body.to_vec())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 11 * 1024 * 1024)
        .await
        .unwrap();
    (status, body.to_vec())
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eleven_promql_double_exponential_smoothing_is_explicitly_experimental() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_eleven_double_exponential_smoothing_experimental.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let query = "double_exponential_smoothing(vector(1)[1m:], 0.5, 0.1)";
    let expected = serde_json::json!({
        "status": "error",
        "errorType": "bad_data",
        "error": "invalid parameter \"query\": double_exponential_smoothing is experimental and is not enabled in the stable PromQL compatibility tier"
    });

    let get = prom_query(&app, query, 2).await;
    assert_eq!(get.0, StatusCode::BAD_REQUEST, "{}", get.1);
    assert_eq!(get.1, expected);
    let post = post_form(
        &app,
        "/api/v1/query",
        "query=double_exponential_smoothing%28vector%281%29%5B1m%3A%5D%2C0.5%2C0.1%29&time=2",
    )
    .await;
    assert_eq!(post.0, StatusCode::BAD_REQUEST, "{}", post.1);
    assert_eq!(post.1, expected);

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(prom_query(&reopened_app, query, 2).await.1, expected);
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fourteen_prometheus_rejects_metricsql_step_relative_durations() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_fourteen_metricsql_step.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let query = "count_over_time(oracle_temporal[5i])";
    let expected = serde_json::json!({
        "status": "error",
        "errorType": "bad_data",
        "error": "invalid parameter \"query\": 1:33: parse error: bad number or duration syntax: \"5\""
    });

    let get = prom_query_range(&app, query, 0, 4, 1).await;
    assert_eq!(get.0, StatusCode::BAD_REQUEST, "{}", get.1);
    assert_eq!(get.1, expected);
    let post = post_form(
        &app,
        "/prometheus/api/v1/query_range",
        "query=count_over_time%28oracle_temporal%5B5i%5D%29&start=0&end=4&step=1",
    )
    .await;
    assert_eq!(post.0, StatusCode::BAD_REQUEST, "{}", post.1);
    assert_eq!(post.1, expected);

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query_range(&reopened_app, query, 0, 4, 1).await.1,
        expected
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fourteen_quoted_utf8_names_ingest_query_catalog_compact_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_fourteen_quoted_utf8.db");
    let base = 1_701_400_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "{{\"oracle.metric/温度\",job=\"oracle\",\"node.name\"=\"東京\"}} 42 {}\n",
            "{{\"oracle.\\\"quoted\\\"\\\\温度\",job=\"oracle\",\"node.name\"=\"大阪\"}} 43 {}\n",
            "{{\"oracle_temporal\",job=\"oracle\"}} 7 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let cases = [
        (
            r#"{"oracle.metric/温度"}"#,
            serde_json::json!({
                "__name__": "oracle.metric/温度",
                "job": "oracle",
                "node.name": "東京"
            }),
            "42",
        ),
        (
            r#"{job="oracle","oracle.metric/温度","node.name"="東京"}"#,
            serde_json::json!({
                "__name__": "oracle.metric/温度",
                "job": "oracle",
                "node.name": "東京"
            }),
            "42",
        ),
        (
            r#"{"oracle.\"quoted\"\\温度"}"#,
            serde_json::json!({
                "__name__": "oracle.\"quoted\"\\温度",
                "job": "oracle",
                "node.name": "大阪"
            }),
            "43",
        ),
        (
            r#"{"oracle_temporal"}"#,
            serde_json::json!({"__name__": "oracle_temporal", "job": "oracle"}),
            "7",
        ),
    ];
    for (query, labels, value) in &cases {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "vector");
        assert_eq!(response.1["data"]["result"][0]["metric"], *labels);
        assert_eq!(
            response.1["data"]["result"][0]["value"],
            serde_json::json!([base, value])
        );
    }
    let range = prom_query_range(&app, r#"{"oracle.metric/温度"}"#, base, base, 1).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "42"]])
    );

    let malformed = prom_query(&app, r#"{"unterminated}"#, base).await;
    assert_eq!(malformed.0, StatusCode::BAD_REQUEST, "{}", malformed.1);
    assert_eq!(malformed.1["errorType"], "bad_data");

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    let conn = open_with_extension(&database, &extension);
    conn.execute(
        "INSERT INTO metric_samples(metric_samples) VALUES ('compact')",
        [],
    )
    .unwrap();
    let catalog = conn
        .prepare(
            "SELECT name, labels, min_ts, max_ts, points
               FROM timeless_series('metric_samples')
              ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(catalog.len(), 3);
    assert_eq!(catalog[0].0, "oracle.\"quoted\"\\温度");
    assert_eq!(
        serde_json::from_str::<Value>(&catalog[0].1).unwrap(),
        serde_json::json!({"job": "oracle", "node.name": "大阪"})
    );
    assert_eq!(catalog[1].0, "oracle.metric/温度");
    assert_eq!(
        serde_json::from_str::<Value>(&catalog[1].1).unwrap(),
        serde_json::json!({"job": "oracle", "node.name": "東京"})
    );
    assert_eq!(catalog[2].0, "oracle_temporal");
    assert_eq!(
        serde_json::from_str::<Value>(&catalog[2].1).unwrap(),
        serde_json::json!({"job": "oracle"})
    );
    for (_, _, min_ts, max_ts, points) in &catalog {
        assert_eq!((*min_ts, *max_ts, *points), (base, base, 1));
    }
    drop(conn);

    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    for (query, labels, value) in &cases {
        let response = prom_query(&reopened_app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["metric"], *labels);
        assert_eq!(
            response.1["data"]["result"][0]["value"],
            serde_json::json!([base, value])
        );
    }
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fourteen_promql_line_comments_match_get_post_range_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_fourteen_line_comments.db");
    let base = 1_701_400_100_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!("oracle_temporal{{job=\"oracle\"}} 7 {}\n", base * 1_000);
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let selector = "# leading comment\noracle_temporal # trailing comment";
    let selected = prom_query(&app, selector, base).await;
    assert_eq!(selected.0, StatusCode::OK, "{}", selected.1);
    assert_eq!(
        selected.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "oracle_temporal", "job": "oracle"},
            "value": [base, "7"]
        }])
    );

    let binary = prom_query(&app, "oracle_temporal\n# between operands\n+ 1", base).await;
    assert_eq!(binary.0, StatusCode::OK, "{}", binary.1);
    assert_eq!(
        binary.1["data"]["result"],
        serde_json::json!([{"metric": {"job": "oracle"}, "value": [base, "8"]}])
    );

    let commented_call = concat!(
        "sort # rate(fake[5m]) and an unmatched ) are comments\n",
        "(\n",
        "  # sort(fake) is not a call or an argument\n",
        "  oracle_temporal\n",
        ")"
    );
    let sorted = prom_query(&app, commented_call, base).await;
    assert_eq!(sorted.0, StatusCode::OK, "{}", sorted.1);
    assert_eq!(sorted.1, selected.1);

    let hash_in_string = prom_query(&app, r#"oracle_temporal{job=~"oracle#|oracle"}"#, base).await;
    assert_eq!(hash_in_string.0, StatusCode::OK, "{}", hash_in_string.1);
    assert_eq!(hash_in_string.1, selected.1);

    let post_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", commented_call)
        .append_pair("time", &base.to_string())
        .finish();
    let posted = post_form(&app, "/prometheus/api/v1/query", &post_params).await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(posted.1, selected.1);

    let range = prom_query_range(&app, selector, base, base, 1).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "oracle_temporal", "job": "oracle"},
            "values": [[base, "7"]]
        }])
    );

    let comment_only = prom_query(&app, "# only a comment", base).await;
    assert_eq!(
        comment_only.0,
        StatusCode::BAD_REQUEST,
        "{}",
        comment_only.1
    );
    assert_eq!(
        comment_only.1,
        serde_json::json!({
            "status": "error",
            "errorType": "bad_data",
            "error": "invalid parameter \"query\": unknown position: parse error: no expression found in input"
        })
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, commented_call, base).await.1,
        selected.1
    );
    assert_eq!(
        prom_query(&reopened_app, "# only a comment", base).await.1,
        comment_only.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fourteen_histogram_fraction_matches_classic_buckets_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fourteen_histogram_fraction.db");
    let base = 1_701_400_200_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        32,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut fixture = String::new();
    for (bound, count) in [("0.1", 10.0), ("0.5", 20.0), ("1", 30.0), ("+Inf", 40.0)] {
        fixture.push_str(&format!(
            "fraction_bucket{{host=\"a\",le=\"{bound}\"}} {} {}\n",
            count,
            base * 1_000
        ));
        fixture.push_str(&format!(
            "fraction_bucket{{host=\"a\",le=\"{bound}\"}} {} {}\n",
            count * 2.0,
            (base + 10) * 1_000
        ));
    }
    for (bound, count) in [("0.1", 2.0), ("0.5", 4.0), ("1", 6.0), ("+Inf", 8.0)] {
        fixture.push_str(&format!(
            "fraction_other_bucket{{host=\"a\",le=\"{bound}\"}} {count} {}\n",
            (base + 10) * 1_000
        ));
    }
    for (case, buckets) in [
        ("missing_inf", vec![("1", 10.0), ("2", 20.0)]),
        ("zero_total", vec![("1", 0.0), ("+Inf", 0.0)]),
        (
            "duplicate_bound",
            vec![("1", 3.0), ("1.0", 4.0), ("2", 10.0), ("+Inf", 10.0)],
        ),
        (
            "malformed_bound",
            vec![("bogus", 9.0), ("1", 5.0), ("+Inf", 10.0)],
        ),
    ] {
        for (bound, count) in buckets {
            fixture.push_str(&format!(
                "fraction_special_bucket{{case=\"{case}\",le=\"{bound}\"}} {count} {}\n",
                (base + 10) * 1_000
            ));
        }
    }
    fixture.push_str(&format!(
        "fraction_special_bucket{{case=\"absent_bound\"}} 123 {}\n",
        (base + 10) * 1_000
    ));
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (query, expected) in [
        ("histogram_fraction(0.1, 0.5, fraction_bucket)", "0.25"),
        ("histogram_fraction(0.25, 0.75, fraction_bucket)", "0.28125"),
        ("histogram_fraction(-Inf, +Inf, fraction_bucket)", "1"),
        ("histogram_fraction(1, 0.5, fraction_bucket)", "0"),
        ("histogram_fraction(NaN, 1, fraction_bucket)", "NaN"),
        (
            "histogram_fraction(0, 1, fraction_special_bucket{case=\"missing_inf\"})",
            "NaN",
        ),
        (
            "histogram_fraction(0, 1, fraction_special_bucket{case=\"zero_total\"})",
            "NaN",
        ),
        (
            "histogram_fraction(0, 1, fraction_special_bucket{case=\"duplicate_bound\"})",
            "0.7",
        ),
    ] {
        let response = prom_query(&app, query, base + 10).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert!(response.1["data"]["result"][0]["metric"]
            .get("__name__")
            .is_none());
    }

    let range = prom_query_range(
        &app,
        "histogram_fraction(0.1, 0.5, fraction_bucket)",
        base,
        base + 10,
        10,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a"},
            "values": [[base, "0.25"], [base + 10, "0.25"]]
        }])
    );
    let nested = prom_query(
        &app,
        "avg_over_time(histogram_fraction(0.1, 0.5, fraction_bucket)[10s:10s])",
        base + 10,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0.25");

    let warning_query = concat!(
        "histogram_fraction(0, 1, ",
        "fraction_special_bucket{case=~\"malformed_bound|absent_bound\"})"
    );
    let warnings = prom_query(&app, warning_query, base + 10).await;
    assert_eq!(warnings.0, StatusCode::OK, "{}", warnings.1);
    assert_eq!(warnings.1["data"]["result"][0]["value"][1], "0.5");
    assert_eq!(
        warnings.1["warnings"],
        serde_json::json!([
            "PromQL warning: bucket label \"le\" is missing or has a malformed value of \"\" (1:26)",
            "PromQL warning: bucket label \"le\" is missing or has a malformed value of \"bogus\" (1:26)"
        ])
    );

    let collision = prom_query(
        &app,
        "histogram_fraction(0, 1, {__name__=~\"fraction(_other)?_bucket\",host=\"a\"})",
        base + 10,
    )
    .await;
    assert_eq!(
        collision.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        collision.1
    );
    assert_eq!(collision.1["errorType"], "execution");
    assert!(collision.1["error"]
        .as_str()
        .unwrap()
        .contains("vector cannot contain metrics with the same labelset"));

    let post_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "histogram_fraction(0.1, 0.5, fraction_bucket)")
        .append_pair("time", &(base + 10).to_string())
        .finish();
    let posted = post_form(&app, "/prometheus/api/v1/query", &post_params).await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(posted.1["data"]["result"][0]["value"][1], "0.25");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 5,
            max_storage_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(
        &limited,
        "histogram_fraction(0.1, 0.5, fraction_bucket)",
        base + 10,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    assert!(
        rejected.1["error"]
            .as_str()
            .unwrap()
            .contains("work point limit 5 exceeded"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let conn = open_with_extension(&database, &extension);
    conn.execute(
        "INSERT INTO metric_samples(metric_samples) VALUES ('compact')",
        [],
    )
    .unwrap();
    drop(conn);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_result = prom_query(
        &reopened_app,
        "histogram_fraction(0.25, 0.75, fraction_bucket)",
        base + 10,
    )
    .await;
    assert_eq!(reopened_result.0, StatusCode::OK, "{}", reopened_result.1);
    assert_eq!(
        reopened_result.1["data"]["result"][0]["value"][1],
        "0.28125"
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fourteen_experimental_promql_functions_fail_stably_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fourteen_experimental_functions.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let cases = [
        ("start()", "function \"start\" is not enabled"),
        ("end()", "function \"end\" is not enabled"),
        (
            "start_timestamp()",
            "unknown function with name \"start_timestamp\"",
        ),
        ("step()", "function \"step\" is not enabled"),
        ("range()", "function \"range\" is not enabled"),
        ("min_of(1, 2)", "function \"min_of\" is not enabled"),
        ("max_of(1, 2)", "function \"max_of\" is not enabled"),
        (
            "histogram_quantiles(vector(1), \"quantile\", 0.5, 0.9)",
            "function \"histogram_quantiles\" is not enabled",
        ),
        (
            "mad_over_time(vector(1)[1m:])",
            "function \"mad_over_time\" is not enabled",
        ),
        (
            "ts_of_first_over_time(vector(1)[1m:])",
            "function \"ts_of_first_over_time\" is not enabled",
        ),
        (
            "ts_of_last_over_time(vector(1)[1m:])",
            "function \"ts_of_last_over_time\" is not enabled",
        ),
        (
            "ts_of_min_over_time(vector(1)[1m:])",
            "function \"ts_of_min_over_time\" is not enabled",
        ),
        (
            "ts_of_max_over_time(vector(1)[1m:])",
            "function \"ts_of_max_over_time\" is not enabled",
        ),
        (
            "sort_by_label(vector(1), \"instance\")",
            "function \"sort_by_label\" is not enabled",
        ),
        (
            "sort_by_label_desc(vector(1), \"instance\")",
            "function \"sort_by_label_desc\" is not enabled",
        ),
        (
            "info(vector(1))",
            "function \"info\" is not enabled",
        ),
        (
            "info(vector(1), {__name__=\"target_info\"})",
            "function \"info\" is not enabled",
        ),
        (
            "limitk(1, vector(1))",
            "limitk() is experimental and must be enabled with --enable-feature=promql-experimental-functions",
        ),
        (
            "limit_ratio by (host) (0.5, vector(1))",
            "limit_ratio() is experimental and must be enabled with --enable-feature=promql-experimental-functions",
        ),
        (
            "vector(1) + fill(0) vector(2)",
            "binop fill modifiers are experimental and not enabled",
        ),
        (
            "vector(1) + on(host) group_left(zone) fill_right(-0) vector(2)",
            "binop fill modifiers are experimental and not enabled",
        ),
    ];
    let stats_before_get_errors = storage.stats().await.unwrap();
    for (query, diagnostic) in cases {
        let response = prom_query(&app, query, 2).await;
        assert_eq!(
            response.0,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            response.1
        );
        assert_eq!(
            response.1,
            serde_json::json!({
                "status": "error",
                "errorType": "bad_data",
                "error": format!("invalid parameter \"query\": 1:1: parse error: {diagnostic}")
            })
        );
    }
    let stats_after_get_errors = storage.stats().await.unwrap();
    assert_eq!(
        stats_after_get_errors.extension_raw_batch_query_count
            - stats_before_get_errors.extension_raw_batch_query_count
            + stats_after_get_errors.extension_window_batch_query_count
            - stats_before_get_errors.extension_window_batch_query_count,
        0,
        "stable experimental-function GET failures must not reach storage"
    );

    let at_start = prom_query_range(&app, "missing_metric @ start()", 2, 4, 1).await;
    assert_eq!(at_start.0, StatusCode::OK, "{}", at_start.1);
    assert_eq!(at_start.1["data"]["result"], serde_json::json!([]));
    let at_end = prom_query_range(&app, "missing_metric @ end()", 2, 4, 1).await;
    assert_eq!(at_end.0, StatusCode::OK, "{}", at_end.1);
    assert_eq!(at_end.1["data"]["result"], serde_json::json!([]));

    let stats_before_post_errors = storage.stats().await.unwrap();
    for (query, diagnostic) in cases {
        let post_params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", "2")
            .finish();
        let posted = post_form(&app, "/prometheus/api/v1/query", &post_params).await;
        assert_eq!(posted.0, StatusCode::BAD_REQUEST, "{query}: {}", posted.1);
        assert!(posted.1["error"].as_str().unwrap().contains(diagnostic));
    }
    let stats_after_post_errors = storage.stats().await.unwrap();
    assert_eq!(
        stats_after_post_errors.extension_raw_batch_query_count
            - stats_before_post_errors.extension_raw_batch_query_count
            + stats_after_post_errors.extension_window_batch_query_count
            - stats_before_post_errors.extension_window_batch_query_count,
        0,
        "stable experimental-function POST failures must not reach storage"
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_stats_before = reopened.stats().await.unwrap();
    for (query, diagnostic) in cases {
        let response = prom_query(&reopened_app, query, 2).await;
        assert_eq!(
            response.0,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            response.1
        );
        assert!(response.1["error"].as_str().unwrap().contains(diagnostic));
    }
    let reopened_stats_after = reopened.stats().await.unwrap();
    assert_eq!(
        reopened_stats_after.extension_raw_batch_query_count
            - reopened_stats_before.extension_raw_batch_query_count
            + reopened_stats_after.extension_window_batch_query_count
            - reopened_stats_before.extension_window_batch_query_count,
        0,
        "stable experimental-function failures must remain storage-free after reopen"
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_nineteen_native_histogram_trim_operators_fail_explicitly_without_storage() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_nineteen_trim_operators.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let cases = [
        (
            "vector(1) </ 5",
            "1:11: parse error: native histogram trim operator \"</\" requires typed native-histogram storage",
        ),
        (
            "vector(1) >/ 5",
            "1:11: parse error: native histogram trim operator \">/\" requires typed native-histogram storage",
        ),
    ];

    let stats_before = storage.stats().await.unwrap();
    for (query, diagnostic) in cases {
        let expected = serde_json::json!({
            "status": "error",
            "errorType": "bad_data",
            "error": format!("invalid parameter \"query\": {diagnostic}")
        });
        let get = prom_query(&app, query, 2).await;
        assert_eq!(get.0, StatusCode::BAD_REQUEST, "{query}: {}", get.1);
        assert_eq!(get.1, expected, "{query}");

        let post_params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", "2")
            .finish();
        let post = post_form(&app, "/prometheus/api/v1/query", &post_params).await;
        assert_eq!(post.0, StatusCode::BAD_REQUEST, "{query}: {}", post.1);
        assert_eq!(post.1, expected, "{query}");
    }
    let stats_after = storage.stats().await.unwrap();
    assert_eq!(
        stats_after.extension_raw_batch_query_count - stats_before.extension_raw_batch_query_count
            + stats_after.extension_window_batch_query_count
            - stats_before.extension_window_batch_query_count,
        0,
        "deferred native-histogram operators must fail before storage"
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_stats_before = reopened.stats().await.unwrap();
    for (query, diagnostic) in cases {
        let response = prom_query(&reopened_app, query, 2).await;
        assert_eq!(
            response.0,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            response.1
        );
        assert_eq!(
            response.1["error"],
            format!("invalid parameter \"query\": {diagnostic}"),
            "{query}"
        );
    }
    let reopened_stats_after = reopened.stats().await.unwrap();
    assert_eq!(
        reopened_stats_after.extension_raw_batch_query_count
            - reopened_stats_before.extension_raw_batch_query_count
            + reopened_stats_after.extension_window_batch_query_count
            - reopened_stats_before.extension_window_batch_query_count,
        0,
        "deferred native-histogram operators must remain storage-free after reopen"
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_nineteen_native_histogram_functions_ignore_float_samples_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_nineteen_native_histogram_functions.db");
    let base = 1_785_901_638_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "pql_h04_float{{kind=\"plain\"}} 7 {}\n",
            "pql_h04_classic_bucket{{le=\"1\"}} 4 {}\n",
            "pql_h04_classic_bucket{{le=\"+Inf\"}} 5 {}\n",
            "pql_h04_classic_sum 9 {}\n",
            "pql_h04_classic_count 5 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let cases = [
        "histogram_avg(pql_h04_float)",
        "histogram_count(pql_h04_classic_bucket)",
        "histogram_sum(pql_h04_classic_sum)",
        "histogram_stddev(pql_h04_float)",
        "histogram_stdvar(pql_h04_classic_count)",
    ];
    let stats_before = storage.stats().await.unwrap();
    for query in cases {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "vector", "{query}");
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([]),
            "{query}"
        );
    }
    let range = prom_query_range(&app, "histogram_count(pql_h04_float)", base, base + 2, 1).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(range.1["data"]["resultType"], "matrix");
    assert_eq!(range.1["data"]["result"], serde_json::json!([]));

    let posted = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "histogram_avg(vector(1))")
        .append_pair("time", &base.to_string())
        .finish();
    let posted = post_form(&app, "/prometheus/api/v1/query", &posted).await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(posted.1["data"]["result"], serde_json::json!([]));

    let stats_after = storage.stats().await.unwrap();
    assert!(
        stats_after.extension_raw_batch_query_count
            + stats_after.extension_window_batch_query_count
            > stats_before.extension_raw_batch_query_count
                + stats_before.extension_window_batch_query_count,
        "float selectors must be evaluated through public extension reads before their samples are ignored"
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    for query in cases {
        let response = prom_query(&reopened_app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([]),
            "{query}"
        );
    }
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_nineteen_remaining_metricsql_catalog_fails_explicitly_without_storage() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_nineteen_remaining_metricsql_catalog.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let cases = [
        (r#"label_keep(cpu, "host")"#, "label_keep"),
        (r#"label_map(cpu, "zone", "east", "primary")"#, "label_map"),
        (r#"quantiles("phi", 0.5, 0.9, cpu)"#, "quantiles"),
        ("distinct(cpu)", "distinct"),
        ("increase_pure(cpu[5m])", "increase_pure"),
        ("remove_resets(cpu)", "remove_resets"),
        ("interpolate(cpu)", "interpolate"),
        ("keep_last_value(cpu)", "keep_last_value"),
        ("keep_next_value(cpu)", "keep_next_value"),
        ("drop_common_labels(cpu)", "drop_common_labels"),
        ("rate_over_sum(cpu[5m])", "rate_over_sum"),
        ("with (x = cpu) x", "with"),
    ];

    let stats_before = storage.stats().await.unwrap();
    for (query, construct) in cases {
        let diagnostic = format!(
            "1:1: MetricsQL construct \"{construct}\" is deferred; it requires an individual compatibility row with pinned VictoriaMetrics semantics"
        );
        let expected = serde_json::json!({
            "status": "error",
            "errorType": "bad_data",
            "error": format!("invalid parameter \"query\": {diagnostic}")
        });
        let get = mql_query(&app, query, 2).await;
        assert_eq!(get.0, StatusCode::BAD_REQUEST, "{query}: {}", get.1);
        assert_eq!(get.1, expected, "{query}");

        let post_params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", "2")
            .finish();
        let post = post_form(&app, "/metricsql/api/v1/query", &post_params).await;
        assert_eq!(post.0, StatusCode::BAD_REQUEST, "{query}: {}", post.1);
        assert_eq!(post.1, expected, "{query}");
    }
    let range = mql_query_range(&app, "keep_last_value(cpu)", 0, 2, 1).await;
    assert_eq!(range.0, StatusCode::BAD_REQUEST, "{}", range.1);
    assert!(range.1["error"]
        .as_str()
        .unwrap()
        .contains("MetricsQL construct \"keep_last_value\" is deferred"));
    for query in [
        r#"label_set(vector(1), "note", "label_keep(cpu) and with (x=1) x")"#,
        "# label_map(cpu, \"zone\")\nvector(1)",
    ] {
        let response = mql_query(&app, query, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], "1", "{query}");
    }
    let stats_after = storage.stats().await.unwrap();
    assert_eq!(
        stats_after.extension_raw_batch_query_count - stats_before.extension_raw_batch_query_count
            + stats_after.extension_window_batch_query_count
            - stats_before.extension_window_batch_query_count,
        0,
        "deferred MetricsQL catalog constructs must fail before storage"
    );

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    let reopened_stats_before = reopened.stats().await.unwrap();
    for (query, construct) in cases {
        let response = mql_query(&reopened_app, query, 2).await;
        assert_eq!(
            response.0,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            response.1
        );
        assert!(
            response.1["error"]
                .as_str()
                .unwrap()
                .contains(&format!("MetricsQL construct \"{construct}\" is deferred")),
            "{query}: {}",
            response.1
        );
    }
    let reopened_stats_after = reopened.stats().await.unwrap();
    assert_eq!(
        reopened_stats_after.extension_raw_batch_query_count
            - reopened_stats_before.extension_raw_batch_query_count
            + reopened_stats_after.extension_window_batch_query_count
            - reopened_stats_before.extension_window_batch_query_count,
        0,
        "deferred MetricsQL catalog constructs must remain storage-free after reopen"
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_default_if_ifnot_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_fifteen_metricsql_binary.db");
    let base = 1_785_901_638_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "mql_cpu{{host=\"a\",zone=\"east\"}} 1 {}\n",
            "mql_cpu{{host=\"a\",zone=\"east\"}} 3 {}\n",
            "mql_cpu{{host=\"b\",zone=\"west\"}} 2 {}\n",
            "mql_cpu{{host=\"b\",zone=\"west\"}} 4 {}\n",
            "mql_sparse{{host=\"a\"}} 10 {}\n",
            "mql_sparse{{host=\"a\"}} 30 {}\n",
            "mql_sparse{{host=\"b\"}} 20 {}\n",
            "mql_disjoint_left{{host=\"c\"}} 1 {}\n",
            "mql_disjoint_right{{host=\"c\"}} 2 {}\n"
        ),
        (base - 20) * 1_000,
        base * 1_000,
        (base - 10) * 1_000,
        base * 1_000,
        (base - 20) * 1_000,
        base * 1_000,
        (base - 10) * 1_000,
        (base - 600) * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let defaulted = mql_query_range(&app, "(mql_cpu > 2) default 0", base - 20, base, 10).await;
    assert_eq!(defaulted.0, StatusCode::OK, "{}", defaulted.1);
    assert_eq!(defaulted.1["data"]["resultType"], "matrix");
    assert_eq!(
        defaulted.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_cpu", "host": "a", "zone": "east"},
                "values": [[base - 20, "0"], [base - 10, "0"], [base, "3"]]
            },
            {
                "metric": {"__name__": "mql_cpu", "host": "b", "zone": "west"},
                "values": [[base - 20, "0"], [base - 10, "0"], [base, "4"]]
            }
        ])
    );
    let completely_filtered =
        mql_query_range(&app, "(mql_cpu > 5) default 0", base - 20, base, 10).await;
    assert_eq!(
        completely_filtered.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_cpu", "host": "a", "zone": "east"},
                "values": [[base - 20, "0"], [base - 10, "0"], [base, "0"]]
            },
            {
                "metric": {"__name__": "mql_cpu", "host": "b", "zone": "west"},
                "values": [[base - 20, "0"], [base - 10, "0"], [base, "0"]]
            }
        ])
    );
    let vector_filtered = mql_query_range(
        &app,
        "(mql_cpu > on(host) mql_sparse) default 0",
        base - 20,
        base,
        10,
    )
    .await;
    assert_eq!(vector_filtered.0, StatusCode::OK, "{}", vector_filtered.1);
    assert_eq!(
        vector_filtered.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"host": "a"},
                "values": [[base - 20, "0"], [base - 10, "0"], [base, "0"]]
            },
            {
                "metric": {"host": "b"},
                "values": [[base - 20, "0"], [base - 10, "0"], [base, "0"]]
            }
        ])
    );
    let disjoint = mql_query_range(
        &app,
        "(mql_disjoint_left > on(host) mql_disjoint_right) default 0",
        base - 600,
        base,
        600,
    )
    .await;
    assert_eq!(disjoint.0, StatusCode::OK, "{}", disjoint.1);
    assert_eq!(
        disjoint.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "c"},
            "values": [[base - 600, "0"], [base, "0"]]
        }])
    );

    let selector_default = mql_query_range(&app, "mql_cpu default 0", base - 20, base, 10).await;
    assert_eq!(selector_default.0, StatusCode::OK, "{}", selector_default.1);
    assert_eq!(
        selector_default.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_cpu", "host": "a", "zone": "east"},
                "values": [[base - 20, "1"], [base - 10, "1"], [base, "3"]]
            },
            {
                "metric": {"__name__": "mql_cpu", "host": "b", "zone": "west"},
                "values": [[base - 20, "0"], [base - 10, "2"], [base, "4"]]
            }
        ])
    );

    let matching = mql_query_range(
        &app,
        "(mql_cpu > 2) default on(host) mql_sparse",
        base - 20,
        base,
        10,
    )
    .await;
    assert_eq!(matching.0, StatusCode::OK, "{}", matching.1);
    assert_eq!(
        matching.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_cpu", "host": "a", "zone": "east"},
                "values": [[base - 20, "10"], [base - 10, "10"], [base, "3"]]
            },
            {
                "metric": {"__name__": "mql_cpu", "host": "b", "zone": "west"},
                "values": [[base - 10, "20"], [base, "4"]]
            }
        ])
    );

    let conditional =
        mql_query_range(&app, "mql_cpu if on(host) mql_sparse", base - 20, base, 10).await;
    assert_eq!(conditional.0, StatusCode::OK, "{}", conditional.1);
    assert_eq!(
        conditional.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_cpu", "host": "a", "zone": "east"},
                "values": [[base - 20, "1"], [base - 10, "1"], [base, "3"]]
            },
            {
                "metric": {"__name__": "mql_cpu", "host": "b", "zone": "west"},
                "values": [[base - 10, "2"], [base, "4"]]
            }
        ])
    );
    let conditional_join = mql_query_range(
        &app,
        "mql_cpu if on(host) group_left(zone) mql_sparse",
        base - 20,
        base,
        10,
    )
    .await;
    assert_eq!(conditional_join, conditional);
    let unmatched = mql_query_range(&app, "mql_cpu if mql_sparse", base - 20, base, 10).await;
    assert_eq!(unmatched.0, StatusCode::OK, "{}", unmatched.1);
    assert_eq!(unmatched.1["data"]["result"], serde_json::json!([]));
    let inverse = mql_query_range(
        &app,
        "mql_cpu ifnot on(host) mql_sparse",
        base - 20,
        base,
        10,
    )
    .await;
    assert_eq!(inverse.0, StatusCode::OK, "{}", inverse.1);
    assert_eq!(inverse.1["data"]["result"], serde_json::json!([]));
    let inverse_unmatched =
        mql_query_range(&app, "mql_cpu ifnot mql_sparse", base - 20, base, 10).await;
    assert_eq!(
        inverse_unmatched.0,
        StatusCode::OK,
        "{}",
        inverse_unmatched.1
    );
    assert_eq!(
        inverse_unmatched.1["data"]["result"],
        conditional.1["data"]["result"]
    );

    let missing = mql_query(&app, "mql_missing default 7", base).await;
    assert_eq!(missing.0, StatusCode::OK, "{}", missing.1);
    assert_eq!(missing.1["data"]["resultType"], "vector");
    assert_eq!(
        missing.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base, "7"]}])
    );
    assert_eq!(
        mql_query(&app, "1 default 2", base).await.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base, "1"]}])
    );
    assert_eq!(
        mql_query(&app, "1 ifnot 2", base).await.1["data"]["result"],
        serde_json::json!([])
    );

    let nested = mql_query_range(&app, "sum((mql_cpu > 2) default 0)", base - 20, base, 10).await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base - 20, "0"], [base - 10, "0"], [base, "7"]]
        }])
    );
    let precedence =
        mql_query_range(&app, "(mql_cpu > 2) default 0 + 1", base - 20, base, 10).await;
    assert_eq!(precedence.0, StatusCode::OK, "{}", precedence.1);
    assert_eq!(precedence.1["data"]["result"][0]["values"][0][1], "1");
    assert_eq!(precedence.1["data"]["result"][0]["values"][2][1], "3");

    let stable_promql = prom_query(&app, "mql_cpu default 0", base).await;
    assert_eq!(
        stable_promql.0,
        StatusCode::BAD_REQUEST,
        "{}",
        stable_promql.1
    );
    assert_eq!(stable_promql.1["errorType"], "bad_data");
    for query in [
        "mql_cpu default",
        "mql_cpu default on(host",
        "mql_cpu default bool 0",
    ] {
        let invalid = mql_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let posted = post_form(
        &app,
        "/metricsql/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "mql_missing default 7")
            .append_pair("time", &base.to_string())
            .finish(),
    )
    .await;
    assert_eq!(posted, missing);

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 3,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query_range(&limited, "(mql_cpu > 2) default 0", base - 20, base, 10).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    let limit_error = rejected.1["error"].as_str().unwrap();
    assert!(
        limit_error.contains("intermediate-work limit") || limit_error.contains("work point limit"),
        "{}",
        rejected.1
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 16, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query_range(
            &reopened_app,
            "(mql_cpu > 2) default 0",
            base - 20,
            base,
            10,
        )
        .await,
        defaulted
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_keep_metric_names_matches_victoriametrics_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_keep_names.db");
    let base = 1_785_901_638_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "mql_keep_a{{host=\"shared\"}} -2 {}\n",
            "mql_keep_b{{host=\"shared\"}} 3 {}\n",
            "mql_keep_counter 1 {}\n",
            "mql_keep_counter 2 {}\n",
            "mql_keep_counter 3 {}\n",
            "mql_keep_counter 4 {}\n",
            "mql_keep_counter 5 {}\n",
            "mql_keep_counter 6 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        (base - 5) * 1_000,
        (base - 4) * 1_000,
        (base - 3) * 1_000,
        (base - 2) * 1_000,
        (base - 1) * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let transform = mql_query(
        &app,
        "abs({__name__=~\"mql_keep_a|mql_keep_b\"}) keep_metric_names",
        base,
    )
    .await;
    assert_eq!(transform.0, StatusCode::OK, "{}", transform.1);
    assert_eq!(
        transform.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_keep_a", "host": "shared"},
                "value": [base, "2"]
            },
            {
                "metric": {"__name__": "mql_keep_b", "host": "shared"},
                "value": [base, "3"]
            }
        ])
    );

    let rollup = mql_query(&app, "rate(mql_keep_counter[5s]) keep_metric_names", base).await;
    assert_eq!(rollup.0, StatusCode::OK, "{}", rollup.1);
    assert_eq!(
        rollup.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_keep_counter"},
            "value": [base, "1"]
        }])
    );

    let scalar_binary = mql_query(
        &app,
        "({__name__=~\"mql_keep_a|mql_keep_b\"} / 10) keep_metric_names",
        base,
    )
    .await;
    assert_eq!(scalar_binary.0, StatusCode::OK, "{}", scalar_binary.1);
    assert_eq!(
        scalar_binary.1["data"]["result"],
        serde_json::json!([
            {
                "metric": {"__name__": "mql_keep_a", "host": "shared"},
                "value": [base, "-0.2"]
            },
            {
                "metric": {"__name__": "mql_keep_b", "host": "shared"},
                "value": [base, "0.3"]
            }
        ])
    );
    let name_aware = mql_query(&app, "(mql_keep_a + mql_keep_b) keep_metric_names", base).await;
    assert_eq!(name_aware.0, StatusCode::OK, "{}", name_aware.1);
    assert_eq!(name_aware.1["data"]["result"], serde_json::json!([]));
    let explicit_on = mql_query(
        &app,
        "(mql_keep_a + on(host) mql_keep_b) keep_metric_names",
        base,
    )
    .await;
    assert_eq!(explicit_on.0, StatusCode::OK, "{}", explicit_on.1);
    assert_eq!(
        explicit_on.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_keep_a", "host": "shared"},
            "value": [base, "1"]
        }])
    );
    let nested = mql_query(
        &app,
        "sum(abs({__name__=~\"mql_keep_a|mql_keep_b\"}) keep_metric_names)",
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base, "5"]}])
    );

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "abs(mql_keep_a) keep_metric_names")
            .append_pair("time", &base.to_string())
            .finish(),
    )
    .await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(
        posted.1["data"]["result"][0]["metric"]["__name__"],
        "mql_keep_a"
    );

    let stable = prom_query(&app, "abs(mql_keep_a) keep_metric_names", base).await;
    assert_eq!(stable.0, StatusCode::BAD_REQUEST, "{}", stable.1);
    for query in [
        "mql_keep_a keep_metric_names",
        "sum(mql_keep_a) keep_metric_names",
        "-mql_keep_a keep_metric_names",
        "abs(mql_keep_a) keep_metric_names keep_metric_names",
    ] {
        let invalid = mql_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query(
        &limited,
        "abs({__name__=~\"mql_keep_a|mql_keep_b\"}) keep_metric_names",
        base,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 16, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query(
            &reopened_app,
            "abs({__name__=~\"mql_keep_a|mql_keep_b\"}) keep_metric_names",
            base,
        )
        .await,
        transform
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_union_alias_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_fifteen_metricsql_union.db");
    let base = 1_785_901_638_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "mql_union_a{{host=\"shared\"}} 2 {}\n",
            "mql_union_b{{host=\"shared\"}} 3 {}\n",
            "mql_union_c{{host=\"other\"}} 4 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let expected_union = serde_json::json!([
        {
            "metric": {"__name__": "mql_union_a", "host": "shared"},
            "value": [base, "2"]
        },
        {
            "metric": {"__name__": "mql_union_b", "host": "shared"},
            "value": [base, "3"]
        }
    ]);
    let named = mql_query(&app, "union(mql_union_a, mql_union_b)", base).await;
    assert_eq!(named.0, StatusCode::OK, "{}", named.1);
    assert_eq!(named.1["data"]["resultType"], "vector");
    assert_eq!(named.1["data"]["result"], expected_union);
    let shorthand = mql_query(&app, "(mql_union_a, mql_union_b)", base).await;
    assert_eq!(shorthand, named);
    assert_eq!(
        mql_query(&app, "UNION(mql_union_a, mql_union_b)", base).await,
        named
    );
    assert_eq!(
        mql_query(&app, "union(mql_union_a)", base).await.1["data"]["result"],
        serde_json::json!([expected_union[0].clone()])
    );
    assert_eq!(
        mql_query(&app, "union(mql_union_a, mql_union_b,)", base).await,
        named
    );
    assert_eq!(
        mql_query(&app, "(mql_union_a, mql_union_b,)", base).await,
        named
    );
    assert_eq!(
        mql_query(&app, "(mql_union_a,)", base).await.1["data"]["result"],
        serde_json::json!([expected_union[0].clone()])
    );
    let empty = mql_query(&app, "union()", base).await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.1);
    assert_eq!(empty.1["data"]["resultType"], "vector");
    assert_eq!(empty.1["data"]["result"], serde_json::json!([]));

    let aliased = mql_query(&app, "alias(mql_union_a, \"mql_alias\")", base).await;
    assert_eq!(aliased.0, StatusCode::OK, "{}", aliased.1);
    assert_eq!(
        aliased.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_alias", "host": "shared"},
            "value": [base, "2"]
        }])
    );
    assert_eq!(
        mql_query(&app, "alias(mql_union_a, \"mql_alias\",)", base).await,
        aliased
    );
    let collision = mql_query(
        &app,
        concat!(
            "union(alias(mql_union_a, \"mql_collision\"), ",
            "alias(mql_union_b, \"mql_collision\"))"
        ),
        base,
    )
    .await;
    assert_eq!(collision.0, StatusCode::OK, "{}", collision.1);
    assert_eq!(
        collision.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_collision", "host": "shared"},
            "value": [base, "2"]
        }])
    );
    let direct_collision = mql_query(
        &app,
        "alias({__name__=~\"mql_union_a|mql_union_b\"}, \"mql_collision\")",
        base,
    )
    .await;
    assert_eq!(
        direct_collision.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        direct_collision.1
    );
    assert_eq!(direct_collision.1["errorType"], "execution");
    assert!(direct_collision.1["error"]
        .as_str()
        .unwrap()
        .contains("duplicate output timeseries"));
    let nameless = mql_query(&app, "alias(mql_union_a, \"\")", base).await;
    assert_eq!(nameless.0, StatusCode::OK, "{}", nameless.1);
    assert_eq!(
        nameless.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "shared"},
            "value": [base, "2"]
        }])
    );
    let scalars = mql_query(&app, "union(1, 2)", base).await;
    assert_eq!(scalars.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", scalars.1);
    assert_eq!(scalars.1["errorType"], "execution");
    assert!(scalars.1["error"]
        .as_str()
        .unwrap()
        .contains("duplicate output timeseries"));
    let nested = mql_query(
        &app,
        concat!(
            "sum(union(alias(mql_union_a, \"mql_alias_a\"), ",
            "alias(mql_union_b, \"mql_alias_b\")))"
        ),
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base, "5"]}])
    );

    let range = mql_query_range(&app, "alias(mql_union_a, \"mql_alias\")", base, base, 1).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(range.1["data"]["resultType"], "matrix");
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "2"]])
    );
    let posted = post_form(
        &app,
        "/metricsql/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "union(mql_union_a, mql_union_b)")
            .append_pair("time", &base.to_string())
            .finish(),
    )
    .await;
    assert_eq!(posted, named);

    for query in [
        "union(mql_union_a, mql_union_b)",
        "(mql_union_a, mql_union_b)",
        "alias(mql_union_a, \"mql_alias\")",
    ] {
        let stable = prom_query(&app, query, base).await;
        assert_eq!(stable.0, StatusCode::BAD_REQUEST, "{query}: {}", stable.1);
        assert_eq!(stable.1["errorType"], "bad_data");
    }
    for query in [
        "alias(mql_union_a)",
        "alias(mql_union_a, 1)",
        "alias(mql_union_a, \"a\", \"b\")",
        "ALIAS(mql_union_a, \"mql_alias\")",
        "(mql_union_a,,mql_union_b)",
    ] {
        let invalid = mql_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query(&limited, "union(mql_union_a, mql_union_b)", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");

    let response_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_response_bytes: 350,
            ..PromQueryLimits::default()
        },
    );
    let long_alias = "x".repeat(200);
    let rejected = mql_query(
        &response_limited,
        &format!("alias({{__name__=~\"mql_union_a|mql_union_c\"}}, \"{long_alias}\")"),
        base,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("response-size limit"));
    assert_eq!(
        mql_query(&response_limited, "union()", base).await.0,
        StatusCode::OK
    );

    drop((response_limited, limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 16, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query(&reopened_app, "union(mql_union_a, mql_union_b)", base).await,
        named
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_label_set_del_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_fifteen_metricsql_labels.db");
    let base = 1_785_908_006_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "mql_label_a{{host=\"shared\",zone=\"east\"}} 2 {}\n",
            "mql_label_b{{host=\"shared\",zone=\"east\"}} 3 {}\n"
        ),
        base * 1_000,
        base * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let set = mql_query(
        &app,
        concat!(
            "label_set(mql_label_a, \"environment\", \"production\", ",
            "\"host\", \"rewritten\")"
        ),
        base,
    )
    .await;
    assert_eq!(set.0, StatusCode::OK, "{}", set.1);
    assert_eq!(
        set.1["data"]["result"],
        serde_json::json!([{
            "metric": {
                "__name__": "mql_label_a",
                "environment": "production",
                "host": "rewritten",
                "zone": "east"
            },
            "value": [base, "2"]
        }])
    );
    let empty_removes = mql_query(
        &app,
        "label_set(mql_label_a, \"zone\", \"\", \"missing\", \"\")",
        base,
    )
    .await;
    assert_eq!(empty_removes.0, StatusCode::OK, "{}", empty_removes.1);
    assert_eq!(
        empty_removes.1["data"]["result"][0]["metric"],
        serde_json::json!({"__name__": "mql_label_a", "host": "shared"})
    );
    let renamed = mql_query(
        &app,
        "label_set(mql_label_a, \"__name__\", \"mql_label_renamed\")",
        base,
    )
    .await;
    assert_eq!(renamed.0, StatusCode::OK, "{}", renamed.1);
    assert_eq!(
        renamed.1["data"]["result"][0]["metric"]["__name__"],
        "mql_label_renamed"
    );
    let last_wins = mql_query(
        &app,
        "label_set(mql_label_a, \"host\", \"first\", \"host\", \"second\")",
        base,
    )
    .await;
    assert_eq!(last_wins.0, StatusCode::OK, "{}", last_wins.1);
    assert_eq!(last_wins.1["data"]["result"][0]["metric"]["host"], "second");
    assert_eq!(
        mql_query(&app, "label_set(mql_label_a, \"host\", \"second\",)", base,).await,
        mql_query(&app, "label_set(mql_label_a, \"host\", \"second\")", base,).await
    );
    assert_eq!(
        mql_query(&app, "label_set(mql_label_a)", base).await.1["data"]["result"][0]["metric"],
        serde_json::json!({"__name__": "mql_label_a", "host": "shared", "zone": "east"})
    );

    let deleted = mql_query(&app, "label_del(mql_label_a, \"zone\", \"missing\")", base).await;
    assert_eq!(deleted.0, StatusCode::OK, "{}", deleted.1);
    assert_eq!(
        deleted.1["data"]["result"][0]["metric"],
        serde_json::json!({"__name__": "mql_label_a", "host": "shared"})
    );
    let nameless = mql_query(&app, "label_del(mql_label_a, \"__name__\")", base).await;
    assert_eq!(nameless.0, StatusCode::OK, "{}", nameless.1);
    assert_eq!(
        nameless.1["data"]["result"][0]["metric"],
        serde_json::json!({"host": "shared", "zone": "east"})
    );
    assert_eq!(
        mql_query(&app, "label_del(mql_label_a)", base).await.1["data"]["result"][0]["metric"],
        serde_json::json!({"__name__": "mql_label_a", "host": "shared", "zone": "east"})
    );

    let nested = mql_query(
        &app,
        concat!(
            "LABEL_DEL(LABEL_SET(mql_label_a, \"environment\", \"production\", ",
            "\"host\", \"rewritten\"), \"zone\", \"missing\")"
        ),
        base,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(
        nested.1["data"]["result"][0]["metric"],
        serde_json::json!({
            "__name__": "mql_label_a",
            "environment": "production",
            "host": "rewritten"
        })
    );
    assert_eq!(
        mql_query(
            &app,
            concat!(
                "label_del(label_set(mql_label_a, \"environment\", \"production\", ",
                "\"host\", \"rewritten\"), \"zone\", \"missing\") keep_metric_names"
            ),
            base,
        )
        .await,
        nested
    );
    let scalar = mql_query(&app, "label_set(1, \"kind\", \"scalar\")", base).await;
    assert_eq!(scalar.0, StatusCode::OK, "{}", scalar.1);
    assert_eq!(
        scalar.1["data"]["result"],
        serde_json::json!([{"metric": {"kind": "scalar"}, "value": [base, "1"]}])
    );
    let aggregate = mql_query(
        &app,
        "sum(label_set(mql_label_a, \"host\", \"rewritten\"))",
        base,
    )
    .await;
    assert_eq!(aggregate.0, StatusCode::OK, "{}", aggregate.1);
    assert_eq!(
        aggregate.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base, "2"]}])
    );

    for query in [
        "label_set({__name__=~\"mql_label_a|mql_label_b\"}, \"__name__\", \"mql_label_collision\")",
        "label_del({__name__=~\"mql_label_a|mql_label_b\"}, \"__name__\")",
    ] {
        let collision = mql_query(&app, query, base).await;
        assert_eq!(
            collision.0,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{query}: {}",
            collision.1
        );
        assert_eq!(collision.1["errorType"], "execution");
        assert!(collision.1["error"]
            .as_str()
            .unwrap()
            .contains("duplicate output timeseries"));
    }
    for query in [
        "label_set(mql_label_a, \"host\")",
        "label_set(mql_label_a, \"host\", 1)",
        "label_del(mql_label_a, 1)",
        "label_set()",
        "label_del()",
    ] {
        let invalid = mql_query(&app, query, base).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    for query in [
        "label_set(mql_label_a, \"host\", \"rewritten\")",
        "label_del(mql_label_a, \"zone\")",
    ] {
        let stable = prom_query(&app, query, base).await;
        assert_eq!(stable.0, StatusCode::BAD_REQUEST, "{query}: {}", stable.1);
        assert_eq!(stable.1["errorType"], "bad_data");
    }

    let range = mql_query_range(
        &app,
        "label_set(mql_label_a, \"environment\", \"production\")",
        base,
        base,
        1,
    )
    .await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(range.1["data"]["resultType"], "matrix");
    assert_eq!(
        range.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "2"]])
    );
    let posted = post_form(
        &app,
        "/metricsql/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair(
                "query",
                "label_set(mql_label_a, \"environment\", \"production\", \"host\", \"rewritten\")",
            )
            .append_pair("time", &base.to_string())
            .finish(),
    )
    .await;
    assert_eq!(posted, set);

    let work_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query(
        &work_limited,
        "label_set({__name__=~\"mql_label_a|mql_label_b\"}, \"host\", \"rewritten\")",
        base,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");

    let response_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_response_bytes: 350,
            ..PromQueryLimits::default()
        },
    );
    let long_value = "x".repeat(200);
    assert_eq!(
        mql_query(
            &response_limited,
            "{__name__=~\"mql_label_a|mql_label_b\"}",
            base,
        )
        .await
        .0,
        StatusCode::OK
    );
    let rejected = mql_query(
        &response_limited,
        &format!(
            "label_set({{__name__=~\"mql_label_a|mql_label_b\"}}, \"environment\", \"{long_value}\")"
        ),
        base,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("response-size limit"));
    assert_eq!(
        mql_query(&response_limited, "label_set(mql_label_a)", base)
            .await
            .0,
        StatusCode::OK
    );

    drop((response_limited, work_limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 16, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query(
            &reopened_app,
            "label_set(mql_label_a, \"environment\", \"production\", \"host\", \"rewritten\")",
            base,
        )
        .await,
        set
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_default_and_windowless_rollups_match_victoriametrics_and_reopen()
{
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_rollups.db");
    let base = 1_785_908_100_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        64,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let regular = (-10_i64..=20)
        .map(|offset| (base + offset, (offset + 11) as f64))
        .collect::<Vec<_>>();
    storage
        .submit_named_batch(named_series_batch("mql_rollup", &regular), regular.len())
        .await
        .unwrap();
    let stale = [
        (base, 1.0),
        (base + 10, f64::from_bits(0x7ff0_0000_0000_0002)),
        (base + 20, 2.0),
    ];
    storage
        .submit_named_batch(named_series_batch("mql_rollup_stale", &stale), stale.len())
        .await
        .unwrap();
    storage
        .submit_named_batch(
            named_series_batch("mql_rollup_nan", &[(base + 10, f64::NAN)]),
            1,
        )
        .await
        .unwrap();
    let slow_counter = [
        (base - 20, 0.0),
        (base - 10, 10.0),
        (base, 20.0),
        (base + 10, 30.0),
        (base + 20, 40.0),
    ];
    storage
        .submit_named_batch(
            named_series_batch("mql_rollup_slow_counter", &slow_counter),
            slow_counter.len(),
        )
        .await
        .unwrap();
    let reset_counter = [
        (base - 2, 10.0),
        (base - 1, 1.0),
        (base, 2.0),
        (base + 1, 10.0),
        (base + 2, 1.0),
        (base + 3, 2.0),
        (base + 4, 3.0),
    ];
    storage
        .submit_named_batch(
            named_series_batch("mql_rollup_reset_counter", &reset_counter),
            reset_counter.len(),
        )
        .await
        .unwrap();
    storage.flush().await.unwrap();
    let app = router(storage.clone());

    let expected_default = serde_json::json!([{
        "metric": {"__name__": "mql_rollup"},
        "values": [[base + 20, "31"], [base + 22, "31"], [base + 24, "31"]]
    }]);
    let implicit = mql_query_range(&app, "mql_rollup", base + 20, base + 26, 2).await;
    assert_eq!(implicit.0, StatusCode::OK, "{}", implicit.1);
    assert_eq!(implicit.1["data"]["result"], expected_default);
    let explicit =
        mql_query_range(&app, "default_rollup(mql_rollup)", base + 20, base + 26, 2).await;
    assert_eq!(explicit.0, StatusCode::OK, "{}", explicit.1);
    assert_eq!(explicit.1["data"]["result"], expected_default);

    let fixed = mql_query_range(
        &app,
        "default_rollup(mql_rollup[2s])",
        base + 20,
        base + 24,
        2,
    )
    .await;
    assert_eq!(fixed.0, StatusCode::OK, "{}", fixed.1);
    assert_eq!(
        fixed.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_rollup"},
            "values": [[base + 20, "31"]]
        }])
    );

    let capped_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "default_rollup(mql_rollup)")
        .append_pair("start", &(base + 20).to_string())
        .append_pair("end", &(base + 26).to_string())
        .append_pair("step", "2")
        .append_pair("max_lookback", "3s")
        .finish();
    let capped = get_json(
        &app,
        &format!("/metricsql/api/v1/query_range?{capped_params}"),
    )
    .await;
    assert_eq!(capped.0, StatusCode::OK, "{}", capped.1);
    assert_eq!(
        capped.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_rollup"},
            "values": [[base + 20, "31"], [base + 22, "31"]]
        }])
    );
    let explicit_capped_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "default_rollup(mql_rollup[10s])")
        .append_pair("start", &(base + 20).to_string())
        .append_pair("end", &(base + 26).to_string())
        .append_pair("step", "2")
        .append_pair("max_lookback", "3s")
        .finish();
    let explicit_capped = get_json(
        &app,
        &format!("/metricsql/api/v1/query_range?{explicit_capped_params}"),
    )
    .await;
    assert_eq!(explicit_capped.0, StatusCode::OK, "{}", explicit_capped.1);
    assert_eq!(
        explicit_capped.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base + 20, "31"],
            [base + 22, "31"],
            [base + 24, "31"],
            [base + 26, "31"]
        ])
    );

    let stale_result = mql_query_range(
        &app,
        "default_rollup(mql_rollup_stale)",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(stale_result.0, StatusCode::OK, "{}", stale_result.1);
    assert_eq!(
        stale_result.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_rollup_stale"},
            "values": [[base, "1"], [base + 20, "2"]]
        }])
    );
    let nan_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "default_rollup(mql_rollup_nan)")
        .append_pair("time", &(base + 10).to_string())
        .append_pair("step", "1")
        .finish();
    let nan = get_json(&app, &format!("/metricsql/api/v1/query?{nan_params}")).await;
    assert_eq!(nan.0, StatusCode::OK, "{}", nan.1);
    assert_eq!(
        nan.1["data"]["result"],
        serde_json::json!([{
            "metric": {"__name__": "mql_rollup_nan"},
            "value": [base + 10, "NaN"]
        }])
    );

    for (query, metric, expected) in [
        (
            "avg_over_time(mql_rollup)",
            serde_json::json!({"__name__": "mql_rollup"}),
            serde_json::json!([[base, "10.5"], [base + 2, "12.5"], [base + 4, "14.5"]]),
        ),
        (
            "min_over_time(mql_rollup)",
            serde_json::json!({"__name__": "mql_rollup"}),
            serde_json::json!([[base, "10"], [base + 2, "12"], [base + 4, "14"]]),
        ),
        (
            "max_over_time(mql_rollup)",
            serde_json::json!({"__name__": "mql_rollup"}),
            serde_json::json!([[base, "11"], [base + 2, "13"], [base + 4, "15"]]),
        ),
        (
            "sum_over_time(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "21"], [base + 2, "25"], [base + 4, "29"]]),
        ),
        (
            "count_over_time(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "2"], [base + 2, "2"], [base + 4, "2"]]),
        ),
        (
            "present_over_time(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]]),
        ),
        (
            "stddev_over_time(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "0.5"], [base + 2, "0.5"], [base + 4, "0.5"]]),
        ),
        (
            "stdvar_over_time(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "0.25"], [base + 2, "0.25"], [base + 4, "0.25"]]),
        ),
        (
            "FIRST_OVER_TIME(mql_rollup,)",
            serde_json::json!({"__name__": "mql_rollup"}),
            serde_json::json!([[base, "10"], [base + 2, "12"], [base + 4, "14"]]),
        ),
        (
            "last_over_time(mql_rollup)",
            serde_json::json!({"__name__": "mql_rollup"}),
            serde_json::json!([[base, "11"], [base + 2, "13"], [base + 4, "15"]]),
        ),
        (
            "increase(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "2"], [base + 2, "2"], [base + 4, "2"]]),
        ),
        (
            "delta(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "2"], [base + 2, "2"], [base + 4, "2"]]),
        ),
        (
            "idelta(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]]),
        ),
        (
            "changes(mql_rollup)",
            serde_json::json!({}),
            serde_json::json!([[base, "2"], [base + 2, "2"], [base + 4, "2"]]),
        ),
        (
            "resets(mql_rollup_reset_counter)",
            serde_json::json!({}),
            serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "0"]]),
        ),
    ] {
        let response = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["metric"], metric, "{query}");
        assert_eq!(
            response.1["data"]["result"][0]["values"], expected,
            "{query}"
        );
    }
    for (query, expected) in [
        (
            "rate(mql_rollup_slow_counter)",
            serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]]),
        ),
        (
            "irate(mql_rollup_slow_counter)",
            serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]]),
        ),
        (
            "deriv(mql_rollup_slow_counter)",
            serde_json::json!([[base, "0"], [base + 2, "0"], [base + 4, "0"]]),
        ),
    ] {
        let response = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({}),
            "{query}"
        );
        assert_eq!(
            response.1["data"]["result"][0]["values"], expected,
            "{query}"
        );
    }
    let timestamp = mql_query_range(&app, "timestamp(mql_rollup)", base, base + 4, 2).await;
    assert_eq!(timestamp.0, StatusCode::OK, "{}", timestamp.1);
    assert_eq!(
        timestamp.1["data"]["result"][0]["metric"],
        serde_json::json!({})
    );
    assert_eq!(
        timestamp.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, base.to_string()],
            [base + 2, (base + 2).to_string()],
            [base + 4, (base + 4).to_string()]
        ])
    );

    let scalar = mql_query_range(&app, "default_rollup(1)", base, base + 4, 2).await;
    assert_eq!(scalar.0, StatusCode::OK, "{}", scalar.1);
    assert_eq!(
        scalar.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base, "1"], [base + 2, "1"], [base + 4, "1"]]
        }])
    );
    let uppercase = mql_query(&app, "DEFAULT_ROLLUP(mql_rollup,)", base + 20).await;
    assert_eq!(uppercase.0, StatusCode::OK, "{}", uppercase.1);
    assert_eq!(uppercase.1["data"]["result"][0]["value"][1], "31");
    let aggregate = mql_query(&app, "sum(default_rollup(mql_rollup))", base + 20).await;
    assert_eq!(aggregate.0, StatusCode::OK, "{}", aggregate.1);
    assert_eq!(
        aggregate.1["data"]["result"][0]["metric"],
        serde_json::json!({})
    );
    assert_eq!(aggregate.1["data"]["result"][0]["value"][1], "31");

    for query in [
        "default_rollup()",
        "default_rollup(mql_rollup, 1)",
        "first_over_time()",
        "first_over_time(mql_rollup, 1)",
        "avg_over_time()",
        "avg_over_time(mql_rollup, 1)",
    ] {
        let invalid = mql_query(&app, query, base + 20).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    for query in [
        "default_rollup(mql_rollup)",
        "avg_over_time(mql_rollup)",
        "first_over_time(mql_rollup)",
    ] {
        let stable = prom_query(&app, query, base + 20).await;
        assert_eq!(stable.0, StatusCode::BAD_REQUEST, "{query}: {}", stable.1);
        assert_eq!(stable.1["errorType"], "bad_data");
    }
    let stable_selector = prom_query(&app, "mql_rollup", base + 26).await;
    assert_eq!(stable_selector.0, StatusCode::OK, "{}", stable_selector.1);
    assert_eq!(stable_selector.1["data"]["result"][0]["value"][1], "31");

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "default_rollup(mql_rollup)")
            .append_pair("time", &(base + 20).to_string())
            .append_pair("step", "2")
            .finish(),
    )
    .await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(posted.1["data"]["result"][0]["value"][1], "31");

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query(&limited, "default_rollup(mql_rollup)", base + 20).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    assert_eq!(
        mql_query(&limited, "default_rollup(mql_rollup_nan)", base + 10)
            .await
            .0,
        StatusCode::OK
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 64, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query_range(
            &reopened_app,
            "default_rollup(mql_rollup)",
            base + 20,
            base + 26,
            2,
        )
        .await,
        explicit
    );
    let reopened_first = mql_query_range(
        &reopened_app,
        "first_over_time(mql_rollup)",
        base,
        base + 4,
        2,
    )
    .await;
    assert_eq!(reopened_first.0, StatusCode::OK, "{}", reopened_first.1);
    assert_eq!(
        reopened_first.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "10"], [base + 2, "12"], [base + 4, "14"]])
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_range_aggregates_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_range_aggregates.db");
    let base = 1_785_908_200_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        64,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let fixtures = vec![
        (
            "mql_range",
            vec![(base, 11.0), (base + 2, 13.0), (base + 4, 15.0)],
        ),
        (
            "mql_range_precision",
            vec![(base, 1e16), (base + 10, 1.0), (base + 20, -1e16)],
        ),
        (
            "mql_range_overflow",
            vec![(base + 10, f64::MAX), (base + 20, f64::MAX)],
        ),
        (
            "mql_range_nan",
            vec![(base + 10, f64::NAN), (base + 20, 1.0)],
        ),
        (
            "mql_range_positive_inf",
            vec![(base + 10, f64::INFINITY), (base + 20, 1.0)],
        ),
        (
            "mql_range_mixed_inf",
            vec![(base + 10, f64::INFINITY), (base + 20, f64::NEG_INFINITY)],
        ),
        ("mql_range_zero", vec![(base + 10, 0.0), (base + 20, -0.0)]),
        (
            "mql_range_zero_reverse",
            vec![(base + 10, -0.0), (base + 20, 0.0)],
        ),
        ("mql_range_sparse_a", vec![(base, 10.0), (base + 20, 30.0)]),
        ("mql_range_sparse_b", vec![(base + 10, 20.0)]),
        ("mql_range_collision_a", vec![(base + 20, 2.0)]),
        ("mql_range_collision_b", vec![(base + 20, 3.0)]),
    ];
    for (name, points) in fixtures {
        storage
            .submit_named_batch(named_series_batch(name, &points), points.len())
            .await
            .unwrap();
    }
    storage.flush().await.unwrap();
    let app = router(storage.clone());

    for (query, expected) in [
        ("range_avg(mql_range)", "13"),
        ("range_min(mql_range)", "11"),
        ("range_max(mql_range)", "15"),
        ("range_sum(mql_range)", "39"),
    ] {
        let response = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"],
            serde_json::json!([{
                "metric": {},
                "values": [[base, expected], [base + 2, expected], [base + 4, expected]]
            }]),
            "{query}"
        );
    }

    // As operands, on either side and inside a subquery (#196).
    for (query, expected) in [
        ("range_sum(mql_range) + 1", "40"),
        ("1 + range_sum(mql_range)", "40"),
        ("range_max(mql_range) * 2", "30"),
    ] {
        let response = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["values"],
            serde_json::json!([[base, expected], [base + 2, expected], [base + 4, expected]]),
            "{query}"
        );
    }
    let nested = mql_query(
        &app,
        "max_over_time((range_sum(mql_range) + 1)[4s:2s])",
        base + 4,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    let running = mql_query_range(&app, "running_sum(mql_range) * 2", base, base + 4, 2).await;
    assert_eq!(running.0, StatusCode::OK, "{}", running.1);

    let instant = mql_query(&app, "range_sum(mql_range)", base + 4).await;
    assert_eq!(instant.0, StatusCode::OK, "{}", instant.1);
    assert_eq!(
        instant.1["data"]["result"],
        serde_json::json!([{"metric": {}, "value": [base + 4, "15"]}])
    );
    let keep = mql_query_range(
        &app,
        "range_avg(mql_range) keep_metric_names",
        base,
        base + 4,
        2,
    )
    .await;
    assert_eq!(keep.0, StatusCode::OK, "{}", keep.1);
    assert_eq!(keep.1["data"]["result"][0]["metric"], serde_json::json!({}));

    let scalar = mql_query_range(&app, "range_avg(1)", base, base + 4, 2).await;
    assert_eq!(scalar.0, StatusCode::OK, "{}", scalar.1);
    assert_eq!(
        scalar.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [[base, "1"], [base + 2, "1"], [base + 4, "1"]]
        }])
    );
    let expression = mql_query_range(&app, "range_sum(mql_range * 2)", base, base + 4, 2).await;
    assert_eq!(expression.0, StatusCode::OK, "{}", expression.1);
    assert_eq!(
        expression.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "78"], [base + 2, "78"], [base + 4, "78"]])
    );
    let uppercase = mql_query_range(&app, "RANGE_MAX(mql_range,)", base, base + 4, 2).await;
    assert_eq!(uppercase.0, StatusCode::OK, "{}", uppercase.1);
    assert_eq!(uppercase.1["data"]["result"][0]["values"][0][1], "15");

    for (metric, expected) in [
        ("mql_range_precision", "0"),
        ("mql_range_nan", "1"),
        ("mql_range_positive_inf", "+Inf"),
        ("mql_range_mixed_inf", "+Inf"),
    ] {
        let response =
            mql_query_range(&app, &format!("range_avg({metric})"), base, base + 20, 10).await;
        assert_eq!(response.0, StatusCode::OK, "{metric}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["values"],
            serde_json::json!([
                [base, expected],
                [base + 10, expected],
                [base + 20, expected]
            ]),
            "{metric}"
        );
    }
    let precision_sum =
        mql_query_range(&app, "range_sum(mql_range_precision)", base, base + 20, 10).await;
    assert_eq!(precision_sum.0, StatusCode::OK, "{}", precision_sum.1);
    assert_eq!(
        precision_sum.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "0"], [base + 10, "0"], [base + 20, "0"]])
    );
    let overflow = mql_query_range(
        &app,
        "range_sum(mql_range_overflow)",
        base + 10,
        base + 20,
        10,
    )
    .await;
    assert_eq!(overflow.0, StatusCode::OK, "{}", overflow.1);
    assert_eq!(
        overflow.1["data"]["result"][0]["values"],
        serde_json::json!([[base + 10, "+Inf"], [base + 20, "+Inf"]])
    );
    let safe_average = mql_query_range(
        &app,
        "range_avg(mql_range_overflow)",
        base + 10,
        base + 20,
        10,
    )
    .await;
    assert_eq!(safe_average.0, StatusCode::OK, "{}", safe_average.1);
    let maximum = safe_average.1["data"]["result"][0]["values"][0][1]
        .as_str()
        .unwrap()
        .parse::<f64>()
        .unwrap();
    assert_eq!(maximum.to_bits(), f64::MAX.to_bits());

    for (function, metric, expected) in [
        ("range_min", "mql_range_zero", "-0"),
        ("range_max", "mql_range_zero", "-0"),
        ("range_min", "mql_range_zero_reverse", "0"),
        ("range_max", "mql_range_zero_reverse", "0"),
    ] {
        let response = mql_query_range(
            &app,
            &format!("{function}({metric})"),
            base + 10,
            base + 20,
            10,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{function}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["values"][0][1], expected);
    }

    for (metric, expected) in [("mql_range_sparse_a", "50"), ("mql_range_sparse_b", "40")] {
        let response =
            mql_query_range(&app, &format!("range_sum({metric})"), base, base + 20, 10).await;
        assert_eq!(response.0, StatusCode::OK, "{metric}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["values"],
            serde_json::json!([
                [base, expected],
                [base + 10, expected],
                [base + 20, expected]
            ]),
            "{metric}"
        );
    }

    for query in ["range_avg()", "range_sum(mql_range, 1)"] {
        let invalid = mql_query(&app, query, base + 20).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let collision = mql_query(
        &app,
        "range_sum({__name__=~\"mql_range_collision_a|mql_range_collision_b\"})",
        base + 20,
    )
    .await;
    assert_eq!(
        collision.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        collision.1
    );
    assert!(collision.1["error"]
        .as_str()
        .unwrap()
        .contains("duplicate output timeseries"));
    let stable = prom_query(&app, "range_sum(mql_range)", base + 4).await;
    assert_eq!(stable.0, StatusCode::BAD_REQUEST, "{}", stable.1);

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query_range",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "range_sum(mql_range)")
            .append_pair("start", &base.to_string())
            .append_pair("end", &(base + 4).to_string())
            .append_pair("step", "2")
            .finish(),
    )
    .await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(posted.1["data"]["result"][0]["values"][0][1], "39");

    let stats_before = storage.stats().await.unwrap();
    let one_read = mql_query_range(&app, "range_sum(mql_range)", base, base + 4, 2).await;
    assert_eq!(one_read.0, StatusCode::OK, "{}", one_read.1);
    let stats_after = storage.stats().await.unwrap();
    assert_eq!(
        stats_after.extension_raw_batch_query_count - stats_before.extension_raw_batch_query_count,
        1,
        "range aggregation must retain one public raw read"
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 8,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query_range(&limited, "range_sum(mql_range)", base, base + 4, 2).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("intermediate-work limit of 8 points"));

    let result_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let generated = mql_query_range(
        &result_limited,
        "range_sum(mql_range_sparse_b)",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(
        generated.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        generated.1
    );
    assert!(generated.1["error"]
        .as_str()
        .unwrap()
        .contains("result-point limit of 2"));

    let deadline_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_nanos(1),
            ..PromQueryLimits::default()
        },
    );
    let timed_out = mql_query_range(
        &deadline_limited,
        "range_sum(mql_range)",
        base,
        base + 10_999,
        1,
    )
    .await;
    assert_eq!(timed_out.0, StatusCode::GATEWAY_TIMEOUT, "{}", timed_out.1);
    assert_eq!(timed_out.1["errorType"], "timeout");
    assert_eq!(
        mql_query(&app, "range_sum(mql_range)", base + 4).await.0,
        StatusCode::OK
    );

    drop((deadline_limited, result_limited, limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 64, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query_range(&reopened_app, "range_sum(mql_range)", base, base + 4, 2,).await,
        posted
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_running_aggregates_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_running_aggregates.db");
    let base = 1_785_909_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        64,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let fixtures = vec![
        (
            "mql_running",
            vec![(base, 11.0), (base + 2, 13.0), (base + 4, 15.0)],
        ),
        (
            "mql_running_precision",
            vec![(base, 1e16), (base + 10, 1.0), (base + 20, -1e16)],
        ),
        (
            "mql_running_overflow",
            vec![(base + 10, f64::MAX), (base + 20, f64::MAX)],
        ),
        (
            "mql_running_stale",
            vec![
                (base, 1.0),
                (base + 10, f64::from_bits(0x7ff0_0000_0000_0002)),
                (base + 20, 2.0),
            ],
        ),
        (
            "mql_running_nan",
            vec![(base + 10, f64::NAN), (base + 20, 1.0)],
        ),
        (
            "mql_running_positive_inf",
            vec![(base + 10, f64::INFINITY), (base + 20, 1.0)],
        ),
        (
            "mql_running_mixed_inf",
            vec![(base + 10, f64::INFINITY), (base + 20, f64::NEG_INFINITY)],
        ),
        (
            "mql_running_zero",
            vec![(base + 10, 0.0), (base + 20, -0.0)],
        ),
        (
            "mql_running_zero_reverse",
            vec![(base + 10, -0.0), (base + 20, 0.0)],
        ),
        (
            "mql_running_sparse_a",
            vec![(base, 10.0), (base + 20, 30.0)],
        ),
        ("mql_running_sparse_b", vec![(base + 10, 20.0)]),
        ("mql_running_collision_a", vec![(base + 20, 2.0)]),
        ("mql_running_collision_b", vec![(base + 20, 3.0)]),
    ];
    for (name, points) in fixtures {
        storage
            .submit_named_batch(named_series_batch(name, &points), points.len())
            .await
            .unwrap();
    }
    storage.flush().await.unwrap();
    let app = router(storage.clone());

    for (query, expected) in [
        ("running_avg(mql_running)", vec!["11", "12", "13"]),
        ("running_min(mql_running)", vec!["11", "11", "11"]),
        ("running_max(mql_running)", vec!["11", "13", "15"]),
        ("running_sum(mql_running)", vec!["11", "24", "39"]),
    ] {
        let response = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({})
        );
        let values = response.1["data"]["result"][0]["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value[1].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values, expected, "{query}");
    }

    let instant = mql_query(&app, "running_sum(mql_running)", base + 4).await;
    assert_eq!(instant.0, StatusCode::OK, "{}", instant.1);
    assert_eq!(instant.1["data"]["result"][0]["value"][1], "15");
    let keep = mql_query_range(
        &app,
        "running_avg(mql_running) keep_metric_names",
        base,
        base + 4,
        2,
    )
    .await;
    assert_eq!(keep.0, StatusCode::OK, "{}", keep.1);
    assert_eq!(keep.1["data"]["result"][0]["metric"], serde_json::json!({}));

    let scalar = mql_query_range(&app, "running_avg(1)", base, base + 4, 2).await;
    assert_eq!(scalar.0, StatusCode::OK, "{}", scalar.1);
    assert_eq!(
        scalar.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]])
    );
    let expression = mql_query_range(&app, "running_sum(mql_running * 2)", base, base + 4, 2).await;
    assert_eq!(expression.0, StatusCode::OK, "{}", expression.1);
    assert_eq!(
        expression.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "22"], [base + 2, "48"], [base + 4, "78"]])
    );
    let uppercase = mql_query_range(&app, "RUNNING_MAX(mql_running,)", base, base + 4, 2).await;
    assert_eq!(uppercase.0, StatusCode::OK, "{}", uppercase.1);

    let average = mql_query_range(
        &app,
        "running_avg(mql_running_precision)",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(average.0, StatusCode::OK, "{}", average.1);
    assert_eq!(
        average.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "10000000000000000"],
            [base + 10, "5000000000000000"],
            [base + 20, "0"]
        ])
    );
    let sum = mql_query_range(
        &app,
        "running_sum(mql_running_precision)",
        base,
        base + 20,
        10,
    )
    .await;
    assert_eq!(sum.0, StatusCode::OK, "{}", sum.1);
    assert_eq!(
        sum.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "10000000000000000"],
            [base + 10, "10000000000000000"],
            [base + 20, "0"]
        ])
    );

    let stale = mql_query_range(&app, "running_avg(mql_running_stale)", base, base + 20, 10).await;
    assert_eq!(stale.0, StatusCode::OK, "{}", stale.1);
    assert_eq!(
        stale.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "1"],
            [base + 10, "1"],
            [base + 20, "1.3333333333333333"]
        ])
    );
    let stale_sum =
        mql_query_range(&app, "running_sum(mql_running_stale)", base, base + 20, 10).await;
    assert_eq!(stale_sum.0, StatusCode::OK, "{}", stale_sum.1);
    assert_eq!(
        stale_sum.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 10, "1"], [base + 20, "3"]])
    );

    let nan = mql_query_range(
        &app,
        "running_avg(mql_running_nan)",
        base + 10,
        base + 20,
        10,
    )
    .await;
    assert_eq!(nan.0, StatusCode::OK, "{}", nan.1);
    assert_eq!(
        nan.1["data"]["result"][0]["values"],
        serde_json::json!([[base + 20, "1"]])
    );
    for metric in ["mql_running_positive_inf", "mql_running_mixed_inf"] {
        let response = mql_query_range(
            &app,
            &format!("running_avg({metric})"),
            base + 10,
            base + 20,
            10,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{metric}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["values"],
            serde_json::json!([[base + 10, "+Inf"]]),
            "{metric}"
        );
    }

    let overflow = mql_query_range(
        &app,
        "running_sum(mql_running_overflow)",
        base + 10,
        base + 20,
        10,
    )
    .await;
    assert_eq!(overflow.0, StatusCode::OK, "{}", overflow.1);
    assert_eq!(overflow.1["data"]["result"][0]["values"][1][1], "+Inf");
    let safe_average = mql_query_range(
        &app,
        "running_avg(mql_running_overflow)",
        base + 10,
        base + 20,
        10,
    )
    .await;
    assert_eq!(safe_average.0, StatusCode::OK, "{}", safe_average.1);
    for value in safe_average.1["data"]["result"][0]["values"]
        .as_array()
        .unwrap()
    {
        assert_eq!(
            value[1].as_str().unwrap().parse::<f64>().unwrap().to_bits(),
            f64::MAX.to_bits()
        );
    }

    for (function, metric, expected) in [
        ("running_min", "mql_running_zero", vec!["0", "-0"]),
        ("running_max", "mql_running_zero", vec!["0", "-0"]),
        ("running_min", "mql_running_zero_reverse", vec!["-0", "0"]),
        ("running_max", "mql_running_zero_reverse", vec!["-0", "0"]),
    ] {
        let response = mql_query_range(
            &app,
            &format!("{function}({metric})"),
            base + 10,
            base + 20,
            10,
        )
        .await;
        assert_eq!(response.0, StatusCode::OK, "{function}: {}", response.1);
        let values = response.1["data"]["result"][0]["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value[1].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values, expected, "{function} {metric}");
    }

    for query in ["running_avg()", "running_sum(mql_running, 1)"] {
        let invalid = mql_query(&app, query, base + 20).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert_eq!(invalid.1["errorType"], "bad_data");
    }
    let collision = mql_query(
        &app,
        "running_sum({__name__=~\"mql_running_collision_a|mql_running_collision_b\"})",
        base + 20,
    )
    .await;
    assert_eq!(
        collision.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        collision.1
    );
    assert!(collision.1["error"]
        .as_str()
        .unwrap()
        .contains("duplicate output timeseries"));
    assert_eq!(
        prom_query(&app, "running_sum(mql_running)", base + 4)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query_range",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "running_sum(mql_running)")
            .append_pair("start", &base.to_string())
            .append_pair("end", &(base + 4).to_string())
            .append_pair("step", "2")
            .finish(),
    )
    .await;
    assert_eq!(posted.0, StatusCode::OK, "{}", posted.1);
    assert_eq!(posted.1["data"]["result"][0]["values"][2][1], "39");

    let stats_before = storage.stats().await.unwrap();
    assert_eq!(
        mql_query_range(&app, "running_sum(mql_running)", base, base + 4, 2)
            .await
            .0,
        StatusCode::OK
    );
    let stats_after = storage.stats().await.unwrap();
    assert_eq!(
        stats_after.extension_raw_batch_query_count - stats_before.extension_raw_batch_query_count,
        1,
        "running aggregation must retain one public raw read"
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 5,
            max_storage_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query_range(&limited, "running_sum(mql_running)", base, base + 4, 2).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");

    let deadline_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_nanos(1),
            ..PromQueryLimits::default()
        },
    );
    let timed_out = mql_query_range(
        &deadline_limited,
        "running_sum(mql_running)",
        base,
        base + 10_999,
        1,
    )
    .await;
    assert_eq!(timed_out.0, StatusCode::GATEWAY_TIMEOUT, "{}", timed_out.1);
    assert_eq!(timed_out.1["errorType"], "timeout");
    assert_eq!(
        mql_query(&app, "running_sum(mql_running)", base + 4)
            .await
            .0,
        StatusCode::OK
    );

    drop((deadline_limited, limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 64, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query_range(&reopened_app, "running_sum(mql_running)", base, base + 4, 2,).await,
        posted
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_step_relative_durations_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_step_relative.db");
    let base = 1_785_909_100_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        64,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let points = (-10_i64..=20)
        .enumerate()
        .map(|(index, offset)| (base + offset, index as f64 + 1.0))
        .collect::<Vec<_>>();
    storage
        .submit_named_batch(named_series_batch("mql_step", &points), points.len())
        .await
        .unwrap();
    let slow_points = [
        (base - 20, 0.0),
        (base - 10, 10.0),
        (base, 20.0),
        (base + 10, 30.0),
        (base + 20, 40.0),
    ];
    storage
        .submit_named_batch(
            named_series_batch("mql_step_slow_counter", &slow_points),
            slow_points.len(),
        )
        .await
        .unwrap();
    storage.flush().await.unwrap();
    let app = router(storage.clone());

    let direct = mql_query_range(&app, "count_over_time(mql_step[5i])", base, base + 4, 1).await;
    assert_eq!(direct.0, StatusCode::OK, "{}", direct.1);
    assert_eq!(
        direct.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "5"],
            [base + 1, "5"],
            [base + 2, "5"],
            [base + 3, "5"],
            [base + 4, "5"]
        ])
    );
    let doubled = mql_query_range(&app, "count_over_time(mql_step[5i])", base, base + 4, 2).await;
    assert_eq!(doubled.0, StatusCode::OK, "{}", doubled.1);
    assert_eq!(
        doubled.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "10"], [base + 2, "10"], [base + 4, "10"]])
    );
    for (query, step, end, expected) in [
        (
            "count_over_time(mql_step[1.5i])",
            2,
            base + 4,
            serde_json::json!([[base, "3"], [base + 2, "3"], [base + 4, "3"]]),
        ),
        (
            "count_over_time(mql_step[2i-500ms])",
            1,
            base + 2,
            serde_json::json!([[base, "2"], [base + 1, "2"], [base + 2, "2"]]),
        ),
        (
            "count_over_time(mql_step[5I])",
            1,
            base + 2,
            serde_json::json!([[base, "5"], [base + 1, "5"], [base + 2, "5"]]),
        ),
        (
            "mql_step offset 1i1s",
            2,
            base + 4,
            serde_json::json!([[base, "8"], [base + 2, "10"], [base + 4, "12"]]),
        ),
        (
            "mql_step offset -1i",
            2,
            base + 4,
            serde_json::json!([[base, "13"], [base + 2, "15"], [base + 4, "17"]]),
        ),
        (
            "mql_step offset -1i-1s",
            2,
            base + 4,
            serde_json::json!([[base, "14"], [base + 2, "16"], [base + 4, "18"]]),
        ),
    ] {
        let response = mql_query_range(&app, query, base, end, step).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["values"], expected,
            "{query}"
        );
    }

    let subquery = mql_query_range(
        &app,
        "max_over_time(vector(time())[5i:1i]) - min_over_time(vector(time())[5i:1i])",
        base,
        base + 4,
        2,
    )
    .await;
    assert_eq!(subquery.0, StatusCode::OK, "{}", subquery.1);
    assert_eq!(
        subquery.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "8"], [base + 2, "8"], [base + 4, "8"]])
    );

    let millisecond_params = form_urlencoded::Serializer::new(String::new())
        .append_pair(
            "query",
            "max_over_time(vector(time())[5i:1i]) - min_over_time(vector(time())[5i:1i])",
        )
        .append_pair("start", &base.to_string())
        .append_pair("end", &(base + 3).to_string())
        .append_pair("step", "1500ms")
        .finish();
    let millisecond = get_json(
        &app,
        &format!("/metricsql/api/v1/query_range?{millisecond_params}"),
    )
    .await;
    assert_eq!(millisecond.0, StatusCode::OK, "{}", millisecond.1);
    assert_eq!(
        millisecond.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "6"], [base as f64 + 1.5, "6"], [base + 3, "6"]])
    );

    let zero = mql_query_range(
        &app,
        "count_over_time(vector(time())[0i:1i])",
        base,
        base + 2,
        1,
    )
    .await;
    assert_eq!(zero.0, StatusCode::OK, "{}", zero.1);
    assert_eq!(
        zero.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 1, "1"], [base + 2, "1"]])
    );

    for query in [
        "rate(mql_step_slow_counter[0i])",
        "rate(mql_step_slow_counter[0i:1i])",
    ] {
        let adaptive = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(adaptive.0, StatusCode::OK, "{query}: {}", adaptive.1);
        assert_eq!(
            adaptive.1["data"]["result"][0]["values"],
            serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]]),
            "{query}"
        );
    }
    let adaptive_default =
        mql_query_range(&app, "default_rollup(mql_step[0i])", base, base + 4, 2).await;
    assert_eq!(adaptive_default.0, StatusCode::OK, "{}", adaptive_default.1);
    assert_eq!(
        adaptive_default.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "11"], [base + 2, "13"], [base + 4, "15"]])
    );

    let offset = mql_query_range(&app, "mql_step offset 5i", base, base + 4, 1).await;
    assert_eq!(offset.0, StatusCode::OK, "{}", offset.1);
    assert_eq!(
        offset.1["data"]["result"][0]["values"],
        serde_json::json!([
            [base, "6"],
            [base + 1, "7"],
            [base + 2, "8"],
            [base + 3, "9"],
            [base + 4, "10"]
        ])
    );

    let invalid = mql_query_range(
        &app,
        "count_over_time(vector(time())[5i:i])",
        base,
        base + 2,
        1,
    )
    .await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(
        invalid.1,
        serde_json::json!({
            "status": "error",
            "errorType": "bad_data",
            "error": "invalid parameter \"query\": cannot find WITH template for \"i\""
        })
    );
    assert_eq!(
        prom_query_range(&app, "count_over_time(mql_step[5i])", base, base + 4, 1)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    let stats_before = storage.stats().await.unwrap();
    assert_eq!(
        mql_query_range(&app, "count_over_time(mql_step[5i])", base, base + 4, 1)
            .await
            .0,
        StatusCode::OK
    );
    let stats_after = storage.stats().await.unwrap();
    assert_eq!(
        stats_after.extension_raw_batch_query_count - stats_before.extension_raw_batch_query_count
            + stats_after.extension_window_batch_query_count
            - stats_before.extension_window_batch_query_count,
        1,
        "step-relative durations must retain one public extension read"
    );

    let result_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query_range(
        &result_limited,
        "count_over_time(mql_step[5i])",
        base,
        base + 4,
        1,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(rejected.1["errorType"], "execution");
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("result-point limit of 2"));

    let deadline_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_nanos(1),
            ..PromQueryLimits::default()
        },
    );
    let timed_out = mql_query_range(
        &deadline_limited,
        "count_over_time(vector(time())[5i:1i])",
        base,
        base + 10_999,
        1,
    )
    .await;
    assert_eq!(timed_out.0, StatusCode::GATEWAY_TIMEOUT, "{}", timed_out.1);
    assert_eq!(timed_out.1["errorType"], "timeout");
    assert_eq!(
        mql_query_range(&app, "count_over_time(mql_step[5i])", base, base + 4, 1)
            .await
            .0,
        StatusCode::OK
    );

    let saturated = mql_query_range(
        &app,
        "count_over_time(mql_step[999999999999999999999999999999i])",
        base,
        base + 2,
        1,
    )
    .await;
    assert_eq!(saturated.0, StatusCode::OK, "{}", saturated.1);
    assert_eq!(
        saturated.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "11"], [base + 1, "12"], [base + 2, "13"]])
    );

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query_range",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "mql_step offset 5i")
            .append_pair("start", &base.to_string())
            .append_pair("end", &(base + 4).to_string())
            .append_pair("step", "1")
            .finish(),
    )
    .await;
    assert_eq!(posted, offset);

    drop((deadline_limited, result_limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 64, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query_range(&reopened_app, "mql_step offset 5i", base, base + 4, 1).await,
        offset
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_query_context_matches_victoriametrics_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_context.db");
    let base = 1_785_909_500_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        64,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    storage
        .submit_named_batch(
            named_series_batch(
                "mql_context",
                &[(base, 1.0), (base + 2, 2.0), (base + 4, 3.0)],
            ),
            3,
        )
        .await
        .unwrap();
    storage.flush().await.unwrap();
    let app = router(storage.clone());

    for (query, expected) in [
        (
            "time() - start()",
            serde_json::json!([[base, "0"], [base + 2, "2"], [base + 4, "4"]]),
        ),
        (
            "end() - time()",
            serde_json::json!([[base, "4"], [base + 2, "2"], [base + 4, "0"]]),
        ),
        (
            "step()",
            serde_json::json!([[base, "2"], [base + 2, "2"], [base + 4, "2"]]),
        ),
        (
            "START() - start() + END() - end() + STEP() - step()",
            serde_json::json!([[base, "0"], [base + 2, "0"], [base + 4, "0"]]),
        ),
    ] {
        let response = mql_query_range(&app, query, base, base + 4, 2).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({})
        );
        assert_eq!(
            response.1["data"]["result"][0]["values"], expected,
            "{query}"
        );
    }

    let millisecond_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "step()")
        .append_pair("start", &base.to_string())
        .append_pair("end", &(base + 3).to_string())
        .append_pair("step", "1500ms")
        .finish();
    let millisecond = get_json(
        &app,
        &format!("/metricsql/api/v1/query_range?{millisecond_params}"),
    )
    .await;
    assert_eq!(millisecond.0, StatusCode::OK, "{}", millisecond.1);
    assert_eq!(
        millisecond.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1.5"], [base as f64 + 1.5, "1.5"], [base + 3, "1.5"]])
    );

    for query in ["start()", "end()"] {
        let params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", &format!("{base}.5"))
            .append_pair("step", "1500ms")
            .finish();
        let response = get_json(&app, &format!("/metricsql/api/v1/query?{params}")).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "vector");
        assert_eq!(
            response.1["data"]["result"][0]["metric"],
            serde_json::json!({})
        );
        assert_eq!(
            response.1["data"]["result"][0]["value"],
            serde_json::json!([base as f64 + 0.5, format!("{base}.5")]),
            "{query}"
        );
    }
    let instant_step_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "step()")
        .append_pair("time", &base.to_string())
        .append_pair("step", "1500ms")
        .finish();
    let instant_step = get_json(
        &app,
        &format!("/metricsql/api/v1/query?{instant_step_params}"),
    )
    .await;
    assert_eq!(instant_step.0, StatusCode::OK, "{}", instant_step.1);
    assert_eq!(instant_step.1["data"]["result"][0]["value"][1], "1.5");

    let pre_epoch_params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", "start()")
        .append_pair("time", "-0.5")
        .finish();
    let pre_epoch = get_json(&app, &format!("/metricsql/api/v1/query?{pre_epoch_params}")).await;
    assert_eq!(pre_epoch.0, StatusCode::OK, "{}", pre_epoch.1);
    assert_eq!(
        pre_epoch.1["data"]["result"][0]["value"],
        serde_json::json!([-0.5, "-0.5"])
    );

    let composed =
        mql_query_range(&app, "mql_context + (start() - start())", base, base + 4, 2).await;
    assert_eq!(composed.0, StatusCode::OK, "{}", composed.1);
    assert_eq!(
        composed.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 2, "2"], [base + 4, "3"]])
    );
    let at_start = mql_query_range(&app, "mql_context @ start()", base, base + 4, 2).await;
    assert_eq!(at_start.0, StatusCode::OK, "{}", at_start.1);
    assert_eq!(
        at_start.1["data"]["result"][0]["values"],
        serde_json::json!([[base, "1"], [base + 2, "1"], [base + 4, "1"]])
    );

    for (query, diagnostic) in [
        ("start(1)", "unexpected number of args; got 1; want 0"),
        ("end(1)", "unexpected number of args; got 1; want 0"),
        ("step(1)", "unexpected number of args; got 1; want 0"),
        (
            "start_timestamp()",
            "unsupported function \"start_timestamp\"",
        ),
        ("range()", "unsupported function \"range\""),
    ] {
        let response = mql_query(&app, query, base).await;
        assert_eq!(
            response.0,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            response.1
        );
        assert_eq!(response.1["errorType"], "bad_data");
        assert!(
            response.1["error"].as_str().unwrap().contains(diagnostic),
            "{query}: {}",
            response.1
        );
    }
    for query in ["start()", "end()", "step()"] {
        assert_eq!(
            prom_query(&app, query, base).await.0,
            StatusCode::BAD_REQUEST,
            "stable PromQL must reject {query}"
        );
    }

    let stats_before = storage.stats().await.unwrap();
    assert_eq!(
        mql_query_range(&app, "time() - start()", base, base + 4, 2)
            .await
            .0,
        StatusCode::OK
    );
    let stats_after_context = storage.stats().await.unwrap();
    assert_eq!(
        stats_after_context.extension_raw_batch_query_count
            - stats_before.extension_raw_batch_query_count
            + stats_after_context.extension_window_batch_query_count
            - stats_before.extension_window_batch_query_count,
        0,
        "pure query context must not read storage"
    );
    assert_eq!(
        mql_query_range(&app, "mql_context + (start() - start())", base, base + 4, 2,)
            .await
            .0,
        StatusCode::OK
    );
    let stats_after_composed = storage.stats().await.unwrap();
    assert_eq!(
        stats_after_composed.extension_raw_batch_query_count
            - stats_after_context.extension_raw_batch_query_count
            + stats_after_composed.extension_window_batch_query_count
            - stats_after_context.extension_window_batch_query_count,
        1,
        "context composition must retain the child's one public read"
    );

    let result_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 2,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query_range(&result_limited, "step()", base, base + 4, 2).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("result-point limit of 2"));

    let deadline_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_nanos(1),
            ..PromQueryLimits::default()
        },
    );
    let timed_out = mql_query_range(
        &deadline_limited,
        "time() - start()",
        base,
        base + 10_999,
        1,
    )
    .await;
    assert_eq!(timed_out.0, StatusCode::GATEWAY_TIMEOUT, "{}", timed_out.1);
    assert_eq!(
        mql_query_range(&app, "step()", base, base + 4, 2).await.0,
        StatusCode::OK
    );

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query_range",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair("query", "step()")
            .append_pair("start", &base.to_string())
            .append_pair("end", &(base + 4).to_string())
            .append_pair("step", "2")
            .finish(),
    )
    .await;
    assert_eq!(
        posted,
        mql_query_range(&app, "step()", base, base + 4, 2).await
    );

    drop((deadline_limited, result_limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 64, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query_range(&reopened_app, "step()", base, base + 4, 2).await,
        posted
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_fifteen_metricsql_histogram_quantiles_match_victoriametrics_and_reopen() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory
        .path()
        .join("session_fifteen_metricsql_histogram_quantiles.db");
    let base = 1_785_925_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        64,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "mql_hist_bucket{{host=\"a\",le=\"0.1\"}} 5 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"0.1\"}} 8 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"0.1\"}} 10 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"0.5\"}} 10 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"0.5\"}} 16 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"0.5\"}} 20 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"1\"}} 15 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"1\"}} 24 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"1\"}} 30 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"+Inf\"}} 20 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"+Inf\"}} 32 {}\n",
            "mql_hist_bucket{{host=\"a\",le=\"+Inf\"}} 40 {}\n",
            "mql_hist_bucket{{host=\"b\",le=\"0.1\"}} 3 {}\n",
            "mql_hist_bucket{{host=\"b\",le=\"0.5\"}} 6 {}\n",
            "mql_hist_bucket{{host=\"b\",le=\"1\"}} 9 {}\n",
            "mql_hist_bucket{{host=\"b\",le=\"+Inf\"}} 10 {}\n",
            "mql_hist_special_bucket{{case=\"missing_inf\",le=\"1\"}} 10 {}\n",
            "mql_hist_special_bucket{{case=\"missing_inf\",le=\"2\"}} 20 {}\n",
            "mql_hist_special_bucket{{case=\"negative_first\",le=\"-5\"}} 2 {}\n",
            "mql_hist_special_bucket{{case=\"negative_first\",le=\"-1\"}} 4 {}\n",
            "mql_hist_special_bucket{{case=\"negative_first\",le=\"+Inf\"}} 4 {}\n",
            "mql_hist_special_bucket{{case=\"nan_count\",le=\"1\"}} NaN {}\n",
            "mql_hist_special_bucket{{case=\"nan_count\",le=\"2\"}} 10 {}\n",
            "mql_hist_special_bucket{{case=\"nan_count\",le=\"+Inf\"}} 20 {}\n",
            "mql_hist_special_bucket{{case=\"duplicate\",le=\"1\"}} 3 {}\n",
            "mql_hist_special_bucket{{case=\"duplicate\",le=\"1.0\"}} 4 {}\n",
            "mql_hist_special_bucket{{case=\"duplicate\",le=\"2\"}} 10 {}\n",
            "mql_hist_special_bucket{{case=\"duplicate\",le=\"+Inf\"}} 10 {}\n",
            "mql_hist_special_bucket{{case=\"zero\",le=\"1\"}} 0 {}\n",
            "mql_hist_special_bucket{{case=\"zero\",le=\"+Inf\"}} 0 {}\n",
            "mql_hist_special_bucket{{case=\"malformed\",le=\"bogus\"}} 9 {}\n",
            "mql_hist_special_bucket{{case=\"malformed\",le=\"1\"}} 5 {}\n",
            "mql_hist_special_bucket{{case=\"malformed\",le=\"+Inf\"}} 10 {}\n",
            "mql_vmrange_bucket{{vmrange=\"0...1\"}} 2 {}\n",
            "mql_vmrange_bucket{{vmrange=\"1...2\"}} 3 {}\n"
        ),
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 10) * 1_000,
        (base + 20) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
        (base + 30) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    let multiple = mql_query(
        &app,
        "histogram_quantiles(\"phi\", 0.25, 0.75, mql_hist_bucket{host=\"a\"})",
        base + 30,
    )
    .await;
    assert_eq!(multiple.0, StatusCode::OK, "{}", multiple.1);
    assert_eq!(
        multiple.1["data"]["result"],
        serde_json::json!([
            {"metric": {"host": "a", "phi": "0.25"}, "value": [base + 30, "0.1"]},
            {"metric": {"host": "a", "phi": "0.75"}, "value": [base + 30, "1"]}
        ])
    );
    let varying = mql_query_range(
        &app,
        "histogram_quantiles(\"phi\", (time() - start()) / 20, mql_hist_bucket{host=\"a\"})",
        base + 10,
        base + 30,
        10,
    )
    .await;
    assert_eq!(varying.0, StatusCode::OK, "{}", varying.1);
    assert_eq!(
        varying.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a", "phi": "0"},
            "values": [[base + 10, "0"], [base + 20, "0.5"], [base + 30, "1"]]
        }])
    );
    for (query, expected) in [
        (
            "histogram_quantiles(\"phi\", 0.5, mql_hist_special_bucket{case=\"missing_inf\"})",
            "1",
        ),
        (
            "histogram_quantiles(\"phi\", 0.25, mql_hist_special_bucket{case=\"negative_first\"})",
            "-2.5",
        ),
        (
            "histogram_quantiles(\"phi\", 0.25, mql_hist_special_bucket{case=\"nan_count\"})",
            "1.5",
        ),
        (
            "histogram_quantiles(\"phi\", 0.5, mql_hist_special_bucket{case=\"duplicate\"})",
            "0.7142857142857143",
        ),
        (
            "histogram_quantiles(\"phi\", 0.5, mql_vmrange_bucket)",
            "1.1666666666666667",
        ),
    ] {
        let response = mql_query(&app, query, base + 30).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["value"][1], expected);
        assert!(
            response.1.get("warnings").is_none(),
            "{query}: {}",
            response.1
        );
        assert!(response.1.get("infos").is_none(), "{query}: {}", response.1);
    }
    let generated_vmrange = mql_query(
        &app,
        concat!(
            "histogram_quantiles(\"phi\", 0.5, ",
            "label_set(2, \"vmrange\", \"0...1\") or ",
            "label_set(3, \"vmrange\", \"1...2\"))"
        ),
        base + 30,
    )
    .await;
    assert_eq!(
        generated_vmrange.0,
        StatusCode::OK,
        "{}",
        generated_vmrange.1
    );
    assert_eq!(
        generated_vmrange.1["data"]["result"][0]["value"][1],
        "1.1666666666666667"
    );
    let nested = mql_query(
        &app,
        "abs(histogram_quantiles(\"phi\", 0.5, mql_hist_bucket{host=\"a\"}))",
        base + 30,
    )
    .await;
    assert_eq!(nested.0, StatusCode::OK, "{}", nested.1);
    assert_eq!(nested.1["data"]["result"][0]["value"][1], "0.5");
    let keep = mql_query(
        &app,
        "HISTOGRAM_QUANTILES(\"phi\", 0.5, mql_hist_bucket{host=\"a\"},) keep_metric_names",
        base + 30,
    )
    .await;
    assert_eq!(keep.0, StatusCode::OK, "{}", keep.1);
    assert!(keep.1["data"]["result"][0]["metric"]
        .get("__name__")
        .is_none());
    for (quantile, label, value) in [
        ("1000000", "1e+06", "+Inf"),
        ("0.00001", "1e-05", "0.000004000000000000001"),
        ("+Inf", "+Inf", "+Inf"),
    ] {
        let query =
            format!("histogram_quantiles(\"phi\", {quantile}, mql_hist_bucket{{host=\"a\"}})");
        let response = mql_query(&app, &query, base + 30).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["result"][0]["metric"]["phi"], label);
        assert_eq!(response.1["data"]["result"][0]["value"][1], value);
    }
    assert_eq!(
        mql_query(
            &app,
            "histogram_quantiles(\"phi\", NaN, mql_hist_bucket{host=\"a\"})",
            base + 30,
        )
        .await
        .1["data"]["result"],
        serde_json::json!([]),
        "computed NaN results follow VictoriaMetrics omission semantics"
    );
    let destination_name = mql_query(
        &app,
        "histogram_quantiles(\"__name__\", 0.5, mql_hist_bucket{host=\"a\"})",
        base + 30,
    )
    .await;
    assert_eq!(
        destination_name.1["data"]["result"][0]["metric"],
        serde_json::json!({"__name__": "0.5", "host": "a"})
    );
    let empty_destination = mql_query(
        &app,
        "histogram_quantiles(\"\", 0.5, mql_hist_bucket{host=\"a\"})",
        base + 30,
    )
    .await;
    assert_eq!(
        empty_destination.1["data"]["result"][0]["metric"],
        serde_json::json!({"": "0.5", "host": "a"})
    );
    assert_eq!(
        mql_query(
            &app,
            "histogram_quantiles(\"phi\", 0.5, mql_hist_special_bucket{case=\"zero\"})",
            base + 30,
        )
        .await
        .1["data"]["result"],
        serde_json::json!([])
    );
    let malformed = mql_query(
        &app,
        "histogram_quantiles(\"phi\", 0.5, mql_hist_special_bucket{case=\"malformed\"})",
        base + 30,
    )
    .await;
    assert_eq!(malformed.1["data"]["result"][0]["value"][1], "1");
    assert!(malformed.1.get("warnings").is_none());
    assert_eq!(
        mql_query(&app, "histogram_quantiles(\"phi\", 0.5, 1)", base + 30)
            .await
            .1["data"]["result"],
        serde_json::json!([])
    );
    for query in [
        "histogram_quantiles(\"phi\", 0.5, 0.5, mql_hist_bucket{host=\"a\"})",
        "histogram_quantiles(\"host\", 0.5, mql_hist_bucket)",
    ] {
        let collision = mql_query(&app, query, base + 30).await;
        assert_eq!(
            collision.0,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{query}: {}",
            collision.1
        );
        assert!(collision.1["error"]
            .as_str()
            .unwrap()
            .contains("duplicate output timeseries"));
    }
    for (query, diagnostic) in [
        (
            "histogram_quantiles(\"phi\", mql_hist_bucket)",
            "unexpected number of args: 2; expecting at least 3 args",
        ),
        (
            "histogram_quantiles(1, 0.5, mql_hist_bucket)",
            "cannot obtain dstLabel",
        ),
        (
            "histogram_quantiles(\"phi\", mql_hist_bucket, mql_hist_bucket)",
            "cannot parse phi",
        ),
    ] {
        let invalid = mql_query(&app, query, base + 30).await;
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{query}: {}", invalid.1);
        assert!(invalid.1["error"].as_str().unwrap().contains(diagnostic));
    }
    assert_eq!(
        prom_query(
            &app,
            "histogram_quantiles(\"phi\", 0.5, mql_hist_bucket)",
            base + 30,
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    let stats_before = storage.stats().await.unwrap();
    assert_eq!(
        mql_query(
            &app,
            "histogram_quantiles(\"phi\", 0.25, 0.75, mql_hist_bucket{host=\"a\"})",
            base + 30,
        )
        .await
        .0,
        StatusCode::OK
    );
    let stats_after = storage.stats().await.unwrap();
    assert_eq!(
        stats_after.extension_raw_batch_query_count - stats_before.extension_raw_batch_query_count
            + stats_after.extension_window_batch_query_count
            - stats_before.extension_window_batch_query_count,
        1,
        "all quantiles must share the bucket expression's one public read"
    );

    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let rejected = mql_query(
        &limited,
        "histogram_quantiles(\"phi\", 0.25, 0.75, mql_hist_bucket{host=\"a\"})",
        base + 30,
    )
    .await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert!(rejected.1["error"]
        .as_str()
        .unwrap()
        .contains("work point limit"));

    let deadline_limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_nanos(1),
            ..PromQueryLimits::default()
        },
    );
    let timed_out = mql_query_range(
        &deadline_limited,
        "histogram_quantiles(\"phi\", 0.25, 0.75, mql_hist_bucket{host=\"a\"})",
        base,
        base + 10_999,
        1,
    )
    .await;
    assert_eq!(timed_out.0, StatusCode::GATEWAY_TIMEOUT, "{}", timed_out.1);
    assert_eq!(
        mql_query(
            &app,
            "histogram_quantiles(\"phi\", 0.5, mql_hist_bucket{host=\"a\"})",
            base + 30,
        )
        .await
        .0,
        StatusCode::OK,
        "a cancelled request must not poison the reader"
    );

    let posted = post_form(
        &app,
        "/metricsql/api/v1/query",
        &form_urlencoded::Serializer::new(String::new())
            .append_pair(
                "query",
                "histogram_quantiles(\"phi\", 0.25, 0.75, mql_hist_bucket{host=\"a\"})",
            )
            .append_pair("time", &(base + 30).to_string())
            .finish(),
    )
    .await;
    assert_eq!(posted, multiple);

    drop((deadline_limited, limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 64, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        mql_query(
            &reopened_app,
            "histogram_quantiles(\"phi\", 0.25, 0.75, mql_hist_bucket{host=\"a\"})",
            base + 30,
        )
        .await,
        multiple
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn session_eleven_promql_atan2_matches_scalar_vector_ieee_and_reopens() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("session_eleven_atan2.db");
    let base = 1_701_000_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        concat!(
            "atan_lhs{{host=\"a\",zone=\"east\"}} 8 {}\n",
            "atan_rhs{{host=\"a\",zone=\"east\"}} 2 {}\n",
            "atan_matching_lhs{{host=\"a\",shared=\"x\",zone=\"east\"}} 8 {}\n",
            "atan_matching_rhs{{host=\"a\",shared=\"x\",zone=\"west\"}} 2 {}\n",
            "atan_temporal 6 {}\n",
            "atan_temporal 7 {}\n"
        ),
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        base * 1_000,
        (base + 10) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for (query, expected) in [
        ("8 atan2 2", "1.3258176636680323"),
        ("NaN atan2 2", "NaN"),
        ("0 atan2 -1", "3.141592653589793"),
        ("-0 atan2 -1", "-3.141592653589793"),
    ] {
        let response = prom_query(&app, query, base).await;
        assert_eq!(response.0, StatusCode::OK, "{query}: {}", response.1);
        assert_eq!(response.1["data"]["resultType"], "scalar");
        assert_eq!(response.1["data"]["result"][1], expected);
    }

    let matched = prom_query(&app, "atan_lhs atan2 atan_rhs", base).await;
    assert_eq!(matched.0, StatusCode::OK, "{}", matched.1);
    assert_eq!(
        matched.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a", "zone": "east"},
            "value": [base, "1.3258176636680323"]
        }])
    );
    let ignoring = prom_query(
        &app,
        "atan_matching_lhs atan2 ignoring(zone) atan_matching_rhs",
        base,
    )
    .await;
    assert_eq!(ignoring.0, StatusCode::OK, "{}", ignoring.1);
    assert_eq!(
        ignoring.1["data"]["result"],
        serde_json::json!([{
            "metric": {"host": "a", "shared": "x"},
            "value": [base, "1.3258176636680323"]
        }])
    );
    let scalar_left = prom_query(&app, "-0 atan2 atan_rhs", base).await;
    assert_eq!(scalar_left.0, StatusCode::OK, "{}", scalar_left.1);
    assert_eq!(scalar_left.1["data"]["result"][0]["value"][1], "-0");
    assert!(scalar_left.1["data"]["result"][0]["metric"]
        .get("__name__")
        .is_none());

    let range = prom_query_range(&app, "atan_temporal atan2 2", base, base + 10, 10).await;
    assert_eq!(range.0, StatusCode::OK, "{}", range.1);
    assert_eq!(
        range.1["data"]["result"],
        serde_json::json!([{
            "metric": {},
            "values": [
                [base, "1.2490457723982544"],
                [base + 10, "1.2924966677897851"]
            ]
        }])
    );

    let invalid = prom_query(&app, "atan_temporal[1m] atan2 2", base).await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{}", invalid.1);
    assert_eq!(invalid.1["errorType"], "bad_data");
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            ..PromQueryLimits::default()
        },
    );
    let rejected = prom_query(&limited, "atan_lhs atan2 atan_rhs", base).await;
    assert_eq!(
        rejected.0,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        rejected.1
    );
    assert_eq!(
        rejected.1,
        serde_json::json!({
            "status": "error",
            "errorType": "execution",
            "error": "query exceeded the maximum intermediate-work limit of 1 points"
        })
    );

    drop((limited, app));
    storage.shutdown().await.unwrap();
    drop(storage);
    let reopened = Storage::start(database, extension, 1, 8, DEFAULT_RAW_RETENTION).unwrap();
    let reopened_app = router(reopened.clone());
    assert_eq!(
        prom_query(&reopened_app, "atan_lhs atan2 atan_rhs", base)
            .await
            .1,
        matched.1
    );
    drop(reopened_app);
    reopened.shutdown().await.unwrap();
}

async fn get_body(app: &axum::Router, path: &str) -> (StatusCode, Vec<u8>) {
    let response = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap();
    (status, body.to_vec())
}

async fn post_form(app: &axum::Router, path: &str, body: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::post(path)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn prom_query(app: &axum::Router, query: &str, time: i64) -> (StatusCode, Value) {
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", query)
        .append_pair("time", &time.to_string())
        .finish();
    get_json(app, &format!("/prometheus/api/v1/query?{params}")).await
}

async fn prom_query_range(
    app: &axum::Router,
    query: &str,
    start: i64,
    end: i64,
    step: i64,
) -> (StatusCode, Value) {
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", query)
        .append_pair("start", &start.to_string())
        .append_pair("end", &end.to_string())
        .append_pair("step", &step.to_string())
        .finish();
    get_json(app, &format!("/prometheus/api/v1/query_range?{params}")).await
}

async fn mql_query(app: &axum::Router, query: &str, time: i64) -> (StatusCode, Value) {
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", query)
        .append_pair("time", &time.to_string())
        .finish();
    get_json(app, &format!("/metricsql/api/v1/query?{params}")).await
}

async fn mql_query_range(
    app: &axum::Router,
    query: &str,
    start: i64,
    end: i64,
    step: i64,
) -> (StatusCode, Value) {
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", query)
        .append_pair("start", &start.to_string())
        .append_pair("end", &end.to_string())
        .append_pair("step", &step.to_string())
        .finish();
    get_json(app, &format!("/metricsql/api/v1/query_range?{params}")).await
}

fn assert_no_content(response: (StatusCode, Vec<u8>)) {
    assert_eq!(response.0, StatusCode::NO_CONTENT);
    assert!(response.1.is_empty());
}

fn persisted_rows(database: &Path, extension: &Path) -> Vec<(String, i64, Option<f64>)> {
    let conn = open_with_extension(database, extension);
    let mut stmt = conn
        .prepare("SELECT name, ts, value FROM metric_samples ORDER BY name, ts, value")
        .unwrap();
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn open_with_extension(database: &Path, extension: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(database).unwrap();
    unsafe {
        conn.load_extension_enable().unwrap();
        conn.load_extension(extension, None::<&str>).unwrap();
    }
    conn.load_extension_disable().unwrap();
    conn
}

fn extension_path() -> PathBuf {
    std::env::var_os("TIMELESS_EXT_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join("..")
                .join("target/release/libtimeless_ext.so")
        })
}

fn named_batch(points: usize, first_timestamp: i64) -> Vec<u8> {
    let values = (0..points)
        .map(|offset| (first_timestamp + offset as i64, offset as f64))
        .collect::<Vec<_>>();
    named_series_batch("session_one_metric", &values)
}

fn named_series_batch(name: &str, points: &[(i64, f64)]) -> Vec<u8> {
    let points_u32 = u32::try_from(points.len()).unwrap();
    let name = name.as_bytes();
    let mut blob = Vec::with_capacity(12 + name.len() + points.len() * 20);
    blob.push(0x01);
    blob.push(0);
    blob.extend_from_slice(&0_u16.to_le_bytes());
    blob.extend_from_slice(&1_u32.to_le_bytes());
    blob.extend_from_slice(&points_u32.to_le_bytes());
    blob.extend_from_slice(&(name.len() as u32).to_le_bytes());
    blob.extend_from_slice(name);
    blob.extend_from_slice(&0_u32.to_le_bytes());
    for _ in points {
        blob.extend_from_slice(&0_u32.to_le_bytes());
    }
    for (timestamp, _) in points {
        blob.extend_from_slice(&timestamp.to_le_bytes());
    }
    for (_, value) in points {
        blob.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    blob
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn self_metrics_exposes_prometheus_families() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let storage = Storage::start(
        directory.path().join("metrics.db"),
        extension,
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    storage
        .submit_named_batch(named_batch(3, 1_700_000_000), 3)
        .await
        .unwrap();
    let app = router(storage.clone());

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap(),
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        text.contains("timeless_build_info{name=\"timeless-metrics-api\",version=\""),
        "missing build info: {text}"
    );
    let admitted = text
        .lines()
        .find_map(|line| line.strip_prefix("timeless_metrics_admitted_points_total "))
        .expect("admitted counter present");
    assert!(admitted.parse::<i64>().unwrap() >= 3, "admitted={admitted}");
    for family in [
        "# TYPE timeless_metrics_admitted_points_total counter",
        "# TYPE timeless_metrics_completed_points_total counter",
        "# TYPE timeless_metrics_import_errors_total counter",
        "# TYPE timeless_metrics_series gauge",
        "# TYPE timeless_metrics_storage_bytes gauge",
        "# TYPE timeless_metrics_raw_ingested_bytes gauge",
        "# TYPE timeless_metrics_index_bytes gauge",
        "# TYPE timeless_metrics_database_file_bytes gauge",
        "# TYPE timeless_metrics_wal_bytes gauge",
        "# TYPE timeless_metrics_maintenance_step_seconds histogram",
        "timeless_metrics_maintenance_step_seconds_bucket{le=\"0.01\"}",
        "timeless_metrics_maintenance_step_seconds_bucket{le=\"+Inf\"}",
        "# TYPE timeless_metrics_maintenance_step_cpu_nanoseconds_total counter",
        "# TYPE timeless_metrics_maintenance_errors_total counter",
        "# TYPE timeless_metrics_maintenance_last_sweep_step_max_nanoseconds gauge",
        "# TYPE timeless_metrics_scheduled_flush_seconds histogram",
        "# TYPE timeless_metrics_scheduled_flush_errors_total counter",
        "# TYPE timeless_metrics_read_seconds histogram",
        "# TYPE timeless_metrics_read_wait_nanoseconds_total counter",
        "# TYPE timeless_metrics_read_retries_total counter",
        "# TYPE timeless_metrics_wal_high_water_bytes gauge",
        "# TYPE timeless_metrics_write_busy_retries_total counter",
        "# TYPE timeless_metrics_rollup_single_bucket_chunks gauge",
        "# TYPE timeless_metrics_oldest_queued_ms gauge",
    ] {
        assert!(text.contains(family), "missing {family} in:\n{text}");
    }
    storage.shutdown().await.unwrap();
}

/// The compression-reporting invariant: raw is 16 bytes per stored sample
/// (8-byte timestamp + 8-byte value; series identity is the amortized
/// catalog), stored is chunk payload only, and index bytes are reported
/// beside the ratio, never inside it.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn compression_reporting_derives_raw_bytes_without_scanning_index_pages() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("compression.db");
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());

    // Two batches, each stored when it commits; raw bytes count every
    // stored sample.
    storage
        .submit_named_batch(named_batch(4_096, 1_700_000_000), 4_096)
        .await
        .unwrap();
    storage
        .submit_named_batch(named_batch(10, 1_700_004_096), 10)
        .await
        .unwrap();
    storage.barrier().await.unwrap();

    let stats = get_json(&app, "/select/metrics/stats").await;
    assert_eq!(stats.0, StatusCode::OK);
    assert_eq!(stats.1["disk_points"], 4_106);
    assert_eq!(stats.1["buffered_points"], 0);
    assert_eq!(stats.1["total_points"], 4_106);
    assert_eq!(stats.1["raw_ingested_bytes"], 16 * 4_106);
    assert_eq!(stats.1["sqlite_index_bytes"], 0);

    // A flush finds nothing left to store, and must not mint or drop
    // points: raw bytes do not move.
    let flush = post_json(&app, "/api/v1/flush").await;
    assert_eq!(flush.0, StatusCode::OK);
    assert_eq!(flush.1["status"], "ok");

    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    let exposed = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{name} ")))
            .unwrap_or_else(|| panic!("missing {name} in:\n{text}"))
            .parse::<i64>()
            .unwrap()
    };
    assert_eq!(
        exposed("timeless_metrics_raw_ingested_bytes"),
        16 * 4_106,
        "raw must be exactly 16 bytes per stored sample"
    );
    let exposed_index = exposed("timeless_metrics_index_bytes");
    assert_eq!(exposed_index, 0);
    assert!(exposed("timeless_metrics_storage_bytes") > 0);

    drop(app);
    storage.shutdown().await.unwrap();
    drop(storage);

    // Exact dbstat index accounting is deliberately omitted from the routine
    // stats path; it would make every scrape scale with the database.
    let conn = open_with_extension(&database, &extension);
    let engine_index: Option<i64> = conn
        .query_row(
            "SELECT value FROM timeless_stats('metric_samples') WHERE key = 'index_bytes'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(engine_index, None);
    let engine_disk_points: i64 = conn
        .query_row(
            "SELECT value FROM timeless_stats('metric_samples') WHERE key = 'disk_points'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(engine_disk_points, 4_106);
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn native_export_honors_limits_and_deadline() {
    // Regression test (issue #47, H2): native /api/v1/* routes used to
    // bypass PromQueryLimits entirely — no grid enforcement, no
    // deadline. Seed 20k points so a 1ms deadline cannot win the race.
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let storage = Storage::start(
        directory.path().join("native.db"),
        extension,
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    for batch in 0..40 {
        storage
            .submit_named_batch(named_batch(500, 1_700_000_000 + batch * 500), 500)
            .await
            .unwrap();
    }
    storage.flush().await.unwrap();

    let app = router(storage.clone());
    let (status, _) = get_json(
        &app,
        "/api/v1/export?metric=session_one_metric&from=1700000000&to=1700020000",
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let app = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            deadline: std::time::Duration::from_millis(1),
            ..PromQueryLimits::default()
        },
    );
    let (status, body) = get_json(
        &app,
        "/api/v1/export?metric=session_one_metric&from=1700000000&to=1700020000",
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert_eq!(body["error"], "timeout");
    assert_eq!(body["reason"], "query_deadline");
    assert_eq!(body["deadline_ms"], 1);
    assert!(body.get("status").is_none());
    storage.shutdown().await.unwrap();
}

/// A query about one moment inside a chunk decodes the chunk whole, and
/// keeps the few points of its window. The two are bounded apart: the
/// points decoded by `max_storage_points`, the points kept by
/// `max_work_points`. Before they were one bound, and a ranking over a
/// history of large chunks was refused for what it decoded and threw away.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn storage_points_are_bounded_apart_from_the_points_a_query_keeps() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("storage_points.db");
    let base = 1_700_600_000_i64;
    let storage = Storage::start(
        database.clone(),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();

    let app = router(storage.clone());

    // Twenty series of 6,000 points, one a second: 120,000 points in
    // chunks, more than the old bound of 100,000. A query at the last
    // second with the default lookback of five minutes keeps 301 of each,
    // the window being closed at both ends.
    let series = 20_usize;
    let points_per_series = 6_000_i64;
    for index in 0..series {
        let value = index + 1;
        let body: String = (0..points_per_series)
            .map(|offset| {
                format!(
                    "wide{{host=\"h{index}\"}} {value} {}\n",
                    (base + offset) * 1_000
                )
            })
            .collect();
        assert_no_content(post_body(&app, "/api/v1/import/prometheus", body.as_bytes()).await);
    }
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);
    let last = base + points_per_series - 1;

    // By default the query is answered: it decodes 120,000 points, under
    // the storage bound, and keeps one point per series (+ the topk
    // argument), under the work bound.
    let ranked = prom_query(&app, "topk(3, wide)", last).await;
    assert_eq!(ranked.0, StatusCode::OK, "{}", ranked.1);
    assert_eq!(ranked.1["data"]["result"].as_array().unwrap().len(), 3);
    assert_eq!(
        ranked.1["data"]["result"][0]["value"][1],
        serde_json::json!("20")
    );

    // Bounded to what the old bound was, the storage side refuses it.
    let storage_bound = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_storage_points: 100_000,
            ..PromQueryLimits::default()
        },
    );
    let refused = prom_query(&storage_bound, "topk(3, wide)", last).await;
    assert_eq!(refused.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", refused.1);
    let message = refused.1["error"].as_str().unwrap();
    assert!(
        message.contains("raw batch work point limit 100000 exceeded"),
        "{message}"
    );
    assert!(message.contains("candidate points: 120000"), "{message}");

    // The work bound is on what the instant selector keeps: one point a
    // series plus the topk argument, whatever was decoded to find it — 20
    // series and one argument point pass 21 and fail 20.
    let kept_bound = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 21,
            ..PromQueryLimits::default()
        },
    );
    let answered = prom_query(&kept_bound, "topk(3, wide)", last).await;
    assert_eq!(answered.0, StatusCode::OK, "{:?}", answered.1);
    let kept_bound = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 20,
            ..PromQueryLimits::default()
        },
    );
    let refused = prom_query(&kept_bound, "topk(3, wide)", last).await;
    assert_eq!(refused.0, StatusCode::UNPROCESSABLE_ENTITY, "{}", refused.1);
    let message = refused.1["error"].as_str().unwrap();
    assert!(
        message.contains("intermediate-work limit of 20 points"),
        "{message}"
    );

    // The reader is reusable after a refusal.
    assert_eq!(
        prom_query(&app, "topk(3, wide)", last).await.0,
        StatusCode::OK
    );

    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn native_read_limits_cover_points_catalogs_work_and_reader_reuse() {
    let directory = TempDir::new().unwrap();
    let storage = Storage::start(
        directory.path().join("native-limits.db"),
        extension_path(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let base = 1_700_000_000_i64;
    let mut input = String::new();
    for host in ["a", "b"] {
        input.push_str(&format!(r#"{{"metric":{{"__name__":"m","host":"{host}"}},"timestamps":[{},{},{}],"values":[1,2,3]}}
"#, base * 1000, (base + 1) * 1000, (base + 2) * 1000));
    }
    assert_no_content(post_body(&app, "/api/v1/import", input.as_bytes()).await);
    storage
        .submit_named_batch(named_series_batch("tiny", &[(base, 42.0)]), 1)
        .await
        .unwrap();
    storage.flush().await.unwrap();
    let routes = [
        "/api/v1/query?metric=m",
        "/api/v1/export?metric=m&start=1700000000&end=1700000002",
        "/api/v1/query_range?metric=m&start=1700000000&end=1700000002&step=1",
        "/api/v1/query_range?metric=m&start=1700000000&end=1700000002&step=2&aggregate=last",
        "/api/v1/labels",
        "/api/v1/label/host/values?metric=m",
        "/api/v1/series?metric=m",
    ];
    for limits in [
        PromQueryLimits {
            max_points_per_series: 1,
            max_result_points: 1,
            max_work_points: 1,
            max_catalog_series: 1,
            max_catalog_bytes: 64,
            max_response_bytes: 64,
            ..PromQueryLimits::default()
        },
        PromQueryLimits {
            max_result_points: 1,
            ..PromQueryLimits::default()
        },
    ] {
        let limited = router_with_limits(storage.clone(), limits);
        for route in routes {
            let (status, body) = get_json(&limited, route).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{route}: {body}");
            assert_eq!(body["error"], "invalid_query", "{body}");
            assert!(
                body["message"].as_str().unwrap().contains("limit")
                    || body["message"].as_str().unwrap().contains("maximum"),
                "{body}"
            );
            assert_eq!(
                get_json(&limited, "/api/v1/query?metric=tiny").await.0,
                StatusCode::OK,
                "reader was not reusable after {route}"
            );
        }
        assert_eq!(
            get_json(
                &limited,
                "/prometheus/api/v1/query_range?query=m&start=1700000000&end=1700000002&step=1"
            )
            .await
            .0,
            if limits.max_points_per_series == 1 {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::UNPROCESSABLE_ENTITY
            }
        );
    }
    // Output limits do not prevent reading several input points to produce
    // one aggregate or selecting one point from a larger persisted chunk.
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_result_points: 1,
            ..PromQueryLimits::default()
        },
    );
    assert_eq!(
        get_json(
            &limited,
            "/api/v1/export?metric=m&host=a&start=1700000000&end=1700000000"
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(get_json(&limited, "/api/v1/query_range?metric=m&host=a&start=1700000000&end=1700000002&step=3&aggregate=avg").await.0, StatusCode::OK);
    // A one-point work budget permits the persisted newest-value fast path,
    // but must reject decoding a three-point chunk or scanning extra buffers.
    // Catalog selection is a separate budget, so both are tightened here: a
    // second catalog candidate is rejected. Candidates come from the label
    // index (#133), so an equality matcher that selects one series examines
    // one, and only a selector matching both of `m`'s series examines two.
    let work = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 1,
            max_storage_points: 1,
            max_catalog_series: 1,
            ..PromQueryLimits::default()
        },
    );
    assert_eq!(
        get_json(&work, "/api/v1/query?metric=m").await.0,
        StatusCode::BAD_REQUEST
    ); // two candidates are examined
    assert_eq!(
        get_json(&work, "/api/v1/query?metric=m&host=a").await.0,
        StatusCode::OK
    ); // the index selects the one series; its newest value is one point
    let selector_work = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_work_points: 3,
            max_storage_points: 3,
            ..PromQueryLimits::default()
        },
    );
    for route in [
        "/api/v1/series?match%5B%5D=absent&match%5B%5D=also_absent",
        "/prometheus/api/v1/series?match%5B%5D=absent&match%5B%5D=also_absent",
    ] {
        let (status, body) = get_json(&selector_work, route).await;
        assert_eq!(
            status,
            if route.starts_with("/prometheus") {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::BAD_REQUEST
            },
            "{body}"
        );
        assert!(body.to_string().contains("selector-work limit"), "{body}");
        assert_eq!(
            get_json(&selector_work, "/api/v1/query?metric=tiny")
                .await
                .0,
            StatusCode::OK
        );
    }
    storage
        .submit_named_batch(
            named_series_batch("history", &[(base, 1.0), (base + 1, 2.0), (base + 2, 3.0)]),
            3,
        )
        .await
        .unwrap();
    storage.flush().await.unwrap();
    assert_eq!(
        get_json(&work, "/api/v1/query?metric=history").await.0,
        StatusCode::OK
    );
    for route in [
        "/api/v1/export?metric=history&start=1700000000&end=1700000002",
        "/api/v1/query_range?metric=history&start=1700000000&end=1700000002&step=3",
        "/api/v1/query_range?metric=history&start=1700000000&end=1700000002&step=2&aggregate=last",
    ] {
        assert_eq!(
            get_json(&work, route).await.0,
            StatusCode::BAD_REQUEST,
            "{route}"
        );
        assert_eq!(
            get_json(&work, "/api/v1/query?metric=tiny").await.0,
            StatusCode::OK
        );
    }
    storage
        .submit_named_batch(named_series_batch("history", &[(base + 3, 4.0)]), 1)
        .await
        .unwrap();
    storage.barrier().await.unwrap();
    let rejected = get_json(&work, "/api/v1/query?metric=history").await;
    assert_eq!(rejected.0, StatusCode::BAD_REQUEST, "{}", rejected.1);
    assert!(rejected.1["message"]
        .as_str()
        .unwrap()
        .contains("latest batch work point limit"));
    assert_eq!(
        get_json(&work, "/api/v1/query?metric=tiny").await.0,
        StatusCode::OK
    );
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn native_response_byte_limits_apply_to_every_route_and_prometheus_discovery() {
    let directory = TempDir::new().unwrap();
    let storage = Storage::start(
        directory.path().join("native-bytes.db"),
        extension_path(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    assert_no_content(post_body(&app, "/api/v1/import", br#"{"metric":{"__name__":"m","host":"a"},"timestamps":[1700000000000,1700000001000,1700000002000],"values":[1,2,3]}"#).await);
    storage.flush().await.unwrap();
    for route in [
        "/api/v1/query?metric=m",
        "/api/v1/export?metric=m&start=1700000000&end=1700000002",
        "/api/v1/query_range?metric=m&start=1700000000&end=1700000002&step=1",
        "/api/v1/query_range?metric=m&start=1700000000&end=1700000002&step=2&aggregate=last",
        "/api/v1/labels",
        "/api/v1/label/host/values",
        "/api/v1/series?metric=m",
        "/prometheus/api/v1/labels",
        "/prometheus/api/v1/label/host/values",
        "/prometheus/api/v1/series?match%5B%5D=m",
    ] {
        let (status, expected) = get_body(&app, route).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{route}: {}",
            String::from_utf8_lossy(&expected)
        );
        let exact = router_with_limits(
            storage.clone(),
            PromQueryLimits {
                max_response_bytes: expected.len(),
                ..PromQueryLimits::default()
            },
        );
        assert_eq!(
            get_body(&exact, route).await,
            (StatusCode::OK, expected.clone()),
            "{route}: exact byte budget"
        );
        let short = router_with_limits(
            storage.clone(),
            PromQueryLimits {
                max_response_bytes: expected.len() - 1,
                ..PromQueryLimits::default()
            },
        );
        let (status, error) = get_json(&short, route).await;
        assert_eq!(
            status,
            if route.starts_with("/prometheus") {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::BAD_REQUEST
            },
            "{route}: {error}"
        );
        assert!(error.to_string().contains("response-size limit"), "{error}");
        assert_eq!(
            get_json(&short, "/api/v1/query?metric=absent").await.0,
            StatusCode::OK,
            "reader was not reusable after {route}"
        );
    }
    storage.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn instant_sum_profiles_and_bounds_cover_competitive_cardinalities() {
    use serde_json::json;
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let base = 1_800_000_000_i64;
    for count in [512_usize, 2048] {
        let database = directory.path().join(format!("sum-profile-{count}.db"));
        let mut storage = Storage::start(
            database.clone(),
            extension.clone(),
            1,
            8,
            DEFAULT_RAW_RETENTION,
        )
        .unwrap();
        let app = router(storage.clone());
        let body=(0..count).map(|i| json!({
            "metric":{"__name__":"competition_counter_total","host":format!("h{i:05}"),"service":if i%2==0 {"api"} else {"worker"}},
            "values":(1..=32).map(|value|value*(i+1)).collect::<Vec<_>>(),
            "timestamps":(0..32).map(|j|(base+j*10)*1000).collect::<Vec<_>>()
        }).to_string()).collect::<Vec<_>>().join("\n");
        assert_no_content(post_body(&app, "/api/v1/import", body.as_bytes()).await);
        drop(app);
        for phase in 0..3 {
            let app = router(storage.clone());
            let before = storage.stats().await.unwrap();
            let wide = prom_query(&app, "competition_counter_total", base + 310).await;
            assert_eq!(wide.0, StatusCode::OK, "{}", wide.1);
            assert_eq!(wide.1["data"]["result"].as_array().unwrap().len(), count);
            let after = storage.stats().await.unwrap();
            let child_bytes =
                (after.api_read_response_bytes - before.api_read_response_bytes) as usize;
            for (query, expected) in [
                (
                    "sum(competition_counter_total)",
                    vec![json!({"metric":{},"value":[base+310,(16*count*(count+1)).to_string()]})],
                ),
                (
                    "sum by (service) (competition_counter_total)",
                    vec![
                        json!({"metric":{"service":"api"},"value":[base+310,(32*(count/2)*(count/2)).to_string()]}),
                        json!({"metric":{"service":"worker"},"value":[base+310,(32*(count/2)*(count/2+1)).to_string()]}),
                    ],
                ),
            ] {
                let before = storage.stats().await.unwrap();
                let response = prom_query(&app, query, base + 310).await;
                assert_eq!(response.0, StatusCode::OK, "{}", response.1);
                assert_eq!(
                    response.1["data"]["result"],
                    json!(expected),
                    "phase={phase}, count={count}"
                );
                let after = storage.stats().await.unwrap();
                let before = serde_json::to_value(before).unwrap();
                let after = serde_json::to_value(after).unwrap();
                for (key, delta) in [
                    ("api_promql_sum_queries", 1),
                    ("api_promql_sum_input_points", count as u64),
                    ("api_promql_sum_groups", expected.len() as u64),
                    ("api_promql_sum_input_json_bytes", child_bytes as u64),
                    ("api_promql_intermediate_points", count as u64),
                    ("extension_raw_batch_query_count", 1),
                    (
                        "extension_raw_batch_query_returned_points",
                        count as u64 * 31,
                    ),
                    ("api_read_frame_bytes", 16 + count as u64 * 508),
                ] {
                    assert_eq!(
                        after[key].as_u64().unwrap() - before[key].as_u64().unwrap(),
                        delta,
                        "{key}: {query}"
                    );
                }
                for limits in [
                    // The chunk holds count * 32 points, decoded whole.
                    PromQueryLimits {
                        max_storage_points: count * 32 - 1,
                        ..PromQueryLimits::default()
                    },
                    PromQueryLimits {
                        max_result_points: count - 1,
                        ..PromQueryLimits::default()
                    },
                    PromQueryLimits {
                        max_response_bytes: child_bytes - 1,
                        ..PromQueryLimits::default()
                    },
                ] {
                    let limited = router_with_limits(storage.clone(), limits);
                    let response = prom_query(&limited, query, base + 310).await;
                    assert_eq!(
                        response.0,
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "{query}: {}",
                        response.1
                    );
                }
            }
            let grouped = prom_query(
                &app,
                "sum by (host) (competition_counter_total)",
                base + 310,
            )
            .await;
            let expected=(0..count).map(|i|json!({"metric":{"host":format!("h{i:05}")},"value":[base+310,(32*(i+1)).to_string()]})).collect::<Vec<_>>();
            assert_eq!(grouped.1["data"]["result"], json!(expected));
            if phase == 0 {
                storage.flush().await.unwrap();
            }
            if phase == 1 {
                storage.schedule_compact().await.unwrap();
                storage.flush().await.unwrap();
                drop(app);
                storage.shutdown().await.unwrap();
                storage = Storage::start(
                    database.clone(),
                    extension.clone(),
                    1,
                    8,
                    DEFAULT_RAW_RETENTION,
                )
                .unwrap();
            }
        }
        storage.shutdown().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn export_accepts_match_selectors_like_prometheus_and_victoria() {
    let directory = TempDir::new().unwrap();
    let storage = Storage::start(
        directory.path().join("export-match.db"),
        extension_path(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let base = 1_700_000_000_i64;
    let mut input = String::new();
    for (metric, host) in [("m", "a"), ("m", "b"), ("other", "a")] {
        input.push_str(&format!(
            "{{\"metric\":{{\"__name__\":\"{metric}\",\"host\":\"{host}\"}},\"timestamps\":[{}],\"values\":[1]}}\n",
            base * 1000
        ));
    }
    assert_no_content(post_body(&app, "/api/v1/import", input.as_bytes()).await);
    storage.flush().await.unwrap();

    let exported = |query: &'static str| {
        let app = app.clone();
        async move {
            let (status, body) = get_body(
                &app,
                &format!("/api/v1/export?{query}&start={base}&end={base}"),
            )
            .await;
            let body = String::from_utf8(body).unwrap();
            assert_eq!(status, StatusCode::OK, "{query}: {body}");
            let mut series: Vec<String> = body
                .lines()
                .map(|line| {
                    let line: Value = serde_json::from_str(line).unwrap();
                    assert_eq!(line["values"], serde_json::json!([1.0]), "{query}");
                    format!(
                        "{}/{}",
                        line["metric"]["__name__"].as_str().unwrap(),
                        line["metric"]["host"].as_str().unwrap()
                    )
                })
                .collect();
            series.sort();
            series
        }
    };
    // The issue's own request shape: one exact selector with a matcher.
    assert_eq!(exported("match[]=m%7Bhost%3D%22a%22%7D").await, ["m/a"]);
    // Several selectors are a union, and a series both select comes once.
    assert_eq!(
        exported("match[]=m&match[]=%7Bhost%3D%22a%22%7D").await,
        ["m/a", "m/b", "other/a"]
    );
    assert_eq!(
        exported("match[]=%7B__name__%3D~%22m%7Cother%22%7D").await,
        ["m/a", "m/b", "other/a"]
    );
    // Label parameters and metric= still narrow a selector, as they narrow metric=.
    assert_eq!(
        exported("match[]=%7Bhost%3D~%22.%2B%22%7D&host=b").await,
        ["m/b"]
    );
    assert_eq!(
        exported("match[]=%7Bhost%3D%22a%22%7D&metric=other").await,
        ["other/a"]
    );
    assert_eq!(exported("metric=m").await, ["m/a", "m/b"]);

    let (status, body) = get_json(&app, "/api/v1/export?start=0").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.to_string().contains("metric or match[]"), "{body}");
}

/// A database a server creates can give freed pages back: `auto_vacuum` is
/// only taken before the header is written, and switching to WAL writes
/// it, so the pragma has to come first (#79).
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn a_new_database_is_created_with_incremental_auto_vacuum() {
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("fresh.db");
    let storage = Storage::start(
        database.clone(),
        extension_path(),
        1,
        8,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    storage.shutdown().await.unwrap();
    let mode: i64 = Connection::open(&database)
        .unwrap()
        .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, 2, "2 is INCREMENTAL");
}

/// Functions, unary minus and label rewrites that leave two series with
/// one labelset report the error Prometheus does, instead of returning both
/// (#192). Each path here returned two identical-label series.
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn duplicate_labelsets_after_dropping_names_or_rewriting_labels_error() {
    let extension = extension_path();
    assert!(extension.is_file(), "missing {}", extension.display());
    let directory = TempDir::new().unwrap();
    let base = 1_700_950_000_i64;
    let storage = Storage::start(
        directory.path().join("dup_labelsets.db"),
        extension,
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut fixture = String::new();
    for (index, offset) in [0_i64, 30, 60, 90, 120].iter().enumerate() {
        let ms = (base + offset) * 1_000;
        fixture.push_str(&format!(
            "dupa_total{{job=\"x\",instance=\"a\"}} {index} {ms}\n\
             dupb_total{{job=\"x\",instance=\"a\"}} {index} {ms}\n\
             dupup{{job=\"x\",instance=\"a\"}} 1 {ms}\n\
             dupup{{job=\"x\",instance=\"b\"}} 1 {ms}\n"
        ));
    }
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);

    for query in [
        "rate({__name__=~\"dup[ab]_total\"}[1m])",
        "abs({__name__=~\"dup[ab]_total\"})",
        "-{__name__=~\"dup[ab]_total\"}",
        "timestamp({__name__=~\"dup[ab]_total\"})",
        "max_over_time({__name__=~\"dup[ab]_total\"}[1m:30s])",
        "label_replace(dupup, \"instance\", \"x\", \"\", \"\")",
        "label_join(dupup, \"instance\", \",\", \"job\")",
    ] {
        for (status, body) in [
            prom_query(&app, query, base + 120).await,
            prom_query_range(&app, query, base + 60, base + 120, 30).await,
        ] {
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{query}: {body}");
            assert!(
                body["error"]
                    .as_str()
                    .unwrap()
                    .contains("vector cannot contain metrics with the same labelset"),
                "{query}: {body}"
            );
        }
    }
    // Keeping the name keeps them apart.
    let (status, body) = prom_query(&app, "{__name__=~\"dup[ab]_total\"}", base + 120).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"].as_array().unwrap().len(), 2);
    storage.shutdown().await.unwrap();
}

/// `max_storage_points` bounds the request, not each metric a regex or
/// nameless selector matches (#193).
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn storage_points_are_one_allowance_across_matched_metrics() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let base = 1_700_960_000_i64;
    let storage = Storage::start(
        directory.path().join("storage_allowance.db"),
        extension,
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let mut fixture = String::new();
    for metric in ["alloc_a", "alloc_b", "alloc_c"] {
        for offset in 0..4_i64 {
            fixture.push_str(&format!("{metric} 1 {}\n", (base + offset * 10) * 1_000));
        }
    }
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);
    // Each metric alone fits in 5 points; the three together do not.
    let limited = router_with_limits(
        storage.clone(),
        PromQueryLimits {
            max_storage_points: 5,
            ..PromQueryLimits::default()
        },
    );
    let one = prom_query_range(&limited, "alloc_a", base, base + 30, 10).await;
    assert_eq!(one.0, StatusCode::OK, "{}", one.1);
    for query in [
        "{__name__=~\"alloc_.\"}",
        "count_over_time({__name__=~\"alloc_.\"}[1m])",
    ] {
        let (status, body) = prom_query_range(&limited, query, base, base + 30, 10).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{query}: {body}");
    }
    drop(limited);
    drop(app);
    storage.shutdown().await.unwrap();
}

/// The label routes take `start`, `end` and `limit`, and the query routes
/// take `timeout` and `nocache`, as Prometheus clients send them (#194).
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn label_and_query_routes_take_client_parameters() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let base = 1_700_970_000_i64;
    let storage = Storage::start(
        directory.path().join("client_params.db"),
        extension,
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        "early{{zone=\"a\"}} 1 {}\nlate{{rack=\"b\"}} 1 {}\nlate{{rack=\"c\"}} 1 {}\n",
        base * 1_000,
        (base + 1_000) * 1_000,
        (base + 1_000) * 1_000,
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);
    for prefix in ["/api/v1", "/prometheus/api/v1"] {
        let window = format!("start={}&end={}", base + 500, base + 2_000);
        let (status, body) = get_json(&app, &format!("{prefix}/labels?{window}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"], serde_json::json!(["__name__", "rack"]));
        let (status, body) =
            get_json(&app, &format!("{prefix}/label/__name__/values?{window}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"], serde_json::json!(["late"]));
        let (status, body) = get_json(&app, &format!("{prefix}/label/rack/values?limit=1")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"], serde_json::json!(["b"]));
        let (status, body) = get_json(&app, &format!("{prefix}/labels?limit=0")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["data"],
            serde_json::json!(["__name__", "rack", "zone"])
        );
    }
    let (status, body) = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=late&time={}&timeout=5s&nocache=1&limit=0",
            base + 1_000
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"].as_array().unwrap().len(), 2);
    let (status, body) = get_json(
        &app,
        &format!(
            "/prometheus/api/v1/query?query=late&time={}&limit=1",
            base + 1_000
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    drop(app);
    storage.shutdown().await.unwrap();
}

/// Export writes NaN as `null` and the infinities as strings, and import
/// reads all of them back, so a round trip keeps non-finite samples (#198).
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn export_and_import_round_trip_non_finite_samples() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let base = 1_700_980_000_i64;
    let source = Storage::start(
        directory.path().join("nonfinite_source.db"),
        extension.clone(),
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(source.clone());
    let fixture = format!(
        "nf 1.5 {}\nnf NaN {}\nnf +Inf {}\nnf -Inf {}\n",
        base * 1_000,
        (base + 1) * 1_000,
        (base + 2) * 1_000,
        (base + 3) * 1_000
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);
    let path = format!("/api/v1/export?metric=nf&start={base}&end={}", base + 3);
    let (status, exported) = get_body(&app, &path).await;
    assert_eq!(status, StatusCode::OK);
    let line: Value = serde_json::from_slice(exported.trim_ascii()).unwrap();
    assert_eq!(
        line["values"],
        serde_json::json!([1.5, null, "Infinity", "-Infinity"])
    );
    drop(app);
    source.shutdown().await.unwrap();

    let target = Storage::start(
        directory.path().join("nonfinite_target.db"),
        extension,
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(target.clone());
    assert_no_content(post_body(&app, "/api/v1/import", &exported).await);
    // The other accepted spellings, too.
    let spellings = format!(
        r#"{{"metric":{{"__name__":"nf2"}},"values":["NaN","+Inf","-Inf"],"timestamps":[{},{},{}]}}"#,
        base * 1_000,
        (base + 1) * 1_000,
        (base + 2) * 1_000
    );
    assert_no_content(post_body(&app, "/api/v1/import", spellings.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);
    let (status, again) = get_body(&app, &path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again, exported);
    let (_, health) = get_json(&app, "/health").await;
    assert_eq!(health["import_errors"], 0, "{health}");
    let (status, other) = get_body(
        &app,
        &format!("/api/v1/export?metric=nf2&start={base}&end={}", base + 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let line: Value = serde_json::from_slice(other.trim_ascii()).unwrap();
    assert_eq!(
        line["values"],
        serde_json::json!([null, "Infinity", "-Infinity"])
    );
    drop(app);
    target.shutdown().await.unwrap();
}

/// A MetricsQL rollup with an explicit window takes the same rollup
/// semantics as the windowless form (previous sample, no extrapolation):
/// `rate(x[5m])` went to the PromQL kernel and disagreed with `rate(x)`
/// over the same five minutes (#195).
#[tokio::test]
#[ignore = "requires a built timeless_ext shared library"]
async fn metricsql_explicit_window_rate_matches_the_windowless_form() {
    let extension = extension_path();
    let directory = TempDir::new().unwrap();
    let base = 1_700_990_000_i64;
    let storage = Storage::start(
        directory.path().join("mql_window_rate.db"),
        extension,
        1,
        16,
        DEFAULT_RAW_RETENTION,
    )
    .unwrap();
    let app = router(storage.clone());
    let fixture = format!(
        "req_total 0 {}\nreq_total 6 {}\nreq_total 12 {}\n",
        (base + 420) * 1_000,
        (base + 480) * 1_000,
        (base + 600) * 1_000
    );
    assert_no_content(post_body(&app, "/api/v1/import/prometheus", fixture.as_bytes()).await);
    assert_eq!(post_json(&app, "/api/v1/flush").await.0, StatusCode::OK);
    // (12 - 0) / (600 - 420) s; the PromQL kernel extrapolated to 12 / 300.
    for query in ["rate(req_total)", "rate(req_total[5m])"] {
        let (status, body) = mql_query(&app, query, base + 600).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert_eq!(
            body["data"]["result"][0]["value"][1], "0.06666666666666667",
            "{query}: {body}"
        );
    }
    // PromQL keeps its own extrapolated rate.
    let (status, body) = prom_query(&app, "rate(req_total[5m])", base + 600).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"][0]["value"][1], "0.04", "{body}");
    drop(app);
    storage.shutdown().await.unwrap();
}
