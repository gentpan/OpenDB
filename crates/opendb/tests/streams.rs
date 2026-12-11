use opendb::{AccessPath, CancellationToken, Database, Error, QueryOptions, StreamOptions, Value};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-stream-{}-{}.odb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
    fn db(&self, count: i64) -> Database {
        let mut db = Database::create(&self.0).unwrap();
        db.execute(
            "CREATE TABLE events(id BIGINT PRIMARY KEY,country TEXT,metric INTEGER)",
            &[],
        )
        .unwrap();
        db.begin().unwrap();
        for id in 0..count {
            db.insert(
                "events",
                &[
                    Value::Integer(id),
                    if id % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Text(["US", "CN", "UZ"][id as usize % 3].into())
                    },
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(id % 97)
                    },
                ],
            )
            .unwrap();
        }
        db.commit().unwrap();
        db
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(format!("{}-wal", self.0.display()));
    }
}
fn options(rows: usize, budget: usize, max: usize) -> StreamOptions {
    StreamOptions {
        batch_rows: rows,
        query: QueryOptions {
            memory_budget: budget,
            max_buffered_rows: max,
        },
        ..Default::default()
    }
}
fn collect(mut stream: opendb::QueryStream<'_>) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        assert!(!batch.is_empty());
        rows.extend(batch);
    }
    assert!(stream.next_batch().unwrap().is_none());
    rows
}
#[test]
fn thousands_of_rows_stream_below_materialized_result_limit() {
    let f = Fixture::new();
    let mut db = f.db(5000);
    let small = options(17, 512, 3);
    assert!(
        db.execute_with_options("SELECT id,country FROM events", &[], small.query)
            .is_err()
    );
    let mut stream = db
        .stream_sql("SELECT id,country FROM events", &[], small)
        .unwrap();
    assert_eq!(stream.columns()[0].name, "id");
    assert_eq!(*stream.access_path(), AccessPath::HeapScan);
    let mut seen = std::collections::HashSet::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        assert!(batch.len() <= 3);
        for row in batch {
            let Value::Integer(id) = row[0] else {
                panic!("integer id")
            };
            assert!(seen.insert(id));
        }
    }
    assert_eq!(seen.len(), 5000);
    assert!(seen.contains(&4999));
    drop(stream);
    db.check().unwrap();
}
#[test]
fn filtered_offset_limit_crosses_batches_and_column_segments() {
    let f = Fixture::new();
    let mut db = f.db(4200);
    let sql = "SELECT country AS nation,id FROM events WHERE metric>30 OR metric IS NULL LIMIT 211 OFFSET 1030";
    let expected = db.execute(sql, &[]).unwrap().rows;
    assert_eq!(
        collect(db.stream_sql(sql, &[], options(7, 4096, 7)).unwrap()),
        expected
    );
    db.refresh_column_snapshot("events").unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    let stream = db.stream_sql(sql, &[], options(13, 4096, 13)).unwrap();
    assert!(matches!(
        stream.access_path(),
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(stream.columns()[0].name, "nation");
    assert_eq!(collect(stream), expected);
    db.check().unwrap();
}
#[test]
fn blocking_sort_aggregate_and_topk_match_materialized_execution() {
    let f = Fixture::new();
    let mut db = f.db(2100);
    for sql in [
        "SELECT id,metric FROM events ORDER BY metric DESC NULLS FIRST,id ASC LIMIT 5 OFFSET 2",
        "SELECT country,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events GROUP BY country ORDER BY country NULLS LAST",
        "SELECT COUNT(*),SUM(metric) FROM events WHERE id<0",
        "SELECT country,COUNT(*) FROM events WHERE id<0 GROUP BY country ORDER BY country",
    ] {
        let expected = db.execute(sql, &[]).unwrap().rows;
        assert_eq!(
            collect(db.stream_sql(sql, &[], options(2, 65536, 7)).unwrap()),
            expected,
            "{sql}"
        );
    }
    let mut failing = db
        .stream_sql(
            "SELECT id FROM events ORDER BY id DESC",
            &[],
            options(2, 65536, 7),
        )
        .unwrap();
    assert!(failing.next_batch().is_err());
    assert!(matches!(failing.next_batch(), Err(Error::Invalid(_))));
}
#[test]
fn stream_handles_primary_key_empty_limit_and_invalid_options() {
    let f = Fixture::new();
    let mut db = f.db(30);
    let prepared = db
        .prepare("SELECT country,id FROM events WHERE id=?")
        .unwrap();
    let mut stream = db
        .stream_prepared(&prepared, &[Value::Integer(14)], StreamOptions::default())
        .unwrap();
    assert_eq!(*stream.access_path(), AccessPath::PrimaryKeyLookup(14));
    assert_eq!(
        stream.next_batch().unwrap().unwrap()[0][1],
        Value::Integer(14)
    );
    assert!(stream.next_batch().unwrap().is_none());
    drop(stream);
    for sql in [
        "SELECT * FROM events WHERE id=NULL",
        "SELECT * FROM events LIMIT 0",
        "SELECT * FROM events WHERE id=999",
    ] {
        assert!(collect(db.stream_sql(sql, &[], StreamOptions::default()).unwrap()).is_empty());
    }
    for config in [
        options(0, 100, 1),
        options(2049, 100, 1),
        options(1, 0, 1),
        options(1, 100, 0),
    ] {
        assert!(db.stream_sql("SELECT * FROM events", &[], config).is_err());
    }
    assert!(
        db.stream_sql("DELETE FROM events", &[], StreamOptions::default())
            .is_err()
    );
    assert!(
        db.stream_prepared(&db.prepare("BEGIN").unwrap(), &[], StreamOptions::default())
            .is_err()
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events", &[]).unwrap().rows,
        vec![vec![Value::Integer(30)]]
    );
}
#[test]
fn cross_thread_cancellation_latches_cursor_and_preserves_pending_transaction() {
    let f = Fixture::new();
    let mut db = f.db(200);
    db.begin().unwrap();
    db.execute("INSERT INTO events VALUES(999,'JP',99)", &[])
        .unwrap();
    let token = CancellationToken::new();
    let mut stream = db
        .stream_sql(
            "SELECT * FROM events",
            &[],
            StreamOptions {
                batch_rows: 7,
                cancellation: token.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(stream.next_batch().unwrap().unwrap().len(), 7);
    let other = token.clone();
    std::thread::spawn(move || other.cancel()).join().unwrap();
    assert!(matches!(stream.next_batch(), Err(Error::Cancelled)));
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
    drop(stream);
    assert!(db.in_transaction());
    assert!(db.get_by_key("events", 999).unwrap().is_some());
    assert!(matches!(
        db.stream_sql(
            "SELECT * FROM events",
            &[],
            StreamOptions {
                cancellation: token,
                ..Default::default()
            }
        ),
        Err(Error::Cancelled)
    ));
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert!(db.get_by_key("events", 999).unwrap().is_some());
    db.check().unwrap();
}
#[test]
fn dropping_early_and_cancelling_blocking_results_leave_connection_usable() {
    let f = Fixture::new();
    let mut db = f.db(2100);
    let mut early = db
        .stream_sql("SELECT * FROM events", &[], options(9, 4096, 9))
        .unwrap();
    assert_eq!(early.next_batch().unwrap().unwrap().len(), 9);
    drop(early);
    for sql in [
        "SELECT id FROM events ORDER BY id DESC",
        "SELECT country,COUNT(*) FROM events GROUP BY country ORDER BY country",
    ] {
        let token = CancellationToken::new();
        let mut stream = db
            .stream_sql(
                sql,
                &[],
                StreamOptions {
                    batch_rows: 1,
                    cancellation: token.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(stream.next_batch().unwrap().unwrap().len(), 1);
        token.cancel();
        assert!(matches!(stream.next_batch(), Err(Error::Cancelled)));
        drop(stream);
    }
    db.execute("DELETE FROM events WHERE id=1", &[]).unwrap();
    db.check().unwrap();
}
#[test]
fn output_batches_respect_bytes_and_oversized_row_fails_without_poisoning_db() {
    let f = Fixture::new();
    let mut db = f.db(0);
    db.begin().unwrap();
    for id in 0..10 {
        db.insert(
            "events",
            &[Value::Integer(id), Value::Text("x".repeat(50)), Value::Null],
        )
        .unwrap();
    }
    db.commit().unwrap();
    let mut stream = db
        .stream_sql("SELECT id,country FROM events", &[], options(9, 200, 9))
        .unwrap();
    let mut count = 0;
    while let Some(batch) = stream.next_batch().unwrap() {
        assert_eq!(batch.len(), 1);
        count += 1;
    }
    assert_eq!(count, 10);
    drop(stream);
    db.execute(
        "INSERT INTO events VALUES(10,?,NULL)",
        &[Value::Text("x".repeat(1000))],
    )
    .unwrap();
    let mut stream = db
        .stream_sql("SELECT id,country FROM events", &[], options(1, 200, 9))
        .unwrap();
    for _ in 0..10 {
        assert!(stream.next_batch().unwrap().is_some());
    }
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
    drop(stream);
    assert!(db.get_by_key("events", 10).unwrap().is_some());
    db.check().unwrap();
}
#[test]
fn late_heap_corruption_reports_error_after_valid_batches() {
    let f = Fixture::new();
    let mut db = f.db(2500);
    let records = db.scan("events").unwrap();
    let mut page = db.read_page(records[1600].0.page).unwrap();
    page.payload[0] ^= 1;
    db.write_page(&page).unwrap();
    let mut stream = db
        .stream_sql("SELECT id FROM events", &[], options(64, 16384, 64))
        .unwrap();
    let mut seen = 0;
    loop {
        match stream.next_batch() {
            Ok(Some(batch)) => seen += batch.len(),
            Err(Error::Corrupt(_)) => break,
            other => panic!("expected a later corruption error: {other:?}"),
        }
    }
    assert_eq!(seen, 1024);
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
}

#[test]
fn blocking_execution_is_lazy_and_cancelled_before_any_heap_read() {
    let f = Fixture::new();
    let mut db = f.db(20);
    let first = db.scan("events").unwrap()[0].0.page;
    let original = db.read_page(first).unwrap();
    let mut corrupt = original.clone();
    corrupt.payload[0] ^= 1;
    db.write_page(&corrupt).unwrap();
    let token = CancellationToken::new();
    let mut stream = db
        .stream_sql(
            "SELECT id FROM events ORDER BY id",
            &[],
            StreamOptions {
                cancellation: token.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    token.cancel();
    assert!(matches!(stream.next_batch(), Err(Error::Cancelled)));
    drop(stream);
    db.write_page(&original).unwrap();
    db.check().unwrap();
}

#[test]
fn next_stream_batch_emits_columnar_over_analytics_with_offset_limit_and_budget_fallback() {
    use opendb::StreamBatch;
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE items(id BIGINT PRIMARY KEY, tag TEXT NOT NULL, score INTEGER NOT NULL)",
        &[],
    )
    .unwrap();
    let stmt = db.prepare("INSERT INTO items VALUES (?,?,?)").unwrap();
    db.begin().unwrap();
    for id in 0..17_000i64 {
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(id),
                Value::Text(format!("tag-{}", id % 7)),
                Value::Integer(id % 11),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();
    db.checkpoint().unwrap();

    // Unfiltered scan yields Columnar batches with limit/offset honored.
    let mut stream = db
        .stream_sql(
            "SELECT tag, id FROM items LIMIT 300 OFFSET 100",
            &[],
            options(128, 1024 * 1024, 1024),
        )
        .unwrap();
    let mut saw_columnar = false;
    let mut got_ids = Vec::new();
    while let Some(batch) = stream.next_stream_batch().unwrap() {
        match batch {
            StreamBatch::Columnar {
                batch,
                projection,
                rows,
                offset,
                len,
            } => {
                saw_columnar = true;
                for pos in offset..offset + len {
                    let sr = rows.as_ref().map_or(pos, |r| r[pos]);
                    let id = match batch.columns()[projection[1]].value(sr).unwrap() {
                        Value::Integer(v) => v,
                        _ => unreachable!(),
                    };
                    got_ids.push(id);
                }
            }
            StreamBatch::Rows(rows) => {
                for r in rows {
                    let Value::Integer(id) = r[1] else {
                        unreachable!()
                    };
                    got_ids.push(id);
                }
            }
        }
    }
    assert!(saw_columnar);
    assert_eq!(got_ids, (100..400).collect::<Vec<_>>());
    drop(stream);

    // Filtered scan preserves selection indices across Columnar batches.
    let expected = db
        .execute("SELECT id, score FROM items WHERE score = 3", &[])
        .unwrap()
        .rows;
    let mut fstream = db
        .stream_sql(
            "SELECT id, score FROM items WHERE score = 3",
            &[],
            options(2048, 4 * 1024 * 1024, 2048),
        )
        .unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = fstream.next_batch().unwrap() {
        actual.extend(batch);
    }
    assert_eq!(actual, expected);
    drop(fstream);

    // Tight memory budget falls back gracefully to Rows without exceeding budget.
    let mut tight = db
        .stream_sql(
            "SELECT id, tag FROM items LIMIT 10",
            &[],
            options(4, 256, 4),
        )
        .unwrap();
    let first = tight.next_stream_batch().unwrap().unwrap();
    assert!(matches!(first, StreamBatch::Rows(r) if r.len() <= 4));
}

#[test]
fn analytics_wave_stream_and_aggregate_scale_with_tight_memory_budget() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE items(id BIGINT PRIMARY KEY, tag TEXT NOT NULL, score INTEGER NOT NULL)",
        &[],
    )
    .unwrap();
    let stmt = db.prepare("INSERT INTO items VALUES (?,?,?)").unwrap();
    let mut next_id = 0i64;
    for _seg in 0..12 {
        db.begin().unwrap();
        for _ in 0..50 {
            db.execute_prepared(
                &stmt,
                &[
                    Value::Integer(next_id),
                    Value::Text(format!("tag-{}", next_id % 5)),
                    Value::Integer(next_id % 13),
                ],
            )
            .unwrap();
            next_id += 1;
        }
        db.commit().unwrap();
        db.compact_analytics("items").unwrap();
    }
    // Add an uncompacted hot tail as well.
    db.begin().unwrap();
    for _ in 0..25 {
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(next_id),
                Value::Text(format!("tag-{}", next_id % 5)),
                Value::Integer(next_id % 13),
            ],
        )
        .unwrap();
        next_id += 1;
    }
    db.commit().unwrap();
    db.checkpoint().unwrap();
    drop(db);

    // Reopen so mmap committed store + >= 12 cold segments + hot tail are exercised.
    let mut db = Database::open(&f.0).unwrap();
    let meta = db
        .tables()
        .find(|t| t.schema.name == "items")
        .unwrap()
        .analytics
        .unwrap();
    let dir = db.read_page(meta.manifest_root).unwrap();
    let leaf_id = u64::from_le_bytes(dir.payload[24..32].try_into().unwrap());
    let leaf = db.read_page(leaf_id).unwrap();
    let seg_count = u16::from_le_bytes(leaf.payload[12..14].try_into().unwrap());
    assert!(
        seg_count >= 12,
        "expected >= 12 cold segments, got {seg_count}"
    );

    // Dense full scan across 12 cold segments + hot tail with tight stream memory budget.
    let dense_stream = db
        .stream_sql(
            "SELECT id, tag FROM items",
            &[],
            options(128, 4 * 1024 * 1024, 512),
        )
        .unwrap();
    assert!(matches!(
        dense_stream.access_path(),
        AccessPath::Analytics { .. }
    ));
    let mut dense_ids: Vec<i64> = collect(dense_stream)
        .into_iter()
        .map(|row| match row[0] {
            Value::Integer(v) => v,
            _ => unreachable!(),
        })
        .collect();
    dense_ids.sort_unstable();
    assert_eq!(dense_ids, (0..625).collect::<Vec<_>>());

    // Exercise the non-mmap fallback wave path via a pending transaction page change.
    db.begin().unwrap();
    db.execute(
        "INSERT INTO items VALUES (?,?,?)",
        &[
            Value::Integer(625),
            Value::Text("tag-0".into()),
            Value::Integer(5),
        ],
    )
    .unwrap();
    let tx_stream = db
        .stream_sql(
            "SELECT id FROM items WHERE id >= 600",
            &[],
            options(64, 4 * 1024 * 1024, 256),
        )
        .unwrap();
    let mut tx_ids: Vec<i64> = collect(tx_stream)
        .into_iter()
        .map(|row| match row[0] {
            Value::Integer(v) => v,
            _ => unreachable!(),
        })
        .collect();
    tx_ids.sort_unstable();
    assert_eq!(tx_ids, (600..=625).collect::<Vec<_>>());
    db.rollback().unwrap();

    // Sparse filtered scan skipping early cold segments, then matching later segments + hot tail.
    let sparse_expected = db
        .execute("SELECT id, score FROM items WHERE id >= 550", &[])
        .unwrap()
        .rows;
    let sparse_stream = db
        .stream_sql(
            "SELECT id, score FROM items WHERE id >= 550",
            &[],
            options(64, 4 * 1024 * 1024, 256),
        )
        .unwrap();
    let mut sparse_actual = collect(sparse_stream);
    sparse_actual.sort_by_key(|row| match row[0] {
        Value::Integer(v) => v,
        _ => unreachable!(),
    });
    assert_eq!(sparse_actual.len(), 75);
    assert_eq!(sparse_actual, sparse_expected);

    // Tight-budget parallel hash aggregation over >= 8 cold segments matches full result.
    let agg_expected = db
        .execute(
            "SELECT tag, COUNT(*), SUM(score) FROM items GROUP BY tag ORDER BY tag",
            &[],
        )
        .unwrap()
        .rows;
    let agg_actual = db
        .execute_with_options(
            "SELECT tag, COUNT(*), SUM(score) FROM items GROUP BY tag ORDER BY tag",
            &[],
            QueryOptions {
                memory_budget: 8 * 1024 * 1024,
                max_buffered_rows: 1000,
            },
        )
        .unwrap()
        .rows;
    assert_eq!(agg_actual, agg_expected);

    db.check().unwrap();
}
