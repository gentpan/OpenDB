use opendb::{AccessPath, Database, QueryOptions, Value};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "opendb-analytics-tier-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> PathBuf {
        self.0.join("db.odb")
    }
    fn backup_path(&self) -> PathBuf {
        self.0.join("backup.odb")
    }
    fn db(&self) -> Database {
        Database::create(self.path()).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn q(db: &mut Database, sql: &str) -> opendb::StatementResult {
    db.execute(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[test]
fn analytics_tier_auto_compaction_deletes_updates_rollback_backup_and_check() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events(\
         id INTEGER PRIMARY KEY,\
         site_id INTEGER NOT NULL,\
         ts INTEGER NOT NULL,\
         payload TEXT NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX idx_site_ts ON events(site_id, ts)");
    q(&mut db, "CREATE UNIQUE INDEX idx_ts_uq ON events(ts)");

    let pad = "x".repeat(256);
    let total_rows = 17_000i64;
    let mut id = 1i64;
    while id <= total_rows {
        q(&mut db, "BEGIN");
        let end = (id + 1999).min(total_rows);
        while id <= end {
            let site_id = if id % 20 == 0 { 2 } else { 1 };
            let ts = 1_000_000 + id * 10;
            db.execute(
                "INSERT INTO events VALUES(?,?,?,?)",
                &[
                    Value::Integer(id),
                    Value::Integer(site_id),
                    Value::Integer(ts),
                    Value::Text(format!("{id}:{pad}")),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
    }

    // Auto-compaction must have frozen the first 16,384+ window while leaving a small Hot tail.
    db.check().unwrap();

    let qr = db
        .query(&opendb::Query::new("events"), &[], QueryOptions::default())
        .unwrap();
    assert!(matches!(qr.access_path, AccessPath::Analytics { .. }));
    assert_eq!(qr.rows.len(), total_rows as usize);

    let agg = q(&mut db, "SELECT COUNT(*), SUM(id) FROM events");
    let expected_sum = total_rows * (total_rows + 1) / 2;
    assert_eq!(
        agg.rows,
        vec![vec![
            Value::Integer(total_rows),
            Value::Integer(expected_sum)
        ]]
    );

    // Point lookup hits Cold tier via PK B-Tree with COLD_RECORD_FLAG.
    let cold_pt = q(
        &mut db,
        "SELECT id, site_id, payload FROM events WHERE id = 500",
    );
    assert_eq!(cold_pt.rows.len(), 1);
    assert_eq!(cold_pt.rows[0][0], Value::Integer(500));
    assert_eq!(cold_pt.rows[0][1], Value::Integer(2));

    // Hot tail lookup also works cleanly.
    let hot_pt = q(&mut db, "SELECT id FROM events WHERE id = 16999");
    assert_eq!(hot_pt.rows, vec![vec![Value::Integer(16999)]]);

    // 1. Delete single row (pk1) from Cold tier.
    let d1 = q(&mut db, "DELETE FROM events WHERE id = 500");
    assert_eq!(d1.affected_rows, 1);
    assert!(
        q(&mut db, "SELECT id FROM events WHERE id = 500")
            .rows
            .is_empty()
    );

    // 2. Delete 64 IDs across Cold and Hot tiers via IN list (in64).
    let ids_in: Vec<String> = (1..=64)
        .map(|k| (k * 260).min(total_rows).to_string())
        .collect();
    let in_sql = format!("DELETE FROM events WHERE id IN ({})", ids_in.join(","));
    let d64 = q(&mut db, &in_sql);
    assert_eq!(d64.affected_rows, 64);

    // 3. Delete site_id = 2 over a time range via Cold ZoneMaps + Vectorized Filter.
    let pre_cnt = q(
        &mut db,
        "SELECT COUNT(*) FROM events WHERE site_id = 2 AND ts >= 1020000 AND ts < 1080000",
    )
    .rows[0][0]
        .clone();
    let d_range = q(
        &mut db,
        "DELETE FROM events WHERE site_id = 2 AND ts >= 1020000 AND ts < 1080000",
    );
    assert_eq!(Value::Integer(d_range.affected_rows as i64), pre_cnt);

    // 4. Delete all remaining rows of site_id = 2 (exercises full/partial deletion bitmaps).
    let d_site2 = q(&mut db, "DELETE FROM events WHERE site_id = 2");
    assert!(d_site2.affected_rows > 0);
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM events WHERE site_id = 2").rows,
        vec![vec![Value::Integer(0)]]
    );

    // 5. UPDATE a Cold row (Cold delete + Hot insert) and check unique constraint preservation.
    let up = q(
        &mut db,
        "UPDATE events SET ts = 9999999, payload = 'updated-cold' WHERE id = 777",
    );
    assert_eq!(up.affected_rows, 1);
    assert_eq!(
        q(&mut db, "SELECT ts, payload FROM events WHERE id = 777").rows,
        vec![vec![
            Value::Integer(9999999),
            Value::Text("updated-cold".into())
        ]]
    );
    // Unique constraint on ts still rejects duplicates against Cold rows.
    let dup_err = db.execute(
        "INSERT INTO events VALUES(999999, 1, ?, 'x')",
        &[Value::Integer(1_000_000 + 101 * 10)],
    );
    assert!(
        dup_err.is_err(),
        "expected unique constraint failure against cold row"
    );

    // 6. Transaction ROLLBACK restores Cold deletion bitmaps, manifest, catalog & PKs.
    let before_cnt = q(&mut db, "SELECT COUNT(*), SUM(id) FROM events").rows[0].clone();
    q(&mut db, "BEGIN");
    let del_tx = q(&mut db, "DELETE FROM events WHERE id BETWEEN 100 AND 300");
    assert!(del_tx.affected_rows > 0);
    q(&mut db, "ROLLBACK");
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(id) FROM events").rows[0],
        before_cnt
    );

    // 7. Manual compaction via CALL opendb_compact_analytics('events') + freelist page reuse.
    q(&mut db, "CALL opendb_compact_analytics('events')");
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(id) FROM events").rows[0],
        before_cnt
    );
    db.check().unwrap();

    // 8. Reopen from disk + backup verification.
    let backup_path = f.backup_path();
    db.backup(&backup_path).unwrap();
    drop(db);

    let mut reopened = Database::open(f.path()).unwrap();
    reopened.check().unwrap();
    assert_eq!(
        q(&mut reopened, "SELECT COUNT(*), SUM(id) FROM events").rows[0],
        before_cnt
    );
    assert_eq!(
        q(&mut reopened, "SELECT payload FROM events WHERE id = 777").rows,
        vec![vec![Value::Text("updated-cold".into())]]
    );

    let mut backed = Database::open(&backup_path).unwrap();
    backed.check().unwrap();
    assert_eq!(
        q(&mut backed, "SELECT COUNT(*), SUM(id) FROM events").rows[0],
        before_cnt
    );
}

#[test]
fn analytics_tier_cascade_and_restrict_fk() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE sites(id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    );
    q(
        &mut db,
        "CREATE TABLE events(\
         id INTEGER PRIMARY KEY,\
         site_id INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE,\
         ts INTEGER NOT NULL,\
         payload TEXT NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX idx_ev_site ON events(site_id, ts)");
    q(&mut db, "INSERT INTO sites VALUES(1, 'alpha'), (2, 'beta')");

    let total = 16_800i64;
    let mut id = 1i64;
    while id <= total {
        q(&mut db, "BEGIN");
        let end = (id + 1999).min(total);
        while id <= end {
            let site_id = if id % 4 == 0 { 2 } else { 1 };
            db.execute(
                "INSERT INTO events VALUES(?,?,?,'p')",
                &[
                    Value::Integer(id),
                    Value::Integer(site_id),
                    Value::Integer(1000 + id),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
    }

    let site1_cnt = q(&mut db, "SELECT COUNT(*) FROM events WHERE site_id = 1").rows[0][0].clone();
    let d_site = q(&mut db, "DELETE FROM sites WHERE id = 2");
    assert_eq!(d_site.affected_rows, 1);
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM events WHERE site_id = 2").rows,
        vec![vec![Value::Integer(0)]]
    );
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM events").rows[0][0],
        site1_cnt
    );

    // Deleting site 1 cascades cleanly across remaining Cold + Hot events.
    let d_all = q(&mut db, "DELETE FROM sites WHERE id = 1");
    assert_eq!(d_all.affected_rows, 1);
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM events").rows,
        vec![vec![Value::Integer(0)]]
    );
    db.check().unwrap();
}

#[test]
fn analytics_tier_cached_projected_queries_deletes_and_segment_page_reuse() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE metrics(\
         id INTEGER PRIMARY KEY,\
         site_id INTEGER NOT NULL,\
         ts INTEGER NOT NULL,\
         tag TEXT NOT NULL,\
         payload TEXT NOT NULL\
        )",
    );
    q(
        &mut db,
        "CREATE INDEX idx_metrics_site ON metrics(site_id, ts)",
    );

    let total = 18_000i64;
    let mut id = 1i64;
    while id <= total {
        q(&mut db, "BEGIN");
        let end = (id + 1999).min(total);
        while id <= end {
            let site_id = if id <= 5000 { 1 } else { 2 };
            let tag = format!("tag-{}", id % 7);
            db.execute(
                "INSERT INTO metrics VALUES(?,?,?,?,?)",
                &[
                    Value::Integer(id),
                    Value::Integer(site_id),
                    Value::Integer(1_000_000 + id),
                    Value::Text(tag),
                    Value::Text("wide-body".repeat(16)),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
    }

    // Repeated queries over distinct column subsets incrementally populate ColumnCache.
    let c1 = q(&mut db, "SELECT COUNT(*), SUM(site_id) FROM metrics");
    assert_eq!(
        c1.rows,
        vec![vec![
            Value::Integer(18_000),
            Value::Integer(5_000 + 13_000 * 2)
        ]]
    );
    let g1 = q(
        &mut db,
        "SELECT tag, COUNT(*) FROM metrics WHERE site_id = 1 GROUP BY tag ORDER BY tag",
    );
    assert_eq!(g1.rows.len(), 7);
    let uv1 = q(
        &mut db,
        "SELECT COUNT(DISTINCT ts), COUNT(DISTINCT tag) FROM metrics",
    );
    assert_eq!(
        uv1.rows,
        vec![vec![Value::Integer(18_000), Value::Integer(7)]]
    );
    // Re-run cached queries and PK point lookup (cold row).
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(site_id) FROM metrics").rows,
        c1.rows
    );
    assert_eq!(
        q(&mut db, "SELECT site_id, tag FROM metrics WHERE id = 123").rows,
        vec![vec![
            Value::Integer(1),
            Value::Text(format!("tag-{}", 123 % 7))
        ]]
    );

    // Partial deletion exercises zero-copy DeletionBitmap exclusion across cached queries.
    let del_partial = q(&mut db, "DELETE FROM metrics WHERE id <= 500");
    assert_eq!(del_partial.affected_rows, 500);
    assert_eq!(
        q(
            &mut db,
            "SELECT COUNT(*), COUNT(DISTINCT ts) FROM metrics WHERE site_id = 1"
        )
        .rows,
        vec![vec![Value::Integer(4_500), Value::Integer(4_500)]]
    );

    // Full segment drop for site_id = 1 followed by re-insertion/compaction (Freelist page reuse)
    // must never observe stale cached segment batches.
    let del_site1 = q(&mut db, "DELETE FROM metrics WHERE site_id = 1");
    assert_eq!(del_site1.affected_rows, 4_500);
    assert_eq!(
        q(
            &mut db,
            "SELECT COUNT(*), COUNT(DISTINCT tag) FROM metrics WHERE site_id = 1"
        )
        .rows,
        vec![vec![Value::Integer(0), Value::Integer(0)]]
    );

    q(&mut db, "BEGIN");
    for nid in 18_001i64..=22_000i64 {
        db.execute(
            "INSERT INTO metrics VALUES(?,?,?,?,?)",
            &[
                Value::Integer(nid),
                Value::Integer(1),
                Value::Integer(2_000_000 + nid),
                Value::Text("reused".into()),
                Value::Text("wide-body".repeat(16)),
            ],
        )
        .unwrap();
    }
    q(&mut db, "COMMIT");
    q(&mut db, "CALL opendb_compact_analytics('metrics')");

    assert_eq!(
        q(
            &mut db,
            "SELECT COUNT(*), COUNT(DISTINCT tag) FROM metrics WHERE site_id = 1"
        )
        .rows,
        vec![vec![Value::Integer(4_000), Value::Integer(1)]]
    );
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM metrics").rows,
        vec![vec![Value::Integer(17_000)]]
    );
    db.check().unwrap();
}

#[test]
fn analytics_tier_fast_prepared_insert_skips_hot_indexes_and_flushes_on_checkpoint() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE ev(\
         id BIGINT PRIMARY KEY,\
         site_id BIGINT NOT NULL,\
         ts BIGINT NOT NULL,\
         tag TEXT NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX ev_site_ts ON ev(site_id, ts)");

    let mut placeholders = Vec::new();
    for r in 0..16 {
        let _ = r;
        placeholders.push("(?,?,?,?)");
    }
    let insert_sql = format!("INSERT INTO ev VALUES {}", placeholders.join(","));
    let stmt = db.prepare(&insert_sql).unwrap();

    // 17,024 rows = 1,064 batches of 16. Crosses AUTO_TIER_HOT_ROWS (16,384) cleanly.
    let total = 17_024i64;
    let mut next_id = 0i64;
    while next_id < total {
        q(&mut db, "BEGIN");
        for _ in 0..16 {
            if next_id >= total {
                break;
            }
            let mut params = Vec::with_capacity(64);
            for offset in 0..16 {
                let id = next_id + offset;
                params.push(Value::Integer(id));
                params.push(Value::Integer(if id % 20 == 0 { 2 } else { 1 }));
                params.push(Value::Integer(1_000_000 + id * 10));
                params.push(Value::Text(format!("tag-{}", id % 9)));
            }
            let res = db.execute_prepared(&stmt, &params).unwrap();
            assert_eq!(res.affected_rows, 16);
            next_id += 16;
        }
        q(&mut db, "COMMIT");
    }

    // Duplicate PK inserted via fast prepared batch must fail atomically.
    let mut dup_params = Vec::with_capacity(64);
    for offset in 0..16 {
        let id = if offset == 5 { 100 } else { 50_000 + offset };
        dup_params.push(Value::Integer(id));
        dup_params.push(Value::Integer(1));
        dup_params.push(Value::Integer(9_000_000 + offset));
        dup_params.push(Value::Text("dup".into()));
    }
    assert!(db.execute_prepared(&stmt, &dup_params).is_err());
    assert!(
        q(&mut db, "SELECT id FROM ev WHERE id = 50000")
            .rows
            .is_empty()
    );

    // NULL PK in prepared multi-row INSERT falls back to relational auto-rowid assignment.
    let null_pk_stmt = db.prepare("INSERT INTO ev VALUES (?,?,?,?)").unwrap();
    let null_res = db
        .execute_prepared(
            &null_pk_stmt,
            &[
                Value::Null,
                Value::Integer(2),
                Value::Integer(2_000_000),
                Value::Text("auto".into()),
            ],
        )
        .unwrap();
    assert_eq!(null_res.affected_rows, 1);
    assert_eq!(
        q(&mut db, "SELECT id, tag FROM ev WHERE id = 17024").rows,
        vec![vec![Value::Integer(17024), Value::Text("auto".into())]]
    );

    // Non-unique secondary index must pass check() cleanly (0 entries once in AnalyticsTier).
    db.check().unwrap();

    // checkpoint() must compact the remaining hot tail (641 rows) into Cold columns.
    db.checkpoint().unwrap();
    db.check().unwrap();
    let meta = db
        .tables()
        .find(|t| t.schema.name == "ev")
        .unwrap()
        .analytics
        .unwrap();
    assert_eq!(meta.hot_rows, 0);
    assert_eq!(meta.cold_live_rows, 17_025);

    // Adding a post-compaction UNIQUE index must index all Cold rows and block duplicates.
    q(&mut db, "CREATE UNIQUE INDEX ev_ts_uq ON ev(ts)");
    db.check().unwrap();
    assert!(
        db.execute(
            "INSERT INTO ev VALUES(999999, 1, ?, 'dup-ts')",
            &[Value::Integer(1_000_000 + 42 * 10)]
        )
        .is_err()
    );
    let del = q(&mut db, "DELETE FROM ev WHERE id IN (5, 17024)");
    assert_eq!(del.affected_rows, 2);
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM ev").rows,
        vec![vec![Value::Integer(17_023)]]
    );
    db.check().unwrap();
}

#[test]
fn analytics_tier_cmd3_text_zonemap_clustering_late_materialization_and_check() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE logs(\
         id INTEGER PRIMARY KEY,\
         tenant TEXT NOT NULL,\
         ts INTEGER NOT NULL,\
         tag TEXT,\
         payload TEXT NOT NULL\
        )",
    );
    q(
        &mut db,
        "CREATE INDEX idx_logs_tenant_ts ON logs(tenant, ts)",
    );

    let tenants = [
        "tenant-alpha-00000000000000000",
        "tenant-alpha-00000000000000001",
        "tenant-beta-000000000000000000",
        "tenant-gamma-00000000000000000",
    ];
    let total = 18_000i64;
    let stmt = db.prepare("INSERT INTO logs VALUES (?,?,?,?,?)").unwrap();
    let mut id = 1i64;
    while id <= total {
        q(&mut db, "BEGIN");
        let end = (id + 1999).min(total);
        while id <= end {
            let tenant = tenants[((id - 1) % 4) as usize];
            let tag = if id % 5 == 0 {
                Value::Null
            } else {
                Value::Text(format!("tag-{}", id % 7))
            };
            db.execute_prepared(
                &stmt,
                &[
                    Value::Integer(id),
                    Value::Text(tenant.to_string()),
                    Value::Integer(1_000_000 + id),
                    tag,
                    Value::Text(format!("body-{id:06}-{}", "x".repeat(48))),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
    }

    db.check().unwrap();
    let table = db
        .tables()
        .find(|t| t.schema.name == "logs")
        .unwrap()
        .clone();
    let meta = table.analytics.expect("analytics tier active");
    assert!(meta.cold_live_rows >= 16_384);
    let dir_page = db.read_page(meta.manifest_root).unwrap();
    assert_eq!(&dir_page.payload[..4], b"ANM1");
    let first_leaf_id = u64::from_le_bytes(dir_page.payload[24..32].try_into().unwrap());
    let leaf_page = db.read_page(first_leaf_id).unwrap();
    assert_eq!(&leaf_page.payload[..4], b"ANM3");
    let first_seg_anchor = u64::from_le_bytes(leaf_page.payload[24..32].try_into().unwrap());
    let seg_manifest = db.read_page(first_seg_anchor).unwrap();
    assert_eq!(&seg_manifest.payload[..4], b"CMD3");

    // Filtered queries on long >24-byte prefixes, late-materialized payloads, streams, and GROUP BY.
    let res = q(
        &mut db,
        "SELECT id, payload FROM logs WHERE tenant = 'tenant-alpha-00000000000000001' AND ts >= 1017990 ORDER BY id",
    );
    let expected: Vec<Vec<Value>> = (1..=total)
        .filter(|i| ((i - 1) % 4) == 1 && (1_000_000 + i) >= 1_017_990)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Text(format!("body-{i:06}-{}", "x".repeat(48))),
            ]
        })
        .collect();
    assert_eq!(res.rows, expected);

    // Non-existent tenant must short-circuit cleanly via TextZoneMap / late materialization.
    assert!(
        q(
            &mut db,
            "SELECT id, payload FROM logs WHERE tenant = 'tenant-zzz'"
        )
        .rows
        .is_empty()
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT COUNT(*), SUM(ts) FROM logs WHERE tenant = 'tenant-beta-000000000000000000'",
        )
        .rows,
        vec![vec![
            Value::Integer(4500),
            Value::Integer(
                (1..=total)
                    .filter(|i| ((i - 1) % 4) == 2)
                    .map(|i| 1_000_000 + i)
                    .sum()
            ),
        ]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT tenant, COUNT(*) FROM logs GROUP BY tenant ORDER BY tenant"
        )
        .rows,
        tenants
            .iter()
            .map(|t| vec![Value::Text((*t).to_string()), Value::Integer(4500)])
            .collect::<Vec<_>>()
    );

    // Stream unfiltered and filtered queries over CMD3 + hot tail.
    let mut stream = db
        .stream_sql(
            "SELECT id, payload FROM logs WHERE tenant = 'tenant-gamma-00000000000000000'",
            &[],
            Default::default(),
        )
        .unwrap();
    let mut streamed = Vec::new();
    while let Some(batch) = stream.next_stream_batch().unwrap() {
        match batch {
            opendb::StreamBatch::Columnar {
                batch,
                projection,
                rows,
                offset,
                len,
            } => {
                for pos in offset..offset + len {
                    let row_idx = rows.as_ref().map_or(pos, |sel| sel[pos]);
                    streamed.push(vec![
                        batch.columns()[projection[0]].value(row_idx).unwrap(),
                        batch.columns()[projection[1]].value(row_idx).unwrap(),
                    ]);
                }
            }
            opendb::StreamBatch::Rows(r) => streamed.extend(r),
        }
    }
    drop(stream);
    assert_eq!(streamed.len(), 4500);

    // Cold delete via Text predicate & reopen persistence.
    let del = q(
        &mut db,
        "DELETE FROM logs WHERE tenant = 'tenant-alpha-00000000000000000'",
    );
    assert_eq!(del.affected_rows, 4500);
    db.check().unwrap();
    drop(db);

    let mut reopened = Database::open(f.path()).unwrap();
    reopened.check().unwrap();
    assert_eq!(
        q(&mut reopened, "SELECT COUNT(*) FROM logs").rows,
        vec![vec![Value::Integer(13_500)]]
    );
}

#[test]
fn analytics_tier_dead_row_vacuum_reclaims_pages_and_preserves_unique_indexes() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE items(\
         id INTEGER PRIMARY KEY,\
         site INTEGER NOT NULL,\
         code TEXT NOT NULL,\
         payload TEXT NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX idx_items_site ON items(site, id)");
    q(&mut db, "CREATE UNIQUE INDEX uq_items_code ON items(code)");

    let total = 20_000i64;
    let stmt = db.prepare("INSERT INTO items VALUES (?,?,?,?)").unwrap();
    let mut id = 1i64;
    while id <= total {
        q(&mut db, "BEGIN");
        let end = (id + 1999).min(total);
        while id <= end {
            db.execute_prepared(
                &stmt,
                &[
                    Value::Integer(id),
                    Value::Integer(id % 5),
                    Value::Text(format!("code-{id:06}")),
                    Value::Text(format!("payload-{id:06}-{}", "y".repeat(64))),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
    }
    db.checkpoint().unwrap();
    db.check().unwrap();
    let pages_after_seed = db.info().page_count;

    // Inspect leaf count/segments before vacuum (2 cold segments of 16384/3616 rows).
    let meta_before = db
        .tables()
        .find(|t| t.schema.name == "items")
        .unwrap()
        .analytics
        .unwrap();
    let dir_before = db.read_page(meta_before.manifest_root).unwrap();
    let leaf_id_before = u64::from_le_bytes(dir_before.payload[24..32].try_into().unwrap());
    let leaf_before = db.read_page(leaf_id_before).unwrap();
    let seg_count_before = u16::from_le_bytes(leaf_before.payload[12..14].try_into().unwrap());
    assert!(seg_count_before >= 2);

    // Delete 75% across every cold segment (leaves 25% live per segment => sparse!)
    // Dead count = 15,000 >= 2,048 => triggers automatic dead-row vacuum!
    let del = q(&mut db, "DELETE FROM items WHERE id % 4 != 0");
    assert_eq!(del.affected_rows, 15_000);
    db.check().unwrap();

    let meta_after = db
        .tables()
        .find(|t| t.schema.name == "items")
        .unwrap()
        .analytics
        .unwrap();
    assert_eq!(meta_after.cold_live_rows, 5_000);
    let dir_after = db.read_page(meta_after.manifest_root).unwrap();
    let leaf_id_after = u64::from_le_bytes(dir_after.payload[24..32].try_into().unwrap());
    let leaf_after = db.read_page(leaf_id_after).unwrap();
    let seg_count_after = u16::from_le_bytes(leaf_after.payload[12..14].try_into().unwrap());
    assert!(
        seg_count_after < seg_count_before,
        "expected vacuum to merge {seg_count_before} sparse segments, got {seg_count_after}"
    );

    // Surviving PK lookups, aggregates, and unique constraints stay exact after rewrite.
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(id) FROM items").rows,
        vec![vec![
            Value::Integer(5_000),
            Value::Integer((1..=total).filter(|i| i % 4 == 0).sum()),
        ]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT id, code, payload FROM items WHERE id = 1236"
        )
        .rows,
        vec![vec![
            Value::Integer(1236),
            Value::Text("code-001236".into()),
            Value::Text(format!("payload-001236-{}", "y".repeat(64))),
        ]]
    );
    // Surviving code blocks duplicate; deleted code is freed for reuse.
    assert!(
        db.execute(
            "INSERT INTO items VALUES (30000, 1, 'code-001236', 'dup')",
            &[]
        )
        .is_err()
    );
    db.execute(
        "INSERT INTO items VALUES (30001, 1, 'code-000001', 'reused-ok')",
        &[],
    )
    .unwrap();
    db.check().unwrap();
    drop(db);

    // Reopen and insert another 10,000 rows: freed pages are reused from the freelist.
    let mut reopened = Database::open(f.path()).unwrap();
    reopened.check().unwrap();
    let stmt2 = reopened
        .prepare("INSERT INTO items VALUES (?,?,?,?)")
        .unwrap();
    let mut nid = 40_000i64;
    while nid < 50_000 {
        q(&mut reopened, "BEGIN");
        for k in 0..2000 {
            let cur = nid + k;
            reopened
                .execute_prepared(
                    &stmt2,
                    &[
                        Value::Integer(cur),
                        Value::Integer(cur % 5),
                        Value::Text(format!("new-{cur:06}")),
                        Value::Text(format!("newpay-{cur:06}-{}", "z".repeat(64))),
                    ],
                )
                .unwrap();
        }
        q(&mut reopened, "COMMIT");
        nid += 2000;
    }
    reopened.checkpoint().unwrap();
    reopened.check().unwrap();
    assert!(
        reopened.info().page_count <= pages_after_seed + 64,
        "expected freelist page reuse after vacuum: before={pages_after_seed}, after={}",
        reopened.info().page_count
    );
}

#[test]
fn analytics_tier_btree_compaction_reclaims_pk_pages_on_scattered_and_contiguous_deletes() {
    for mode in ["scattered", "contiguous"] {
        let f = Fixture::new();
        let mut db = Database::create(f.path()).unwrap();
        q(
            &mut db,
            "CREATE TABLE events (id INTEGER PRIMARY KEY, site_id INTEGER, ts INTEGER, tag TEXT)",
        );
        let stmt = db.prepare("INSERT INTO events VALUES (?,?,?,?)").unwrap();
        let total = 45_000i64;
        let mut id = 1i64;
        while id <= total {
            q(&mut db, "BEGIN");
            for _ in 0..3000 {
                if id > total {
                    break;
                }
                db.execute_prepared(
                    &stmt,
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 8),
                        Value::Integer(1_700_000_000 + id * 10),
                        Value::Text(format!("tag-{:03}", id % 200)),
                    ],
                )
                .unwrap();
                id += 1;
            }
            q(&mut db, "COMMIT");
        }
        db.checkpoint().unwrap();
        let pages_initial = db.info().page_count;

        if mode == "scattered" {
            q(&mut db, "DELETE FROM events WHERE id % 10 >= 3");
        } else {
            q(&mut db, "DELETE FROM events WHERE id <= 31500");
        }
        db.checkpoint().unwrap();
        db.check().unwrap();
        let expected_remaining = 13_500;
        assert_eq!(
            q(&mut db, "SELECT COUNT(*) FROM events").rows,
            vec![vec![Value::Integer(expected_remaining)]]
        );

        let reinsert_count = 31_500i64;
        let mut next_id = total + 1;
        while next_id <= total + reinsert_count {
            q(&mut db, "BEGIN");
            for _ in 0..3000 {
                if next_id > total + reinsert_count {
                    break;
                }
                db.execute_prepared(
                    &stmt,
                    &[
                        Value::Integer(next_id),
                        Value::Integer(next_id % 8),
                        Value::Integer(1_700_000_000 + next_id * 10),
                        Value::Text(format!("tag-{:03}", next_id % 200)),
                    ],
                )
                .unwrap();
                next_id += 1;
            }
            q(&mut db, "COMMIT");
        }
        db.checkpoint().unwrap();
        let pages_after = db.info().page_count;
        let growth = pages_after as f64 / pages_initial as f64;
        assert!(
            growth <= 1.15,
            "expected <= 1.15x page growth after {mode} 70% delete + reinsert: initial={pages_initial}, after={pages_after}, growth={growth:.4}"
        );
        db.check().unwrap();
        drop(db);

        let mut reopened = Database::open(f.path()).unwrap();
        reopened.check().unwrap();
        assert_eq!(
            q(&mut reopened, "SELECT COUNT(*) FROM events").rows,
            vec![vec![Value::Integer(45_000)]]
        );
        assert_eq!(
            q(&mut reopened, "SELECT COUNT(*) FROM events WHERE id = 1").rows,
            vec![vec![Value::Integer(if mode == "scattered" {
                1
            } else {
                0
            })]]
        );
        assert_eq!(
            q(
                &mut reopened,
                "SELECT COUNT(*) FROM events WHERE id = 45001"
            )
            .rows,
            vec![vec![Value::Integer(1)]]
        );
    }
}

#[test]
fn analytics_tier_hot_tail_deletes_and_cascade_preserve_integrity_with_indexes() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE tenants(id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    );
    q(
        &mut db,
        "CREATE TABLE ev(\
         id INTEGER PRIMARY KEY,\
         tenant_id INTEGER NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,\
         ts INTEGER NOT NULL,\
         tag TEXT NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX idx_ev_tenant ON ev(tenant_id, ts)");
    q(&mut db, "CREATE UNIQUE INDEX idx_ev_ts_uq ON ev(ts)");
    q(&mut db, "INSERT INTO tenants VALUES(1, 't1'), (2, 't2')");

    // Insert 17,000 rows in 2,000-row batches so the first flush happens cleanly
    // while leaving rows in the hot tail if another batch follows.
    let stmt = db.prepare("INSERT INTO ev VALUES(?,?,?,?)").unwrap();
    let mut id = 1i64;
    while id <= 18_500 {
        q(&mut db, "BEGIN");
        let end = (id + 1999).min(18_500);
        while id <= end {
            db.execute_prepared(
                &stmt,
                &[
                    Value::Integer(id),
                    Value::Integer(if id % 4 == 0 { 2 } else { 1 }),
                    Value::Integer(1_700_000_000 + id * 13),
                    Value::Text(format!("tag-{}", id % 9)),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
    }
    let meta = db
        .tables()
        .find(|t| t.schema.name == "ev")
        .unwrap()
        .analytics
        .unwrap();
    assert!(meta.cold_live_rows >= 16_384 && meta.hot_rows > 0);

    // Direct range delete spanning both Cold + Hot rows when both unique and non-unique indexes exist.
    let deleted = q(
        &mut db,
        "DELETE FROM ev WHERE tenant_id = 2 AND ts >= 1700013000 AND ts < 1700240000",
    );
    assert!(deleted.affected_rows > 0);
    assert_eq!(
        q(
            &mut db,
            "SELECT COUNT(*) FROM ev WHERE tenant_id = 2 AND ts >= 1700013000 AND ts < 1700240000"
        )
        .rows,
        vec![vec![Value::Integer(0)]]
    );

    // ON DELETE CASCADE must delete remaining tenant_id = 2 across Cold AND Hot tiers.
    q(&mut db, "DELETE FROM tenants WHERE id = 2");
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM ev WHERE tenant_id = 2").rows,
        vec![vec![Value::Integer(0)]]
    );

    // Point lookup into Cold tier still matches after updates/deletes.
    assert_eq!(
        q(&mut db, "SELECT id, tenant_id FROM ev WHERE id = 1").rows,
        vec![vec![Value::Integer(1), Value::Integer(1)]]
    );
    db.check().unwrap();
}

#[test]
fn topk_groupby_pruning_parallel_agg_and_wave_stream_match_reference() {
    let f = Fixture::new();
    let mut db = f.db();
    let create_sql = |tbl: &str| {
        format!(
            "CREATE TABLE {tbl}(\
             id INTEGER PRIMARY KEY,\
             ts INTEGER NOT NULL,\
             bucket INTEGER,\
             host TEXT NOT NULL,\
             val INTEGER NOT NULL\
            )"
        )
    };
    q(&mut db, &create_sql("m"));
    q(&mut db, &create_sql("ref"));

    let hosts = ["host_0", "host_1", "host_2", "host_3", "host_4", "host_5"];
    let mut id = 1i64;
    // Create 12 distinct cold segments on `m` plus a hot tail on both `m` and `ref`.
    for seg_idx in 0..12i64 {
        q(&mut db, "BEGIN");
        for row_idx in 0..25i64 {
            let ts = (seg_idx * 100 + row_idx) * 1000;
            let bucket = if seg_idx == 5 && row_idx == 3 {
                None
            } else {
                Some((seg_idx / 2) * 1000 + (row_idx % 2) * 500)
            };
            let host = hosts[((seg_idx + row_idx) as usize) % hosts.len()];
            let val = seg_idx * 100 + row_idx * 7;
            for tbl in ["m", "ref"] {
                let sql = format!("INSERT INTO {tbl} VALUES(?,?,?,?,?)");
                db.execute(
                    &sql,
                    &[
                        Value::Integer(id),
                        Value::Integer(ts),
                        bucket.map_or(Value::Null, Value::Integer),
                        Value::Text(host.into()),
                        Value::Integer(val),
                    ],
                )
                .unwrap();
            }
            id += 1;
        }
        q(&mut db, "COMMIT");
        q(&mut db, "CALL opendb_compact_analytics('m')");
    }

    // Add hot tail rows on both tables (including a high bucket and NULL bucket edge case).
    q(&mut db, "BEGIN");
    for extra in 0..12i64 {
        let ts = 200_000 + extra * 1000;
        let bucket = if extra == 0 {
            None
        } else {
            Some(999_000 + (extra % 3) * 1000)
        };
        let host = hosts[(extra as usize) % hosts.len()];
        let val = 50_000 + extra;
        for tbl in ["m", "ref"] {
            let sql = format!("INSERT INTO {tbl} VALUES(?,?,?,?,?)");
            db.execute(
                &sql,
                &[
                    Value::Integer(id),
                    Value::Integer(ts),
                    bucket.map_or(Value::Null, Value::Integer),
                    Value::Text(host.into()),
                    Value::Integer(val),
                ],
            )
            .unwrap();
        }
        id += 1;
    }
    q(&mut db, "COMMIT");

    // Delete some cold rows and some hot rows cleanly on both tables.
    q(&mut db, "DELETE FROM m WHERE id IN (5, 78, 180, 305)");
    q(&mut db, "DELETE FROM ref WHERE id IN (5, 78, 180, 305)");

    let queries = [
        // Top-K DESC / ASC + OFFSET + NULLS FIRST / LAST (single-key integer bucket).
        "SELECT bucket, MAX(val), COUNT(*) FROM {T} WHERE ts >= 100000 AND ts < 999000000 GROUP BY bucket ORDER BY bucket DESC LIMIT 5",
        "SELECT bucket, MIN(val), AVG(val) FROM {T} WHERE ts >= 0 AND ts < 999000000 GROUP BY bucket ORDER BY bucket ASC LIMIT 4 OFFSET 1",
        "SELECT bucket, MAX(val) FROM {T} WHERE ts >= 0 GROUP BY bucket ORDER BY bucket DESC NULLS FIRST LIMIT 4",
        "SELECT bucket, MAX(val) FROM {T} GROUP BY bucket ORDER BY bucket ASC NULLS LAST LIMIT 5",
        // Parallel multi-segment 1-key Int, 1-key Text, and 2-key (Int, Text) aggregations.
        "SELECT host, COUNT(*), MAX(val), MIN(val), AVG(val) FROM {T} WHERE (host = 'host_1' OR host = 'host_4') AND ts >= 200000 AND ts < 1100000 GROUP BY host ORDER BY host ASC",
        "SELECT bucket, host, MAX(val), AVG(val) FROM {T} WHERE (host IN ('host_0', 'host_2', 'host_5')) AND ts >= 100000 AND ts < 1150000 GROUP BY bucket, host ORDER BY bucket ASC NULLS FIRST, host ASC",
        "SELECT bucket, MAX(val) FROM {T} WHERE val > 500 GROUP BY bucket ORDER BY bucket DESC",
    ];
    for tmpl in queries {
        let m_sql = tmpl.replace("{T}", "m");
        let r_sql = tmpl.replace("{T}", "ref");
        let m_res = q(&mut db, &m_sql);
        let r_res = q(&mut db, &r_sql);
        assert_eq!(m_res.rows, r_res.rows, "mismatch for {m_sql}");
    }

    // Wave-parallel QueryStream parity on all 12 cold segments + hot tail (interior time stripped vs residual tag predicate).
    for where_clause in [
        "",
        " WHERE ts >= 200000 AND ts < 1000000",
        " WHERE (host = 'host_1' OR host = 'host_3') AND ts >= 100000 AND ts < 1050000",
    ] {
        let m_sql = format!("SELECT id, ts, host, val FROM m{where_clause}");
        let r_sql = format!("SELECT id, ts, host, val FROM ref{where_clause}");
        let opendb_sql::Command::Query(query) = opendb_sql::parse(&m_sql, &[]).unwrap() else {
            panic!("expected SELECT");
        };
        let mut m_stream = db
            .query_stream(&query, &[], opendb::StreamOptions::default())
            .unwrap();
        let mut m_rows = Vec::new();
        while let Some(batch) = m_stream.next_batch().unwrap() {
            m_rows.extend(batch);
        }
        drop(m_stream);
        let r_rows = q(&mut db, &r_sql).rows;
        assert_eq!(m_rows, r_rows, "stream mismatch for {m_sql}");
    }

    db.check().unwrap();
}

#[test]
fn direct_raw_hot_compaction_and_parallel_cmd3_preserve_remainder_and_alter_fallback() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE m(\
         id INTEGER PRIMARY KEY NOT NULL,\
         ts INTEGER NOT NULL,\
         tag0 TEXT NOT NULL,\
         tag1 TEXT NOT NULL,\
         m0 INTEGER NOT NULL,\
         m1 INTEGER NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX idx_m_ts ON m(ts)");
    q(&mut db, "CALL opendb_compact_analytics('m')");

    // Insert 17,500 unsorted rows (> AUTO_TIER_HOT_ROWS = 16,384) so fused/auto flush runs
    // direct raw compaction with a partial hot remainder tail across 4+ columns (>= 4096 rows).
    let stmt = db
        .prepare(
            "INSERT INTO m VALUES \
             (?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?),\
             (?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?)",
        )
        .unwrap();
    let tags = ["us-east", "us-west", "eu-central", "ap-south"];
    let mut id = 1i64;
    while id <= 17_500 {
        q(&mut db, "BEGIN");
        let chunk_end = (id + 999).min(17_500);
        while id + 9 <= chunk_end {
            let mut params = Vec::with_capacity(60);
            for off in 0..10 {
                let row_id = id + off;
                // Deliberately invert timestamp every 7 rows so sorting path is exercised.
                let ts = 1_000_000 + (row_id ^ 3) * 100;
                let t0 = tags[(row_id as usize) % tags.len()];
                let t1 = format!("svc-{}", row_id % 12);
                params.push(Value::Integer(row_id));
                params.push(Value::Integer(ts));
                params.push(Value::Text(t0.into()));
                params.push(Value::Text(t1));
                params.push(Value::Integer(row_id * 2));
                params.push(Value::Integer(row_id * 3));
            }
            db.execute_prepared(&stmt, &params).unwrap();
            id += 10;
        }
        q(&mut db, "COMMIT");
    }

    let meta = db
        .tables()
        .find(|t| t.schema.name == "m")
        .unwrap()
        .analytics
        .unwrap();
    assert_eq!(meta.cold_live_rows, 16_384);
    assert_eq!(meta.hot_rows, 17_500 - 16_384);

    let sum_res = q(&mut db, "SELECT COUNT(*), SUM(m0), MAX(m1) FROM m");
    assert_eq!(
        sum_res.rows,
        vec![vec![
            Value::Integer(17_500),
            Value::Integer(17_500 * 17_501),
            Value::Integer(17_500 * 3),
        ]]
    );

    // Exercise compacting remaining hot remainder, cold/hot deletes, and nullable cluster key fallback.
    q(&mut db, "DELETE FROM m WHERE id IN (1, 17000)");
    q(&mut db, "CALL opendb_compact_analytics('m')");
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(m0) FROM m").rows,
        vec![vec![
            Value::Integer(17_498),
            Value::Integer(17_500 * 17_501 - 2 - 2 * 17_000),
        ]]
    );
    db.check().unwrap();

    // Nullable cluster column triggers raw->decoded fallback on NULL cluster values cleanly.
    q(
        &mut db,
        "CREATE TABLE m_null(\
         id INTEGER PRIMARY KEY NOT NULL,\
         ts INTEGER,\
         tag TEXT NOT NULL,\
         v INTEGER NOT NULL\
        )",
    );
    q(&mut db, "CREATE INDEX idx_mn_ts ON m_null(ts)");
    q(&mut db, "CALL opendb_compact_analytics('m_null')");
    q(
        &mut db,
        "INSERT INTO m_null VALUES (1, 200, 'a', 10), (2, NULL, 'b', 20), (3, 100, 'a', 30)",
    );
    q(&mut db, "CALL opendb_compact_analytics('m_null')");
    assert_eq!(
        q(&mut db, "SELECT id, ts, tag, v FROM m_null ORDER BY id ASC").rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Integer(200),
                Value::Text("a".into()),
                Value::Integer(10)
            ],
            vec![
                Value::Integer(2),
                Value::Null,
                Value::Text("b".into()),
                Value::Integer(20)
            ],
            vec![
                Value::Integer(3),
                Value::Integer(100),
                Value::Text("a".into()),
                Value::Integer(30)
            ],
        ]
    );
    db.check().unwrap();
}

#[test]
fn direct_cold_flush_multi_batch_cluster_permutation_and_reopen() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE metrics(\
         id INTEGER PRIMARY KEY NOT NULL,\
         site INTEGER NOT NULL,\
         ts INTEGER NOT NULL,\
         host TEXT NOT NULL,\
         val INTEGER NOT NULL\
        )",
    );
    q(
        &mut db,
        "CREATE INDEX idx_metrics_site_ts ON metrics(site, ts)",
    );
    q(&mut db, "CALL opendb_compact_analytics('metrics')");

    let mut sql = String::from("INSERT INTO metrics VALUES ");
    for r in 0..10 {
        if r > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?,?)");
    }
    let stmt = db.prepare(&sql).unwrap();

    // 3 batches x 10,000 rows = 30,000 rows (each batch >= DIRECT_COLD_FLUSH_MIN_ROWS,
    // out-of-order clustering columns, crossing BTL2_MAX_ENTRIES = 16,384).
    let row_site = |id: i64| ((id * 73) % 19) + 1;
    let row_ts = |id: i64| 1_000_000 + ((id * 17) % 53) * 10;
    let row_host = |id: i64| format!("host-{:03}", id % 300);
    let row_val = |id: i64| (id * 3) % 10_000;

    let mut next_id = 1i64;
    for _batch in 0..3 {
        db.begin().unwrap();
        for _chunk in 0..1_000 {
            let mut params = Vec::with_capacity(50);
            for _r in 0..10 {
                let id = next_id;
                next_id += 1;
                params.push(Value::Integer(id));
                params.push(Value::Integer(row_site(id)));
                params.push(Value::Integer(row_ts(id)));
                params.push(Value::Text(row_host(id)));
                params.push(Value::Integer(row_val(id)));
            }
            db.execute_prepared(&stmt, &params).unwrap();
        }
        db.commit().unwrap();
    }
    db.check().unwrap();
    drop(db);

    let mut db = Database::open(f.path()).unwrap();
    let agg = q(&mut db, "SELECT COUNT(*), SUM(val) FROM metrics");
    let expected_sum: i64 = (1..=30_000i64).map(row_val).sum();
    assert_eq!(
        agg.rows,
        vec![vec![Value::Integer(30_000), Value::Integer(expected_sum)]]
    );

    let grp = q(
        &mut db,
        "SELECT site, COUNT(*), MAX(val) FROM metrics GROUP BY site ORDER BY site ASC",
    );
    assert_eq!(grp.rows.len(), 19);

    let pt_stmt = db
        .prepare("SELECT site, ts, host, val FROM metrics WHERE id = ?")
        .unwrap();
    for id in [
        1i64, 9_999, 10_000, 10_001, 16_384, 16_385, 20_000, 29_999, 30_000,
    ] {
        let direct = db.get_by_key("metrics", id).unwrap().unwrap();
        let expected = vec![
            Value::Integer(id),
            Value::Integer(row_site(id)),
            Value::Integer(row_ts(id)),
            Value::Text(row_host(id)),
            Value::Integer(row_val(id)),
        ];
        assert_eq!(direct, expected);
        let qres = db
            .execute_prepared(&pt_stmt, &[Value::Integer(id)])
            .unwrap();
        assert_eq!(qres.rows, vec![expected[1..].to_vec()]);
    }

    // Exercise smaller commit (< 8192) -> materialize path + hot_rows > 0 follow-up commit -> checkpoint.
    for count in [1_000i64, 9_000i64] {
        db.begin().unwrap();
        for _chunk in 0..(count / 10) {
            let mut params = Vec::with_capacity(50);
            for _r in 0..10 {
                let id = next_id;
                next_id += 1;
                params.push(Value::Integer(id));
                params.push(Value::Integer(row_site(id)));
                params.push(Value::Integer(row_ts(id)));
                params.push(Value::Text(row_host(id)));
                params.push(Value::Integer(row_val(id)));
            }
            db.execute_prepared(&stmt, &params).unwrap();
        }
        db.commit().unwrap();
    }
    db.checkpoint().unwrap();
    db.check().unwrap();
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM metrics").rows,
        vec![vec![Value::Integer(40_000)]]
    );
    assert_eq!(
        db.get_by_key("metrics", 39_500).unwrap().unwrap(),
        vec![
            Value::Integer(39_500),
            Value::Integer(row_site(39_500)),
            Value::Integer(row_ts(39_500)),
            Value::Text(row_host(39_500)),
            Value::Integer(row_val(39_500)),
        ]
    );
}

#[test]
fn tx_staging_read_your_own_writes_update_delete_and_rollback() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY NOT NULL, ts INTEGER NOT NULL, tag TEXT NOT NULL, v INTEGER NOT NULL)",
    );
    q(&mut db, "CREATE INDEX idx_t_ts ON t(ts)");
    q(&mut db, "CALL opendb_compact_analytics('t')");

    let mut sql = String::from("INSERT INTO t VALUES ");
    for r in 0..10 {
        if r > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?)");
    }
    let stmt = db.prepare(&sql).unwrap();

    db.begin().unwrap();
    for batch in 0..50i64 {
        let mut params = Vec::with_capacity(40);
        for off in 1..=10 {
            let id = batch * 10 + off;
            params.push(Value::Integer(id));
            params.push(Value::Integer(id * 100));
            params.push(Value::Text(format!("tag-{}", id % 7)));
            params.push(Value::Integer(id));
        }
        db.execute_prepared(&stmt, &params).unwrap();
    }
    // Mid-transaction read-your-own-writes + UPDATE + DELETE must materialize staged rows transparently.
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(v) FROM t").rows,
        vec![vec![Value::Integer(500), Value::Integer(500 * 501 / 2)]]
    );
    assert_eq!(
        db.get_by_key("t", 250).unwrap().unwrap(),
        vec![
            Value::Integer(250),
            Value::Integer(25_000),
            Value::Text(format!("tag-{}", 250 % 7)),
            Value::Integer(250),
        ]
    );
    q(&mut db, "UPDATE t SET v = 9999 WHERE id = 250");
    q(&mut db, "DELETE FROM t WHERE id = 100");
    assert_eq!(
        db.get_by_key("t", 250).unwrap().unwrap()[3],
        Value::Integer(9999)
    );
    assert!(db.get_by_key("t", 100).unwrap().is_none());

    // Continue inserting in the same tx after materializing.
    let mut extra = Vec::with_capacity(40);
    for id in 501..=510i64 {
        extra.push(Value::Integer(id));
        extra.push(Value::Integer(id * 100));
        extra.push(Value::Text("tag-extra".into()));
        extra.push(Value::Integer(id));
    }
    db.execute_prepared(&stmt, &extra).unwrap();
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM t").rows,
        vec![vec![Value::Integer(509)]]
    );

    db.rollback().unwrap();
    db.check().unwrap();
    assert_eq!(
        q(&mut db, "SELECT COUNT(*) FROM t").rows,
        vec![vec![Value::Integer(0)]]
    );

    // Stage and commit cleanly after rollback.
    db.begin().unwrap();
    for batch in 0..50i64 {
        let mut params = Vec::with_capacity(40);
        for off in 1..=10 {
            let id = batch * 10 + off;
            params.push(Value::Integer(id));
            params.push(Value::Integer(id * 100));
            params.push(Value::Text(format!("tag-{}", id % 7)));
            params.push(Value::Integer(id));
        }
        db.execute_prepared(&stmt, &params).unwrap();
    }
    db.commit().unwrap();
    db.check().unwrap();
    drop(db);

    let mut db = Database::open(f.path()).unwrap();
    assert_eq!(
        q(&mut db, "SELECT COUNT(*), SUM(v) FROM t").rows,
        vec![vec![Value::Integer(500), Value::Integer(500 * 501 / 2)]]
    );
}

#[test]
fn opt14_columnar_agg_stream_budget_and_sparse_stage2_match_reference() {
    let f = Fixture::new();
    let mut db = f.db();
    for tbl in ["m", "r"] {
        q(
            &mut db,
            &format!(
                "CREATE TABLE {tbl}(\
                 id INTEGER PRIMARY KEY,\
                 ts INTEGER NOT NULL,\
                 bucket INTEGER NOT NULL,\
                 host TEXT NOT NULL,\
                 val INTEGER NOT NULL\
                )"
            ),
        );
    }

    let hosts: Vec<String> = (0..12).map(|i| format!("host_{i:02}")).collect();
    let m_ins = db.prepare("INSERT INTO m VALUES(?,?,?,?,?)").unwrap();
    let r_ins = db.prepare("INSERT INTO r VALUES(?,?,?,?,?)").unwrap();
    let mut id = 1i64;
    for seg_idx in 0..10i64 {
        q(&mut db, "BEGIN");
        // 600 >= 512 rows per segment with small offsets and repeated sorted hosts
        // exercises BitPackedU8 (codec 3), RleSortedDict (codec 6), and AnalyticsPool + CommittedMmapStore.
        for row_idx in 0..600i64 {
            let ts = (seg_idx * 1000 + row_idx) * 10;
            let bucket = (seg_idx / 3) * 3600 + (row_idx % 2) * 1800;
            let host = &hosts[((row_idx / 50) as usize) % hosts.len()];
            let val = 1000 + ((row_idx * 7 + seg_idx * 3) % 60);
            let vals = [
                Value::Integer(id),
                Value::Integer(ts),
                Value::Integer(bucket),
                Value::Text(host.as_str().into()),
                Value::Integer(val),
            ];
            db.execute_prepared(&m_ins, &vals).unwrap();
            db.execute_prepared(&r_ins, &vals).unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
        q(&mut db, "CALL opendb_compact_analytics('m')");
    }

    // Exercise 2-key (Integer, Text) columnar aggregate streaming with multiple small pages.
    let agg_sql_m = "SELECT bucket, host, MAX(val), MIN(val), AVG(val), COUNT(*) \
         FROM m WHERE ts >= 5000 AND ts < 95000 \
         GROUP BY bucket, host ORDER BY bucket ASC, host ASC";
    let agg_sql_r = agg_sql_m.replace("FROM m", "FROM r");
    let expected_agg = q(&mut db, &agg_sql_r).rows;
    let opendb_sql::Command::Query(agg_query) = opendb_sql::parse(agg_sql_m, &[]).unwrap() else {
        panic!("expected SELECT");
    };
    let mut stream_opts = opendb::StreamOptions {
        batch_rows: 7,
        ..Default::default()
    };
    let mut stream = db
        .query_stream(&agg_query, &[], stream_opts.clone())
        .unwrap();
    let mut saw_columnar = false;
    while let Some(chunk) = stream.next_stream_batch().unwrap() {
        if matches!(chunk, opendb::StreamBatch::Columnar { .. }) {
            saw_columnar = true;
        }
    }
    assert!(
        saw_columnar,
        "expected Columnar stream batches for FlatDict aggregate"
    );
    drop(stream);

    let mut row_stream = db
        .query_stream(&agg_query, &[], stream_opts.clone())
        .unwrap();
    let mut streamed_agg = Vec::new();
    while let Some(rows) = row_stream.next_batch().unwrap() {
        streamed_agg.extend(rows);
    }
    drop(row_stream);
    assert_eq!(streamed_agg, expected_agg);

    // Columnar aggregate stream must still enforce max_buffered_rows.
    stream_opts.query.max_buffered_rows = 3;
    let mut limited = db.query_stream(&agg_query, &[], stream_opts).unwrap();
    let Err(err) = limited.next_stream_batch() else {
        panic!("expected buffered-row limit error");
    };
    assert!(
        err.to_string().contains("buffered-row limit"),
        "unexpected error: {err}"
    );
    drop(limited);

    // Sparse Stage-2 late materialization (few matching rows out of 600 per segment) over AnalyticsPool.
    let scan_sql_m = "SELECT id, ts, bucket, host, val FROM m \
         WHERE (host = 'host_02' OR host = 'host_09') AND val >= 1055 AND ts >= 10000";
    let scan_sql_r = scan_sql_m.replace("FROM m", "FROM r");
    let expected_scan = q(&mut db, &scan_sql_r).rows;
    assert!(!expected_scan.is_empty());
    let opendb_sql::Command::Query(scan_query) = opendb_sql::parse(scan_sql_m, &[]).unwrap() else {
        panic!("expected SELECT");
    };
    let mut scan_stream = db
        .query_stream(&scan_query, &[], opendb::StreamOptions::default())
        .unwrap();
    let mut streamed_scan = Vec::new();
    while let Some(rows) = scan_stream.next_batch().unwrap() {
        streamed_scan.extend(rows);
    }
    drop(scan_stream);
    assert_eq!(streamed_scan, expected_scan);

    db.check().unwrap();
}

#[test]
fn opt15_highcard_text_sharded_reduction_and_topk_pushdown() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE urls(id INTEGER PRIMARY KEY NOT NULL, url TEXT NOT NULL, val INTEGER NOT NULL)",
    );

    let ins = db.prepare("INSERT INTO urls VALUES(?,?,?)").unwrap();
    let mut expected: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    let mut expected_win: std::collections::HashMap<String, i64> = std::collections::HashMap::new();

    let mut id = 1i64;
    // 10 cold segments (>= 8 so AnalyticsPool + sharded Phase-2 fire) with 5,500 distinct URLs.
    for seg in 0..10i64 {
        q(&mut db, "BEGIN");
        for _ in 0..1000i64 {
            let url = if (id % 5) < 3 {
                format!("/hot/{:03}/index", id % 30)
            } else {
                format!(
                    "/products/{}/detail?seg={}",
                    ((id * 37) % 5500) + 100,
                    seg % 3
                )
            };
            *expected.entry(url.clone()).or_insert(0) += 1;
            if (1000..3500).contains(&id) {
                *expected_win.entry(url.clone()).or_insert(0) += 1;
            }
            db.execute_prepared(
                &ins,
                &[
                    Value::Integer(id),
                    Value::Text(url),
                    Value::Integer(id % 100),
                ],
            )
            .unwrap();
            id += 1;
        }
        q(&mut db, "COMMIT");
        q(&mut db, "CALL opendb_compact_analytics('urls')");
    }

    // Plus a hot heap tail (exercises PlainTextView::Arcs inside sharded reduction).
    q(&mut db, "BEGIN");
    for _ in 0..350 {
        let url = if id % 2 == 0 {
            format!("/hot/{:03}/index", id % 30)
        } else {
            format!("/tail/{}", (id * 19) % 200)
        };
        *expected.entry(url.clone()).or_insert(0) += 1;
        db.execute_prepared(
            &ins,
            &[
                Value::Integer(id),
                Value::Text(url),
                Value::Integer(id % 100),
            ],
        )
        .unwrap();
        id += 1;
    }
    q(&mut db, "COMMIT");
    db.check().unwrap();

    // 1. ORDER BY pv DESC, url ASC LIMIT 20 (with exact tie-breaking check)
    let mut all_desc: Vec<(String, i64)> = expected.iter().map(|(k, v)| (k.clone(), *v)).collect();
    all_desc.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let got_top20 = q(
        &mut db,
        "SELECT url, COUNT(*) AS pv FROM urls GROUP BY url ORDER BY pv DESC, url ASC LIMIT 20",
    )
    .rows;
    let exp_top20: Vec<Vec<Value>> = all_desc
        .iter()
        .take(20)
        .map(|(u, c)| vec![Value::Text(u.clone()), Value::Integer(*c)])
        .collect();
    assert_eq!(got_top20, exp_top20);

    // 2. OFFSET + LIMIT
    let got_offset = q(
        &mut db,
        "SELECT url, COUNT(*) AS pv FROM urls GROUP BY url ORDER BY pv DESC, url ASC LIMIT 20 OFFSET 15",
    )
    .rows;
    let exp_offset: Vec<Vec<Value>> = all_desc
        .iter()
        .skip(15)
        .take(20)
        .map(|(u, c)| vec![Value::Text(u.clone()), Value::Integer(*c)])
        .collect();
    assert_eq!(got_offset, exp_offset);

    // 3. Reversed projection + ASC + DESC tie-breaker
    let mut all_asc: Vec<(String, i64)> = expected.iter().map(|(k, v)| (k.clone(), *v)).collect();
    all_asc.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)));
    let got_rev = q(
        &mut db,
        "SELECT COUNT(*) AS pv, url FROM urls GROUP BY url ORDER BY pv ASC, url DESC LIMIT 20",
    )
    .rows;
    let exp_rev: Vec<Vec<Value>> = all_asc
        .iter()
        .take(20)
        .map(|(u, c)| vec![Value::Integer(*c), Value::Text(u.clone())])
        .collect();
    assert_eq!(got_rev, exp_rev);

    // 4. Selective filtered window (< 8 segments -> single-worker finish_top_k_1key_count)
    let mut win_desc: Vec<(String, i64)> =
        expected_win.iter().map(|(k, v)| (k.clone(), *v)).collect();
    win_desc.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let got_win = q(
        &mut db,
        "SELECT url, COUNT(*) AS pv FROM urls WHERE id >= 1000 AND id < 3500 GROUP BY url ORDER BY pv DESC, url ASC LIMIT 15",
    )
    .rows;
    let exp_win: Vec<Vec<Value>> = win_desc
        .iter()
        .take(15)
        .map(|(u, c)| vec![Value::Text(u.clone()), Value::Integer(*c)])
        .collect();
    assert_eq!(got_win, exp_win);

    // 5. Full un-ordered GROUP BY (sharded parallel reduction without Top-K, sorted by url)
    let mut all_by_url: Vec<(String, i64)> =
        expected.iter().map(|(k, v)| (k.clone(), *v)).collect();
    all_by_url.sort_by(|a, b| a.0.cmp(&b.0));
    let got_full = q(&mut db, "SELECT url, COUNT(*) FROM urls GROUP BY url").rows;
    let exp_full: Vec<Vec<Value>> = all_by_url
        .into_iter()
        .map(|(u, c)| vec![Value::Text(u), Value::Integer(c)])
        .collect();
    assert_eq!(got_full, exp_full);

    // 6. Tight memory_budget enforcement across shards
    let err = db
        .execute_with_options(
            "SELECT url, COUNT(*) AS pv FROM urls GROUP BY url ORDER BY pv DESC, url ASC LIMIT 20",
            &[],
            QueryOptions {
                memory_budget: 256 * 1024,
                max_buffered_rows: 100_000,
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("memory budget exceeded"),
        "unexpected error: {err}"
    );
}
