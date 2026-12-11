use opendb::{AccessPath, Database, Value};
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
            "opendb-index-sql-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> PathBuf {
        self.0.join("db.odb")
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
fn physical_range_index_duplicate_keys_updates_rollback_and_reopen() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,timestamp INTEGER NOT NULL,label TEXT NOT NULL DEFAULT '')",
    );
    for i in 0..120 {
        db.execute(
            "INSERT INTO events VALUES(?,?,?,'')",
            &[
                Value::Integer(i),
                Value::Integer(i % 3),
                Value::Integer(i / 5),
            ],
        )
        .unwrap();
    }
    q(
        &mut db,
        "CREATE INDEX events_site_time ON events(site,timestamp DESC)",
    );
    let sql = "SELECT count(*),min(timestamp),max(timestamp) FROM events WHERE site=1 AND timestamp>=5 AND timestamp<12";
    let result = q(&mut db, sql);
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Integer(12),
            Value::Integer(5),
            Value::Integer(11)
        ]]
    );
    assert!(matches!(
        result.access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    q(&mut db, "BEGIN");
    q(&mut db, "UPDATE events SET timestamp=100 WHERE id=31");
    assert_eq!(
        q(
            &mut db,
            "SELECT count(*) FROM events WHERE site=1 AND timestamp=100"
        )
        .rows,
        vec![vec![Value::Integer(1)]]
    );
    q(&mut db, "ROLLBACK");
    assert_eq!(q(&mut db, sql).rows, result.rows);
    q(&mut db, "DELETE FROM events WHERE id=31");
    assert_eq!(q(&mut db, sql).rows[0][0], Value::Integer(11));
    db.execute(
        "UPDATE events SET label=? WHERE id=1",
        &[Value::Text("large".repeat(500))],
    )
    .unwrap();
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    assert_eq!(q(&mut db, sql).rows[0][0], Value::Integer(11));
    db.check().unwrap();
    db.close().unwrap();
}
#[test]
fn unique_partial_index_inference_and_atomic_build_failure() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER,source TEXT NOT NULL DEFAULT '')",
    );
    q(
        &mut db,
        "INSERT INTO events VALUES(1,1,''),(2,1,''),(3,1,'original')",
    );
    q(
        &mut db,
        "CREATE UNIQUE INDEX source_key ON events(site,source) WHERE source<>''",
    );
    assert_eq!(q(&mut db,"INSERT INTO events VALUES(4,1,'original') ON CONFLICT(site,source) WHERE source<>'' DO NOTHING").affected_rows,0);
    assert!(
        db.execute("INSERT INTO events VALUES(5,1,'new'),(6,1,'original')", &[])
            .is_err()
    );
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM events").rows,
        vec![vec![Value::Integer(3)]]
    );
    q(&mut db, "UPDATE events SET source='changed' WHERE id=3");
    q(&mut db, "INSERT INTO events VALUES(7,1,'original')");
    assert!(
        db.execute("CREATE UNIQUE INDEX bad ON events(site)", &[])
            .is_err()
    );
    q(&mut db, "CREATE INDEX bad ON events(source)");
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    assert!(
        db.execute("INSERT INTO events VALUES(8,1,'changed')", &[])
            .is_err()
    );
    db.check().unwrap();
    db.close().unwrap();
}
#[test]
fn automatic_text_unique_index_and_alter_rebuild_preserve_constraints() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL DEFAULT '')",
    );
    for i in 0..80 {
        db.execute(
            "INSERT INTO settings(key) VALUES(?)",
            &[Value::Text(format!("k{i}"))],
        )
        .unwrap();
    }
    assert!(matches!(
        q(&mut db, "SELECT value FROM settings WHERE key='k17'").access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    q(
        &mut db,
        "ALTER TABLE settings ADD COLUMN extra TEXT NOT NULL DEFAULT 'new'",
    );
    db.execute(
        "UPDATE settings SET value=? WHERE key='k17'",
        &[Value::Text("x".repeat(2400))],
    )
    .unwrap();
    assert_eq!(
        q(
            &mut db,
            "SELECT length(value),extra FROM settings WHERE key='k17'"
        )
        .rows,
        vec![vec![Value::Integer(2400), Value::Text("new".into())]]
    );
    assert!(
        db.execute("INSERT INTO settings(key) VALUES('k17')", &[])
            .is_err()
    );
    let copy = f.0.join("backup.odb");
    db.backup(&copy).unwrap();
    let mut reopened = Database::open(&copy).unwrap();
    assert!(
        reopened
            .execute("INSERT INTO settings(key) VALUES('k17')", &[])
            .is_err()
    );
    reopened.check().unwrap();
    reopened.close().unwrap();
    db.close().unwrap();
}

#[test]
fn overflow_rows_survive_indexes_snapshots_updates_backup_and_reopen() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE large(id INTEGER PRIMARY KEY AUTOINCREMENT,site INTEGER NOT NULL,body TEXT NOT NULL)",
    );
    q(&mut db, "CREATE INDEX large_site_id ON large(site,id)");
    let long = "访客属性🙂".repeat(1800);
    db.execute(
        "INSERT INTO large(site,body) VALUES(?,?)",
        &[Value::Integer(7), Value::Text(long.clone())],
    )
    .unwrap();
    assert_ne!(db.info().feature_flags & 128, 0);
    assert_eq!(
        q(&mut db, "SELECT body FROM large WHERE site=7 AND id>=1").rows,
        vec![vec![Value::Text(long.clone())]]
    );
    q(&mut db, "BEGIN");
    db.execute(
        "UPDATE large SET body=? WHERE id=1",
        &[Value::Text("different".repeat(2000))],
    )
    .unwrap();
    q(&mut db, "ROLLBACK");
    assert_eq!(
        q(&mut db, "SELECT body FROM large WHERE id=1").rows,
        vec![vec![Value::Text(long.clone())]]
    );
    db.refresh_column_snapshot("large").unwrap();
    db.check().unwrap();
    let backup = f.0.join("backup.odb");
    db.backup(&backup).unwrap();
    drop(db);
    let mut db = Database::open(backup).unwrap();
    db.check().unwrap();
    assert_eq!(
        q(&mut db, "SELECT body FROM large ORDER BY id").rows,
        vec![vec![Value::Text(long)]]
    );
    db.execute(
        "UPDATE large SET body=? WHERE id=1",
        &[Value::Text("small".into())],
    )
    .unwrap();
    db.check().unwrap();
}

#[test]
fn singleton_prefix_promotion_and_nullable_prefix_scans_preserve_rows() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE tiny(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,at INTEGER NOT NULL,code TEXT NOT NULL UNIQUE)",
    );
    q(&mut db, "CREATE INDEX tiny_time ON tiny(site,at)");
    q(&mut db, "BEGIN");
    for i in 0..1000 {
        db.execute(
            "INSERT INTO tiny VALUES(?,?,?,?)",
            &[
                Value::Integer(i),
                Value::Integer(i),
                Value::Integer(10),
                Value::Text(format!("code-{i}")),
            ],
        )
        .unwrap();
    }
    q(&mut db, "COMMIT");
    assert_ne!(db.info().feature_flags & 4096, 0);
    assert!(
        db.info().page_count < 200,
        "compact indexes should share one ByteBTree instead of per-prefix pages (got {})",
        db.info().page_count
    );
    q(&mut db, "INSERT INTO tiny VALUES(2000,7,20,'second')");
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM tiny WHERE site=7 AND at>=0 ORDER BY id"
        )
        .rows,
        vec![vec![Value::Integer(7)], vec![Value::Integer(2000)]]
    );
    q(&mut db, "DELETE FROM tiny WHERE id=2000");
    db.check().unwrap();
    drop(db);
    let mut db = Database::open(f.path()).unwrap();
    db.check().unwrap();
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM tiny WHERE site=7").rows,
        vec![vec![Value::Integer(1)]]
    );
    q(
        &mut db,
        "CREATE TABLE nullable(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,at INTEGER)",
    );
    q(&mut db, "CREATE INDEX nullable_time ON nullable(site,at)");
    q(&mut db, "INSERT INTO nullable VALUES(1,1,NULL),(2,1,3)");
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM nullable WHERE site=1").rows,
        vec![vec![Value::Integer(2)]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT count(*) FROM nullable WHERE site=1 AND at>=0"
        )
        .rows,
        vec![vec![Value::Integer(1)]]
    );
    db.check().unwrap();
}

#[test]
fn broad_popular_prefix_uses_heap_but_selective_ranges_keep_index_and_watermark() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,timestamp INTEGER NOT NULL)",
    );
    q(&mut db, "CREATE INDEX site_time ON events(site,timestamp)");
    q(&mut db, "BEGIN");
    for i in 1..=3000 {
        db.execute(
            "INSERT INTO events VALUES(?,?,?)",
            &[
                Value::Integer(i),
                Value::Integer(if i % 100 == 0 { 2 } else { 1 }),
                Value::Integer(i),
            ],
        )
        .unwrap();
    }
    q(&mut db, "COMMIT");
    let broad = q(
        &mut db,
        "SELECT count(*) FROM events WHERE site=1 AND timestamp>=0 AND timestamp<4000 AND id<=2000",
    );
    assert_eq!(broad.rows, vec![vec![Value::Integer(1980)]]);
    assert_eq!(broad.access_path, Some(AccessPath::HeapScan));
    let recent = q(
        &mut db,
        "SELECT count(*) FROM events WHERE site=1 AND timestamp>=2990 AND timestamp<3000 AND id<=3000",
    );
    assert_eq!(recent.rows, vec![vec![Value::Integer(10)]]);
    assert!(matches!(
        recent.access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    let rare = q(
        &mut db,
        "SELECT count(*) FROM events WHERE site=2 AND timestamp>=0",
    );
    assert_eq!(rare.rows, vec![vec![Value::Integer(30)]]);
    assert!(matches!(
        rare.access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM events WHERE site=1 AND id<=2000 ORDER BY id DESC LIMIT 2"
        )
        .rows,
        vec![vec![Value::Integer(1999)], vec![Value::Integer(1998)]]
    );
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn explicit_column_snapshot_precedes_broad_secondary_scan_and_includes_tail_updates() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,timestamp INTEGER NOT NULL)",
    );
    q(&mut db, "CREATE INDEX site_time ON events(site,timestamp)");
    q(
        &mut db,
        "INSERT INTO events VALUES(1,1,30),(2,1,20),(3,2,10)",
    );
    db.refresh_column_snapshot("events").unwrap();
    q(&mut db, "INSERT INTO events VALUES(4,1,40)");
    q(&mut db, "UPDATE events SET timestamp=50 WHERE id=2");
    let result = q(
        &mut db,
        "SELECT count(*),sum(timestamp) FROM events WHERE site=1 AND id<=1000000",
    );
    assert_eq!(
        result.rows,
        vec![vec![Value::Integer(3), Value::Integer(120)]]
    );
    assert!(matches!(
        result.access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM events WHERE site=1 AND id<=1000000 ORDER BY id LIMIT 2 OFFSET 1"
        )
        .rows,
        vec![vec![Value::Integer(2)], vec![Value::Integer(4)]]
    );
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn broad_event_watermark_uses_time_index_without_losing_requested_primary_order() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,timestamp INTEGER NOT NULL)",
    );
    q(&mut db, "CREATE INDEX site_time ON events(site,timestamp)");
    q(
        &mut db,
        "INSERT INTO events VALUES(1,1,300),(2,1,200),(3,1,100),(4,2,200)",
    );
    let r = q(
        &mut db,
        "SELECT count(*) FROM events WHERE site=1 AND timestamp>=150 AND timestamp<400 AND id<=1000000",
    );
    assert_eq!(r.rows, vec![vec![Value::Integer(2)]]);
    assert!(matches!(r.access_path, Some(AccessPath::SecondaryIndex(_))));
    let r = q(
        &mut db,
        "SELECT id FROM events WHERE site=1 AND id<=1000000 ORDER BY id LIMIT 2 OFFSET 1",
    );
    assert_eq!(
        r.rows,
        vec![vec![Value::Integer(2)], vec![Value::Integer(3)]]
    );
    let r = q(
        &mut db,
        "SELECT count(*) FROM events WHERE site=1 AND id BETWEEN 1 AND 3",
    );
    assert_eq!(r.rows, vec![vec![Value::Integer(3)]]);
    assert!(matches!(
        r.access_path,
        Some(AccessPath::PrimaryKeyRange { .. })
    ));
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn indexed_mutations_find_sparse_targets_under_a_scan_budget() {
    let fixture = Fixture::new();
    let mut db = fixture.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY, site INTEGER NOT NULL, ts INTEGER NOT NULL, label TEXT NOT NULL)",
    );
    for start in (0..4096).step_by(64) {
        let values = (start..start + 64)
            .map(|i| format!("({i},{},{},'original')", i % 2, i / 4))
            .collect::<Vec<_>>();
        q(
            &mut db,
            &format!("INSERT INTO events VALUES {}", values.join(",")),
        );
    }
    q(&mut db, "CREATE INDEX events_time ON events(site,ts)");
    db.refresh_column_snapshot("events").unwrap();
    let tight = opendb::QueryOptions {
        max_buffered_rows: 1,
        ..Default::default()
    };
    let point = db
        .prepare("UPDATE events AS e SET label=? WHERE e.id=? RETURNING id")
        .unwrap();
    let r = db
        .execute_prepared_with_options(
            &point,
            &[Value::Text("edited".into()), Value::Integer(3750)],
            tight,
        )
        .unwrap();
    assert_eq!(r.rows, vec![vec![Value::Integer(3750)]]);
    // With just one thousand work steps a heap scan would exhaust the budget.
    assert_eq!(
        db.execute_with_options("DELETE FROM events WHERE id=9000", &[], tight)
            .unwrap()
            .affected_rows,
        0
    );
    assert_eq!(
        db.execute_with_options(
            "UPDATE events SET ts=ts+1 WHERE site=0 AND ts BETWEEN 935 AND 938 AND length(label)=6",
            &[],
            tight
        )
        .unwrap()
        .affected_rows,
        1
    );
    assert_eq!(
        q(&mut db, "SELECT ts FROM events WHERE id=3750").rows,
        vec![vec![Value::Integer(938)]]
    );
    q(&mut db, "BEGIN");
    let sql = format!(
        "DELETE FROM events AS e WHERE e.id IN ({})",
        vec!["?"; 64].join(",")
    );
    let stmt = db.prepare(&sql).unwrap();
    let mut ids: Vec<_> = (0..61).map(|i| Value::Integer(4095 - 61 * i)).collect();
    ids.extend([ids[0].clone(), Value::Null, Value::Integer(5000)]);
    let options = opendb::QueryOptions {
        max_buffered_rows: 24,
        ..Default::default()
    };
    assert_eq!(
        db.execute_prepared_with_options(&stmt, &ids, options)
            .unwrap()
            .affected_rows,
        61
    );
    assert_eq!(
        db.execute_prepared_with_options(&stmt, &ids, options)
            .unwrap()
            .affected_rows,
        0
    );
    q(&mut db, "ROLLBACK");
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM events").rows,
        vec![vec![Value::Integer(4096)]]
    );
    // Two duplicate index keys per site and timestamp. Move all targets into
    // the same range; the index cursor must be exhausted before writes begin.
    assert_eq!(
        db.execute_with_options(
            "UPDATE events SET ts=ts+1 WHERE site=1 AND ts>=920 AND ts<925",
            &[],
            tight
        )
        .unwrap()
        .affected_rows,
        10
    );
    assert_eq!(
        db.execute_with_options(
            "DELETE FROM events WHERE site=1 AND ts>=921 AND ts<926",
            &[],
            tight
        )
        .unwrap()
        .affected_rows,
        12
    );
    db.check().unwrap();
}

#[test]
fn indexed_mutations_preserve_predicates_and_statement_rollback() {
    let fixture = Fixture::new();
    let mut db = fixture.db();
    q(
        &mut db,
        "CREATE TABLE items(id INTEGER PRIMARY KEY, state TEXT NOT NULL, ts INTEGER NOT NULL)",
    );
    q(
        &mut db,
        "INSERT INTO items VALUES(5,'open',1),(2,'closed',1),(7,'open',2),(1,'open',2)",
    );
    q(
        &mut db,
        "CREATE INDEX open_ts ON items(ts) WHERE state='open'",
    );
    q(&mut db, "BEGIN");
    assert!(
        db.execute("UPDATE items SET id=42 WHERE id IN (2,5)", &[])
            .is_err()
    );
    assert_eq!(
        q(&mut db, "UPDATE items SET ts=3 WHERE ts=1 RETURNING id").rows,
        vec![vec![Value::Integer(5)], vec![Value::Integer(2)]]
    );
    assert_eq!(
        q(
            &mut db,
            "DELETE FROM items WHERE ts=3 AND state='open' RETURNING id"
        )
        .rows,
        vec![vec![Value::Integer(5)]]
    );
    assert_eq!(
        q(&mut db, "DELETE FROM items WHERE id NOT IN (1,NULL)").affected_rows,
        0
    );
    assert_eq!(
        q(
            &mut db,
            "UPDATE items SET ts=4 WHERE id IN (1,7.0) OR state='closed'"
        )
        .affected_rows,
        3
    );
    q(&mut db, "ROLLBACK");
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM items").rows,
        vec![vec![Value::Integer(4)]]
    );
    db.check().unwrap();
}

#[test]
fn bulk_delete_reads_wal_and_staged_indexes_and_rolls_back_as_one_statement() {
    let fixture = Fixture::new();
    let mut db = fixture.db();
    q(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY, site INTEGER NOT NULL, ts INTEGER NOT NULL, grp INTEGER NOT NULL)",
    );
    for sql in [
        "CREATE INDEX by_time ON events(site,ts)",
        "CREATE INDEX by_group ON events(site,grp)",
        "CREATE INDEX by_inline ON events(id,ts)",
        "CREATE INDEX odd_group ON events(ts) WHERE grp=1",
    ] {
        q(&mut db, sql);
    }
    for start in (0..384).step_by(64) {
        let rows = (start..start + 64)
            .map(|id| format!("({id},1,{id},{})", id % 4))
            .collect::<Vec<_>>()
            .join(",");
        q(&mut db, &format!("INSERT INTO events VALUES {rows}"));
    }
    let mut reader = db.read_snapshot().unwrap();
    q(&mut db, "BEGIN");
    q(&mut db, "INSERT INTO events VALUES(384,1,384,0)");
    // Let the first index be modified before the later index exhausts work.
    let tight = opendb::QueryOptions {
        max_buffered_rows: 1,
        ..Default::default()
    };
    let error = db
        .execute_with_options("DELETE FROM events", &[], tight)
        .unwrap_err();
    assert!(error.to_string().contains("work budget"), "{error}");
    assert_eq!(
        q(
            &mut db,
            "SELECT count(*) FROM events WHERE site=1 AND ts>=0"
        )
        .rows[0][0],
        Value::Integer(385)
    );
    db.check().unwrap();
    let sql = "DELETE FROM events WHERE site=1 AND ts>=32 AND ts<385";
    assert_eq!(q(&mut db, sql).affected_rows, 353);
    q(&mut db, "ROLLBACK");
    assert_eq!(q(&mut db, sql).affected_rows, 352);
    assert_eq!(
        q(
            &mut reader,
            "SELECT count(*) FROM events WHERE site=1 AND ts>=0"
        )
        .rows[0][0],
        Value::Integer(384)
    );
    drop(reader);
    db.close().unwrap();
    let mut db = Database::open(fixture.path()).unwrap();
    assert_eq!(
        q(
            &mut db,
            "SELECT count(*) FROM events WHERE site=1 AND grp=1"
        )
        .rows[0][0],
        Value::Integer(8)
    );
    db.check().unwrap();
}

#[test]
fn compact_high_cardinality_composite_indexes_stay_small() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE events_v2(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            site_id INTEGER NOT NULL,
            timestamp INTEGER NOT NULL,
            name TEXT NOT NULL,
            pathname TEXT NOT NULL,
            user_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            session_visitor_id TEXT NOT NULL DEFAULT '',
            source_id TEXT NOT NULL DEFAULT ''
        )",
    );
    q(
        &mut db,
        "CREATE INDEX events_site_time ON events_v2(site_id,timestamp)",
    );
    q(
        &mut db,
        "CREATE INDEX events_visitor_time ON events_v2(site_id,user_id,timestamp DESC)",
    );
    q(
        &mut db,
        "CREATE INDEX events_session ON events_v2(site_id,session_id,timestamp)",
    );
    q(
        &mut db,
        "CREATE INDEX events_hash_time ON events_v2(site_id,session_visitor_id,timestamp DESC) WHERE session_visitor_id<>''",
    );
    q(
        &mut db,
        "CREATE UNIQUE INDEX events_source ON events_v2(site_id,source_id) WHERE source_id<>''",
    );

    q(&mut db, "BEGIN");
    let stmt = db
        .prepare("INSERT INTO events_v2(site_id,timestamp,name,pathname,user_id,session_id,session_visitor_id,source_id) VALUES(1,?,'pageview',?,?,?,?,?)")
        .unwrap();
    for i in 0..10_000i64 {
        let ts = 1_700_000_000 + i * 5;
        let user_id = format!("u-{:04}", i % 3000);
        let session_id = format!("s-{:04}", i % 4000);
        let hash_id = if i % 2 == 0 {
            format!("h-{:04}", i % 3000)
        } else {
            String::new()
        };
        let source_id = if i % 5 == 0 {
            format!("umami:{i}")
        } else {
            String::new()
        };
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(ts),
                Value::Text(format!("/p/{}", i % 50)),
                Value::Text(user_id),
                Value::Text(session_id),
                Value::Text(hash_id),
                Value::Text(source_id),
            ],
        )
        .unwrap();
    }
    q(&mut db, "COMMIT");
    assert_ne!(db.info().feature_flags & 4096, 0);
    // Legacy per-prefix BTrees exceeded 20,000 pages for 3K visitors + 4K sessions across 5 indexes.
    assert!(
        db.info().page_count < 1500,
        "expected compact ByteBTree indexes < 1500 pages, got {}",
        db.info().page_count
    );

    // Range & point lookups over compact secondary indexes
    let by_user = q(
        &mut db,
        "SELECT count(*) FROM events_v2 WHERE site_id=1 AND user_id='u-0042' AND timestamp>=1700000000",
    );
    assert!(matches!(
        by_user.access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    assert_eq!(by_user.rows, vec![vec![Value::Integer(4)]]);

    let by_session = q(
        &mut db,
        "SELECT count(*) FROM events_v2 WHERE site_id=1 AND session_id='s-0007' AND timestamp>=1700000000",
    );
    assert!(matches!(
        by_session.access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    assert_eq!(by_session.rows, vec![vec![Value::Integer(3)]]);

    let by_hash = q(
        &mut db,
        "SELECT count(*) FROM events_v2 WHERE site_id=1 AND session_visitor_id='h-0042' AND session_visitor_id<>'' AND timestamp>=1700000000",
    );
    assert!(matches!(
        by_hash.access_path,
        Some(AccessPath::SecondaryIndex(_))
    ));
    assert_eq!(by_hash.rows, vec![vec![Value::Integer(4)]]);

    // Unique partial constraint enforcement & transactional rollback
    assert!(
        db.execute(
            "INSERT INTO events_v2(site_id,timestamp,name,pathname,user_id,session_id,source_id) VALUES(1,1700099999,'pageview','/dup','u-x','s-x','umami:0')",
            &[]
        )
        .is_err()
    );
    q(&mut db, "BEGIN");
    q(
        &mut db,
        "UPDATE events_v2 SET timestamp=1700999999 WHERE site_id=1 AND user_id='u-0042'",
    );
    q(
        &mut db,
        "DELETE FROM events_v2 WHERE site_id=1 AND session_id='s-0007'",
    );
    q(&mut db, "ROLLBACK");
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM events_v2").rows,
        vec![vec![Value::Integer(10_000)]]
    );

    // DROP INDEX, ALTER TABLE, VACUUM INTO, VACUUM
    q(&mut db, "DROP INDEX events_hash_time");
    q(
        &mut db,
        "ALTER TABLE events_v2 ADD COLUMN via TEXT NOT NULL DEFAULT ''",
    );
    let vacuum_copy = f.0.join("vacuum-into.odb");
    q(&mut db, &format!("VACUUM INTO '{}'", vacuum_copy.display()));
    let mut vdb = Database::open(&vacuum_copy).unwrap();
    assert_eq!(vdb.check().unwrap(), vdb.info().page_count - 2);
    assert_eq!(
        q(&mut vdb, "SELECT count(*) FROM events_v2 WHERE site_id=1 AND user_id='u-0042' AND timestamp>=1700000000").rows,
        vec![vec![Value::Integer(4)]]
    );
    vdb.close().unwrap();

    // Analytics compaction + post-compaction unique insert/duplicate rejection/delete
    q(&mut db, "CALL opendb_compact_analytics('events_v2')");
    db.check().unwrap();
    assert!(
        db.execute(
            "INSERT INTO events_v2(site_id,timestamp,name,pathname,user_id,session_id,source_id) VALUES(1,1700900001,'pageview','/new','u-z','s-z','umami:0')",
            &[]
        )
        .is_err()
    );
    q(
        &mut db,
        "INSERT INTO events_v2(site_id,timestamp,name,pathname,user_id,session_id,source_id) VALUES(1,1700900002,'pageview','/ok','u-z','s-z','umami:new-unique')",
    );
    assert_eq!(
        q(
            &mut db,
            "DELETE FROM events_v2 WHERE site_id=1 AND source_id='umami:5'"
        )
        .affected_rows,
        1
    );
    q(&mut db, "VACUUM");
    let backup = f.0.join("backup.odb");
    db.backup(&backup).unwrap();
    db.close().unwrap();

    let mut reopened = Database::open(&backup).unwrap();
    reopened.check().unwrap();
    assert_eq!(
        q(&mut reopened, "SELECT count(*) FROM events_v2").rows,
        vec![vec![Value::Integer(10_000)]]
    );
}

#[test]
fn compact_index_handles_long_keys_nul_bytes_null_ordering_and_many_duplicates() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE ktest(id INTEGER PRIMARY KEY,grp INTEGER NOT NULL,k TEXT,at INTEGER)",
    );
    q(&mut db, "CREATE INDEX ktest_txt ON ktest(grp,k)");
    q(&mut db, "CREATE INDEX ktest_at ON ktest(grp,at)");

    let shared = "p".repeat(600);
    let long_a = format!("{shared}a{}", "x".repeat(1500));
    let long_b = format!("{shared}b{}", "x".repeat(1500));
    let nul_a = "abc\0".to_string();
    let nul_b = "abc\0\0def".to_string();

    db.execute(
        "INSERT INTO ktest VALUES(1,1,?,5),(2,1,?,5),(3,1,?,NULL),(4,1,?,10),(5,1,NULL,20)",
        &[
            Value::Text(long_a.clone()),
            Value::Text(long_b.clone()),
            Value::Text(nul_a.clone()),
            Value::Text(nul_b.clone()),
        ],
    )
    .unwrap();

    // Exact point lookups for >2KB keys sharing 512B+ prefix and strings with NUL bytes
    assert_eq!(
        db.execute(
            "SELECT id FROM ktest WHERE grp=1 AND k=?",
            &[Value::Text(long_a.clone())]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1)]]
    );
    assert_eq!(
        db.execute(
            "SELECT id FROM ktest WHERE grp=1 AND k=?",
            &[Value::Text(long_b.clone())]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(2)]]
    );
    assert_eq!(
        db.execute(
            "SELECT id FROM ktest WHERE grp=1 AND k=?",
            &[Value::Text(nul_a.clone())]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(3)]]
    );
    assert_eq!(
        db.execute(
            "SELECT id FROM ktest WHERE grp=1 AND k=?",
            &[Value::Text(nul_b.clone())]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(4)]]
    );

    // NULL in ordered trailing column must be excluded from upper-bounded integer range
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM ktest WHERE grp=1 AND at<=10").rows,
        vec![vec![Value::Integer(3)]]
    );

    // 500 duplicate rows on identical (grp, at) spanning multiple leaves
    q(&mut db, "BEGIN");
    for id in 100..600 {
        q(
            &mut db,
            &format!("INSERT INTO ktest VALUES({id},2,'dup',77)"),
        );
    }
    q(&mut db, "COMMIT");
    assert_eq!(
        q(
            &mut db,
            "SELECT count(*) FROM ktest WHERE grp=2 AND at>=70 AND at<=80"
        )
        .rows,
        vec![vec![Value::Integer(500)]]
    );
    assert_eq!(
        q(&mut db, "DELETE FROM ktest WHERE grp=2 AND id<450").affected_rows,
        350
    );
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM ktest WHERE grp=2 AND at=77").rows,
        vec![vec![Value::Integer(150)]]
    );
    db.check().unwrap();
}

#[test]
fn vacuum_reclaims_space_and_preserves_compact_indexes() {
    let f = Fixture::new();
    let mut db = f.db();
    q(
        &mut db,
        "CREATE TABLE logs(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,ts INTEGER NOT NULL,tag TEXT NOT NULL)",
    );
    q(&mut db, "CREATE INDEX logs_site_ts ON logs(site,ts)");
    q(&mut db, "CREATE INDEX logs_tag ON logs(site,tag)");
    q(&mut db, "BEGIN");
    for i in 0..4000 {
        q(
            &mut db,
            &format!(
                "INSERT INTO logs VALUES({i},{},{},'tag-{i}')",
                i % 5,
                i * 10
            ),
        );
    }
    q(&mut db, "COMMIT");
    let full_pages = db.info().page_count;

    q(&mut db, "DROP INDEX logs_tag");
    q(&mut db, "DELETE FROM logs WHERE id>=500");
    q(&mut db, "VACUUM");
    let vacuumed_pages = db.info().page_count;
    assert!(
        vacuumed_pages < full_pages / 2,
        "expected VACUUM to reclaim freed compact index and deleted heap pages: before={full_pages}, after={vacuumed_pages}"
    );
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM logs WHERE site=1 AND ts>=0").rows,
        vec![vec![Value::Integer(100)]]
    );
    db.check().unwrap();
}
