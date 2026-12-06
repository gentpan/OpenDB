use opendb::{Database, Error, OpenOptions, QueryOptions, SpillOptions, StreamOptions, Value};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "opendb-p3-{prefix}-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn collect_stream(
    db: &mut Database,
    sql: &str,
    opts: StreamOptions,
) -> opendb::Result<Vec<Vec<Value>>> {
    let mut stream = db.stream_sql(sql, &[], opts)?;
    let mut out = Vec::new();
    while let Some(batch) = stream.next_batch()? {
        out.extend(batch);
    }
    Ok(out)
}

#[test]
fn large_transaction_over_5000_pages_streams_wal_and_recovers() {
    let dir = TempDir::new("large-tx");
    let db_path = dir.path.join("big.odb");
    let mut db = Database::create(&db_path).unwrap();
    db.execute(
        "CREATE TABLE chunks(id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        &[],
    )
    .unwrap();

    // 5500 rows * ~3800B payload > 5500 allocated 4KiB pages (>22 MiB WAL frame),
    // cleanly exceeding the old 4096 staged-page limit via streaming WAL append.
    let payload = "A".repeat(3800);
    db.begin().unwrap();
    let stmt = db.prepare("INSERT INTO chunks VALUES (?, ?)").unwrap();
    for i in 0..5500i64 {
        db.execute_prepared(&stmt, &[Value::Integer(i), Value::Text(payload.clone())])
            .unwrap();
    }
    db.commit().unwrap();
    assert!(
        db.info().page_count > 5000,
        "pages={}",
        db.info().page_count
    );

    // Reopen without prior checkpoint to exercise streamed WAL replay + checkpoint + check.
    drop(db);
    let mut reopened = Database::open(&db_path).unwrap();
    assert!(reopened.info().page_count > 5000);
    let cnt = reopened
        .execute("SELECT COUNT(*) FROM chunks", &[])
        .unwrap();
    assert_eq!(cnt.rows, vec![vec![Value::Integer(5500)]]);
    reopened.checkpoint().unwrap();
    let checked = reopened.check().unwrap();
    assert!(checked > 5000);
    reopened.close().unwrap();
}

#[test]
fn open_options_busy_timeout_waits_and_times_out() {
    let dir = TempDir::new("busy");
    let db_path = dir.path.join("lock.odb");
    {
        let mut db = Database::create(&db_path).unwrap();
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
            .unwrap();
        db.close().unwrap();
    }

    let holder = Database::open(&db_path).unwrap();
    // Short timeout expires while lock is still held.
    let err = Database::open_with_options(
        &db_path,
        OpenOptions::new().busy_timeout(Duration::from_millis(60)),
    )
    .err()
    .expect("must time out while lock held");
    assert!(matches!(err, Error::Locked), "unexpected error: {err:?}");

    // Thread releases lock after 120ms; second opener waits and succeeds.
    let release_thread = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(120));
        holder.close().unwrap();
    });
    let mut waiter = Database::open_with_options(
        &db_path,
        OpenOptions::new().busy_timeout(Duration::from_secs(3)),
    )
    .unwrap();
    release_thread.join().unwrap();
    let res = waiter.execute("SELECT COUNT(*) FROM t", &[]).unwrap();
    assert_eq!(res.rows, vec![vec![Value::Integer(0)]]);
    waiter.close().unwrap();
}

#[test]
fn encryption_at_rest_passphrase_raw_key_tamper_snapshot_backup() {
    let dir = TempDir::new("crypto");
    let db_path = dir.path.join("secret.odb");
    let bak_path = dir.path.join("backup.odb");
    let secret_a = "CONFIDENTIAL_PAYROLL_RECORD_9981";
    let secret_b = "AFTER_SNAPSHOT_AUDIT_TOKEN_4420";

    // 1. Passphrase-protected DB + encrypted read_snapshot + encrypted backup
    let mut db = Database::create_with_options(
        &db_path,
        OpenOptions::new().passphrase("correct-horse-battery"),
    )
    .unwrap();
    assert_ne!(db.info().feature_flags & 2048, 0);
    db.execute("CREATE TABLE vault(id INTEGER PRIMARY KEY, msg TEXT)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO vault VALUES (1, ?)",
        &[Value::Text(secret_a.into())],
    )
    .unwrap();

    let mut snap = db.read_snapshot().unwrap();
    db.execute(
        "INSERT INTO vault VALUES (2, ?)",
        &[Value::Text(secret_b.into())],
    )
    .unwrap();
    db.checkpoint().unwrap();

    assert_eq!(
        snap.execute("SELECT COUNT(*) FROM vault", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(1)]]
    );
    snap.close().unwrap();

    db.backup(&bak_path).unwrap();
    db.close().unwrap();

    // Plaintext must never appear in main file or backup file.
    let disk_main = fs::read(&db_path).unwrap();
    let disk_bak = fs::read(&bak_path).unwrap();
    for raw in [&disk_main, &disk_bak] {
        assert!(
            !raw.windows(secret_a.len())
                .any(|w| w == secret_a.as_bytes())
        );
        assert!(
            !raw.windows(secret_b.len())
                .any(|w| w == secret_b.as_bytes())
        );
    }

    // Missing or wrong passphrase rejected cleanly.
    assert!(matches!(Database::open(&db_path), Err(Error::Invalid(_))));
    assert!(matches!(
        Database::open_with_options(&db_path, OpenOptions::new().passphrase("wrong-pass")),
        Err(Error::Invalid(_))
    ));

    // Backup reopens cleanly with same passphrase and passes integrity check.
    let mut bak = Database::open_with_options(
        &bak_path,
        OpenOptions::new().passphrase("correct-horse-battery"),
    )
    .unwrap();
    assert!(bak.check().unwrap() >= 1);
    assert_eq!(
        bak.execute("SELECT msg FROM vault ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Text(secret_a.into())],
            vec![Value::Text(secret_b.into())],
        ]
    );
    bak.close().unwrap();

    // Flipping 1 byte inside catalog page 2 fails ChaCha20-Poly1305 authentication immediately on open.
    let mut tampered = disk_main;
    tampered[2 * 4096 + 64] ^= 0x01;
    fs::write(&db_path, &tampered).unwrap();
    let corrupt_err = Database::open_with_options(
        &db_path,
        OpenOptions::new().passphrase("correct-horse-battery"),
    )
    .err()
    .expect("tampered catalog page must fail open");
    assert!(
        matches!(corrupt_err, Error::Corrupt(_)),
        "got: {corrupt_err:?}"
    );

    // 2. Raw 256-bit key round-trip
    let raw_path = dir.path.join("rawkey.odb");
    let key = [0x7E; 32];
    let mut raw_db =
        Database::create_with_options(&raw_path, OpenOptions::new().encryption_key(key)).unwrap();
    raw_db
        .execute("CREATE TABLE k(id INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    raw_db
        .execute("INSERT INTO k VALUES (7, 'RAW_KEY_SECRET')", &[])
        .unwrap();
    raw_db.close().unwrap();
    assert!(matches!(
        Database::open_with_options(&raw_path, OpenOptions::new().encryption_key([0x7F; 32])),
        Err(Error::Invalid(_))
    ));
    let mut raw_reopen =
        Database::open_with_options(&raw_path, OpenOptions::new().encryption_key(key)).unwrap();
    assert_eq!(
        raw_reopen
            .execute("SELECT v FROM k WHERE id = 7", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Text("RAW_KEY_SECRET".into())]]
    );
    raw_reopen.close().unwrap();
}

#[test]
fn relational_external_spill_sort_group_distinct_grace_join() {
    let dir = TempDir::new("rel-spill");
    let db_path = dir.path.join("data.odb");
    let scratch = dir.path.join("scratch");
    fs::create_dir_all(&scratch).unwrap();

    let mut db = Database::create(&db_path).unwrap();
    db.execute(
        "CREATE TABLE sales(id INTEGER PRIMARY KEY, grp INTEGER, txt TEXT, val DOUBLE)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TABLE buyers(bid INTEGER PRIMARY KEY, bname TEXT)",
        &[],
    )
    .unwrap();

    db.begin().unwrap();
    for i in 0..160i64 {
        let grp = if i % 15 == 0 {
            Value::Null
        } else {
            Value::Integer(i % 29)
        };
        let txt = Value::Text(format!("lbl-{:02}-{}", i % 11, "x".repeat(48)));
        let val = Value::Float(((i * 7) % 19) as f64 + 0.25);
        db.execute(
            "INSERT INTO sales VALUES (?, ?, ?, ?)",
            &[Value::Integer(i), grp, txt, val],
        )
        .unwrap();
    }
    for bid in 0..40i64 {
        if bid % 2 == 0 {
            db.execute(
                "INSERT INTO buyers VALUES (?, ?)",
                &[
                    Value::Integer(bid),
                    Value::Text(format!("buyer-{bid}-{}", "y".repeat(48))),
                ],
            )
            .unwrap();
        }
    }
    db.commit().unwrap();

    let mem_opts = StreamOptions::default();
    let spill_opts = StreamOptions {
        query: QueryOptions {
            memory_budget: 4096,
            max_buffered_rows: 10,
        },
        batch_rows: 13,
        spill: Some(SpillOptions {
            directory: scratch.clone(),
            max_bytes: 8 * 1024 * 1024,
            merge_fan_in: 3,
        }),
        ..Default::default()
    };

    let queries = [
        "SELECT id, grp, val, txt FROM sales ORDER BY val DESC NULLS LAST, grp ASC, id ASC",
        "SELECT grp, COUNT(*), SUM(val) FROM sales GROUP BY grp HAVING COUNT(*) >= 2 ORDER BY grp NULLS FIRST",
        "SELECT DISTINCT grp, txt FROM sales ORDER BY grp NULLS FIRST, txt",
        "SELECT s.id, b.bname FROM sales s LEFT JOIN buyers b ON s.grp = b.bid ORDER BY s.id",
        "SELECT s.id, b.bid FROM sales s FULL JOIN buyers b ON s.grp = b.bid ORDER BY s.id NULLS LAST, b.bid NULLS LAST",
    ];
    for sql in queries {
        let expected = collect_stream(&mut db, sql, mem_opts.clone()).unwrap();
        let actual = collect_stream(&mut db, sql, spill_opts.clone()).unwrap();
        assert_eq!(actual, expected, "mismatch for SQL: {sql}");
        assert_eq!(
            fs::read_dir(&scratch).unwrap().count(),
            0,
            "leaked spill files for SQL: {sql}"
        );
    }

    // Enforce tiny spill max_bytes failure and clean temp directory.
    let tiny_spill = StreamOptions {
        spill: Some(SpillOptions {
            directory: scratch.clone(),
            max_bytes: 256,
            merge_fan_in: 3,
        }),
        ..spill_opts
    };
    let err =
        collect_stream(&mut db, queries[0], tiny_spill).expect_err("tiny spill budget must fail");
    assert!(
        matches!(err, Error::Invalid(_)),
        "unexpected error: {err:?}"
    );
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    db.close().unwrap();
}

#[test]
fn bm25_full_text_search_ranking_dml_sync_and_persistence() {
    let dir = TempDir::new("fts");
    let db_path = dir.path.join("fts.odb");
    let mut db = Database::create(&db_path).unwrap();

    db.execute(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO docs VALUES
            (1, 'Intro', 'A vectorized database engine executes queries fast'),
            (2, 'Deep Dive', 'vectorized vectorized vectorized database kernel'),
            (3, 'Overview', 'This long database overview covers storage transactions and SQL planning across many tables'),
            (4, 'Unrelated', 'Gardening tips for tomatoes and basil in summer')",
        &[],
    )
    .unwrap();

    db.execute("CALL create_fts_index('docs', 'id', 'title', 'body')", &[])
        .unwrap();

    // Internal FTS tables must stay hidden from SHOW TABLES and direct user SQL.
    let shown = db.execute("SHOW TABLES", &[]).unwrap();
    assert_eq!(
        shown.rows,
        vec![vec![
            Value::Text("docs".into()),
            Value::Text("table".into())
        ]]
    );
    assert!(db.execute("SELECT * FROM __opendb_fts_meta", &[]).is_err());

    // Doc 2 (higher TF on shorter doc) > Doc 1 > Doc 3; Doc 4 excluded.
    let ranked = db
        .execute(
            "SELECT d.id, f.score FROM docs d JOIN fts_search('docs', 'vectorized database') f ON d.id = f.doc_id ORDER BY f.score DESC",
            &[],
        )
        .unwrap();
    let ids: Vec<i64> = ranked
        .rows
        .iter()
        .map(|r| match r[0] {
            Value::Integer(i) => i,
            _ => panic!("expected int id"),
        })
        .collect();
    assert_eq!(ids, vec![2, 1, 3]);

    // Conjunctive search requires both 'vectorized' and 'database'.
    let conj = db
        .execute(
            "SELECT doc_id FROM fts_search('docs', 'vectorized database', conjunctive := true) ORDER BY score DESC",
            &[],
        )
        .unwrap();
    assert_eq!(
        conj.rows,
        vec![vec![Value::Integer(2)], vec![Value::Integer(1)]]
    );

    // DML synchronization: INSERT, UPDATE, DELETE update FTS index atomically.
    db.execute(
        "INSERT INTO docs VALUES (5, 'SQL Guide', 'vectorized columnar database')",
        &[],
    )
    .unwrap();
    db.execute("DELETE FROM docs WHERE id = 1", &[]).unwrap();
    db.execute(
        "UPDATE docs SET body = 'storage planning only' WHERE id = 3",
        &[],
    )
    .unwrap();

    let updated = db
        .execute(
            "SELECT doc_id FROM fts_search('docs', 'vectorized database', conjunctive := true) ORDER BY score DESC",
            &[],
        )
        .unwrap();
    let upd_ids: Vec<i64> = updated
        .rows
        .iter()
        .map(|r| match r[0] {
            Value::Integer(i) => i,
            _ => panic!("expected int id"),
        })
        .collect();
    assert_eq!(upd_ids, vec![2, 5]);
    assert!(
        db.execute("SELECT doc_id FROM fts_search('docs', 'database')", &[])
            .unwrap()
            .rows
            .iter()
            .all(|r| r[0] != Value::Integer(1) && r[0] != Value::Integer(3))
    );

    // Persists cleanly across reopen.
    db.close().unwrap();
    let mut reopened = Database::open(&db_path).unwrap();
    let after_reopen = reopened
        .execute(
            "SELECT doc_id FROM fts_search('docs', 'vectorized') ORDER BY score DESC",
            &[],
        )
        .unwrap();
    assert_eq!(
        after_reopen.rows,
        vec![vec![Value::Integer(2)], vec![Value::Integer(5)]]
    );

    // drop_fts_index cleans up index cleanly.
    reopened
        .execute("CALL drop_fts_index('docs')", &[])
        .unwrap();
    assert!(
        reopened
            .execute("SELECT * FROM fts_search('docs', 'vectorized')", &[])
            .is_err()
    );
    reopened.close().unwrap();
}
