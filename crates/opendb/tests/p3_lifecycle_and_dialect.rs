use opendb::{Database, OpenOptions, Value};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("opendb-p3-{prefix}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn vacuum_reclaims_space_and_vacuum_into_preserves_all_objects() {
    let dir = TempDir::new("vacuum");
    let db_path = dir.path.join("app.odb");
    let mut db = Database::create(&db_path).unwrap();

    db.execute(
        "CREATE TABLE parents (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            body TEXT NOT NULL
        )",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TABLE children (
            cid INTEGER PRIMARY KEY AUTOINCREMENT,
            pid INTEGER NOT NULL REFERENCES parents(id) ON DELETE CASCADE,
            note TEXT
        )",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TABLE logs (id BIGINT PRIMARY KEY, tag TEXT, val DOUBLE)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX idx_children_pid ON children(pid)", &[])
        .unwrap();
    db.execute(
        "CREATE VIEW v_parents AS SELECT id, name FROM parents ORDER BY id",
        &[],
    )
    .unwrap();

    let filler = "x".repeat(400);
    db.begin().unwrap();
    for i in 1..=1500i64 {
        let marker = if i <= 3 { "needle" } else { "common" };
        db.execute(
            "INSERT INTO parents(id, name, body) VALUES (?, ?, ?)",
            &[
                Value::Integer(i),
                Value::Text(format!("p{i}")),
                Value::Text(format!("{marker} {filler}")),
            ],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO parents(id, name, body) VALUES (5000, 'wm', 'watermark')",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO children(cid, pid, note) VALUES (10, 1, 'keep1'), (11, 2, 'keep2')",
        &[],
    )
    .unwrap();
    for i in 1..=300i64 {
        db.execute(
            "INSERT INTO logs(id, tag, val) VALUES (?, ?, ?)",
            &[
                Value::Integer(i),
                Value::Text(if i % 2 == 0 { "even" } else { "odd" }.into()),
                Value::Float(i as f64),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();

    db.execute("CALL create_fts_index('parents', 'id', 'body')", &[])
        .unwrap();
    db.execute("CALL opendb_compact_analytics('logs')", &[])
        .unwrap();

    // Delete almost all rows while keeping watermark=5000 above surviving max id=3
    db.execute("DELETE FROM parents WHERE id > 3", &[]).unwrap();
    db.execute("DELETE FROM logs WHERE id > 10", &[]).unwrap();
    db.checkpoint().unwrap();

    let before_size = fs::metadata(&db_path).unwrap().len();

    // Reject VACUUM inside active transaction
    db.begin().unwrap();
    assert!(db.vacuum().is_err());
    db.rollback().unwrap();

    // Run SQL VACUUM in-place
    db.execute("VACUUM", &[]).unwrap();
    let after_size = fs::metadata(&db_path).unwrap().len();
    assert!(
        after_size < before_size / 2,
        "expected VACUUM to reclaim >50% space: before={before_size}, after={after_size}"
    );
    db.check().unwrap();
    db.close().unwrap();

    // Reopen compacted file and verify every object survived cleanly
    let mut reopened = Database::open(&db_path).unwrap();
    assert_eq!(
        reopened
            .execute("SELECT id, name FROM v_parents", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("p1".into())],
            vec![Value::Integer(2), Value::Text("p2".into())],
            vec![Value::Integer(3), Value::Text("p3".into())],
        ]
    );
    assert_eq!(
        reopened
            .execute(
                "SELECT name FROM opendb_indexes() WHERE name = 'idx_children_pid'",
                &[]
            )
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        reopened
            .execute(
                "SELECT doc_id FROM fts_search('parents', 'needle') ORDER BY doc_id",
                &[]
            )
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1)],
            vec![Value::Integer(2)],
            vec![Value::Integer(3)],
        ]
    );
    assert_eq!(
        reopened
            .execute("SELECT COUNT(*) FROM fts_search('parents', 'common')", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(0)]]
    );
    assert_eq!(
        reopened
            .execute("SELECT COUNT(*), SUM(val) FROM logs", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(10), Value::Float(55.0)]]
    );
    // AUTOINCREMENT watermark preserved at >= 5000 -> next id is 5001
    assert_eq!(
        reopened
            .execute(
                "INSERT INTO parents(name, body) VALUES ('after', 'needle') RETURNING id",
                &[],
            )
            .unwrap()
            .rows,
        vec![vec![Value::Integer(5001)]]
    );
    // FK cascade preserved
    reopened
        .execute("DELETE FROM parents WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        reopened
            .execute("SELECT COUNT(*) FROM children", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(1)]]
    );
    reopened.close().unwrap();

    // Encrypted DB VACUUM INTO test
    let enc_src = dir.path.join("enc_src.odb");
    let enc_dst = dir.path.join("enc_dst.odb");
    let mut edb =
        Database::create_with_options(&enc_src, OpenOptions::new().passphrase("top-secret"))
            .unwrap();
    edb.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)", &[])
        .unwrap();
    edb.execute("INSERT INTO items VALUES (1, 'one'), (2, 'two')", &[])
        .unwrap();
    edb.execute(&format!("VACUUM INTO '{}'", enc_dst.display()), &[])
        .unwrap();
    // Existing target must fail
    assert!(edb.vacuum_into(&enc_dst).is_err());
    edb.close().unwrap();

    assert!(Database::open(&enc_dst).is_err());
    let mut edst =
        Database::open_with_options(&enc_dst, OpenOptions::new().passphrase("top-secret")).unwrap();
    edst.check().unwrap();
    assert_eq!(
        edst.execute("SELECT id, val FROM items ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("one".into())],
            vec![Value::Integer(2), Value::Text("two".into())],
        ]
    );
    edst.close().unwrap();
}

#[test]
fn rekey_encrypt_rotate_and_decrypt_roundtrip() {
    let dir = TempDir::new("rekey");
    let db_path = dir.path.join("vault.odb");

    let mut db = Database::create(&db_path).unwrap();
    db.execute(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT NOT NULL, score DOUBLE)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'alpha rust engine', 10.0), (2, 'beta vector column', 20.0)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX idx_docs_title ON docs(title)", &[])
        .unwrap();
    db.execute("CREATE VIEW v_docs AS SELECT id, title FROM docs", &[])
        .unwrap();
    db.execute("CALL create_fts_index('docs', 'id', 'title')", &[])
        .unwrap();
    db.execute("CALL opendb_compact_analytics('docs')", &[])
        .unwrap();

    // Guard against active transaction or open read snapshot
    db.begin().unwrap();
    assert!(db.rekey_passphrase(Some("pass1")).is_err());
    db.rollback().unwrap();

    let snap = db.read_snapshot().unwrap();
    assert!(db.rekey_passphrase(Some("pass1")).is_err());
    drop(snap);

    // 1. Plaintext -> Encrypted ("pass1")
    db.rekey_passphrase(Some("pass1")).unwrap();
    db.check().unwrap();
    db.close().unwrap();

    assert!(Database::open(&db_path).is_err());
    assert!(Database::open_with_options(&db_path, OpenOptions::new().passphrase("wrong")).is_err());

    // 2. Rotate key ("pass1" -> "pass2")
    let mut db1 =
        Database::open_with_options(&db_path, OpenOptions::new().passphrase("pass1")).unwrap();
    assert_eq!(
        db1.execute("SELECT doc_id FROM fts_search('docs', 'rust')", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(1)]]
    );
    db1.rekey_passphrase(Some("pass2")).unwrap();
    db1.check().unwrap();
    db1.close().unwrap();

    assert!(Database::open_with_options(&db_path, OpenOptions::new().passphrase("pass1")).is_err());

    // 3. Decrypt ("pass2" -> plaintext)
    let mut db2 =
        Database::open_with_options(&db_path, OpenOptions::new().passphrase("pass2")).unwrap();
    db2.rekey_passphrase(None).unwrap();
    db2.check().unwrap();
    db2.close().unwrap();

    assert!(Database::open_with_options(&db_path, OpenOptions::new().passphrase("pass2")).is_err());
    let mut plain = Database::open(&db_path).unwrap();
    plain.check().unwrap();
    assert_eq!(
        plain
            .execute("SELECT id, title FROM v_docs ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("alpha rust engine".into())],
            vec![Value::Integer(2), Value::Text("beta vector column".into())],
        ]
    );
    assert_eq!(
        plain
            .execute("SELECT doc_id FROM fts_search('docs', 'vector')", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(2)]]
    );
    plain.close().unwrap();

    // 4. In-memory rekey + backup file inherits encryption
    let mut mem = Database::open_in_memory().unwrap();
    mem.execute("CREATE TABLE k (id INT PRIMARY KEY)", &[])
        .unwrap();
    mem.execute("INSERT INTO k VALUES (42)", &[]).unwrap();
    mem.rekey_passphrase(Some("mem-pw")).unwrap();
    let mem_copy = dir.path.join("mem_copy.odb");
    mem.vacuum_into(&mem_copy).unwrap();
    assert!(Database::open(&mem_copy).is_err());
    let mut m_open =
        Database::open_with_options(&mem_copy, OpenOptions::new().passphrase("mem-pw")).unwrap();
    assert_eq!(
        m_open.execute("SELECT id FROM k", &[]).unwrap().rows,
        vec![vec![Value::Integer(42)]]
    );
    m_open.close().unwrap();
}

#[test]
fn attach_detach_cross_db_opendb_joins() {
    let dir = TempDir::new("attach");
    let main_path = dir.path.join("main.odb");
    let vault_path = dir.path.join("vault.odb");
    let events_path = dir.path.join("events.odb");

    let mut vault =
        Database::create_with_options(&vault_path, OpenOptions::new().passphrase("sec")).unwrap();
    vault
        .execute(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tier TEXT NOT NULL)",
            &[],
        )
        .unwrap();
    vault
        .execute("INSERT INTO accounts VALUES (1, 'pro'), (2, 'free')", &[])
        .unwrap();
    vault.close().unwrap();

    let mut events = Database::create(&events_path).unwrap();
    events
        .execute(
            "CREATE TABLE clicks (acct_id INTEGER PRIMARY KEY, hits INTEGER NOT NULL)",
            &[],
        )
        .unwrap();
    events
        .execute("INSERT INTO clicks VALUES (1, 99), (2, 4)", &[])
        .unwrap();
    events.close().unwrap();

    let mut main_db = Database::create(&main_path).unwrap();
    main_db
        .execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            &[],
        )
        .unwrap();
    main_db
        .execute(
            "CREATE TABLE audit (id INTEGER PRIMARY KEY, tier TEXT)",
            &[],
        )
        .unwrap();
    main_db
        .execute("INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob')", &[])
        .unwrap();

    // Active transaction guard
    main_db.begin().unwrap();
    assert!(
        main_db
            .execute(
                &format!(
                    "ATTACH DATABASE '{}' AS vault (PASSPHRASE 'sec')",
                    vault_path.display()
                ),
                &[],
            )
            .is_err()
    );
    main_db.rollback().unwrap();

    main_db
        .execute(
            &format!(
                "ATTACH DATABASE '{}' AS vault (PASSPHRASE 'sec')",
                vault_path.display()
            ),
            &[],
        )
        .unwrap();
    main_db
        .execute(&format!("ATTACH '{}' AS evt", events_path.display()), &[])
        .unwrap();

    let dbs = main_db
        .execute(
            "SELECT name, type FROM opendb_databases() ORDER BY name",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(
        dbs,
        vec![
            vec![Value::Text("evt".into()), Value::Text("opendb".into())],
            vec![Value::Text("main".into()), Value::Text("opendb".into())],
            vec![Value::Text("vault".into()), Value::Text("opendb".into())],
        ]
    );

    let joined = main_db
        .execute(
            "SELECT u.id, u.name, accounts.tier, evt.clicks.hits
             FROM main.users u
             JOIN vault.accounts ON u.id = accounts.id
             JOIN evt.clicks ON u.id = evt.clicks.acct_id
             ORDER BY u.id",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(
        joined,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("Alice".into()),
                Value::Text("pro".into()),
                Value::Integer(99),
            ],
            vec![
                Value::Integer(2),
                Value::Text("Bob".into()),
                Value::Text("free".into()),
                Value::Integer(4),
            ],
        ]
    );

    main_db
        .execute(
            "INSERT INTO audit SELECT id, tier FROM vault.accounts WHERE id = 1",
            &[],
        )
        .unwrap();
    assert_eq!(
        main_db
            .execute("SELECT id, tier FROM audit", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(1), Value::Text("pro".into())]]
    );

    let sum_res = main_db.execute("SUMMARIZE vault.accounts", &[]).unwrap();
    assert_eq!(sum_res.columns.len(), 12);
    assert_eq!(sum_res.rows.len(), 2);

    let exp_res = main_db
        .execute("EXPLAIN SELECT * FROM vault.accounts", &[])
        .unwrap();
    assert!(
        exp_res
            .rows
            .iter()
            .any(|r| format!("{r:?}").contains("AttachedScan"))
    );

    main_db
        .execute("DETACH DATABASE IF EXISTS not_attached", &[])
        .unwrap();
    main_db.execute("DETACH DATABASE vault", &[]).unwrap();
    assert!(
        main_db
            .execute("SELECT * FROM vault.accounts", &[])
            .is_err()
    );
    main_db.close().unwrap();
}

#[test]
fn dialect_sugar_exclude_summarize_mysql_upserts_and_functions() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            score DOUBLE,
            secret TEXT,
            internal INTEGER,
            tag TEXT
        )",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO users VALUES
            (1, 'a@x.io', 10.0, 'pw1', 100, 't1'),
            (2, 'b@x.io', 20.0, 'pw2', 200, 't2'),
            (3, 'c@x.io', 30.0, 'pw3', 300, 't1'),
            (4, 'd@x.io', NULL, 'pw4', 400, NULL)",
        &[],
    )
    .unwrap();

    // 1. SELECT * EXCLUDE (...) & table.* EXCLUDE (...)
    let ex1 = db
        .execute(
            "SELECT * EXCLUDE (secret, internal) FROM users ORDER BY id",
            &[],
        )
        .unwrap();
    let ex_cols: Vec<&str> = ex1.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(ex_cols, vec!["id", "email", "score", "tag"]);
    assert_eq!(ex1.rows.len(), 4);

    let ex2 = db
        .execute(
            "SELECT u.* EXCLUDE (secret) FROM users u WHERE u.id = 1",
            &[],
        )
        .unwrap();
    let ex2_cols: Vec<&str> = ex2.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(ex2_cols, vec!["id", "email", "score", "internal", "tag"]);
    assert!(
        db.execute("SELECT * EXCLUDE (does_not_exist) FROM users", &[])
            .is_err()
    );

    // 2. SUMMARIZE <table> & SUMMARIZE <query>
    let sum = db.execute("SUMMARIZE users", &[]).unwrap();
    let sum_col_names: Vec<&str> = sum.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        sum_col_names,
        vec![
            "column_name",
            "column_type",
            "min",
            "max",
            "approx_unique",
            "avg",
            "std",
            "q25",
            "q50",
            "q75",
            "count",
            "null_percentage",
        ]
    );
    let score_row = sum
        .rows
        .iter()
        .find(|r| r[0] == Value::Text("score".into()))
        .unwrap();
    assert_eq!(score_row[1], Value::Text("DOUBLE".into()));
    assert_eq!(score_row[2], Value::Text("10".into()));
    assert_eq!(score_row[3], Value::Text("30".into()));
    assert_eq!(score_row[4], Value::Integer(3)); // approx_unique
    assert_eq!(score_row[5], Value::Text("20".into())); // avg
    assert_eq!(score_row[6], Value::Text("10".into())); // sample std of [10,20,30]
    assert_eq!(score_row[7], Value::Text("15".into())); // q25
    assert_eq!(score_row[8], Value::Text("20".into())); // q50
    assert_eq!(score_row[9], Value::Text("25".into())); // q75
    assert_eq!(score_row[10], Value::Integer(4)); // count
    assert_eq!(score_row[11], Value::Text("25.00%".into())); // 1/4 null

    let tag_row = sum
        .rows
        .iter()
        .find(|r| r[0] == Value::Text("tag".into()))
        .unwrap();
    assert_eq!(tag_row[4], Value::Integer(2)); // distinct non-null tags: t1, t2
    assert_eq!(tag_row[5], Value::Null); // avg null for text
    assert_eq!(tag_row[11], Value::Text("25.00%".into()));

    let qsum = db
        .execute(
            "SUMMARIZE SELECT id, score FROM users WHERE score IS NOT NULL",
            &[],
        )
        .unwrap();
    assert_eq!(qsum.rows[1][10], Value::Integer(3));
    assert_eq!(qsum.rows[1][11], Value::Text("0.00%".into()));

    // 3. MySQL & SQLite UPSERT / IGNORE / REPLACE compatibility
    let ig1 = db
        .execute(
            "INSERT IGNORE INTO users(id, email, score, tag) VALUES (1, 'new@x.io', 99.0, 'ig'), (5, 'e@x.io', 50.0, 't5')",
            &[],
        )
        .unwrap();
    assert_eq!(ig1.affected_rows, 1);

    let ig2 = db
        .execute(
            "INSERT OR IGNORE INTO users(id, email, score, tag) VALUES (99, 'b@x.io', 88.0, 'skip')",
            &[],
        )
        .unwrap();
    assert_eq!(ig2.affected_rows, 0);

    db.execute(
        "REPLACE INTO users(id, email, score, tag) VALUES (2, 'b2@x.io', 25.0, 'rep')",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute("SELECT email, score, tag FROM users WHERE id = 2", &[])
            .unwrap()
            .rows,
        vec![vec![
            Value::Text("b2@x.io".into()),
            Value::Float(25.0),
            Value::Text("rep".into()),
        ]]
    );

    db.execute(
        "INSERT OR REPLACE INTO users(id, email, score, tag) VALUES (99, 'b2@x.io', 77.0, 'rep2')",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute("SELECT id, score FROM users WHERE email = 'b2@x.io'", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(99), Value::Float(77.0)]]
    );

    // ON DUPLICATE KEY UPDATE referencing VALUES(col) + current col, plus fresh insert path
    db.execute(
        "INSERT INTO users(id, email, score, tag) VALUES (1, 'a@x.io', 5.0, 'up'), (6, 'f@x.io', 60.0, 'new6')
         ON DUPLICATE KEY UPDATE score = score + VALUES(score), tag = CONCAT_WS('-', tag, VALUES(tag))",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute("SELECT score, tag FROM users WHERE id = 1", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Float(15.0), Value::Text("t1-up".into())]]
    );
    assert_eq!(
        db.execute("SELECT email, score, tag FROM users WHERE id = 6", &[])
            .unwrap()
            .rows,
        vec![vec![
            Value::Text("f@x.io".into()),
            Value::Float(60.0),
            Value::Text("new6".into()),
        ]]
    );

    // 4. IF, IIF, GROUP_CONCAT, INSTR, CONCAT_WS, UNIX_TIMESTAMP, FROM_UNIXTIME
    let fn_rows = db
        .execute(
            "SELECT
                IF(0 != 0, 10 / 0, -1),
                IF(NULL, 'yes', 'no'),
                IIF(15 > 10, 'big', 'small'),
                INSTR('opendb-htap', 'htap'),
                CONCAT_WS(':', 'a', NULL, 'b'),
                UNIX_TIMESTAMP('2026-01-01 00:00:00'),
                FROM_UNIXTIME(1767225600),
                FROM_UNIXTIME(1767225600, '%Y-%m-%d'),
                FROM_UNIXTIME(NULL),
                UNIX_TIMESTAMP() > 1700000000",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(
        fn_rows,
        vec![vec![
            Value::Integer(-1),
            Value::Text("no".into()),
            Value::Text("big".into()),
            Value::Integer(8),
            Value::Text("a:b".into()),
            Value::Integer(1767225600),
            Value::Text("2026-01-01 00:00:00".into()),
            Value::Text("2026-01-01".into()),
            Value::Null,
            Value::Boolean(true),
        ]]
    );

    let gc = db
        .execute(
            "SELECT GROUP_CONCAT(tag, '|') FROM (SELECT tag FROM users WHERE tag IS NOT NULL ORDER BY id)",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(gc, vec![vec![Value::Text("t1-up|t1|t5|new6|rep2".into())]]);
}

#[test]
fn pragma_sync_mode_and_cache_size_roundtrip() {
    use opendb::SyncMode;

    let dir = TempDir::new("pragma_sync");
    let db_path = dir.path.join("pragma.odb");

    let mut db = Database::create(&db_path).unwrap();
    assert_eq!(db.sync_mode(), SyncMode::Full);
    assert_eq!(
        db.execute("PRAGMA journal_mode", &[]).unwrap().rows,
        vec![vec![Value::Text("wal".into())]]
    );
    assert_eq!(
        db.execute("PRAGMA synchronous", &[]).unwrap().rows,
        vec![vec![Value::Integer(2)]]
    );
    assert_eq!(
        db.execute("PRAGMA fullfsync", &[]).unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );

    db.execute("CREATE TABLE kv(id BIGINT PRIMARY KEY, v TEXT)", &[])
        .unwrap();

    // Switch to SQLite-Default equivalent (synchronous=FULL, fullfsync=OFF) -> SyncMode::Fsync
    db.execute("PRAGMA fullfsync = OFF", &[]).unwrap();
    assert_eq!(db.sync_mode(), SyncMode::Fsync);
    assert_eq!(
        db.execute("PRAGMA fullfsync", &[]).unwrap().rows,
        vec![vec![Value::Integer(0)]]
    );
    db.execute("INSERT INTO kv VALUES (1, 'fsync')", &[])
        .unwrap();

    // Switch to SQLite WAL normal equivalent -> SyncMode::Normal
    db.execute("PRAGMA synchronous = NORMAL", &[]).unwrap();
    assert_eq!(db.sync_mode(), SyncMode::Normal);
    assert_eq!(
        db.execute("PRAGMA synchronous", &[]).unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );
    db.execute("INSERT INTO kv VALUES (2, 'normal')", &[])
        .unwrap();

    // Switch to synchronous=OFF -> SyncMode::Off
    db.execute("PRAGMA synchronous = OFF", &[]).unwrap();
    assert_eq!(db.sync_mode(), SyncMode::Off);
    db.execute("INSERT INTO kv VALUES (3, 'off')", &[]).unwrap();

    // Cache sizing with SQLite negative -KiB convention
    db.execute("PRAGMA cache_size = -65536", &[]).unwrap();
    assert_eq!(
        db.execute("PRAGMA cache_size", &[]).unwrap().rows,
        vec![vec![Value::Integer(16384)]]
    );
    db.execute("PRAGMA cache_size = 512", &[]).unwrap();
    assert_eq!(
        db.execute("PRAGMA cache_size", &[]).unwrap().rows,
        vec![vec![Value::Integer(512)]]
    );

    // WAL checkpoint threshold tuning via PRAGMA wal_autocheckpoint
    assert_eq!(
        db.execute("PRAGMA wal_autocheckpoint", &[]).unwrap().rows,
        vec![vec![Value::Integer(8192)]]
    );
    db.execute("PRAGMA wal_autocheckpoint = 4096", &[]).unwrap();
    assert_eq!(
        db.execute("PRAGMA wal_autocheckpoint", &[]).unwrap().rows,
        vec![vec![Value::Integer(4096)]]
    );
    // Clamps below minimum 1 MiB (256 * 4096)
    db.execute("PRAGMA wal_autocheckpoint = 1", &[]).unwrap();
    assert_eq!(
        db.execute("PRAGMA wal_autocheckpoint", &[]).unwrap().rows,
        vec![vec![Value::Integer(256)]]
    );
    // Zero expands to MAX_WAL_BYTES (> 8192 pages)
    db.execute("PRAGMA wal_autocheckpoint = 0", &[]).unwrap();
    match db.execute("PRAGMA wal_autocheckpoint", &[]).unwrap().rows[0][0] {
        Value::Integer(pages) => assert!(pages > 8192, "expected >8192, got {pages}"),
        ref other => panic!("unexpected value: {other:?}"),
    }
    assert!(db.execute("PRAGMA wal_autocheckpoint = -1", &[]).is_err());

    // Toggling durability inside an active transaction is rejected
    db.begin().unwrap();
    assert!(db.execute("PRAGMA synchronous = FULL", &[]).is_err());
    assert!(db.execute("PRAGMA fullfsync = ON", &[]).is_err());
    db.rollback().unwrap();

    // WAL checkpoint + reopen under full durability verifies persisted rows
    db.execute("PRAGMA synchronous = FULL", &[]).unwrap();
    db.execute("PRAGMA fullfsync = ON", &[]).unwrap();
    assert_eq!(db.sync_mode(), SyncMode::Full);
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)", &[]).unwrap();
    db.close().unwrap();

    let mut reopened = Database::open(&db_path).unwrap();
    reopened.check().unwrap();
    assert_eq!(
        reopened
            .execute("SELECT id, v FROM kv ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("fsync".into())],
            vec![Value::Integer(2), Value::Text("normal".into())],
            vec![Value::Integer(3), Value::Text("off".into())],
        ]
    );
    reopened.close().unwrap();
}

#[test]
fn vacuum_analytics_table_with_indexes_avoids_freelist_bloat() {
    let dir = TempDir::new("vacuum_analytics");
    let db_path = dir.path.join("analytics.odb");
    let mut db = Database::create(&db_path).unwrap();

    db.execute(
        "CREATE TABLE sites (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            domain TEXT NOT NULL UNIQUE
        )",
        &[],
    )
    .unwrap();
    for s in 1..=4i64 {
        db.execute(
            "INSERT INTO sites(id, domain) VALUES (?, ?)",
            &[Value::Integer(s), Value::Text(format!("site-{s}.example"))],
        )
        .unwrap();
    }

    db.execute(
        "CREATE TABLE events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            site_id INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE,
            ts INTEGER NOT NULL,
            source_id TEXT NOT NULL,
            payload TEXT NOT NULL
        )",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE INDEX idx_events_site_ts ON events(site_id, ts)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE INDEX idx_events_site_payload ON events(site_id, payload)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE UNIQUE INDEX idx_events_source ON events(site_id, source_id) WHERE source_id <> ''",
        &[],
    )
    .unwrap();

    db.begin().unwrap();
    for i in 1..=18_000i64 {
        let source_id = if i % 3 == 0 {
            format!("src-{i}")
        } else {
            String::new()
        };
        db.execute(
            "INSERT INTO events(id, site_id, ts, source_id, payload) VALUES (?, ?, ?, ?, ?)",
            &[
                Value::Integer(i),
                Value::Integer((i % 4) + 1),
                Value::Integer(1_700_000_000 + i),
                Value::Text(source_id),
                Value::Text(format!("p-{}-{}", i % 97, "x".repeat(48))),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();

    db.execute("CALL opendb_compact_analytics('events')", &[])
        .unwrap();
    db.execute("DELETE FROM events WHERE id <= 6000", &[])
        .unwrap();
    db.vacuum().unwrap();
    db.check().unwrap();

    assert_eq!(
        db.execute("SELECT count(*) FROM events", &[]).unwrap().rows,
        vec![vec![Value::Integer(12_000)]]
    );
    let stats = db.storage_stats().unwrap();
    assert!(
        stats.freelist_pages <= 16 && stats.freelist_pages * 5 < stats.page_count,
        "expected minimal freelist after direct cold vacuum, got freelist={} page_count={}",
        stats.freelist_pages,
        stats.page_count
    );
    let events_stats = stats
        .tables
        .iter()
        .find(|t| t.name == "events")
        .expect("events stats");
    assert!(
        events_stats.analytics_pages > 0,
        "expected analytics cold storage preserved"
    );
    assert!(
        events_stats.secondary_index_pages < 200,
        "expected minimal secondary index footprint, got {}",
        events_stats.secondary_index_pages
    );
    db.close().unwrap();
}
