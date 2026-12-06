use opendb::{Database, Value};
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
            "opendb-schema-{}-{}",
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
fn run(db: &mut Database, sql: &str) -> opendb::StatementResult {
    db.execute(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}
#[test]
fn indexed_automatic_ids_follow_live_maximum_watermark_update_rollback_and_reopen() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE ids(id INTEGER PRIMARY KEY AUTOINCREMENT,v TEXT NOT NULL DEFAULT '')",
    );
    run(&mut db, "INSERT INTO ids(id) VALUES(10)");
    run(&mut db, "UPDATE ids SET id=2000 WHERE id=10");
    let insert = |db: &mut Database, n: i64| {
        assert_eq!(
            run(db, "INSERT INTO ids DEFAULT VALUES RETURNING id").rows,
            vec![vec![Value::Integer(n)]]
        );
    };
    insert(&mut db, 2001);
    run(&mut db, "DELETE FROM ids WHERE id>=2000");
    insert(&mut db, 2002);
    run(&mut db, "BEGIN");
    run(&mut db, "INSERT INTO ids DEFAULT VALUES");
    run(&mut db, "ROLLBACK");
    insert(&mut db, 2003);
    assert!(db.set_sql_sequence("ids", 2000).is_err());
    db.set_sql_sequence("ids", 5000).unwrap();
    insert(&mut db, 5001);
    run(
        &mut db,
        "CREATE TABLE ordinary(id INTEGER PRIMARY KEY,v TEXT NOT NULL DEFAULT '')",
    );
    run(&mut db, "INSERT INTO ordinary(id) VALUES(-10),(-2)");
    assert_eq!(
        run(&mut db, "INSERT INTO ordinary DEFAULT VALUES RETURNING id").rows,
        vec![vec![Value::Integer(-1)]]
    );
    run(&mut db, "DELETE FROM ordinary");
    assert_eq!(
        run(&mut db, "INSERT INTO ordinary DEFAULT VALUES RETURNING id").rows,
        vec![vec![Value::Integer(1)]]
    );
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    insert(&mut db, 5002);
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn defaults_unique_text_keys_and_autoincrement_watermark_survive_reopen() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE users(id INTEGER PRIMARY KEY AUTOINCREMENT,name TEXT NOT NULL UNIQUE,n INTEGER NOT NULL DEFAULT 3,label TEXT DEFAULT '中文',CHECK(n>=0))",
    );
    assert_eq!(db.info().feature_flags & 32, 32);
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO users(name) VALUES('first') RETURNING id,n,label"
        )
        .rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(3),
            Value::Text("中文".into())
        ]]
    );
    assert!(
        db.execute(
            "INSERT INTO users(name,n) VALUES('second',1),('bad',-1)",
            &[]
        )
        .is_err()
    );
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM users").rows,
        vec![vec![Value::Integer(1)]]
    );
    run(&mut db, "INSERT INTO users(id,name) VALUES(50,'high')");
    run(&mut db, "DELETE FROM users WHERE id=50");
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO users(name) VALUES('next') RETURNING id"
        )
        .rows,
        vec![vec![Value::Integer(51)]]
    );
    run(&mut db, "BEGIN");
    run(&mut db, "INSERT INTO users(name) VALUES('rollback')");
    run(&mut db, "ROLLBACK");
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO users(name) VALUES('after') RETURNING id"
        )
        .rows,
        vec![vec![Value::Integer(52)]]
    );
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO users(name) VALUES('first') ON CONFLICT(name) DO NOTHING"
        )
        .affected_rows,
        0
    );
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO users(name) VALUES('reopened') RETURNING id"
        )
        .rows,
        vec![vec![Value::Integer(54)]]
    );
    assert!(
        db.insert(
            "users",
            &[
                Value::Integer(90),
                Value::Text("typed".into()),
                Value::Integer(1),
                Value::Null
            ]
        )
        .is_err()
    );
    run(
        &mut db,
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL DEFAULT '')",
    );
    run(&mut db, "INSERT INTO settings(key) VALUES('theme')");
    assert_eq!(run(&mut db,"INSERT INTO settings VALUES('theme','dark') ON CONFLICT(key) DO UPDATE SET value=excluded.value RETURNING key,value").rows,vec![vec![Value::Text("theme".into()),Value::Text("dark".into())]]);
    assert!(
        db.execute("UPDATE settings SET value=NULL WHERE key='theme'", &[])
            .is_err()
    );
    assert!(
        db.execute("INSERT INTO __opendb_sql_schema VALUES('bad','bad',0)", &[])
            .is_err()
    );
    db.close().unwrap();
}
#[test]
fn default_values_compound_uniqueness_and_late_conflicts_are_statement_atomic() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE singleton(id INTEGER PRIMARY KEY CHECK(id=1),value TEXT NOT NULL DEFAULT 'default')",
    );
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO singleton DEFAULT VALUES RETURNING id,value"
        )
        .rows,
        vec![vec![Value::Integer(1), Value::Text("default".into())]]
    );
    assert!(
        db.execute("INSERT INTO singleton DEFAULT VALUES", &[])
            .is_err()
    );
    run(
        &mut db,
        "CREATE TABLE pairs(id INTEGER PRIMARY KEY,a TEXT,b INTEGER,UNIQUE(a,b))",
    );
    run(
        &mut db,
        "INSERT INTO pairs VALUES(1,NULL,1),(2,NULL,1),(3,'a',2)",
    );
    run(&mut db, "BEGIN");
    run(&mut db, "UPDATE pairs SET b=b+1 WHERE id=3");
    assert!(
        db.execute("INSERT INTO pairs VALUES(4,'b',4),(5,'a',3)", &[])
            .is_err()
    );
    assert_eq!(
        run(&mut db, "SELECT id,b FROM pairs ORDER BY id").rows,
        vec![
            vec![Value::Integer(1), Value::Integer(1)],
            vec![Value::Integer(2), Value::Integer(1)],
            vec![Value::Integer(3), Value::Integer(3)]
        ]
    );
    run(&mut db, "COMMIT");
    assert_eq!(run(&mut db,"INSERT INTO pairs VALUES(9,'a',3) ON CONFLICT(a,b) DO UPDATE SET b=excluded.b+1 RETURNING id,b").rows,vec![vec![Value::Integer(3),Value::Integer(4)]]);
    db.check().unwrap();
    db.close().unwrap();
}
#[test]
fn foreign_key_cascade_restrict_and_transaction_rollback() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE sites(id INTEGER PRIMARY KEY AUTOINCREMENT,domain TEXT NOT NULL UNIQUE)",
    );
    run(
        &mut db,
        "CREATE TABLE sessions(key TEXT PRIMARY KEY,site_id INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE)",
    );
    run(
        &mut db,
        "CREATE TABLE children(id INTEGER PRIMARY KEY,session_key TEXT REFERENCES sessions(key) ON DELETE CASCADE)",
    );
    run(&mut db, "INSERT INTO sites(domain) VALUES('test')");
    run(&mut db, "INSERT INTO sessions VALUES('s',1)");
    run(&mut db, "INSERT INTO children VALUES(1,'s')");
    assert!(
        db.execute("INSERT INTO sessions VALUES('bad',99)", &[])
            .is_err()
    );
    assert!(db.execute("UPDATE sites SET id=2 WHERE id=1", &[]).is_err());
    run(&mut db, "BEGIN");
    assert_eq!(
        run(&mut db, "DELETE FROM sites WHERE id=1").affected_rows,
        1
    );
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM children").rows,
        vec![vec![Value::Integer(0)]]
    );
    run(&mut db, "ROLLBACK");
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM children").rows,
        vec![vec![Value::Integer(1)]]
    );
    run(
        &mut db,
        "CREATE TABLE restrict_child(id INTEGER PRIMARY KEY,site_id INTEGER REFERENCES sites(id))",
    );
    run(&mut db, "INSERT INTO restrict_child VALUES(1,1)");
    assert!(db.execute("DELETE FROM sites WHERE id=1", &[]).is_err());
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM children").rows,
        vec![vec![Value::Integer(1)]]
    );
    run(&mut db, "DELETE FROM restrict_child");
    run(&mut db, "DELETE FROM sites");
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM sessions").rows,
        vec![vec![Value::Integer(0)]]
    );
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    assert!(
        db.execute("INSERT INTO sessions VALUES('bad',1)", &[])
            .is_err()
    );
    db.close().unwrap();
}
#[test]
fn invalid_definitions_do_not_publish_metadata_and_prepared_writes_cannot_bypass_rules() {
    let f = Fixture::new();
    let mut db = f.db();
    for sql in [
        "CREATE TABLE bad(x INTEGER DEFAULT 'text')",
        "CREATE TABLE bad(x INTEGER CHECK(missing>0))",
        "CREATE TABLE bad(x INTEGER DEFAULT (SELECT 1))",
        "CREATE TABLE bad(x TEXT AUTOINCREMENT)",
    ] {
        assert!(db.execute(sql, &[]).is_err(), "{sql}");
        assert_eq!(db.tables().count(), 0);
        assert_eq!(db.info().feature_flags & 32, 0);
    }
    run(
        &mut db,
        "CREATE TABLE plain(id INTEGER PRIMARY KEY,n INTEGER)",
    );
    let prepared = db.prepare("INSERT INTO plain VALUES(?,?)").unwrap();
    run(
        &mut db,
        "CREATE TABLE guarded(id INTEGER PRIMARY KEY,n INTEGER CHECK(n>0))",
    );
    db.execute_prepared(&prepared, &[Value::Integer(1), Value::Integer(2)])
        .unwrap();
    let statement = db.prepare("INSERT INTO guarded VALUES(?,?)").unwrap();
    assert!(
        db.execute_prepared(&statement, &[Value::Integer(1), Value::Integer(-1)])
            .is_err()
    );
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM guarded").rows,
        vec![vec![Value::Integer(0)]]
    );
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn add_column_relocates_full_pages_rebuilds_keys_and_rolls_back_cleanly() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE events(id INTEGER PRIMARY KEY,name TEXT NOT NULL)",
    );
    let rows = (0..180)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Text(format!("event-{i}-{}", "x".repeat(300))),
            ]
        })
        .collect::<Vec<_>>();
    db.insert_batch("events", &rows).unwrap();
    run(
        &mut db,
        "ALTER TABLE events ADD COLUMN source_id TEXT NOT NULL DEFAULT ''",
    );
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM events WHERE source_id=''").rows,
        vec![vec![Value::Integer(180)]]
    );
    run(&mut db, "BEGIN");
    run(
        &mut db,
        "ALTER TABLE events ADD COLUMN n INTEGER NOT NULL DEFAULT 7",
    );
    run(&mut db, "ROLLBACK");
    assert!(db.execute("SELECT n FROM events", &[]).is_err());
    run(
        &mut db,
        "ALTER TABLE events ADD COLUMN n INTEGER NOT NULL DEFAULT 7",
    );
    assert_eq!(
        run(&mut db, "SELECT id,n FROM events WHERE id=177").rows,
        vec![vec![Value::Integer(177), Value::Integer(7)]]
    );
    assert!(
        db.execute(
            "ALTER TABLE events ADD COLUMN bad INTEGER NOT NULL DEFAULT 'text'",
            &[]
        )
        .is_err()
    );
    assert!(db.execute("SELECT bad FROM events", &[]).is_err());
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    run(&mut db, "INSERT INTO events(id,name) VALUES(200,'new')");
    assert_eq!(
        run(&mut db, "SELECT n,source_id FROM events WHERE id=200").rows,
        vec![vec![Value::Integer(7), Value::Text("".into())]]
    );
    db.refresh_column_snapshot("events").unwrap();
    assert!(
        db.execute(
            "ALTER TABLE events ADD COLUMN unsafe INTEGER DEFAULT 0",
            &[]
        )
        .is_err()
    );
    db.check().unwrap();
    db.close().unwrap();
}
#[test]
fn schema_rules_and_sequence_are_preserved_by_native_backup() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE sites(id INTEGER PRIMARY KEY AUTOINCREMENT,domain TEXT NOT NULL UNIQUE)",
    );
    run(
        &mut db,
        "INSERT INTO sites(id,domain) VALUES(100,'deleted')",
    );
    run(&mut db, "DELETE FROM sites");
    let backup = f.0.join("copy.odb");
    db.backup(&backup).unwrap();
    let mut copy = Database::open(&backup).unwrap();
    assert_eq!(
        run(
            &mut copy,
            "INSERT INTO sites(domain) VALUES('copy') RETURNING id"
        )
        .rows,
        vec![vec![Value::Integer(101)]]
    );
    assert!(
        copy.execute("INSERT INTO sites(domain) VALUES('copy')", &[])
            .is_err()
    );
    assert_eq!(
        run(
            &mut db,
            "INSERT INTO sites(domain) VALUES('source') RETURNING id"
        )
        .rows,
        vec![vec![Value::Integer(101)]]
    );
    copy.close().unwrap();
    db.close().unwrap();
}

#[test]
fn growing_sql_values_relocate_safely_and_invalidate_column_snapshots() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL DEFAULT '')",
    );
    for i in 0..90 {
        db.execute(
            "INSERT INTO settings(key,value) VALUES(?,?)",
            &[Value::Text(format!("key{i}")), Value::Text("x".repeat(80))],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO settings VALUES('key0',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        &[Value::Text("long".repeat(400))],
    )
    .unwrap();
    assert_eq!(
        run(
            &mut db,
            "SELECT length(value) FROM settings WHERE key='key0'"
        )
        .rows,
        vec![vec![Value::Integer(1600)]]
    );
    run(
        &mut db,
        "CREATE TABLE counters(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL)",
    );
    for _ in 0..90 {
        run(&mut db, "INSERT INTO counters(label) VALUES('small')");
    }
    db.refresh_column_snapshot("counters").unwrap();
    db.execute(
        "UPDATE counters SET label=? WHERE id=1",
        &[Value::Text("long".repeat(600))],
    )
    .unwrap();
    assert_eq!(
        run(&mut db, "SELECT length(label) FROM counters WHERE id=1").rows,
        vec![vec![Value::Integer(2400)]]
    );
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM counters").rows,
        vec![vec![Value::Integer(90)]]
    );
    db.check().unwrap();
    db.close().unwrap();
}
#[test]
fn self_reference_cascade_and_cancellation_preserve_atomicity() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE nodes(id INTEGER PRIMARY KEY,parent INTEGER REFERENCES nodes(id) ON DELETE CASCADE)",
    );
    run(&mut db, "INSERT INTO nodes VALUES(1,1),(2,1),(3,2)");
    let token = opendb::CancellationToken::new();
    token.cancel();
    assert!(
        db.execute_relational_with_cancellation(
            "DELETE FROM nodes WHERE id=1",
            &[],
            Default::default(),
            token
        )
        .is_err()
    );
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM nodes").rows,
        vec![vec![Value::Integer(3)]]
    );
    run(&mut db, "DELETE FROM nodes WHERE id=1");
    assert_eq!(
        run(&mut db, "SELECT count(*) FROM nodes").rows,
        vec![vec![Value::Integer(0)]]
    );
    for sql in [
        "CREATE TABLE bad(id INTEGER CHECK(id IN(SELECT id FROM nodes)))",
        "CREATE TABLE bad(id INTEGER CHECK(row_number() OVER()>0))",
    ] {
        assert!(db.execute(sql, &[]).is_err());
    }
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn late_constraint_migration_rolls_back_rows_index_catalog_and_feature() {
    let f = Fixture::new();
    let mut db = f.db();
    run(
        &mut db,
        "CREATE TABLE large_rows(id INTEGER PRIMARY KEY,value TEXT)",
    );
    db.insert_batch(
        "large_rows",
        &[
            vec![Value::Integer(1), Value::Text("small".into())],
            vec![Value::Integer(2), Value::Text("x".repeat(3700))],
        ],
    )
    .unwrap();
    let statement = format!(
        "ALTER TABLE large_rows ADD COLUMN extra TEXT NOT NULL DEFAULT '{}' CHECK(length(value)<1000)",
        "y".repeat(700)
    );
    assert!(db.execute(&statement, &[]).is_err());
    assert_eq!(db.info().feature_flags & 32, 0);
    assert!(db.execute("SELECT extra FROM large_rows", &[]).is_err());
    assert_eq!(
        run(
            &mut db,
            "SELECT id,length(value) FROM large_rows ORDER BY id"
        )
        .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(5)],
            vec![Value::Integer(2), Value::Integer(3700)]
        ]
    );
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.path()).unwrap();
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn checksummed_but_invalid_sql_metadata_is_rejected_on_open() {
    for alteration in ["wrong_default", "missing_definition"] {
        let f = Fixture::new();
        let mut db = f.db();
        run(
            &mut db,
            "CREATE TABLE guarded(id INTEGER PRIMARY KEY,n INTEGER NOT NULL DEFAULT 0 CHECK(n>=0))",
        );
        let table = db
            .tables()
            .find(|t| t.schema.name == "__opendb_sql_schema")
            .unwrap()
            .clone();
        db.close().unwrap();
        let mut storage = opendb_storage::Storage::open(f.path(), 0).unwrap();
        let (id, bytes) = table.heap().scan(&mut storage).unwrap().remove(0);
        if alteration == "missing_definition" {
            table.heap().delete(&mut storage, id).unwrap();
        } else {
            let mut values = opendb_common::decode_record(&bytes).unwrap();
            values[1]=Value::Text("CREATE TABLE guarded(id INTEGER PRIMARY KEY,n INTEGER NOT NULL DEFAULT 'bad' CHECK(n>=0))".into());
            table
                .heap()
                .update(
                    &mut storage,
                    id,
                    &opendb_common::encode_record(&values).unwrap(),
                )
                .unwrap();
        }
        opendb_storage::PageStore::sync(&mut storage).unwrap();
        drop(storage);
        assert!(
            matches!(Database::open(f.path()), Err(opendb::Error::Corrupt(_))),
            "{alteration}"
        );
    }
}
