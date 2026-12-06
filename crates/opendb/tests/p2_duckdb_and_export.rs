use opendb::{Database, ExportDialect, ExportFormat, MigrationOptions, MigrationSource, Value};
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
            std::env::temp_dir().join(format!("opendb-p2-{prefix}-{}-{id}", std::process::id()));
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

fn build_rich_source_db() -> Database {
    let mut src = Database::open_in_memory().expect("open in-memory db");
    src.execute(
        "CREATE TABLE accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            code TEXT NOT NULL UNIQUE,
            balance DOUBLE NOT NULL,
            active BOOLEAN NOT NULL,
            note TEXT,
            raw BLOB
        )",
        &[],
    )
    .unwrap();
    src.execute(
        "CREATE TABLE invoices (
            iid INTEGER PRIMARY KEY AUTOINCREMENT,
            acct_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
            tag TEXT NOT NULL
        )",
        &[],
    )
    .unwrap();

    // Insert id=9 and delete it so autoincrement sequence watermark is 9 (> live max id=2)
    src.execute(
        "INSERT INTO accounts(id, code, balance, active, note, raw) VALUES (9, 'TEMP', 0.0, FALSE, NULL, NULL)",
        &[],
    )
    .unwrap();
    src.execute("DELETE FROM accounts WHERE id = 9", &[])
        .unwrap();

    src.execute(
        "INSERT INTO accounts(id, code, balance, active, note, raw) VALUES (1, 'A-01', 125.5, TRUE, '', X'deadbeef00ff')",
        &[],
    )
    .unwrap();
    src.execute(
        "INSERT INTO accounts(id, code, balance, active, note, raw) VALUES (2, 'A-02', -3.25, FALSE, NULL, X'000102')",
        &[],
    )
    .unwrap();
    src.execute(
        "INSERT INTO invoices(iid, acct_id, tag) VALUES (10, 1, 'initial'), (11, 2, 'followup')",
        &[],
    )
    .unwrap();

    src.execute("CREATE INDEX idx_invoices_acct ON invoices(acct_id)", &[])
        .unwrap();
    src.execute(
        "CREATE VIEW v_active AS SELECT code, balance FROM accounts WHERE active = TRUE ORDER BY code",
        &[],
    )
    .unwrap();
    src
}

fn assert_migrated_rich_db(dst: &mut Database) {
    let acct_rows = dst
        .execute(
            "SELECT id, code, balance, active, note, raw FROM accounts ORDER BY id",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(acct_rows.len(), 2);
    assert_eq!(
        acct_rows[0],
        vec![
            Value::Integer(1),
            Value::Text("A-01".into()),
            Value::Float(125.5),
            Value::Boolean(true),
            Value::Text(String::new()),
            Value::Blob(vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0xff]),
        ]
    );
    assert_eq!(
        acct_rows[1],
        vec![
            Value::Integer(2),
            Value::Text("A-02".into()),
            Value::Float(-3.25),
            Value::Boolean(false),
            Value::Null,
            Value::Blob(vec![0x00, 0x01, 0x02]),
        ]
    );

    let v_rows = dst
        .execute("SELECT code, balance FROM v_active", &[])
        .unwrap()
        .rows;
    assert_eq!(
        v_rows,
        vec![vec![Value::Text("A-01".into()), Value::Float(125.5)]]
    );

    let idx_rows = dst
        .execute(
            "SELECT name FROM opendb_indexes() WHERE name = 'idx_invoices_acct'",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(idx_rows.len(), 1);

    // Sequence watermark preserved above deleted row id=9 -> next id >= 10
    let new_id = dst
        .execute(
            "INSERT INTO accounts(code, balance, active) VALUES ('A-03', 1.0, TRUE) RETURNING id",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(new_id, vec![vec![Value::Integer(10)]]);

    // FK CASCADE works
    dst.execute("DELETE FROM accounts WHERE id = 1", &[])
        .unwrap();
    let inv_cnt = dst
        .execute("SELECT COUNT(*) FROM invoices", &[])
        .unwrap()
        .rows;
    assert_eq!(inv_cnt, vec![vec![Value::Integer(1)]]);
}

#[test]
fn export_database_parquet_and_csv_roundtrip_with_verify_and_compact() {
    let dir = TempDir::new("export-dir");
    let mut src = build_rich_source_db();

    let pq_dir = dir.path.join("duck_parquet");
    let csv_dir = dir.path.join("duck_csv");

    // Test SQL hook: EXPORT DATABASE '<dir>' (FORMAT PARQUET)
    let sql_res = src
        .execute(
            &format!("EXPORT DATABASE '{}' (FORMAT PARQUET)", pq_dir.display()),
            &[],
        )
        .expect("EXPORT DATABASE PARQUET");
    assert_eq!(sql_res.rows.len(), 2);
    assert!(pq_dir.join("schema.sql").is_file());
    assert!(pq_dir.join("load.sql").is_file());
    assert!(pq_dir.join("accounts.parquet").is_file());
    assert!(pq_dir.join("invoices.parquet").is_file());

    // Test CSV directory export via SQL hook as well
    let csv_res = src
        .execute(
            &format!("EXPORT DATABASE '{}' (FORMAT CSV)", csv_dir.display()),
            &[],
        )
        .expect("EXPORT DATABASE CSV");
    assert_eq!(csv_res.rows.len(), 2);
    assert!(csv_dir.join("accounts.csv").is_file());

    // Dry-run assessment on exported DuckDB directory
    let dry = Database::assess_source(
        pq_dir.to_str().unwrap(),
        MigrationSource::Auto,
        &MigrationOptions::default(),
    )
    .expect("assess exported duckdb dir");
    assert!(dry.dry_run);
    assert_eq!(dry.total_rows(), 4);
    assert!(dry.indexes.contains(&"idx_invoices_acct".to_string()));
    assert!(dry.views.contains(&"v_active".to_string()));

    // Roundtrip Parquet export into fresh file-backed DB with verify + compact_analytics
    let pq_odb = dir.path.join("from_pq.odb");
    let mut dst_pq = Database::create(&pq_odb).unwrap();
    let opts = MigrationOptions::default()
        .verify(true)
        .compact_analytics(true);
    let rep_pq = dst_pq
        .migrate_source(pq_dir.to_str().unwrap(), MigrationSource::Auto, &opts)
        .expect("migrate parquet export dir");
    assert_eq!(rep_pq.total_rows(), 4);
    assert_eq!(rep_pq.verified.len(), 2);
    assert!(rep_pq.verified.iter().all(|v| v.matched));
    assert!(
        !rep_pq.warnings.iter().any(|w| w.object_type == "analytics"),
        "unexpected compaction warning: {:?}",
        rep_pq.warnings
    );
    assert_migrated_rich_db(&mut dst_pq);
    dst_pq.close().unwrap();

    // Roundtrip CSV export into fresh file-backed DB (testing empty string "" vs \N NULL + hex blobs)
    let csv_odb = dir.path.join("from_csv.odb");
    let mut dst_csv = Database::create(&csv_odb).unwrap();
    let rep_csv = dst_csv
        .migrate_source(
            csv_dir.to_str().unwrap(),
            MigrationSource::Duckdb,
            &MigrationOptions::default().verify(true),
        )
        .expect("migrate csv export dir");
    assert_eq!(rep_csv.total_rows(), 4);
    assert_eq!(rep_csv.verified.len(), 2);
    assert!(rep_csv.verified.iter().all(|v| v.matched));
    assert_migrated_rich_db(&mut dst_csv);
    dst_csv.close().unwrap();
}

#[test]
fn duckdb_rich_types_macros_and_dry_run() {
    let dir = TempDir::new("duck-rich");
    let schema_sql = r#"
CREATE SEQUENCE orders_oid_seq START WITH 50;
CREATE MACRO calc_tax(x) AS x * 1.1;
-- child listed before parent intentionally
CREATE TABLE orders (
    oid UBIGINT PRIMARY KEY DEFAULT nextval('orders_oid_seq'),
    cust_id HUGEINT NOT NULL REFERENCES customers(cid) ON DELETE CASCADE,
    memo VARCHAR
);
CREATE TABLE customers (
    cid HUGEINT PRIMARY KEY,
    uid UUID NOT NULL,
    spent DECIMAL(12,2) NOT NULL,
    joined_at TIMESTAMPTZ,
    raw BLOB
);
CREATE INDEX idx_orders_cust ON orders(cust_id);
CREATE VIEW v_orders AS SELECT oid, cust_id FROM orders WHERE oid >= 10;
"#;
    // Notice reordered columns inside COPY ... (col1, col2, ...) FROM ...
    let load_sql = "\
COPY orders (memo, cust_id, oid) FROM 'orders.csv' (FORMAT CSV, HEADER true, NULL '\\N');
COPY customers (uid, spent, cid, raw, joined_at) FROM 'customers.csv' (FORMAT CSV, HEADER true, NULL '\\N');
";
    let orders_csv = "memo,cust_id,oid\nfirst,101,10\n\\N,101,11\n";
    let customers_csv = "uid,spent,cid,raw,joined_at\n550e8400-e29b-41d4-a716-446655440000,199.95,101,\\xdeadbeef,2026-01-15T12:30:00Z\n";

    fs::write(dir.path.join("schema.sql"), schema_sql).unwrap();
    fs::write(dir.path.join("load.sql"), load_sql).unwrap();
    fs::write(dir.path.join("orders.csv"), orders_csv).unwrap();
    fs::write(dir.path.join("customers.csv"), customers_csv).unwrap();

    let dry = Database::assess_source(
        dir.path.to_str().unwrap(),
        MigrationSource::Auto,
        &MigrationOptions::default(),
    )
    .expect("dry run");
    assert_eq!(dry.total_rows(), 3);
    assert!(dry.warnings.iter().any(|w| w.object_type == "macro"));

    let mut dst = Database::open_in_memory().unwrap();
    let rep = dst
        .migrate_source(
            dir.path.to_str().unwrap(),
            MigrationSource::Auto,
            &MigrationOptions::default().verify(true),
        )
        .expect("migrate duck rich types");
    assert_eq!(rep.total_rows(), 3);
    assert!(rep.verified.iter().all(|v| v.matched));
    assert!(rep.warnings.iter().any(|w| w.object_type == "macro"));

    let crows = dst
        .execute("SELECT cid, uid, spent, joined_at, raw FROM customers", &[])
        .unwrap()
        .rows;
    assert_eq!(
        crows,
        vec![vec![
            Value::Integer(101),
            Value::Text("550e8400-e29b-41d4-a716-446655440000".into()),
            Value::Float(199.95),
            Value::Text("2026-01-15T12:30:00Z".into()),
            Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
        ]]
    );

    // Sequence nextval watermark starts at 50 (START WITH 50 -> watermark 49 -> next = 50)
    let next_oid = dst
        .execute(
            "INSERT INTO orders(cust_id, memo) VALUES (101, 'next') RETURNING oid",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(next_oid, vec![vec![Value::Integer(50)]]);
}

#[test]
fn parquet_glob_and_directory_bulk_import() {
    let dir = TempDir::new("pq-bulk");
    let multi_dir = dir.path.join("multi");
    let shard_dir = dir.path.join("shards");
    fs::create_dir_all(&multi_dir).unwrap();
    fs::create_dir_all(&shard_dir).unwrap();

    // Generate genuine Parquet files via OpenDB COPY ... TO ...
    let mut gen_db = Database::open_in_memory().unwrap();
    gen_db
        .execute("CREATE TABLE users (id INTEGER, name TEXT)", &[])
        .unwrap();
    gen_db
        .execute("INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob')", &[])
        .unwrap();
    gen_db
        .execute("CREATE TABLE orders (oid INTEGER, total DOUBLE)", &[])
        .unwrap();
    gen_db
        .execute("INSERT INTO orders VALUES (10, 42.5)", &[])
        .unwrap();
    gen_db
        .execute(
            &format!(
                "COPY users TO '{}' (FORMAT PARQUET)",
                multi_dir.join("users.parquet").display()
            ),
            &[],
        )
        .unwrap();
    gen_db
        .execute(
            &format!(
                "COPY orders TO '{}' (FORMAT PARQUET)",
                multi_dir.join("orders.parquet").display()
            ),
            &[],
        )
        .unwrap();

    gen_db
        .execute("CREATE TABLE shard1 (id INTEGER, msg TEXT)", &[])
        .unwrap();
    gen_db
        .execute("INSERT INTO shard1 VALUES (1, 's1')", &[])
        .unwrap();
    gen_db
        .execute("CREATE TABLE shard2 (id BIGINT, msg TEXT)", &[])
        .unwrap();
    gen_db
        .execute("INSERT INTO shard2 VALUES (2, 's2'), (3, 's3')", &[])
        .unwrap();
    gen_db
        .execute(
            &format!(
                "COPY shard1 TO '{}' (FORMAT PARQUET)",
                shard_dir.join("events_01.parquet").display()
            ),
            &[],
        )
        .unwrap();
    gen_db
        .execute(
            &format!(
                "COPY shard2 TO '{}' (FORMAT PARQUET)",
                shard_dir.join("events_02.parquet").display()
            ),
            &[],
        )
        .unwrap();

    // Case A: directory auto-detect imports each parquet file by stem
    let mut dst_all = Database::open_in_memory().unwrap();
    let rep_all = dst_all
        .migrate_source(
            multi_dir.to_str().unwrap(),
            MigrationSource::Auto,
            &MigrationOptions::default().verify(true),
        )
        .expect("migrate parquet directory");
    assert_eq!(rep_all.tables.len(), 2);
    assert_eq!(rep_all.total_rows(), 3);
    assert!(rep_all.verified.iter().all(|v| v.matched));

    // Case B: directory with --tables users imports ONLY users.parquet (does not merge orders.parquet!)
    let mut dst_one = Database::open_in_memory().unwrap();
    let rep_one = dst_one
        .migrate_source(
            multi_dir.to_str().unwrap(),
            MigrationSource::Parquet,
            &MigrationOptions::default().tables(vec!["users".into()]),
        )
        .expect("migrate single table from parquet dir");
    assert_eq!(rep_one.tables, vec![("users".to_string(), 2)]);
    assert_eq!(
        dst_one
            .execute("SELECT COUNT(*) FROM users", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(2)]]
    );

    // Case C: glob shards unified into --tables events + verify + compact_analytics
    let glob_pat = shard_dir.join("events_*.parquet");
    let mut dst_shards = Database::create(dir.path.join("shards.odb")).unwrap();
    let rep_shards = dst_shards
        .migrate_source(
            glob_pat.to_str().unwrap(),
            MigrationSource::Auto,
            &MigrationOptions::default()
                .tables(vec!["events".into()])
                .verify(true)
                .compact_analytics(true),
        )
        .expect("migrate parquet glob shards");
    assert_eq!(rep_shards.tables, vec![("events".to_string(), 3)]);
    assert_eq!(rep_shards.verified.len(), 1);
    assert!(rep_shards.verified[0].matched);
    assert_eq!(
        dst_shards
            .execute("SELECT id, msg FROM events ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("s1".into())],
            vec![Value::Integer(2), Value::Text("s2".into())],
            vec![Value::Integer(3), Value::Text("s3".into())],
        ]
    );
    dst_shards.close().unwrap();
}

#[test]
fn export_sql_mysql_and_postgres_lossless_roundtrip() {
    let dir = TempDir::new("export-sql");
    let mut src = build_rich_source_db();

    let mysql_sql = dir.path.join("dump_mysql.sql");
    let pg_sql = dir.path.join("dump_pg.sql");

    let my_rep = src.export_sql(&mysql_sql, ExportDialect::Mysql).unwrap();
    assert_eq!(my_rep.format, "sql:mysql");
    assert_eq!(my_rep.total_rows(), 4);

    let pg_rep = src.export_sql(&pg_sql, ExportDialect::Postgres).unwrap();
    assert_eq!(pg_rep.format, "sql:postgres");
    assert_eq!(pg_rep.total_rows(), 4);

    // Re-import MySQL dump and check full lossless fidelity
    let mut dst_my = Database::open_in_memory().unwrap();
    let imp_my = dst_my
        .migrate_source(
            mysql_sql.to_str().unwrap(),
            MigrationSource::Auto,
            &MigrationOptions::default().verify(true),
        )
        .expect("re-import mysql dump");
    assert_eq!(imp_my.total_rows(), 4);
    assert!(imp_my.verified.iter().all(|v| v.matched));
    assert_migrated_rich_db(&mut dst_my);

    // Re-import PostgreSQL dump and check full lossless fidelity
    let mut dst_pg = Database::open_in_memory().unwrap();
    let imp_pg = dst_pg
        .migrate_source(
            pg_sql.to_str().unwrap(),
            MigrationSource::Auto,
            &MigrationOptions::default().verify(true),
        )
        .expect("re-import postgres dump");
    assert_eq!(imp_pg.total_rows(), 4);
    assert!(imp_pg.verified.iter().all(|v| v.matched));
    assert_migrated_rich_db(&mut dst_pg);

    // Sanity check unsupported ExportFormat::Sql on export_database_dir
    let err = src
        .export_database_dir(dir.path.join("bad"), ExportFormat::Sql)
        .unwrap_err();
    assert!(err.to_string().contains("Parquet or ExportFormat::Csv"));
}
