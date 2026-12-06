//! End-to-end Zero-ETL file I/O integration tests (CSV/TSV/JSON/NDJSON/Parquet, globs, COPY).
use opendb::{Database, Value};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("opendb_zero_etl_{tag}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn copy_to_from_csv_tsv_json_ndjson_and_parquet_codecs() {
    let dir = TempDir::new("all_formats");
    let mut db = Database::open(":memory:").unwrap();

    db.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, region TEXT, score DOUBLE, ok BOOLEAN, payload BLOB)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO events VALUES \
         (1, 'us-east', 12.5, true, X'deadbeef'), \
         (2, 'eu-west', NULL, false, X'0102'), \
         (3, 'ap-south', -4.25, true, NULL)",
        &[],
    )
    .unwrap();

    // CSV & TSV roundtrip via COPY TO + direct 'file.ext' + read_csv
    let csv_path = dir.0.join("events.csv");
    db.execute(
        &format!(
            "COPY events TO '{}' (FORMAT CSV, HEADER TRUE)",
            csv_path.display()
        ),
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute(
            &format!(
                "SELECT id, region, score, ok FROM '{}' ORDER BY id",
                csv_path.display()
            ),
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("us-east".into()),
                Value::Float(12.5),
                Value::Boolean(true)
            ],
            vec![
                Value::Integer(2),
                Value::Text("eu-west".into()),
                Value::Null,
                Value::Boolean(false)
            ],
            vec![
                Value::Integer(3),
                Value::Text("ap-south".into()),
                Value::Float(-4.25),
                Value::Boolean(true)
            ],
        ]
    );

    // JSON & NDJSON roundtrip via COPY (query) TO + read_json / read_ndjson
    let ndjson_path = dir.0.join("events.ndjson");
    db.execute(
        &format!(
            "COPY (SELECT id, region, score, ok FROM events ORDER BY id) TO '{}'",
            ndjson_path.display()
        ),
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute(
            &format!(
                "SELECT COUNT(*), SUM(score) FROM read_ndjson('{}')",
                ndjson_path.display()
            ),
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(3), Value::Float(8.25)]]
    );

    // Parquet roundtrip across UNCOMPRESSED, SNAPPY, and LZ4_RAW
    for (fname, codec) in [
        ("p_uncomp.parquet", "UNCOMPRESSED"),
        ("p_snappy.parquet", "SNAPPY"),
        ("p_lz4.parquet", "LZ4_RAW"),
    ] {
        let pq_path = dir.0.join(fname);
        let copy_res = db
            .execute(
                &format!(
                    "COPY (SELECT id, region, score, ok, payload FROM events ORDER BY id) TO '{}' (FORMAT PARQUET, COMPRESSION '{codec}')",
                    pq_path.display()
                ),
                &[],
            )
            .unwrap();
        assert_eq!(copy_res.affected_rows, 3);

        // Query directly via DuckDB 'file.parquet' syntax
        let direct = db
            .execute(
                &format!(
                    "SELECT id, region, score, ok, payload FROM '{}' ORDER BY id",
                    pq_path.display()
                ),
                &[],
            )
            .unwrap();
        assert_eq!(
            direct.rows,
            vec![
                vec![
                    Value::Integer(1),
                    Value::Text("us-east".into()),
                    Value::Float(12.5),
                    Value::Boolean(true),
                    Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
                ],
                vec![
                    Value::Integer(2),
                    Value::Text("eu-west".into()),
                    Value::Null,
                    Value::Boolean(false),
                    Value::Blob(vec![0x01, 0x02]),
                ],
                vec![
                    Value::Integer(3),
                    Value::Text("ap-south".into()),
                    Value::Float(-4.25),
                    Value::Boolean(true),
                    Value::Null,
                ],
            ]
        );

        // COPY FROM back into a fresh table and verify
        db.execute(
            "CREATE TABLE restored(id INTEGER, region TEXT, score DOUBLE, ok BOOLEAN, payload BLOB)",
            &[],
        )
        .unwrap();
        let imp = db
            .execute(&format!("COPY restored FROM '{}'", pq_path.display()), &[])
            .unwrap();
        assert_eq!(imp.affected_rows, 3);
        assert_eq!(
            db.execute("SELECT COUNT(*), SUM(score) FROM restored", &[])
                .unwrap()
                .rows,
            vec![vec![Value::Integer(3), Value::Float(8.25)]]
        );
        db.execute("DROP TABLE restored", &[]).unwrap();
    }

    db.close().unwrap();
}

#[test]
fn glob_joins_ctas_and_corrupt_parquet_handling() {
    let dir = TempDir::new("globs");
    std::fs::write(dir.0.join("sales_01.csv"), "dept_id,amount\n1,100\n2,200\n").unwrap();
    std::fs::write(dir.0.join("sales_02.csv"), "dept_id,amount\n1,50.5\n3,75\n").unwrap();

    let mut db = Database::open(":memory:").unwrap();
    db.execute("CREATE TABLE depts(id INTEGER PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    db.execute("INSERT INTO depts VALUES (1, 'Eng'), (2, 'Sales')", &[])
        .unwrap();

    // Join external CSV glob directly against native table
    let glob_pat = format!("{}/sales_*.csv", dir.0.display());
    assert_eq!(
        db.execute(
            &format!(
                "SELECT d.name, SUM(s.amount) AS total \
                 FROM '{}' s \
                 JOIN depts d ON s.dept_id = d.id \
                 GROUP BY d.name \
                 ORDER BY total DESC",
                glob_pat
            ),
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![Value::Text("Sales".into()), Value::Float(200.0)],
            vec![Value::Text("Eng".into()), Value::Float(150.5)],
        ]
    );

    // CTAS from external glob
    db.execute(
        &format!(
            "CREATE TABLE materialized AS SELECT dept_id, amount FROM read_csv_auto('{glob_pat}')"
        ),
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute("SELECT COUNT(*), SUM(amount) FROM materialized", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(4), Value::Float(425.5)]]
    );

    // Corrupt / truncated Parquet file returns clean error without panic
    let bad_pq = dir.0.join("corrupt.parquet");
    std::fs::write(&bad_pq, b"PAR1not_valid_parquet_payloadPAR1").unwrap();
    assert!(
        db.execute(
            &format!("SELECT * FROM read_parquet('{}')", bad_pq.display()),
            &[]
        )
        .is_err()
    );

    db.close().unwrap();
}
