use opendb::{Database, Error, OpenOptions, Value};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "opendb-phase4-{prefix}-{}-{id}",
            std::process::id()
        ));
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

struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() % (bound as u64)) as usize
    }
}

fn minimal_sqlite_bytes() -> Vec<u8> {
    // Valid 1-table, 2-page SQLite3 database (page_size = 512).
    // Page 1: sqlite_schema with ("table", "items", "items", 2, "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT)")
    // Page 2: items leaf table with rowid=1, v="ok"
    let ps = 512usize;
    let mut img = vec![0u8; ps * 2];

    // SQLite header (100 bytes at offset 0 of page 1)
    img[0..16].copy_from_slice(b"SQLite format 3\0");
    img[16..18].copy_from_slice(&(ps as u16).to_be_bytes());
    img[18] = 1;
    img[19] = 1;
    img[20] = 0; // reserved = 0
    img[21] = 64;
    img[22] = 32;
    img[23] = 32;
    img[28..32].copy_from_slice(&2u32.to_be_bytes()); // page count
    img[44..48].copy_from_slice(&4u32.to_be_bytes()); // schema format
    img[56..60].copy_from_slice(&1u32.to_be_bytes()); // UTF-8 encoding

    // Helper to encode SQLite serial header + text
    fn sqlite_schema_record() -> Vec<u8> {
        let create = b"CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT)";
        let tbl = b"items";
        let typ = b"table";
        // Serial types: text N = 2*N + 13; int1 = 1
        // Header size < 127: 1 + 5 serials
        // type ("table", len 5 -> 23), name (len 5 -> 23), tbl_name (len 5 -> 23), rootpage (2 -> serial 1), sql (len 50 -> 113)
        let mut rec = vec![6u8, 23, 23, 23, 1, 113];
        rec.extend_from_slice(typ);
        rec.extend_from_slice(tbl);
        rec.extend_from_slice(tbl);
        rec.push(2u8); // rootpage = 2
        rec.extend_from_slice(create);
        rec
    }

    let srec = sqlite_schema_record();
    let scell_off = ps - (2 + srec.len());
    img[scell_off] = srec.len() as u8;
    img[scell_off + 1] = 1; // rowid = 1
    img[scell_off + 2..scell_off + 2 + srec.len()].copy_from_slice(&srec);

    // Page 1 B-tree leaf header starts at offset 100
    img[100] = 0x0d; // leaf table
    img[103..105].copy_from_slice(&1u16.to_be_bytes()); // 1 cell
    img[105..107].copy_from_slice(&(scell_off as u16).to_be_bytes());
    img[108..110].copy_from_slice(&(scell_off as u16).to_be_bytes());

    // Page 2 leaf header at offset ps
    let rec2 = vec![3u8, 0u8, 17u8, b'o', b'k']; // NULL (rowid alias), TEXT len 2 (serial 17)
    let p2_cell_off = ps - (2 + rec2.len());
    img[ps + p2_cell_off] = rec2.len() as u8;
    img[ps + p2_cell_off + 1] = 1; // rowid = 1
    img[ps + p2_cell_off + 2..ps + p2_cell_off + 2 + rec2.len()].copy_from_slice(&rec2);

    img[ps] = 0x0d;
    img[ps + 3..ps + 5].copy_from_slice(&1u16.to_be_bytes());
    img[ps + 5..ps + 7].copy_from_slice(&(p2_cell_off as u16).to_be_bytes());
    img[ps + 8..ps + 10].copy_from_slice(&(p2_cell_off as u16).to_be_bytes());

    img
}

#[test]
fn encrypted_wal_truncation_and_tamper_recovery() {
    let dir = TempDir::new("enc-wal-fuzz");
    let src_path = dir.path.join("src.odb");
    let src_wal = dir.path.join("src.odb-wal");
    let opts = OpenOptions::new().passphrase("wal-hardening-secret");

    let mut db = Database::create_with_options(&src_path, opts.clone()).unwrap();
    db.execute(
        "CREATE TABLE kv(id INTEGER PRIMARY KEY, pad TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    db.checkpoint().unwrap();
    let pad = "Z".repeat(256);
    for batch in 0..10i64 {
        db.begin().unwrap();
        for offset in 0..4i64 {
            let id = batch * 4 + offset;
            db.execute(
                "INSERT INTO kv VALUES (?, ?)",
                &[Value::Integer(id), Value::Text(pad.clone())],
            )
            .unwrap();
        }
        db.commit().unwrap();
    }

    // Read main and uncheckpointed encrypted ODBWAL02 while committed WAL is still active.
    let main_bytes = fs::read(&src_path).unwrap();
    let wal_bytes = fs::read(&src_wal).unwrap();
    assert!(wal_bytes.starts_with(b"ODBWAL02"));
    assert!(wal_bytes.len() > 8192);
    db.close().unwrap();

    // Verify truncation across multiple offsets cleanly recovers exact transaction boundaries.
    let points = [
        wal_bytes.len(),
        wal_bytes.len() - 1,
        wal_bytes.len() - 64,
        wal_bytes.len() * 3 / 4,
        wal_bytes.len() / 2,
        wal_bytes.len() / 3,
        4096,
        128,
        12,
        0,
    ];
    for (idx, &cut) in points.iter().enumerate() {
        let p = dir.path.join(format!("trunc_{idx}.odb"));
        let w = dir.path.join(format!("trunc_{idx}.odb-wal"));
        fs::write(&p, &main_bytes).unwrap();
        fs::write(&w, &wal_bytes[..cut]).unwrap();

        let mut recovered = Database::open_with_options(&p, opts.clone()).unwrap();
        let checked = recovered.check().unwrap();
        assert!(checked >= 1);
        let res = recovered
            .execute("SELECT COUNT(*), COALESCE(SUM(id), 0) FROM kv", &[])
            .unwrap();
        let Value::Integer(cnt) = res.rows[0][0] else {
            panic!("expected count");
        };
        let Value::Integer(sum) = res.rows[0][1] else {
            panic!("expected sum");
        };
        assert_eq!(cnt % 4, 0, "partial transaction observed at cut {cut}");
        assert!(cnt <= 40);
        let expected_sum = cnt * (cnt - 1) / 2;
        assert_eq!(sum, expected_sum, "sum mismatch at cut {cut}");
        recovered.close().unwrap();
    }

    // Tampering with encrypted WAL frame payload or header must fail closed with Corrupt.
    for tamper_pos in [100usize, wal_bytes.len() / 2] {
        let mut corrupt_wal = wal_bytes.clone();
        corrupt_wal[tamper_pos] ^= 0xa5;
        let p = dir.path.join(format!("tamper_{tamper_pos}.odb"));
        let w = dir.path.join(format!("tamper_{tamper_pos}.odb-wal"));
        fs::write(&p, &main_bytes).unwrap();
        fs::write(&w, &corrupt_wal).unwrap();
        let err = Database::open_with_options(&p, opts.clone())
            .err()
            .expect("corrupt encrypted WAL must fail closed");
        assert!(
            matches!(err, Error::Corrupt(_)),
            "unexpected error for WAL tamper at {tamper_pos}: {err:?}"
        );
    }
}

#[test]
fn encrypted_large_transaction_over_5000_pages_recovers() {
    let dir = TempDir::new("enc-large-tx");
    let db_path = dir.path.join("big.odb");
    let opts = OpenOptions::new().passphrase("stream-enc-secret");

    let mut db = Database::create_with_options(&db_path, opts.clone()).unwrap();
    db.execute(
        "CREATE TABLE big(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)",
        &[],
    )
    .unwrap();

    // 5,000 rows * ~2,200 bytes -> >5,000 pages in one transaction (hits streaming WAL + AEAD)
    let text = "X".repeat(2200);
    db.begin().unwrap();
    for id in 0..5000i64 {
        db.execute(
            "INSERT INTO big VALUES (?, ?)",
            &[Value::Integer(id), Value::Text(text.clone())],
        )
        .unwrap();
    }
    db.commit().unwrap();
    let wal_len = fs::metadata(dir.path.join("big.odb-wal"))
        .map(|m| m.len())
        .unwrap_or(0);
    assert!(
        wal_len > 16 * 1024 * 1024,
        "expected >16 MiB WAL, got {wal_len}"
    );
    drop(db);

    assert!(Database::open(&db_path).is_err());
    let mut reopened = Database::open_with_options(&db_path, opts).unwrap();
    assert!(reopened.check().unwrap() >= 5000);
    let res = reopened
        .execute("SELECT COUNT(*), SUM(id) FROM big", &[])
        .unwrap();
    assert_eq!(res.rows[0][0], Value::Integer(5000));
    assert_eq!(res.rows[0][1], Value::Integer(4999 * 5000 / 2));
    reopened.close().unwrap();
}

#[test]
fn sqlite_reader_adversarial_fuzz_never_panics() {
    let dir = TempDir::new("sqlite-fuzz");
    let valid = minimal_sqlite_bytes();

    // Sanity check our crafted minimal valid SQLite image first.
    let valid_path = dir.path.join("valid.sqlite");
    fs::write(&valid_path, &valid).unwrap();
    let mut mem = Database::open_in_memory().unwrap();
    let r = mem
        .execute(
            &format!(
                "SELECT * FROM read_sqlite('{}', 'items')",
                valid_path.display()
            ),
            &[],
        )
        .unwrap();
    assert_eq!(
        r.rows,
        vec![vec![Value::Integer(1), Value::Text("ok".into())]]
    );

    // Crafted malicious structural inputs
    let mut cases: Vec<Vec<u8>> = vec![
        vec![],
        vec![0u8; 50],
        b"Not a SQLite format\0".to_vec(),
        {
            let mut v = valid.clone();
            v[16..18].copy_from_slice(&0u16.to_be_bytes());
            v
        },
        {
            let mut v = valid.clone();
            v[16..18].copy_from_slice(&513u16.to_be_bytes());
            v
        },
        {
            // Self-loop interior B-tree page at page 2 (0x05) pointing back to page 2
            let mut v = valid.clone();
            v[512] = 0x05;
            v[512 + 3..512 + 5].copy_from_slice(&1u16.to_be_bytes());
            v[512 + 8..512 + 12].copy_from_slice(&2u32.to_be_bytes()); // rightmost = 2
            v[512 + 12..512 + 14].copy_from_slice(&60u16.to_be_bytes());
            v[512 + 60..512 + 64].copy_from_slice(&2u32.to_be_bytes()); // left child = 2
            v[512 + 64] = 1;
            v
        },
        {
            // Corrupt varint / out-of-bounds cell pointer on leaf page 2
            let mut v = valid.clone();
            v[512 + 5..512 + 7].copy_from_slice(&999u16.to_be_bytes());
            v
        },
        {
            // Invalid UTF-8 inside text cell
            let mut v = valid.clone();
            let len = v.len();
            v[len - 2] = 0xff;
            v[len - 1] = 0xfe;
            v
        },
    ];

    // 140 deterministic PRNG byte mutations of valid image
    let mut rng = XorShift64(0x2026_1206_CAFE_BABE);
    for _ in 0..140 {
        let mut mutated = valid.clone();
        let n_flips = 1 + rng.next_usize(6);
        for _ in 0..n_flips {
            let pos = rng.next_usize(mutated.len());
            mutated[pos] ^= (rng.next_u64() & 0xff).max(1) as u8;
        }
        if rng.next_usize(5) == 0 {
            let trunc = rng.next_usize(mutated.len());
            mutated.truncate(trunc);
        }
        cases.push(mutated);
    }

    for (i, payload) in cases.iter().enumerate() {
        let bad_sqlite = dir.path.join(format!("fuzz_{i}.sqlite"));
        fs::write(&bad_sqlite, payload).unwrap();
        let mut dst = Database::open_in_memory().unwrap();
        let _ = dst.migrate_sqlite(&bad_sqlite);
        let _ = mem.execute(
            &format!(
                "SELECT * FROM read_sqlite('{}', 'items')",
                bad_sqlite.display()
            ),
            &[],
        );
    }
    mem.close().unwrap();
}

#[test]
fn zero_etl_parquet_csv_json_adversarial_never_panics() {
    let dir = TempDir::new("zero-etl-fuzz");
    let mut db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE src(id BIGINT, name TEXT, flag BOOLEAN, amt DOUBLE)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO src VALUES (1, 'alpha', true, 1.25), (2, 'beta', false, -2.5)",
        &[],
    )
    .unwrap();

    for codec in ["uncompressed", "snappy", "lz4_raw"] {
        let pq_path = dir.path.join(format!("valid_{codec}.parquet"));
        db.execute(
            &format!(
                "COPY src TO '{}' (FORMAT parquet, COMPRESSION '{codec}')",
                pq_path.display()
            ),
            &[],
        )
        .unwrap();
        let bytes = fs::read(&pq_path).unwrap();
        assert!(bytes.len() > 24);

        let mut rng = XorShift64(0xDEAD_BEEF_1234_5678 ^ (codec.len() as u64));
        for round in 0..25 {
            let mut bad = bytes.clone();
            match round {
                0 => bad.truncate(3),
                1 => bad[0] ^= 0xff,
                2 => {
                    let n = bad.len();
                    bad[n - 8] ^= 0x7f;
                }
                _ => {
                    let fl = 1 + rng.next_usize(4);
                    for _ in 0..fl {
                        let p = rng.next_usize(bad.len());
                        bad[p] ^= 0x55;
                    }
                    if round % 5 == 0 {
                        bad.truncate(rng.next_usize(bad.len()));
                    }
                }
            }
            let bad_pq = dir.path.join(format!("bad_{codec}_{round}.parquet"));
            fs::write(&bad_pq, &bad).unwrap();
            let _ = db.execute(
                &format!("SELECT * FROM read_parquet('{}')", bad_pq.display()),
                &[],
            );
        }
    }

    // Malformed CSV / JSON
    let bad_csv = dir.path.join("bad.csv");
    fs::write(&bad_csv, b"a,b\n\"unclosed,2\n\xff\xfe,3\n").unwrap();
    assert!(
        db.execute(
            &format!(
                "SELECT * FROM read_csv('{}', header := true)",
                bad_csv.display()
            ),
            &[],
        )
        .is_err()
    );

    let bad_json = dir.path.join("bad.json");
    fs::write(&bad_json, b"{\"a\": [1, 2, ").unwrap();
    assert!(
        db.execute(
            &format!("SELECT * FROM read_json('{}')", bad_json.display()),
            &[],
        )
        .is_err()
    );
    db.close().unwrap();
}

#[test]
fn fts_savepoints_rollback_drop_copy_and_edge_cases() {
    let dir = TempDir::new("fts-edge");
    let db_path = dir.path.join("fts.odb");
    let csv_path = dir.path.join("batch.csv");
    fs::write(
        &csv_path,
        "id,title,body\n100,Parquet Notes,columnar parquet compressed scan\n101,Redis Cache,memory store\n",
    )
    .unwrap();

    let mut db = Database::create(&db_path).unwrap();
    db.execute(
        "CREATE TABLE docs(id BIGINT PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'Vector Engine', 'columnar storage'), (2, 'Cooking', 'basil pesto')",
        &[],
    )
    .unwrap();
    db.execute("CALL create_fts_index('docs', 'id', 'title', 'body')", &[])
        .unwrap();

    // Transaction savepoint + full rollback keeps FTS strictly synchronized.
    db.begin().unwrap();
    db.execute(
        "INSERT INTO docs VALUES (10, 'Engine Part', 'columnar kernel')",
        &[],
    )
    .unwrap();
    db.savepoint("sp1").unwrap();
    db.execute(
        "INSERT INTO docs VALUES (11, 'Rollback Doc', 'columnar temporary')",
        &[],
    )
    .unwrap();
    db.rollback_to_savepoint("sp1").unwrap();
    assert_eq!(
        db.execute(
            "SELECT doc_id FROM fts_search('docs', 'columnar', conjunctive = true) ORDER BY doc_id",
            &[],
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1)], vec![Value::Integer(10)]]
    );
    db.rollback().unwrap();
    assert_eq!(
        db.execute(
            "SELECT doc_id FROM fts_search('docs', 'columnar', k1 = 1.5, b = 0.5) ORDER BY doc_id",
            &[],
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1)]]
    );

    // COPY FROM CSV refreshes FTS automatically.
    db.execute(
        &format!("COPY docs FROM '{}' (HEADER true)", csv_path.display()),
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute(
            "SELECT doc_id FROM fts_search('docs', 'columnar parquet', conjunctive := true)",
            &[],
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(100)]]
    );

    // Edge cases: empty / stopword-only / punctuation queries and invalid tuning bounds.
    for q in ["", "the and of", "... --- !!!"] {
        assert!(
            db.execute(
                &format!("SELECT doc_id FROM fts_search('docs', '{q}')"),
                &[]
            )
            .unwrap()
            .rows
            .is_empty()
        );
    }
    assert!(
        db.execute(
            "SELECT doc_id FROM fts_search('docs', 'columnar', k1 := -0.5)",
            &[],
        )
        .is_err()
    );
    assert!(
        db.execute(
            "SELECT doc_id FROM fts_search('docs', 'columnar', b := 1.5)",
            &[],
        )
        .is_err()
    );

    // DROP TABLE cleans internal FTS state; recreating table has no stale index.
    db.execute("DROP TABLE docs", &[]).unwrap();
    db.execute("CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT)", &[])
        .unwrap();
    assert!(
        db.execute("SELECT doc_id FROM fts_search('docs', 'columnar')", &[])
            .is_err()
    );
    db.close().unwrap();
}

#[test]
fn concurrent_encrypted_snapshots_and_busy_timeout_soak() {
    let dir = TempDir::new("enc-soak");
    let db_path = dir.path.join("soak.odb");
    let opts = OpenOptions::new().passphrase("soak-secret");

    let mut db = Database::create_with_options(&db_path, opts.clone()).unwrap();
    db.execute("CREATE TABLE log(id BIGINT PRIMARY KEY, step BIGINT)", &[])
        .unwrap();
    db.begin().unwrap();
    for i in 0..50i64 {
        db.execute(
            "INSERT INTO log VALUES (?, ?)",
            &[Value::Integer(i), Value::Integer(0)],
        )
        .unwrap();
    }
    db.commit().unwrap();

    // Concurrent ReadSnapshot stays isolated at 50 rows while writer commits 25 more batches.
    let mut snap = db.read_snapshot().unwrap();
    let reader = std::thread::spawn(move || {
        for _ in 0..25 {
            let res = snap.execute("SELECT COUNT(*) FROM log", &[]).unwrap();
            assert_eq!(res.rows[0][0], Value::Integer(50));
            std::thread::sleep(Duration::from_millis(2));
        }
        snap.close().unwrap();
    });

    for step in 1..=25i64 {
        db.execute(
            "INSERT INTO log VALUES (?, ?)",
            &[Value::Integer(50 + step), Value::Integer(step)],
        )
        .unwrap();
    }
    reader.join().unwrap();

    // Competing opener with busy_timeout waits cleanly until writer releases lock.
    let path_clone = db_path.clone();
    let opener = std::thread::spawn(move || {
        let mut waited = Database::open_with_options(
            &path_clone,
            OpenOptions::new()
                .passphrase("soak-secret")
                .busy_timeout(Duration::from_secs(3)),
        )
        .unwrap();
        let cnt = waited.execute("SELECT COUNT(*) FROM log", &[]).unwrap();
        assert_eq!(cnt.rows[0][0], Value::Integer(75));
        waited.close().unwrap();
    });

    std::thread::sleep(Duration::from_millis(120));
    db.close().unwrap();
    opener.join().unwrap();
}
