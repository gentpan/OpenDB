use opendb::{
    CancellationToken, Database, Error, QueryOptions, SpillOptions, StreamOptions, Value,
};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture {
    root: PathBuf,
    scratch: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "opendb-spill-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        let scratch = root.join("scratch");
        fs::create_dir(&scratch).unwrap();
        Self { root, scratch }
    }
    fn db(&self, count: i64) -> Database {
        let mut db = Database::create(self.root.join("data.odb")).unwrap();
        db.execute("CREATE TABLE events(id BIGINT PRIMARY KEY,metric INTEGER,country TEXT,score REAL,bytes BLOB)",&[]).unwrap();
        db.begin().unwrap();
        for id in 0..count {
            db.insert(
                "events",
                &[
                    Value::Integer(id),
                    if id % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(id % 31)
                    },
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Text(["US", "CN", "UZ"][id as usize % 3].into())
                    },
                    Value::Float(if id % 5 == 0 { -0.0 } else { (id % 5) as f64 }),
                    Value::Blob(vec![0, id as u8]),
                ],
            )
            .unwrap();
        }
        db.commit().unwrap();
        db
    }
    fn options(&self) -> StreamOptions {
        StreamOptions {
            query: QueryOptions {
                memory_budget: 4096,
                max_buffered_rows: 5,
            },
            batch_rows: 3,
            spill: Some(SpillOptions {
                directory: self.scratch.clone(),
                max_bytes: 8 * 1024 * 1024,
                merge_fan_in: 3,
            }),
            ..Default::default()
        }
    }
    fn directories(&self) -> usize {
        fs::read_dir(&self.scratch).unwrap().count()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
fn collect(mut stream: opendb::QueryStream<'_>) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(batch);
    }
    assert!(stream.next_batch().unwrap().is_none());
    rows
}
#[test]
fn multi_pass_sort_matches_in_memory_and_cleans_files() {
    let f = Fixture::new();
    let mut db = f.db(1200);
    for sql in [
        "SELECT id,metric,country FROM events ORDER BY metric DESC NULLS FIRST,country ASC NULLS LAST,id ASC LIMIT 230 OFFSET 111",
        "SELECT id,bytes,score FROM events ORDER BY bytes DESC,score ASC,id DESC",
    ] {
        let expected = db.execute(sql, &[]).unwrap().rows;
        let mut stream = db.stream_sql(sql, &[], f.options()).unwrap();
        assert_eq!(f.directories(), 0);
        let mut actual = stream.next_batch().unwrap().unwrap();
        assert_eq!(f.directories(), 1, "must really spill");
        while let Some(batch) = stream.next_batch().unwrap() {
            actual.extend(batch);
        }
        assert_eq!(actual, expected);
        assert_eq!(f.directories(), 0);
        drop(stream);
        db.check().unwrap();
    }
}
#[test]
fn column_snapshot_and_post_aggregate_sort_use_external_runs() {
    let f = Fixture::new();
    let mut db = f.db(1500);
    db.refresh_column_snapshot("events").unwrap();
    let sql = "SELECT country,id FROM events ORDER BY country DESC NULLS LAST,id ASC LIMIT 99 OFFSET 1200";
    let expected = db.execute(sql, &[]).unwrap().rows;
    let stream = db.stream_sql(sql, &[], f.options()).unwrap();
    assert!(matches!(
        stream.access_path(),
        opendb::AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(collect(stream), expected);
    let sql = "SELECT country,COUNT(*) AS n FROM events GROUP BY country ORDER BY n DESC,country ASC NULLS FIRST";
    let expected = db.execute(sql, &[]).unwrap().rows;
    let mut options = f.options();
    options.query.max_buffered_rows = 2;
    options.batch_rows = 1;
    assert_eq!(collect(db.stream_sql(sql, &[], options).unwrap()), expected);
    assert_eq!(f.directories(), 0);
    db.check().unwrap();
}
#[test]
fn early_drop_cancellation_and_quota_error_clean_only_owned_directory() {
    let f = Fixture::new();
    let mut db = f.db(800);
    fs::write(f.scratch.join("keep.txt"), b"unrelated").unwrap();
    let sql = "SELECT id,metric FROM events ORDER BY metric,id";
    let mut stream = db.stream_sql(sql, &[], f.options()).unwrap();
    assert!(stream.next_batch().unwrap().is_some());
    assert_eq!(f.directories(), 2);
    drop(stream);
    assert_eq!(f.directories(), 1);
    let token = CancellationToken::new();
    let mut options = f.options();
    options.cancellation = token.clone();
    db.begin().unwrap();
    db.execute("INSERT INTO events VALUES(999,1,'JP',1.0,X'00')", &[])
        .unwrap();
    let mut stream = db.stream_sql(sql, &[], options).unwrap();
    assert!(stream.next_batch().unwrap().is_some());
    token.cancel();
    assert!(matches!(stream.next_batch(), Err(Error::Cancelled)));
    assert_eq!(f.directories(), 1);
    drop(stream);
    assert!(db.in_transaction());
    assert!(db.get_by_key("events", 999).unwrap().is_some());
    db.rollback().unwrap();
    let mut options = f.options();
    options.spill.as_mut().unwrap().max_bytes = 48;
    let mut stream = db.stream_sql(sql, &[], options).unwrap();
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
    assert_eq!(f.directories(), 1);
    drop(stream);
    assert_eq!(fs::read(f.scratch.join("keep.txt")).unwrap(), b"unrelated");
    db.check().unwrap();
}
#[test]
fn small_sort_zero_limit_and_unordered_scan_create_no_runs() {
    let f = Fixture::new();
    let mut db = f.db(3);
    for sql in [
        "SELECT id FROM events ORDER BY id DESC",
        "SELECT id FROM events ORDER BY id LIMIT 0",
        "SELECT id FROM events",
    ] {
        let expected = db.execute(sql, &[]).unwrap().rows;
        assert_eq!(
            collect(db.stream_sql(sql, &[], f.options()).unwrap()),
            expected
        );
        assert_eq!(f.directories(), 0);
    }
    for (bytes, fan) in [(0, 3), (100, 1), (100, 33)] {
        let mut options = f.options();
        let config = options.spill.as_mut().unwrap();
        config.max_bytes = bytes;
        config.merge_fan_in = fan;
        assert!(
            db.stream_sql("SELECT id FROM events ORDER BY id", &[], options)
                .is_err()
        );
    }
}
#[test]
fn invalid_parent_insufficient_merge_memory_and_default_hash_budget_return_errors() {
    let f = Fixture::new();
    let mut db = f.db(30);
    let file = f.root.join("not-directory");
    fs::write(&file, b"keep").unwrap();
    let mut options = f.options();
    options.spill.as_mut().unwrap().directory = file.clone();
    let mut stream = db
        .stream_sql("SELECT id FROM events ORDER BY id DESC", &[], options)
        .unwrap();
    assert!(matches!(stream.next_batch(), Err(Error::Io(_))));
    drop(stream);
    assert_eq!(fs::read(file).unwrap(), b"keep");
    db.execute("CREATE TABLE wide(id INTEGER,body TEXT)", &[])
        .unwrap();
    db.begin().unwrap();
    for id in 0..8 {
        db.insert("wide", &[Value::Integer(id), Value::Text("x".repeat(300))])
            .unwrap();
    }
    db.commit().unwrap();
    let mut options = f.options();
    options.query.memory_budget = 600;
    options.query.max_buffered_rows = 2;
    let mut stream = db
        .stream_sql("SELECT body FROM wide ORDER BY body", &[], options)
        .unwrap();
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
    drop(stream);
    assert_eq!(f.directories(), 0);
    let mut without_spill = f.options();
    without_spill.spill = None;
    let mut stream = db
        .stream_sql(
            "SELECT id,COUNT(*) FROM events GROUP BY id ORDER BY id",
            &[],
            without_spill,
        )
        .unwrap();
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
    drop(stream);
    assert_eq!(f.directories(), 0);
    db.check().unwrap();
}
#[test]
fn corrupt_later_spill_record_is_reported_and_all_files_released() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let f = Fixture::new();
    let mut db = f.db(1000);
    let mut stream = db
        .stream_sql(
            "SELECT id,country FROM events ORDER BY id DESC",
            &[],
            f.options(),
        )
        .unwrap();
    assert!(stream.next_batch().unwrap().is_some());
    let directory = fs::read_dir(&f.scratch)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let run = fs::read_dir(directory)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(run)
        .unwrap();
    assert!(file.metadata().unwrap().len() > 8192);
    file.seek(SeekFrom::End(-1)).unwrap();
    let mut byte = [0];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 1;
    file.seek(SeekFrom::End(-1)).unwrap();
    file.write_all(&byte).unwrap();
    drop(file);
    loop {
        match stream.next_batch() {
            Ok(Some(_)) => {}
            Err(Error::Corrupt(_)) => break,
            other => panic!("expected corrupt run error, got {other:?}"),
        }
    }
    assert_eq!(f.directories(), 0);
    assert!(matches!(stream.next_batch(), Err(Error::Invalid(_))));
    drop(stream);
    db.check().unwrap();
}
