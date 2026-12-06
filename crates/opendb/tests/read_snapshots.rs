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
            "opendb-read-view-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> PathBuf {
        self.0.join("db.odb")
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn count(db: &mut Database) -> i64 {
    let r = db.execute("SELECT count(*) FROM events", &[]).unwrap();
    let Value::Integer(n) = r.rows[0][0] else {
        panic!()
    };
    n
}
#[test]
fn readers_keep_committed_rows_indexes_and_schema_across_checkpoint_and_close() {
    let f = Fixture::new();
    let mut writer = Database::create(f.path()).unwrap();
    writer.execute("CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,site INTEGER NOT NULL,body TEXT NOT NULL UNIQUE)",&[]).unwrap();
    writer
        .execute("CREATE INDEX site_time ON events(site,id)", &[])
        .unwrap();
    writer
        .execute(
            "INSERT INTO events(site,body) VALUES(1,'first'),(1,'second'),(2,'third')",
            &[],
        )
        .unwrap();
    let mut old = writer.read_snapshot().unwrap();
    writer.begin().unwrap();
    writer
        .execute(
            "UPDATE events SET body=? WHERE id=2",
            &[Value::Text("long".repeat(3000))],
        )
        .unwrap();
    writer
        .execute("DELETE FROM events WHERE id=3", &[])
        .unwrap();
    writer
        .execute("INSERT INTO events(site,body) VALUES(1,'fourth')", &[])
        .unwrap();
    writer
        .execute(
            "ALTER TABLE events ADD COLUMN country TEXT NOT NULL DEFAULT 'US'",
            &[],
        )
        .unwrap();
    writer.commit().unwrap();
    let mut newer = writer.read_snapshot().unwrap();
    assert_eq!(
        old.execute("SELECT id,body FROM events WHERE site=1 ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("first".into())],
            vec![Value::Integer(2), Value::Text("second".into())]
        ]
    );
    assert!(old.execute("SELECT country FROM events", &[]).is_err());
    assert_eq!(count(&mut old), 3);
    assert_eq!(count(&mut newer), 3);
    writer.begin().unwrap();
    for i in 0..100 {
        writer
            .execute(
                "INSERT INTO events(site,body) VALUES(1,?)",
                &[Value::Text(format!("later-{i}"))],
            )
            .unwrap();
    }
    writer.commit().unwrap();
    writer.checkpoint().unwrap();
    assert_eq!(count(&mut old), 3);
    assert_eq!(count(&mut newer), 3);
    assert_eq!(count(&mut writer), 103);
    assert!(
        old.execute("INSERT INTO events(site,body) VALUES(1,'forbidden')", &[])
            .is_err()
    );
    old.check().unwrap();
    newer.check().unwrap();
    let backup = f.0.join("snapshot.odb");
    old.backup(&backup).unwrap();
    let mut restored = Database::open(backup).unwrap();
    assert_eq!(count(&mut restored), 3);
    restored.check().unwrap();
    restored.close().unwrap();
    writer.close().unwrap();
    assert!(
        Database::open(f.path()).is_err(),
        "reader must retain file ownership"
    );
    assert_eq!(count(&mut old), 3);
    old.close().unwrap();
    newer.close().unwrap();
    let mut current = Database::open(f.path()).unwrap();
    assert_eq!(count(&mut current), 103);
    current.check().unwrap();
}
#[test]
fn reader_thread_does_not_block_writer_and_failed_statement_keeps_view() {
    let f = Fixture::new();
    let mut writer = Database::create(f.path()).unwrap();
    writer.execute("CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,body TEXT NOT NULL UNIQUE)",&[]).unwrap();
    writer
        .execute("INSERT INTO events VALUES(1,1,'one')", &[])
        .unwrap();
    let mut reader = writer.read_snapshot().unwrap();
    let (started, ready) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        started.send(()).unwrap();
        wait.recv().unwrap();
        assert_eq!(count(&mut reader), 1);
        reader.check().unwrap();
        reader.close().unwrap();
    });
    ready.recv().unwrap();
    writer.begin().unwrap();
    writer
        .execute("INSERT INTO events VALUES(2,1,'two')", &[])
        .unwrap();
    assert!(
        writer
            .execute("INSERT INTO events VALUES(3,1,'two')", &[])
            .is_err()
    );
    writer.commit().unwrap();
    writer.checkpoint().unwrap();
    assert_eq!(count(&mut writer), 2);
    release.send(()).unwrap();
    thread.join().unwrap();
    writer.check().unwrap();
}
