use opendb::{Database, Value};

#[test]
fn nested_growth_retry_and_partial_index_cascade_errors_restore_statement_only() {
    let path =
        std::env::temp_dir().join(format!("opendb-savepoint-scope-{}.odb", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE parents(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.execute("INSERT INTO parents VALUES(1)", &[]).unwrap();
    db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, k TEXT UNIQUE NOT NULL, body TEXT NOT NULL, parent INTEGER NOT NULL REFERENCES parents(id) ON DELETE CASCADE)", &[]).unwrap();
    db.execute("CREATE INDEX parent_id ON items(parent,id)", &[])
        .unwrap();
    for id in 1..=64 {
        db.execute(
            &format!(
                "INSERT INTO items VALUES({id},'key-{id}','{}',1)",
                "x".repeat(40)
            ),
            &[],
        )
        .unwrap();
    }
    db.execute("CREATE TABLE hold(item INTEGER REFERENCES items(id))", &[])
        .unwrap();
    db.execute("INSERT INTO hold VALUES(3)", &[]).unwrap();
    db.execute("BEGIN", &[]).unwrap();
    db.execute("INSERT INTO parents VALUES(2)", &[]).unwrap();
    db.execute(
        &format!(
            "UPDATE items SET id=1001,k='moved',body='{}' WHERE id=1",
            "y".repeat(1500)
        ),
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute(
            "SELECT id,length(body) FROM items WHERE parent=1 AND id=1001",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1001), Value::Integer(1500)]]
    );
    assert!(
        db.execute(
            "INSERT INTO items VALUES(2001,'temporary','new',1),(2002,'key-2','bad',1)",
            &[]
        )
        .is_err()
    );
    assert!(
        db.execute("UPDATE items SET k='duplicate' WHERE id IN (2,3)", &[])
            .is_err()
    );
    assert!(db.execute("DELETE FROM parents WHERE id=1", &[]).is_err());
    assert_eq!(
        db.execute("SELECT count(*) FROM parents", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(2)]]
    );
    assert_eq!(
        db.execute("SELECT count(*) FROM items WHERE parent=1", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(64)]]
    );
    assert_eq!(
        db.execute("SELECT id FROM items WHERE k='key-2'", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(2)]]
    );
    assert!(
        db.execute("SELECT id FROM items WHERE k='temporary'", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    assert!(
        db.execute("SELECT id FROM items WHERE k='duplicate'", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    db.execute("COMMIT", &[]).unwrap();
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&path).unwrap();
    db.check().unwrap();
    assert_eq!(
        db.execute("SELECT count(*) FROM items", &[]).unwrap().rows,
        vec![vec![Value::Integer(64)]]
    );
    db.close().unwrap();
    std::fs::remove_file(path).unwrap();
}
