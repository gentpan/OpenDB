use opendb::{AccessPath, Database, Value};
use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-fusion-{}-{}.odb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(format!("{}-wal", self.0.display()));
    }
}
fn setup(f: &Fixture, n: i64) -> Database {
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY, metric BIGINT)",
        &[],
    )
    .unwrap();
    db.insert_batch("events", &values(0, n)).unwrap();
    db
}
fn values(start: i64, n: i64) -> Vec<Vec<Value>> {
    (start..start + n)
        .map(|id| {
            vec![
                Value::Integer(id),
                if id % 7 == 0 {
                    Value::Null
                } else {
                    Value::Integer(id % 13)
                },
            ]
        })
        .collect()
}
fn columns(db: &mut Database, n: i64) {
    let r = db
        .execute("SELECT COUNT(*),COUNT(DISTINCT metric) FROM events", &[])
        .unwrap();
    assert!(matches!(
        r.access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    assert_eq!(r.rows[0][0], Value::Integer(n));
    let mut seen = std::collections::HashSet::new();
    for (_, row) in db.scan("events").unwrap() {
        if let Value::Integer(v) = row[1] {
            seen.insert(v);
        }
    }
    assert_eq!(r.rows[0][1], Value::Integer(seen.len() as i64));
}
#[test]
fn prefix_tail_distinct_stream_spill_reopen_and_covered_updates() {
    let f = Fixture::new();
    let mut db = setup(&f, 2100);
    db.refresh_column_snapshot("events").unwrap();
    db.insert_batch("events", &values(10000, 2000)).unwrap();
    columns(&mut db, 4100);
    let query =
        "SELECT metric,COUNT(*) AS n FROM events GROUP BY metric ORDER BY metric NULLS FIRST";
    let expected = db.execute(query, &[]).unwrap().rows;
    let mut stream = db
        .stream_sql(query, &[], opendb::StreamOptions::default())
        .unwrap();
    let mut streamed = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        streamed.extend(batch);
    }
    drop(stream);
    assert_eq!(streamed, expected);
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    columns(&mut db, 4100);
    db.begin().unwrap();
    db.insert_batch("events", &values(20000, 50)).unwrap();
    columns(&mut db, 4150);
    assert!(
        db.execute("INSERT INTO events VALUES (30000,7),(1,8)", &[])
            .is_err()
    );
    columns(&mut db, 4150);
    db.rollback().unwrap();
    columns(&mut db, 4100);
    let prefix = db.scan("events").unwrap()[1].0;
    db.begin().unwrap();
    db.update("events", prefix, &[Value::Integer(1), Value::Integer(999)])
        .unwrap();
    assert!(matches!(
        db.execute(query, &[]).unwrap().access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    db.rollback().unwrap();
    columns(&mut db, 4100);
    let tail = db.scan("events").unwrap().last().unwrap().0;
    db.delete("events", tail).unwrap();
    assert!(matches!(
        db.execute(query, &[]).unwrap().access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    db.check().unwrap();
}
#[test]
fn empty_deleted_slots_and_empty_tail_keep_physical_coverage() {
    for initial in [0, 500] {
        let f = Fixture::new();
        let mut db = setup(&f, initial);
        let old = db.scan("events").unwrap();
        for (id, _) in old.iter().skip(1) {
            db.delete("events", *id).unwrap();
        }
        db.refresh_column_snapshot("events").unwrap();
        let boundary = db
            .tables()
            .next()
            .unwrap()
            .column_snapshot
            .as_ref()
            .unwrap()
            .boundary
            .unwrap();
        db.close().unwrap();
        let mut db = Database::open(&f.0).unwrap();
        let ids = db.insert_batch("events", &values(10000, 1000)).unwrap();
        assert_eq!(ids[0].page, boundary.page);
        assert!(ids[0].slot >= boundary.slot);
        columns(&mut db, 1000 + i64::from(initial > 0));
        db.check().unwrap();
    }
}

#[test]
fn incremental_refresh_reuses_immutable_prefix_and_noop_keeps_root() {
    let f = Fixture::new();
    let mut db = setup(&f, 10000);
    let first = db.refresh_column_snapshot("events").unwrap();
    let original = {
        let mut storage = ReadDatabase(&mut db);
        first.references(&mut storage).unwrap()
    };
    db.insert_batch("events", &values(20000, 2500)).unwrap();
    let second = db.refresh_column_snapshot("events").unwrap();
    let references = {
        let mut storage = ReadDatabase(&mut db);
        second.references(&mut storage).unwrap()
    };
    assert_eq!(&references[..original.len()], original.as_slice());
    assert_eq!(references.len(), original.len() + 2500usize.div_ceil(2048));
    assert_eq!(
        references[original.len()..]
            .iter()
            .map(|entry| entry.rows as usize)
            .sum::<usize>(),
        2500
    );
    let generation = db.info().generation;
    assert_eq!(
        db.refresh_column_snapshot("events").unwrap().root,
        second.root
    );
    assert_eq!(db.info().generation, generation);
    columns(&mut db, 12500);
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    columns(&mut db, 12500);
}
struct ReadDatabase<'a>(&'a mut Database);
impl opendb::PageStore for ReadDatabase<'_> {
    fn read_page(&mut self, id: u64) -> opendb::Result<opendb::Page> {
        self.0.read_page(id)
    }
    fn write_page(&mut self, _: &opendb::Page) -> opendb::Result<()> {
        unreachable!()
    }
    fn allocate_page(&mut self) -> opendb::Result<u64> {
        unreachable!()
    }
    fn sync(&mut self) -> opendb::Result<()> {
        unreachable!()
    }
}
#[test]
fn raw_heap_writes_invalidate_durably_and_raw_catalog_cannot_revive_snapshot() {
    let f = Fixture::new();
    let mut db = setup(&f, 4);
    db.refresh_column_snapshot("events").unwrap();
    columns(&mut db, 4);
    let root = db.info().catalog_root;
    let catalog = db.read_page(root).unwrap();
    assert!(db.write_page(&catalog).is_err());
    columns(&mut db, 4);
    let id = db.scan("events").unwrap()[1].0;
    let page = db.read_page(id.page).unwrap();
    let table_id = db.tables().next().unwrap().id;
    let mut heap = opendb_row::SlottedPage::decode(&page, table_id).unwrap();
    heap.update(
        id.slot,
        id.generation,
        &opendb_common::encode_record(&[Value::Integer(1), Value::Integer(999)]).unwrap(),
    )
    .unwrap();
    db.write_page(&heap.encode(id.page).unwrap()).unwrap();
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events", &[])
            .unwrap()
            .access_path,
        Some(AccessPath::HeapScan)
    );
    assert!(db.write_page(&catalog).is_err());
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.get_by_key("events", 1).unwrap().unwrap()[1],
        Value::Integer(999)
    );
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events", &[])
            .unwrap()
            .access_path,
        Some(AccessPath::HeapScan)
    );
    db.check().unwrap();
}
#[test]
fn corrupted_watermarks_with_valid_page_crc_are_rejected_before_queries() {
    for damage in ["early", "slot", "reserved", "count", "outside"] {
        let f = Fixture::new();
        let mut db = setup(&f, 1000);
        db.refresh_column_snapshot("events").unwrap();
        let catalog = db.info().catalog_root;
        let root = db.tables().next().unwrap().heap_root;
        db.close().unwrap();
        let mut file = fs::read(&f.0).unwrap();
        let offset = catalog as usize * 4096;
        assert_eq!(&file[offset + 32..offset + 36], b"CAT6");
        assert_eq!(file[offset + 32 + 28], b'5');
        let page = &mut file[offset..offset + 4096];
        let base = 32 + 9; // CAT6 adds its inner version and heap cursor.
        match damage {
            "early" => page[base + 64..base + 72].copy_from_slice(&root.to_le_bytes()),
            "slot" => page[base + 72..base + 74].copy_from_slice(&u16::MAX.to_le_bytes()),
            "reserved" => page[base + 74] = 1,
            "count" => page[base + 76..base + 84].copy_from_slice(&1001u64.to_le_bytes()),
            "outside" => page[base + 64..base + 72].copy_from_slice(&u64::MAX.to_le_bytes()),
            _ => unreachable!(),
        }
        page[28..32].fill(0);
        let crc = opendb_common::crc32c(page);
        page[28..32].copy_from_slice(&crc.to_le_bytes());
        fs::write(&f.0, &file).unwrap();
        assert!(Database::open(&f.0).is_err(), "{damage}");
    }
}
#[test]
fn process_exit_recovers_feature_catalog_tail_index_atomically() {
    for committed in [true, false] {
        let f = Fixture::new();
        let db = setup(&f, 20);
        db.close().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "fusion_exit_helper"])
            .env("OPENDB_FUSION_PATH", &f.0)
            .env("OPENDB_FUSION_COMMIT", if committed { "yes" } else { "no" })
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut db = Database::open(&f.0).unwrap();
        columns(&mut db, if committed { 70 } else { 20 });
        db.check().unwrap();
    }
}
#[test]
#[ignore = "process-exit helper"]
fn fusion_exit_helper() {
    let mut db = Database::open(std::env::var_os("OPENDB_FUSION_PATH").unwrap()).unwrap();
    db.refresh_column_snapshot("events").unwrap();
    db.begin().unwrap();
    db.insert_batch("events", &values(100, 50)).unwrap();
    if std::env::var("OPENDB_FUSION_COMMIT").unwrap() == "yes" {
        db.commit().unwrap();
    }
    std::process::exit(0);
}

/// Compare merged rows with the authoritative physical Heap after key reuse,
/// repeated edits, statement failure, rollback, publication and WAL recovery.
#[test]
fn covered_key_reuse_delete_refresh_and_recovery_match_heap() {
    fn verify(db: &mut Database) {
        let expected: Vec<_> = db
            .scan("events")
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        let actual = db.execute("SELECT * FROM events", &[]).unwrap();
        assert!(matches!(
            actual.access_path,
            Some(AccessPath::ColumnSnapshot { .. })
        ));
        assert_eq!(actual.rows, expected);
        columns(db, expected.len() as i64);
        db.check().unwrap();
    }
    let f = Fixture::new();
    let mut db = setup(&f, 2100);
    db.refresh_column_snapshot("events").unwrap();
    let id = db.scan("events").unwrap()[1].0;
    db.begin().unwrap();
    db.update("events", id, &[Value::Integer(9000), Value::Integer(999)])
        .unwrap();
    db.update("events", id, &[Value::Integer(9001), Value::Null])
        .unwrap();
    // Reusing the base key must not mask the newly appended row.
    db.insert("events", &[Value::Integer(1), Value::Integer(-7)])
        .unwrap();
    verify(&mut db);
    assert!(
        db.update("events", id, &[Value::Integer(2), Value::Integer(4)])
            .is_err()
    );
    verify(&mut db);
    db.commit().unwrap();
    // Drop leaves the committed WAL for open to recover.
    drop(db);
    let mut db = Database::open(&f.0).unwrap();
    verify(&mut db);
    db.begin().unwrap();
    db.delete("events", id).unwrap();
    verify(&mut db);
    db.refresh_column_snapshot("events").unwrap();
    verify(&mut db);
    db.rollback().unwrap();
    verify(&mut db);
    db.delete("events", id).unwrap();
    let tail = db.scan("events").unwrap().last().unwrap().0;
    db.update("events", tail, &[Value::Integer(9001), Value::Integer(-9)])
        .unwrap();
    verify(&mut db);
    db.refresh_column_snapshot("events").unwrap();
    verify(&mut db);
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    verify(&mut db);
}

fn assert_merged_equals_heap(db: &mut Database, columns: bool) {
    let expected: Vec<_> = db
        .scan("events")
        .unwrap()
        .into_iter()
        .map(|(_, row)| row)
        .collect();
    let actual = db.execute("SELECT * FROM events", &[]).unwrap();
    assert_eq!(
        matches!(actual.access_path, Some(AccessPath::ColumnSnapshot { .. })),
        columns
    );
    assert_eq!(actual.rows, expected);
    db.check().unwrap();
}

#[test]
fn overlay_capacity_boundary_fallback_rollback_and_refresh() {
    let limit = opendb_catalog::MAX_OVERLAY_ROWS as usize;
    for delete in [false, true] {
        let f = Fixture::new();
        let mut db = setup(&f, 0);
        db.insert_batch(
            "events",
            &(0..limit as i64 + 2)
                .map(|key| vec![Value::Integer(key), Value::Integer(0)])
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let ids: Vec<_> = db
            .scan("events")
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        db.refresh_column_snapshot("events").unwrap();
        db.begin().unwrap();
        for (key, id) in ids.iter().take(limit).enumerate() {
            db.update(
                "events",
                *id,
                &[Value::Integer(key as i64), Value::Integer(-1)],
            )
            .unwrap();
        }
        db.commit().unwrap();
        assert_eq!(
            db.tables()
                .next()
                .unwrap()
                .column_snapshot
                .as_ref()
                .unwrap()
                .overlay
                .unwrap()
                .count as usize,
            limit
        );
        // Re-editing an existing mask at the limit must not consume capacity.
        db.update("events", ids[0], &[Value::Integer(9000), Value::Null])
            .unwrap();
        db.update(
            "events",
            ids[0],
            &[Value::Integer(9001), Value::Integer(-2)],
        )
        .unwrap();
        assert_merged_equals_heap(&mut db, true);
        db.close().unwrap();
        let mut db = Database::open(&f.0).unwrap();
        assert_merged_equals_heap(&mut db, true);
        db.begin().unwrap();
        if delete {
            db.delete("events", ids[limit]).unwrap();
        } else {
            db.update(
                "events",
                ids[limit],
                &[Value::Integer(limit as i64), Value::Integer(-3)],
            )
            .unwrap();
        }
        assert_merged_equals_heap(&mut db, false);
        db.rollback().unwrap();
        assert_merged_equals_heap(&mut db, true);
        if delete {
            db.delete("events", ids[limit]).unwrap();
        } else {
            db.update(
                "events",
                ids[limit],
                &[Value::Integer(limit as i64), Value::Integer(-3)],
            )
            .unwrap();
        }
        drop(db);
        let mut db = Database::open(&f.0).unwrap();
        assert_merged_equals_heap(&mut db, false);
        db.refresh_column_snapshot("events").unwrap();
        assert_eq!(
            db.tables()
                .next()
                .unwrap()
                .column_snapshot
                .as_ref()
                .unwrap()
                .overlay
                .unwrap()
                .count,
            0
        );
        assert_merged_equals_heap(&mut db, true);
        db.close().unwrap();
    }
}

#[test]
fn damaged_overlay_index_is_rejected_even_with_recomputed_page_crc() {
    let f = Fixture::new();
    let mut db = setup(&f, 0);
    db.insert_batch(
        "events",
        &(0..500)
            .map(|key| vec![Value::Integer(key), Value::Integer(0)])
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let ids: Vec<_> = db
        .scan("events")
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    db.refresh_column_snapshot("events").unwrap();
    db.begin().unwrap();
    // Enough entries to split the overlay tree, exercising branch traversal.
    for (key, id) in ids.iter().take(350).enumerate() {
        db.update(
            "events",
            *id,
            &[Value::Integer(key as i64), Value::Integer(-1)],
        )
        .unwrap();
    }
    db.commit().unwrap();
    db.insert("events", &[Value::Integer(10000), Value::Null])
        .unwrap();
    let anchor = db
        .tables()
        .next()
        .unwrap()
        .column_snapshot
        .as_ref()
        .unwrap()
        .overlay
        .unwrap()
        .anchor;
    let root_page = db.read_page(anchor).unwrap();
    let root = u64::from_le_bytes(root_page.payload[4..12].try_into().unwrap());
    let branch = db.read_page(root).unwrap();
    assert_eq!(&branch.payload[..4], b"BTI1");
    let leaf = u64::from_le_bytes(branch.payload[32..40].try_into().unwrap());
    let tail = db.scan("events").unwrap().last().unwrap().0;
    db.close().unwrap();
    let original = fs::read(&f.0).unwrap();
    for damage in [
        "crc",
        "owner",
        "duplicate_id",
        "generation",
        "tail_id",
        "absent_key",
        "leaf_cycle",
        "branch_cycle",
        "separator",
        "anchor_root",
    ] {
        let mut bytes = original.clone();
        let target = match damage {
            "branch_cycle" | "separator" => root,
            "anchor_root" => anchor,
            _ => leaf,
        };
        let page = &mut bytes[target as usize * 4096..(target as usize + 1) * 4096];
        let payload = &mut page[32..];
        match damage {
            "crc" => payload[32] ^= 1,
            "owner" => payload[4..12].copy_from_slice(&(anchor + 1).to_le_bytes()),
            "duplicate_id" => {
                let first = payload[40..54].to_vec();
                payload[64..78].copy_from_slice(&first);
            }
            "generation" => payload[50..54].copy_from_slice(&u32::MAX.to_le_bytes()),
            "tail_id" => {
                payload[40..48].copy_from_slice(&tail.page.to_le_bytes());
                payload[48..50].copy_from_slice(&tail.slot.to_le_bytes());
                payload[50..54].copy_from_slice(&tail.generation.to_le_bytes());
            }
            "absent_key" => payload[32..40].copy_from_slice(&(-1i64).to_le_bytes()),
            "leaf_cycle" => payload[12..20].copy_from_slice(&leaf.to_le_bytes()),
            "branch_cycle" => payload[32..40].copy_from_slice(&root.to_le_bytes()),
            "separator" => payload[40..48].copy_from_slice(&(-1i64).to_le_bytes()),
            "anchor_root" => payload[4..12].copy_from_slice(&anchor.to_le_bytes()),
            _ => unreachable!(),
        }
        if damage != "crc" {
            page[28..32].fill(0);
            let crc = opendb_common::crc32c(page);
            page[28..32].copy_from_slice(&crc.to_le_bytes());
        }
        fs::write(&f.0, bytes).unwrap();
        for _ in 0..2 {
            assert!(Database::open(&f.0).is_err(), "accepted {damage}");
        }
    }
}

#[test]
fn sparse_update_and_refresh_preserve_checked_sum_input_order() {
    let f = Fixture::new();
    let mut db = setup(&f, 0);
    db.insert_batch(
        "events",
        &[
            vec![Value::Integer(0), Value::Integer(i64::MAX)],
            vec![Value::Integer(1), Value::Integer(0)],
            vec![Value::Integer(2), Value::Integer(-i64::MAX)],
        ],
    )
    .unwrap();
    db.refresh_column_snapshot("events").unwrap();
    assert_eq!(
        db.execute("SELECT SUM(metric) FROM events", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(0)]]
    );
    db.execute("UPDATE events SET metric=1 WHERE id=1", &[])
        .unwrap();
    // Appending the replacement after the base would incorrectly avoid overflow.
    assert!(db.execute("SELECT SUM(metric) FROM events", &[]).is_err());
    db.refresh_column_snapshot("events").unwrap();
    assert!(db.execute("SELECT SUM(metric) FROM events", &[]).is_err());
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert!(db.execute("SELECT SUM(metric) FROM events", &[]).is_err());
}
