use opendb::{Database, Error, MigrationOptions, Value};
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
            std::env::temp_dir().join(format!("opendb-p0-{prefix}-{}-{id}", std::process::id()));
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

fn minimal_sqlite_image() -> Vec<u8> {
    let ps = 512usize;
    let mut img = vec![0u8; ps * 2];
    img[0..16].copy_from_slice(b"SQLite format 3\0");
    img[16..18].copy_from_slice(&(ps as u16).to_be_bytes());
    img[18] = 1;
    img[19] = 1;
    img[21] = 64;
    img[22] = 32;
    img[23] = 32;
    img[28..32].copy_from_slice(&2u32.to_be_bytes());
    img[44..48].copy_from_slice(&4u32.to_be_bytes());
    img[56..60].copy_from_slice(&1u32.to_be_bytes());

    let create = b"CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT NOT NULL)";
    let tbl = b"docs";
    let typ = b"table";
    // serials: type(5->23), name(4->21), tbl_name(4->21), rootpage(int1->1), sql(len*2+13)
    let sql_serial = (create.len() * 2 + 13) as u64;
    // sql.len() == 60 -> 133 (>= 128, 2-byte varint [0x81, 0x05])
    let mut srec = vec![7u8, 23, 21, 21, 1];
    srec.push(((sql_serial >> 7) as u8) | 0x80);
    srec.push((sql_serial & 0x7f) as u8);
    srec.extend_from_slice(typ);
    srec.extend_from_slice(tbl);
    srec.extend_from_slice(tbl);
    srec.push(2u8);
    srec.extend_from_slice(create);

    let scell_off = ps - (2 + srec.len());
    img[scell_off] = srec.len() as u8;
    img[scell_off + 1] = 1;
    img[scell_off + 2..scell_off + 2 + srec.len()].copy_from_slice(&srec);

    img[100] = 0x0d;
    img[103..105].copy_from_slice(&1u16.to_be_bytes());
    img[105..107].copy_from_slice(&(scell_off as u16).to_be_bytes());
    img[108..110].copy_from_slice(&(scell_off as u16).to_be_bytes());

    let rec2 = vec![3u8, 0u8, 23u8, b'h', b'e', b'l', b'l', b'o'];
    let p2_off = ps - (2 + rec2.len());
    img[ps + p2_off] = rec2.len() as u8;
    img[ps + p2_off + 1] = 10;
    img[ps + p2_off + 2..ps + p2_off + 2 + rec2.len()].copy_from_slice(&rec2);
    img[ps] = 0x0d;
    img[ps + 3..ps + 5].copy_from_slice(&1u16.to_be_bytes());
    img[ps + 5..ps + 7].copy_from_slice(&(p2_off as u16).to_be_bytes());
    img[ps + 8..ps + 10].copy_from_slice(&(p2_off as u16).to_be_bytes());
    img
}

fn sqlite_wal_cksum(data: &[u8], mut s0: u32, mut s1: u32) -> (u32, u32) {
    for c in data.as_chunks::<8>().0 {
        let x0 = u32::from_le_bytes(c[0..4].try_into().unwrap());
        let x1 = u32::from_le_bytes(c[4..8].try_into().unwrap());
        s0 = s0.wrapping_add(x0).wrapping_add(s1);
        s1 = s1.wrapping_add(x1).wrapping_add(s0);
    }
    (s0, s1)
}

#[test]
fn sqlite_wal_corruption_and_uncommitted_frames_behave_safely() {
    let dir = TempDir::new("wal");
    let img = minimal_sqlite_image();
    let db_src = dir.path.join("src.sqlite");
    let wal_src = dir.path.join("src.sqlite-wal");
    fs::write(&db_src, &img).unwrap();

    // 1. Truncated WAL header fails closed.
    fs::write(&wal_src, b"truncated").unwrap();
    assert!(matches!(
        Database::assess_sqlite(&db_src, &MigrationOptions::default()),
        Err(Error::Corrupt(_))
    ));

    // 2. Invalid WAL magic fails closed.
    fs::write(&wal_src, [0x11u8; 32]).unwrap();
    assert!(matches!(
        Database::assess_sqlite(&db_src, &MigrationOptions::default()),
        Err(Error::Corrupt(_))
    ));

    // 3. Valid WAL header + uncommitted frame (db_size = 0) ignores trailing frame and reads main cleanly.
    let mut wal = vec![0u8; 32 + 24 + 512];
    wal[0..4].copy_from_slice(&0x377f_0682u32.to_be_bytes());
    wal[4..8].copy_from_slice(&3_007_000u32.to_be_bytes());
    wal[8..12].copy_from_slice(&512u32.to_be_bytes());
    wal[16..20].copy_from_slice(&0x1234_5678u32.to_be_bytes());
    wal[20..24].copy_from_slice(&0x9abc_def0u32.to_be_bytes());
    let (h0, h1) = sqlite_wal_cksum(&wal[0..24], 0, 0);
    wal[24..28].copy_from_slice(&h0.to_be_bytes());
    wal[28..32].copy_from_slice(&h1.to_be_bytes());

    // Frame header: pgno=2, db_size=0 (uncommitted!), garbage page bytes with valid cksum
    wal[32..36].copy_from_slice(&2u32.to_be_bytes());
    wal[36..40].copy_from_slice(&0u32.to_be_bytes());
    wal[40..44].copy_from_slice(&0x1234_5678u32.to_be_bytes());
    wal[44..48].copy_from_slice(&0x9abc_def0u32.to_be_bytes());
    wal[56..56 + 512].fill(0xff);
    let (f0, f1) = sqlite_wal_cksum(&wal[32..40], h0, h1);
    let (f0, f1) = sqlite_wal_cksum(&wal[56..56 + 512], f0, f1);
    wal[48..52].copy_from_slice(&f0.to_be_bytes());
    wal[52..56].copy_from_slice(&f1.to_be_bytes());

    fs::write(&wal_src, &wal).unwrap();
    let dst_path = dir.path.join("out.odb");
    let mut odb = Database::create(&dst_path).unwrap();
    let report = odb
        .migrate_sqlite_with_options(&db_src, &MigrationOptions::new().verify(true))
        .unwrap();
    assert_eq!(report.wal_frames_applied, 0);
    assert_eq!(report.tables, vec![("docs".into(), 1)]);
    assert!(report.verified.len() == 1 && report.verified[0].matched);
    let rows = odb.execute("SELECT id, body FROM docs", &[]).unwrap().rows;
    assert_eq!(
        rows,
        vec![vec![Value::Integer(10), Value::Text("hello".into())]]
    );
    odb.close().unwrap();

    // 4. Cyclic 0x02 interior index B-tree fails cleanly with Corrupt.
    let mut cyc = img;
    cyc[512] = 0x02;
    cyc[512 + 3..512 + 5].copy_from_slice(&1u16.to_be_bytes());
    cyc[512 + 8..512 + 12].copy_from_slice(&2u32.to_be_bytes());
    cyc[512 + 12..512 + 14].copy_from_slice(&60u16.to_be_bytes());
    cyc[512 + 60..512 + 64].copy_from_slice(&2u32.to_be_bytes());
    let cyc_src = dir.path.join("cyc.sqlite");
    fs::write(&cyc_src, &cyc).unwrap();
    assert!(matches!(
        Database::assess_sqlite(&cyc_src, &MigrationOptions::default()),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn assess_sqlite_and_explicit_tx_rollback() {
    let dir = TempDir::new("assess");
    let src = dir.path.join("src.sqlite");
    fs::write(&src, minimal_sqlite_image()).unwrap();

    // Missing table in filter fails cleanly before writing.
    let err = Database::assess_sqlite(
        &src,
        &MigrationOptions::new().tables(vec!["no_such_table".into()]),
    )
    .expect_err("unknown table filter should error");
    assert!(matches!(err, Error::Invalid(_)));

    let report = Database::assess_sqlite(&src, &MigrationOptions::default()).unwrap();
    assert!(report.dry_run);
    assert_eq!(report.tables, vec![("docs".into(), 1)]);

    // Explicit caller transaction can roll back entire SQLite migration cleanly.
    let mut mem = Database::open_in_memory().unwrap();
    mem.begin().unwrap();
    let mig_report = mem
        .migrate_sqlite_with_options(&src, &MigrationOptions::new().batch_size(1).verify(true))
        .unwrap();
    assert_eq!(mig_report.total_rows(), 1);
    assert!(mig_report.verified[0].matched);
    mem.rollback().unwrap();
    assert!(mem.execute("SELECT * FROM docs", &[]).is_err());
    mem.close().unwrap();
}

#[test]
fn partial_index_on_double_column_allows_select() {
    let mut mem = Database::open_in_memory().unwrap();
    mem.execute(
        "CREATE TABLE orders (oid INTEGER PRIMARY KEY, user_id INTEGER, amount DOUBLE)",
        &[],
    )
    .unwrap();
    mem.execute(
        "CREATE INDEX idx_orders_big ON orders(user_id, amount DESC) WHERE amount > 10",
        &[],
    )
    .unwrap();
    mem.execute("INSERT INTO orders VALUES (1, 10, 5.5), (2, 10, 25.0)", &[])
        .unwrap();
    let res = mem
        .execute("SELECT oid, user_id, amount FROM orders ORDER BY oid", &[])
        .unwrap();
    assert_eq!(res.rows.len(), 2);
    assert_eq!(
        res.rows[1],
        vec![Value::Integer(2), Value::Integer(10), Value::Float(25.0)]
    );
    mem.close().unwrap();
}
