//! Pure safe-Rust reader and production migrator for SQLite3 database files.
//!
//! Supports main database files and live `-wal` sidecar logs, table B-trees (`0x05`/`0x0D`)
//! and `WITHOUT ROWID` index B-trees (`0x02`/`0x0A`), overflow chains, UTF-8/UTF-16LE/UTF-16BE
//! text encodings, full schema fidelity (PK/UNIQUE/CHECK/DEFAULT/FK/AUTOINCREMENT/indexes/views),
//! FK topological table ordering, `sqlite_sequence` watermark restoration, dry-run assessments,
//! streaming batch imports, and post-migration row digest verification.

pub use super::migrate::MigrationReport;
use super::migrate::{
    MigrationOptions, MigrationWarning, RowDigest, quote_ident, verify_table_against_digest,
};
use super::{TableData, coerce_value};
use crate::{Database, Error, Result};
use opendb_common::{DataType, Value};
use opendb_sql::ast;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const WAL_MAGIC_LE: u32 = 0x377f_0682;
const WAL_MAGIC_BE: u32 = 0x377f_0683;
const WAL_FORMAT_VERSION: u32 = 3_007_000;
const WAL_HEADER_SIZE: usize = 32;
const WAL_FRAME_HEADER_SIZE: usize = 24;
const MAX_SQLITE_PAYLOAD: usize = 64 * 1024 * 1024;
const MAX_BTREE_DEPTH: usize = 32;
const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SqliteEncoding {
    Utf8,
    Utf16Le,
    Utf16Be,
}

impl SqliteEncoding {
    fn from_header_code(code: u32) -> Result<Self> {
        match code {
            0 | 1 => Ok(Self::Utf8),
            2 => Ok(Self::Utf16Le),
            3 => Ok(Self::Utf16Be),
            _ => Err(Error::Corrupt("invalid SQLite text encoding code".into())),
        }
    }
}

#[derive(Clone, Debug)]
struct SqliteHeader {
    page_size: usize,
    usable_size: usize,
    main_page_count: usize,
    effective_page_count: usize,
    encoding: SqliteEncoding,
}

struct SqliteWalOverlay {
    file: File,
    frames: HashMap<u32, u64>,
    effective_page_count: usize,
    frames_applied: u64,
}

fn sqlite_wal_checksum(data: &[u8], mut s0: u32, mut s1: u32, big_endian: bool) -> (u32, u32) {
    for chunk in data.as_chunks::<8>().0 {
        let b0: [u8; 4] = chunk[0..4].try_into().expect("4 bytes");
        let b1: [u8; 4] = chunk[4..8].try_into().expect("4 bytes");
        let (x0, x1) = if big_endian {
            (u32::from_be_bytes(b0), u32::from_be_bytes(b1))
        } else {
            (u32::from_le_bytes(b0), u32::from_le_bytes(b1))
        };
        s0 = s0.wrapping_add(x0).wrapping_add(s1);
        s1 = s1.wrapping_add(x1).wrapping_add(s0);
    }
    (s0, s1)
}

fn wal_sidecar_path(sqlite_path: &Path) -> OsString {
    let mut raw = sqlite_path.as_os_str().to_os_string();
    raw.push("-wal");
    raw
}

fn load_wal_overlay(
    sqlite_path: &Path,
    main_hdr: &SqliteHeader,
) -> Result<Option<SqliteWalOverlay>> {
    let wal_path = Path::new(&wal_sidecar_path(sqlite_path)).to_path_buf();
    let mut file = match File::open(&wal_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let wal_len = file.metadata()?.len();
    if wal_len == 0 {
        return Ok(None);
    }
    if wal_len < WAL_HEADER_SIZE as u64 {
        return Err(Error::Corrupt("truncated SQLite WAL header".into()));
    }
    let mut hdr = [0u8; WAL_HEADER_SIZE];
    file.read_exact(&mut hdr)?;

    let magic = u32::from_be_bytes(hdr[0..4].try_into().expect("4 bytes"));
    if magic == 0 && hdr.iter().all(|&b| b == 0) {
        return Ok(None);
    }
    let big_endian = match magic {
        WAL_MAGIC_LE => false,
        WAL_MAGIC_BE => true,
        _ => return Err(Error::Corrupt("invalid SQLite WAL magic".into())),
    };
    let version = u32::from_be_bytes(hdr[4..8].try_into().expect("4 bytes"));
    if version != WAL_FORMAT_VERSION {
        return Err(Error::Unsupported(format!(
            "unsupported SQLite WAL format version {version}"
        )));
    }
    let wal_page_size = u32::from_be_bytes(hdr[8..12].try_into().expect("4 bytes")) as usize;
    if wal_page_size != main_hdr.page_size {
        return Err(Error::Corrupt(format!(
            "SQLite WAL page size {wal_page_size} does not match main file page size {}",
            main_hdr.page_size
        )));
    }
    let salt1 = &hdr[16..20];
    let salt2 = &hdr[20..24];
    let hdr_cksum1 = u32::from_be_bytes(hdr[24..28].try_into().expect("4 bytes"));
    let hdr_cksum2 = u32::from_be_bytes(hdr[28..32].try_into().expect("4 bytes"));
    let (mut s0, mut s1) = sqlite_wal_checksum(&hdr[0..24], 0, 0, big_endian);
    if (s0, s1) != (hdr_cksum1, hdr_cksum2) {
        return Err(Error::Corrupt("invalid SQLite WAL header checksum".into()));
    }

    let frame_size = WAL_FRAME_HEADER_SIZE + wal_page_size;
    let mut frames: HashMap<u32, u64> = HashMap::new();
    let mut pending: Vec<(u32, u64)> = Vec::new();
    let mut effective_page_count = main_hdr.main_page_count;
    let mut frames_applied = 0u64;
    let mut pos = WAL_HEADER_SIZE as u64;
    let mut frame_hdr = [0u8; WAL_FRAME_HEADER_SIZE];
    let mut page_buf = vec![0u8; wal_page_size];

    while pos + (frame_size as u64) <= wal_len {
        file.seek(SeekFrom::Start(pos))?;
        file.read_exact(&mut frame_hdr)?;
        if &frame_hdr[8..12] != salt1 || &frame_hdr[12..16] != salt2 {
            break;
        }
        let pgno = u32::from_be_bytes(frame_hdr[0..4].try_into().expect("4 bytes"));
        if pgno == 0 {
            break;
        }
        let db_size = u32::from_be_bytes(frame_hdr[4..8].try_into().expect("4 bytes"));
        let expect_c1 = u32::from_be_bytes(frame_hdr[16..20].try_into().expect("4 bytes"));
        let expect_c2 = u32::from_be_bytes(frame_hdr[20..24].try_into().expect("4 bytes"));

        let page_offset = pos + (WAL_FRAME_HEADER_SIZE as u64);
        file.read_exact(&mut page_buf)?;
        let (ns0, ns1) = sqlite_wal_checksum(&frame_hdr[0..8], s0, s1, big_endian);
        let (ns0, ns1) = sqlite_wal_checksum(&page_buf, ns0, ns1, big_endian);
        if (ns0, ns1) != (expect_c1, expect_c2) {
            break;
        }
        s0 = ns0;
        s1 = ns1;

        pending.push((pgno, page_offset));
        if db_size > 0 {
            for (p, off) in pending.drain(..) {
                frames.insert(p, off);
                frames_applied = frames_applied.saturating_add(1);
            }
            effective_page_count = usize::try_from(db_size)
                .map_err(|_| Error::Invalid("SQLite WAL db_size overflow".into()))?;
        }
        pos += frame_size as u64;
    }

    Ok(Some(SqliteWalOverlay {
        file,
        frames,
        effective_page_count,
        frames_applied,
    }))
}

struct SqliteReader {
    file: File,
    wal: Option<SqliteWalOverlay>,
    hdr: SqliteHeader,
}

impl SqliteReader {
    fn open(path: &Path) -> Result<Self> {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();
        if file_len == 0 {
            return Err(Error::Corrupt("empty SQLite database file".into()));
        }
        if file_len < 100 {
            return Err(Error::Corrupt("truncated SQLite database header".into()));
        }
        let mut h = [0u8; 100];
        file.read_exact(&mut h)?;
        if &h[..16] != SQLITE_MAGIC {
            return Err(Error::Invalid("not a SQLite3 database file".into()));
        }
        let raw_ps = u16::from_be_bytes([h[16], h[17]]);
        let page_size = if raw_ps == 1 { 65_536 } else { raw_ps as usize };
        if !page_size.is_power_of_two() || !(512..=65_536).contains(&page_size) {
            return Err(Error::Corrupt("invalid SQLite page size".into()));
        }
        let reserved = h[20] as usize;
        let usable_size = page_size
            .checked_sub(reserved)
            .filter(|u| *u >= 480)
            .ok_or_else(|| Error::Corrupt("invalid SQLite reserved page bytes".into()))?;
        let text_encoding = u32::from_be_bytes([h[56], h[57], h[58], h[59]]);
        let encoding = SqliteEncoding::from_header_code(text_encoding)?;
        if file_len < page_size as u64 || file_len % (page_size as u64) != 0 {
            return Err(Error::Corrupt(
                "SQLite file length is not a multiple of page size".into(),
            ));
        }
        let main_page_count = usize::try_from(file_len / page_size as u64)
            .map_err(|_| Error::Invalid("SQLite file too large".into()))?;

        let mut hdr = SqliteHeader {
            page_size,
            usable_size,
            main_page_count,
            effective_page_count: main_page_count,
            encoding,
        };
        let wal = load_wal_overlay(path, &hdr)?;
        if let Some(overlay) = &wal
            && overlay.frames_applied > 0
        {
            hdr.effective_page_count = overlay.effective_page_count;
        }
        let mut reader = Self { file, wal, hdr };

        // Refresh header fields from WAL-overlaid page 1 if page 1 was updated in WAL.
        if reader
            .wal
            .as_ref()
            .is_some_and(|w| w.frames.contains_key(&1))
        {
            let p1 = reader.read_page(1)?;
            if p1.len() < 100 || &p1[..16] != SQLITE_MAGIC {
                return Err(Error::Corrupt("corrupt SQLite page 1 in WAL".into()));
            }
            let r_ps = u16::from_be_bytes([p1[16], p1[17]]);
            let wal_ps = if r_ps == 1 { 65_536 } else { r_ps as usize };
            if wal_ps != reader.hdr.page_size {
                return Err(Error::Corrupt(
                    "SQLite WAL altered page_size mismatch".into(),
                ));
            }
            let resv = p1[20] as usize;
            reader.hdr.usable_size = wal_ps
                .checked_sub(resv)
                .filter(|u| *u >= 480)
                .ok_or_else(|| Error::Corrupt("invalid SQLite WAL reserved bytes".into()))?;
            let enc_code = u32::from_be_bytes([p1[56], p1[57], p1[58], p1[59]]);
            reader.hdr.encoding = SqliteEncoding::from_header_code(enc_code)?;
        }
        Ok(reader)
    }

    fn wal_frames_applied(&self) -> u64 {
        self.wal.as_ref().map_or(0, |w| w.frames_applied)
    }

    fn read_page(&mut self, page_no: u32) -> Result<Vec<u8>> {
        if page_no == 0 || (page_no as usize) > self.hdr.effective_page_count {
            return Err(Error::Corrupt(format!(
                "SQLite page {page_no} out of range (pages={})",
                self.hdr.effective_page_count
            )));
        }
        let mut buf = vec![0u8; self.hdr.page_size];
        if let Some(wal) = &mut self.wal
            && let Some(&wal_offset) = wal.frames.get(&page_no)
        {
            wal.file.seek(SeekFrom::Start(wal_offset))?;
            wal.file.read_exact(&mut buf)?;
            return Ok(buf);
        }
        if (page_no as usize) > self.hdr.main_page_count {
            return Err(Error::Corrupt(format!(
                "SQLite page {page_no} exceeds main file pages ({}) without WAL frame",
                self.hdr.main_page_count
            )));
        }
        let offset = (u64::from(page_no) - 1) * (self.hdr.page_size as u64);
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn assemble_overflow(
        &mut self,
        mut first_page: u32,
        payload: &mut Vec<u8>,
        total_len: usize,
    ) -> Result<()> {
        let mut visited = HashSet::new();
        let chunk_cap = self.hdr.usable_size.saturating_sub(4);
        if chunk_cap == 0 {
            return Err(Error::Corrupt(
                "SQLite usable size too small for overflow".into(),
            ));
        }
        while payload.len() < total_len {
            if first_page == 0 || !visited.insert(first_page) {
                return Err(Error::Corrupt(
                    "corrupt or cyclic SQLite overflow chain".into(),
                ));
            }
            let ov_page = self.read_page(first_page)?;
            let next = u32::from_be_bytes(ov_page[..4].try_into().expect("4 bytes"));
            let take = (total_len - payload.len()).min(chunk_cap);
            if 4 + take > ov_page.len() {
                return Err(Error::Corrupt("SQLite overflow page truncated".into()));
            }
            payload.extend_from_slice(&ov_page[4..4 + take]);
            first_page = next;
        }
        Ok(())
    }

    fn read_cell_payload(
        &mut self,
        page: &[u8],
        mut off: usize,
        has_rowid: bool,
        max_local: usize,
        min_local: usize,
    ) -> Result<(Option<i64>, Vec<Value>)> {
        let u = self.hdr.usable_size;
        if off >= u {
            return Err(Error::Corrupt("SQLite cell offset out of bounds".into()));
        }
        let (payload_u64, n1) = read_varint(&page[off..u])?;
        off += n1;
        let rowid = if has_rowid {
            let (rid_u64, n2) = read_varint(&page[off..u])?;
            off += n2;
            Some(rid_u64 as i64)
        } else {
            None
        };
        let payload_len = usize::try_from(payload_u64)
            .ok()
            .filter(|l| *l <= MAX_SQLITE_PAYLOAD)
            .ok_or_else(|| Error::Corrupt("oversized SQLite record payload".into()))?;
        let local_len = if payload_len <= max_local {
            payload_len
        } else {
            let k = min_local + ((payload_len - min_local) % (u - 4));
            if k <= max_local { k } else { min_local }
        };
        if off + local_len > u {
            return Err(Error::Corrupt(
                "SQLite cell local payload out of bounds".into(),
            ));
        }
        let mut payload = Vec::with_capacity(payload_len);
        payload.extend_from_slice(&page[off..off + local_len]);
        if payload_len > local_len {
            if off + local_len + 4 > u {
                return Err(Error::Corrupt(
                    "missing SQLite overflow page pointer".into(),
                ));
            }
            let first_ov = u32::from_be_bytes(
                page[off + local_len..off + local_len + 4]
                    .try_into()
                    .expect("4 bytes"),
            );
            self.assemble_overflow(first_ov, &mut payload, payload_len)?;
        }
        let row = decode_record_payload(&payload, self.hdr.encoding)?;
        Ok((rowid, row))
    }

    fn stream_btree<F>(&mut self, rootpage: u32, mut on_row: F) -> Result<()>
    where
        F: FnMut(Option<i64>, Vec<Value>) -> Result<()>,
    {
        let mut visited_pages = HashSet::new();
        self.walk_btree(rootpage, 0, &mut visited_pages, &mut on_row)
    }

    fn walk_btree<F>(
        &mut self,
        page_no: u32,
        depth: usize,
        visited_pages: &mut HashSet<u32>,
        on_row: &mut F,
    ) -> Result<()>
    where
        F: FnMut(Option<i64>, Vec<Value>) -> Result<()>,
    {
        if depth > MAX_BTREE_DEPTH || !visited_pages.insert(page_no) {
            return Err(Error::Corrupt("corrupt or cyclic SQLite B-tree".into()));
        }
        let page = self.read_page(page_no)?;
        let hdr_off = if page_no == 1 { 100 } else { 0 };
        if hdr_off + 8 > self.hdr.usable_size {
            return Err(Error::Corrupt(
                "SQLite B-tree page header out of bounds".into(),
            ));
        }
        let u = self.hdr.usable_size;
        let page_type = page[hdr_off];
        let cell_count = u16::from_be_bytes([page[hdr_off + 3], page[hdr_off + 4]]) as usize;
        match page_type {
            0x05 => {
                // Interior table B-tree page
                if hdr_off + 12 > u {
                    return Err(Error::Corrupt(
                        "truncated SQLite interior B-tree header".into(),
                    ));
                }
                let rightmost =
                    u32::from_be_bytes(page[hdr_off + 8..hdr_off + 12].try_into().expect("4"));
                let ptr_start = hdr_off + 12;
                let ptr_end = ptr_start + cell_count * 2;
                if ptr_end > u {
                    return Err(Error::Corrupt(
                        "SQLite cell pointer array out of bounds".into(),
                    ));
                }
                let mut children = Vec::with_capacity(cell_count + 1);
                for idx in 0..cell_count {
                    let off = u16::from_be_bytes([
                        page[ptr_start + idx * 2],
                        page[ptr_start + idx * 2 + 1],
                    ]) as usize;
                    if off + 4 > u {
                        return Err(Error::Corrupt("SQLite interior cell out of bounds".into()));
                    }
                    let left_child = u32::from_be_bytes(page[off..off + 4].try_into().expect("4"));
                    children.push(left_child);
                }
                children.push(rightmost);
                for child in children {
                    self.walk_btree(child, depth + 1, visited_pages, on_row)?;
                }
                Ok(())
            }
            0x0D => {
                // Leaf table B-tree page
                let ptr_start = hdr_off + 8;
                let ptr_end = ptr_start + cell_count * 2;
                if ptr_end > u {
                    return Err(Error::Corrupt(
                        "SQLite leaf cell pointer array out of bounds".into(),
                    ));
                }
                let max_local = u - 35;
                let min_local = ((u - 12) * 32 / 255) - 23;
                for idx in 0..cell_count {
                    let off = u16::from_be_bytes([
                        page[ptr_start + idx * 2],
                        page[ptr_start + idx * 2 + 1],
                    ]) as usize;
                    let (rowid, row) =
                        self.read_cell_payload(&page, off, true, max_local, min_local)?;
                    on_row(rowid, row)?;
                }
                Ok(())
            }
            0x02 => {
                // Interior index B-tree page (WITHOUT ROWID non-leaf): in-order traversal
                if hdr_off + 12 > u {
                    return Err(Error::Corrupt(
                        "truncated SQLite interior index B-tree header".into(),
                    ));
                }
                let rightmost =
                    u32::from_be_bytes(page[hdr_off + 8..hdr_off + 12].try_into().expect("4"));
                let ptr_start = hdr_off + 12;
                let ptr_end = ptr_start + cell_count * 2;
                if ptr_end > u {
                    return Err(Error::Corrupt(
                        "SQLite interior index pointer array out of bounds".into(),
                    ));
                }
                let max_local = ((u - 12) * 64 / 255) - 23;
                let min_local = ((u - 12) * 32 / 255) - 23;
                for idx in 0..cell_count {
                    let off = u16::from_be_bytes([
                        page[ptr_start + idx * 2],
                        page[ptr_start + idx * 2 + 1],
                    ]) as usize;
                    if off + 4 > u {
                        return Err(Error::Corrupt(
                            "SQLite interior index cell out of bounds".into(),
                        ));
                    }
                    let left_child = u32::from_be_bytes(page[off..off + 4].try_into().expect("4"));
                    self.walk_btree(left_child, depth + 1, visited_pages, on_row)?;
                    let (_, row) =
                        self.read_cell_payload(&page, off + 4, false, max_local, min_local)?;
                    on_row(None, row)?;
                }
                self.walk_btree(rightmost, depth + 1, visited_pages, on_row)
            }
            0x0A => {
                // Leaf index B-tree page (WITHOUT ROWID leaf)
                let ptr_start = hdr_off + 8;
                let ptr_end = ptr_start + cell_count * 2;
                if ptr_end > u {
                    return Err(Error::Corrupt(
                        "SQLite leaf index pointer array out of bounds".into(),
                    ));
                }
                let max_local = ((u - 12) * 64 / 255) - 23;
                let min_local = ((u - 12) * 32 / 255) - 23;
                for idx in 0..cell_count {
                    let off = u16::from_be_bytes([
                        page[ptr_start + idx * 2],
                        page[ptr_start + idx * 2 + 1],
                    ]) as usize;
                    let (_, row) =
                        self.read_cell_payload(&page, off, false, max_local, min_local)?;
                    on_row(None, row)?;
                }
                Ok(())
            }
            other => Err(Error::Corrupt(format!(
                "unexpected SQLite B-tree page type {other:#x}"
            ))),
        }
    }

    fn list_schema_objects(&mut self) -> Result<SqliteSchemaInventory> {
        let mut inv = SqliteSchemaInventory::default();
        let mut seq_rootpage: Option<u32> = None;
        let mut raw_schema = Vec::new();
        self.stream_btree(1, |_, row| {
            raw_schema.push(row);
            Ok(())
        })?;

        for row in raw_schema {
            if row.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = row.first() else {
                continue;
            };
            let (Some(Value::Text(name)), tbl_opt, root_opt, sql_opt) =
                (row.get(1), row.get(2), row.get(3), row.get(4))
            else {
                continue;
            };
            let tbl_name = match tbl_opt {
                Some(Value::Text(t)) => t.clone(),
                _ => name.clone(),
            };
            let root = match root_opt {
                Some(Value::Integer(r)) => *r,
                _ => 0,
            };
            let sql = match sql_opt {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            };

            match obj_type.as_str() {
                "table" => {
                    if name == "sqlite_sequence" && root >= 2 {
                        seq_rootpage = u32::try_from(root).ok();
                        continue;
                    }
                    if name.starts_with("sqlite_") {
                        continue;
                    }
                    let is_virtual = root == 0
                        || sql.as_deref().is_some_and(|s| {
                            s.trim_start()
                                .to_ascii_uppercase()
                                .starts_with("CREATE VIRTUAL TABLE")
                        });
                    if is_virtual {
                        inv.warnings.push(MigrationWarning {
                            object_type: "table".into(),
                            object_name: name.clone(),
                            message: "virtual table skipped during migration".into(),
                        });
                        continue;
                    }
                    if root < 2 {
                        continue;
                    }
                    let Some(sql) = sql else {
                        continue;
                    };
                    let rootpage = u32::try_from(root)
                        .map_err(|_| Error::Corrupt("invalid SQLite rootpage".into()))?;
                    inv.tables.push(SqliteTableMeta {
                        name: name.clone(),
                        rootpage,
                        sql,
                    });
                }
                "index" => {
                    if !name.starts_with("sqlite_")
                        && let Some(sql) = sql
                    {
                        inv.indexes.push(SqliteObjectMeta {
                            name: name.clone(),
                            table_name: tbl_name.to_lowercase(),
                            sql,
                        });
                    }
                }
                "view" => {
                    if let Some(sql) = sql {
                        inv.views.push(SqliteObjectMeta {
                            name: name.clone(),
                            table_name: tbl_name.to_lowercase(),
                            sql,
                        });
                    }
                }
                "trigger" => {
                    inv.warnings.push(MigrationWarning {
                        object_type: "trigger".into(),
                        object_name: name.clone(),
                        message: "SQLite trigger skipped (implement in application layer)".into(),
                    });
                }
                _ => {}
            }
        }

        if let Some(seq_rp) = seq_rootpage {
            self.stream_btree(seq_rp, |_, row| {
                if let (Some(Value::Text(tname)), Some(Value::Integer(seq))) =
                    (row.first(), row.get(1))
                {
                    inv.sequences.insert(tname.to_lowercase(), *seq);
                }
                Ok(())
            })?;
        }

        Ok(inv)
    }

    fn resolve_table_spec(
        &mut self,
        meta: &SqliteTableMeta,
        warnings: &mut Vec<MigrationWarning>,
    ) -> Result<SqliteTableSpec> {
        let mut spec = parse_sqlite_table_spec(&meta.sql, &meta.name, warnings)?;

        // If any column had no declared type in SQLite DDL, stream once to infer types.
        if spec.columns.iter().any(|c| c.data_type.is_none()) {
            let mut inferred: Vec<Option<DataType>> =
                spec.columns.iter().map(|c| c.data_type).collect();
            let col_count = spec.columns.len();
            let perm = spec.record_to_table_col.clone();
            let pk_flags: Vec<bool> = spec.columns.iter().map(|c| c.is_integer_pk).collect();
            self.stream_btree(meta.rootpage, |rowid, vals| {
                let ordered =
                    reorder_sqlite_row(vals, rowid, col_count, perm.as_deref(), &pk_flags);
                for (i, val) in ordered.into_iter().enumerate() {
                    if inferred[i].is_none()
                        && let Some(ty) = val.data_type()
                    {
                        inferred[i] = Some(match inferred[i] {
                            None => ty,
                            Some(prev) => super::csv::widen_type(prev, ty),
                        });
                    }
                }
                Ok(())
            })?;
            for (c, inf) in spec.columns.iter_mut().zip(inferred) {
                if c.data_type.is_none() {
                    c.data_type = Some(inf.unwrap_or(DataType::Text));
                    if let Some(def) = c.default_expr.take() {
                        if let Some(norm) = normalize_constant_default(&def, c.data_type) {
                            c.default_expr = Some(norm);
                        } else {
                            warnings.push(MigrationWarning {
                                object_type: "default".into(),
                                object_name: format!("{}.{}", spec.target_name, c.name),
                                message: format!(
                                    "DEFAULT ({def}) incompatible with inferred type skipped"
                                ),
                            });
                        }
                    }
                }
            }
        }

        Ok(spec)
    }

    fn stream_table_rows<F>(&mut self, spec: &SqliteTableSpec, mut on_row: F) -> Result<()>
    where
        F: FnMut(Vec<Value>) -> Result<()>,
    {
        let col_count = spec.columns.len();
        let perm = spec.record_to_table_col.clone();
        let pk_flags: Vec<bool> = spec.columns.iter().map(|c| c.is_integer_pk).collect();
        let targets: Vec<DataType> = spec
            .columns
            .iter()
            .map(|c| c.data_type.unwrap_or(DataType::Text))
            .collect();

        self.stream_btree(spec.rootpage, |rowid, vals| {
            let mut ordered =
                reorder_sqlite_row(vals, rowid, col_count, perm.as_deref(), &pk_flags);
            for (idx, &target_ty) in targets.iter().enumerate() {
                ordered[idx] = coerce_sqlite_value(
                    std::mem::replace(&mut ordered[idx], Value::Null),
                    target_ty,
                )?;
            }
            on_row(ordered)
        })
    }
}

fn reorder_sqlite_row(
    mut vals: Vec<Value>,
    rowid: Option<i64>,
    col_count: usize,
    perm: Option<&[usize]>,
    pk_flags: &[bool],
) -> Vec<Value> {
    if vals.len() < col_count {
        vals.resize(col_count, Value::Null);
    } else if vals.len() > col_count {
        vals.truncate(col_count);
    }
    let mut ordered = if let Some(perm) = perm {
        let mut out = vec![Value::Null; col_count];
        for (src_idx, &dst_col) in perm.iter().enumerate() {
            if src_idx < vals.len() && dst_col < col_count {
                out[dst_col] = std::mem::replace(&mut vals[src_idx], Value::Null);
            }
        }
        out
    } else {
        vals
    };
    if let Some(rid) = rowid {
        for (idx, &is_ipk) in pk_flags.iter().enumerate() {
            if is_ipk && ordered[idx] == Value::Null {
                ordered[idx] = Value::Integer(rid);
            }
        }
    }
    ordered
}

fn read_varint(buf: &[u8]) -> Result<(u64, usize)> {
    let mut val = 0u64;
    for (i, &b) in buf.iter().take(8).enumerate() {
        val = (val << 7) | u64::from(b & 0x7F);
        if b & 0x80 == 0 {
            return Ok((val, i + 1));
        }
    }
    if buf.len() < 9 {
        return Err(Error::Corrupt("truncated SQLite varint".into()));
    }
    val = (val << 8) | u64::from(buf[8]);
    Ok((val, 9))
}

fn decode_sqlite_text(raw: &[u8], enc: SqliteEncoding) -> Result<String> {
    match enc {
        SqliteEncoding::Utf8 => std::str::from_utf8(raw)
            .map(str::to_string)
            .map_err(|_| Error::Corrupt("invalid UTF-8 in SQLite text column".into())),
        SqliteEncoding::Utf16Le | SqliteEncoding::Utf16Be => {
            if !raw.len().is_multiple_of(2) {
                return Err(Error::Corrupt(
                    "odd byte length in SQLite UTF-16 text column".into(),
                ));
            }
            let units: Vec<u16> = raw
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| {
                    if enc == SqliteEncoding::Utf16Le {
                        u16::from_le_bytes(*c)
                    } else {
                        u16::from_be_bytes(*c)
                    }
                })
                .collect();
            String::from_utf16(&units).map_err(|_| {
                Error::Corrupt("invalid UTF-16 code unit in SQLite text column".into())
            })
        }
    }
}

fn decode_record_payload(payload: &[u8], enc: SqliteEncoding) -> Result<Vec<Value>> {
    let (hdr_len_u64, mut pos) = read_varint(payload)?;
    let hdr_len = usize::try_from(hdr_len_u64)
        .ok()
        .filter(|h| *h >= pos && *h <= payload.len())
        .ok_or_else(|| Error::Corrupt("invalid SQLite record header length".into()))?;
    let mut serial_types = Vec::new();
    while pos < hdr_len {
        let (st, n) = read_varint(&payload[pos..hdr_len])?;
        pos += n;
        serial_types.push(st);
    }

    let mut body_pos = hdr_len;
    let mut values = Vec::with_capacity(serial_types.len());
    for st in serial_types {
        let v = match st {
            0 => Value::Null,
            1 => {
                let s = read_body_bytes(payload, &mut body_pos, 1)?;
                Value::Integer(i64::from(s[0] as i8))
            }
            2 => {
                let s = read_body_bytes(payload, &mut body_pos, 2)?;
                Value::Integer(i64::from(i16::from_be_bytes([s[0], s[1]])))
            }
            3 => {
                let s = read_body_bytes(payload, &mut body_pos, 3)?;
                let raw = (u32::from(s[0]) << 16) | (u32::from(s[1]) << 8) | u32::from(s[2]);
                let signed = if raw & 0x0080_0000 != 0 {
                    (raw | 0xFF00_0000) as i32
                } else {
                    raw as i32
                };
                Value::Integer(i64::from(signed))
            }
            4 => {
                let s = read_body_bytes(payload, &mut body_pos, 4)?;
                Value::Integer(i64::from(i32::from_be_bytes(s.try_into().expect("4"))))
            }
            5 => {
                let s = read_body_bytes(payload, &mut body_pos, 6)?;
                let mut raw = 0u64;
                for &b in s {
                    raw = (raw << 8) | u64::from(b);
                }
                if raw & (1u64 << 47) != 0 {
                    raw |= 0xFFFF_0000_0000_0000;
                }
                Value::Integer(raw as i64)
            }
            6 => {
                let s = read_body_bytes(payload, &mut body_pos, 8)?;
                Value::Integer(i64::from_be_bytes(s.try_into().expect("8")))
            }
            7 => {
                let s = read_body_bytes(payload, &mut body_pos, 8)?;
                let f = f64::from_be_bytes(s.try_into().expect("8"));
                if f.is_nan() {
                    Value::Null
                } else if f.is_infinite() {
                    return Err(Error::Unsupported(
                        "nonfinite SQLite float cannot be imported".into(),
                    ));
                } else {
                    Value::Float(f)
                }
            }
            8 => Value::Integer(0),
            9 => Value::Integer(1),
            10 | 11 => {
                return Err(Error::Corrupt("reserved SQLite serial type".into()));
            }
            n if n >= 12 && n % 2 == 0 => {
                let len = usize::try_from((n - 12) / 2)
                    .map_err(|_| Error::Corrupt("SQLite blob length overflow".into()))?;
                let s = read_body_bytes(payload, &mut body_pos, len)?;
                Value::Blob(s.to_vec())
            }
            n => {
                let len = usize::try_from((n - 13) / 2)
                    .map_err(|_| Error::Corrupt("SQLite text length overflow".into()))?;
                let s = read_body_bytes(payload, &mut body_pos, len)?;
                Value::Text(decode_sqlite_text(s, enc)?)
            }
        };
        values.push(v);
    }
    Ok(values)
}

fn read_body_bytes<'a>(payload: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .filter(|e| *e <= payload.len())
        .ok_or_else(|| Error::Corrupt("truncated SQLite record value".into()))?;
    let slice = &payload[*pos..end];
    *pos = end;
    Ok(slice)
}

// ---------------------------------------------------------------------------
// Schema Inventory, Full DDL Parsing & FK Topological Sorting
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct SqliteTableMeta {
    name: String,
    rootpage: u32,
    sql: String,
}

#[derive(Clone, Debug)]
struct SqliteObjectMeta {
    name: String,
    table_name: String,
    sql: String,
}

#[derive(Default)]
struct SqliteSchemaInventory {
    tables: Vec<SqliteTableMeta>,
    indexes: Vec<SqliteObjectMeta>,
    views: Vec<SqliteObjectMeta>,
    sequences: HashMap<String, i64>,
    warnings: Vec<MigrationWarning>,
}

#[derive(Clone, Debug)]
struct SqliteColumnDef {
    name: String,
    data_type: Option<DataType>,
    is_integer_pk: bool,
    autoincrement: bool,
    not_null: bool,
    unique: bool,
    default_expr: Option<ast::Expr>,
    checks: Vec<ast::Expr>,
}

#[derive(Clone, Debug)]
struct SqliteForeignKeySpec {
    columns: Vec<String>,
    ref_table: String,
    ref_columns: Vec<String>,
    on_delete_cascade: bool,
}

#[derive(Clone, Debug)]
struct SqliteTableSpec {
    target_name: String,
    rootpage: u32,
    columns: Vec<SqliteColumnDef>,
    primary_key_cols: Vec<String>,
    unique_constraints: Vec<Vec<String>>,
    checks: Vec<ast::Expr>,
    foreign_keys: Vec<SqliteForeignKeySpec>,
    has_autoincrement: bool,
    record_to_table_col: Option<Vec<usize>>,
}

impl SqliteTableSpec {
    fn col_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    fn has_unique_key(&self, cols: &[String]) -> bool {
        if self.primary_key_cols == cols {
            return true;
        }
        if cols.len() == 1
            && let Some(c) = self.columns.iter().find(|c| c.name == cols[0])
            && (c.unique || c.is_integer_pk)
        {
            return true;
        }
        self.unique_constraints.iter().any(|u| u == cols)
    }

    fn column_type(&self, name: &str) -> Option<DataType> {
        self.columns
            .iter()
            .find(|c| c.name == name)
            .and_then(|c| c.data_type)
    }
}

fn strip_sqlite_table_suffix(sql: &str) -> (String, bool) {
    let mut s = sql.trim().trim_end_matches(';').trim().to_string();
    let mut without_rowid = false;
    loop {
        let upper = s.to_ascii_uppercase();
        if upper.ends_with("WITHOUT ROWID") {
            without_rowid = true;
            let cut = s.len() - "WITHOUT ROWID".len();
            s = s[..cut].trim().trim_end_matches(',').trim().to_string();
        } else if upper.ends_with("STRICT") {
            let cut = s.len() - "STRICT".len();
            let before = &s[..cut];
            if before.ends_with(|c: char| c.is_whitespace() || c == ')' || c == ',') {
                s = before.trim().trim_end_matches(',').trim().to_string();
                continue;
            }
            break;
        } else {
            break;
        }
    }
    (s, without_rowid)
}

fn map_sqlite_type(dt: &ast::DataType) -> (Option<DataType>, bool) {
    let raw = dt.to_string().to_ascii_uppercase();
    let base = raw.split('(').next().unwrap_or(&raw).trim();
    if base.is_empty() {
        return (None, false);
    }
    let is_exact_integer = matches!(
        base,
        "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "INT2" | "INT4" | "INT8"
    );
    if base.contains("INT") {
        (Some(DataType::Integer), is_exact_integer)
    } else if base.contains("BOOL") {
        (Some(DataType::Boolean), false)
    } else if base.contains("REAL")
        || base.contains("FLOA")
        || base.contains("DOUB")
        || base.contains("DEC")
        || base.contains("NUM")
    {
        (Some(DataType::Float), false)
    } else if base.contains("BLOB") {
        (Some(DataType::Blob), false)
    } else {
        (Some(DataType::Text), false)
    }
}

fn normalize_sqlite_ident(id: &ast::Ident) -> String {
    if id.quote_style.is_some() {
        id.value.clone()
    } else {
        id.value.to_lowercase()
    }
}

fn normalize_constant_default(e: &ast::Expr, col_ty: Option<DataType>) -> Option<ast::Expr> {
    match e {
        ast::Expr::Nested(inner) => normalize_constant_default(inner, col_ty),
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Null => Some(e.clone()),
            ast::Value::Boolean(_) => matches!(col_ty, Some(DataType::Boolean)).then(|| e.clone()),
            ast::Value::SingleQuotedString(_) => {
                matches!(col_ty, Some(DataType::Text) | None).then(|| e.clone())
            }
            ast::Value::HexStringLiteral(_) => {
                matches!(col_ty, Some(DataType::Blob)).then(|| e.clone())
            }
            ast::Value::Number(raw, false) => match col_ty {
                Some(DataType::Integer) | None => {
                    (!raw.contains(['.', 'e', 'E'])).then(|| e.clone())
                }
                Some(DataType::Float) => {
                    if raw.contains(['.', 'e', 'E']) {
                        Some(e.clone())
                    } else if let Ok(i) = raw.parse::<i64>() {
                        Some(ast::Expr::value(ast::Value::Number(
                            format!("{i}.0"),
                            false,
                        )))
                    } else {
                        None
                    }
                }
                Some(DataType::Boolean) => match raw.as_str() {
                    "0" => Some(ast::Expr::value(ast::Value::Boolean(false))),
                    "1" => Some(ast::Expr::value(ast::Value::Boolean(true))),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        },
        ast::Expr::UnaryOp {
            op: op @ (ast::UnaryOperator::Plus | ast::UnaryOperator::Minus),
            expr,
        } => {
            let inner = normalize_constant_default(expr, col_ty)?;
            Some(ast::Expr::UnaryOp {
                op: *op,
                expr: Box::new(inner),
            })
        }
        _ => None,
    }
}

fn extract_sqlite_fk(
    fk: &ast::ForeignKeyConstraint,
    cols: Vec<String>,
    table_name: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> Option<SqliteForeignKeySpec> {
    if fk.index_name.is_some()
        || fk.characteristics.is_some()
        || !matches!(
            fk.on_update,
            None | Some(ast::ReferentialAction::Restrict | ast::ReferentialAction::NoAction)
        )
    {
        warnings.push(MigrationWarning {
            object_type: "foreign_key".into(),
            object_name: table_name.to_string(),
            message: "unsupported ON UPDATE or FK modifier; FK dropped".into(),
        });
        return None;
    }
    let on_delete_cascade = match fk.on_delete {
        None | Some(ast::ReferentialAction::Restrict | ast::ReferentialAction::NoAction) => false,
        Some(ast::ReferentialAction::Cascade) => true,
        Some(other) => {
            warnings.push(MigrationWarning {
                object_type: "foreign_key".into(),
                object_name: table_name.to_string(),
                message: format!("unsupported ON DELETE {other}; FK dropped"),
            });
            return None;
        }
    };
    let ref_table = fk
        .foreign_table
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(normalize_sqlite_ident)?
        .to_lowercase();
    let ref_columns = fk
        .referred_columns
        .iter()
        .map(|c| normalize_sqlite_ident(c).to_lowercase())
        .collect();
    Some(SqliteForeignKeySpec {
        columns: cols,
        ref_table,
        ref_columns,
        on_delete_cascade,
    })
}

fn parse_sqlite_table_spec(
    raw_sql: &str,
    table_name: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> Result<SqliteTableSpec> {
    let (cleaned, without_rowid) = strip_sqlite_table_suffix(raw_sql);
    let (stmt, _) = opendb_sql::relational_syntax(&cleaned)?;
    let ast::Statement::CreateTable(ct) = *stmt else {
        return Err(Error::Corrupt(format!(
            "SQLite schema entry for '{table_name}' is not CREATE TABLE"
        )));
    };

    let target_name = table_name.to_lowercase();
    let mut table_pk_cols: Vec<String> = Vec::new();
    let mut unique_constraints: Vec<Vec<String>> = Vec::new();
    let mut table_checks: Vec<ast::Expr> = Vec::new();
    let mut foreign_keys: Vec<SqliteForeignKeySpec> = Vec::new();

    for constraint in &ct.constraints {
        match constraint {
            ast::TableConstraint::PrimaryKey(p) => {
                table_pk_cols = p
                    .columns
                    .iter()
                    .map(|ic| match &ic.column.expr {
                        ast::Expr::Identifier(id) => normalize_sqlite_ident(id).to_lowercase(),
                        other => other.to_string().trim_matches('"').to_lowercase(),
                    })
                    .collect();
            }
            ast::TableConstraint::Unique(u) => {
                let ucols: Vec<String> = u
                    .columns
                    .iter()
                    .map(|ic| match &ic.column.expr {
                        ast::Expr::Identifier(id) => normalize_sqlite_ident(id).to_lowercase(),
                        other => other.to_string().trim_matches('"').to_lowercase(),
                    })
                    .collect();
                if !ucols.is_empty() {
                    unique_constraints.push(ucols);
                }
            }
            ast::TableConstraint::Check(chk) => {
                table_checks.push((*chk.expr).clone());
            }
            ast::TableConstraint::ForeignKey(fk) => {
                let cols: Vec<String> = fk
                    .columns
                    .iter()
                    .map(|id| normalize_sqlite_ident(id).to_lowercase())
                    .collect();
                if let Some(spec) = extract_sqlite_fk(fk, cols, &target_name, warnings) {
                    foreign_keys.push(spec);
                }
            }
            _ => {}
        }
    }

    let mut cols = Vec::with_capacity(ct.columns.len());
    let mut inline_pk_cols = Vec::new();
    let mut has_autoincrement = false;

    for col in &ct.columns {
        let cname = normalize_sqlite_ident(&col.name);
        let cname_lower = cname.to_lowercase();
        let (mapped_ty, exact_int) = map_sqlite_type(&col.data_type);
        let mut is_col_pk = false;
        let mut not_null = false;
        let mut unique = false;
        let mut autoincrement = false;
        let mut default_expr = None;
        let mut col_checks = Vec::new();

        for opt in &col.options {
            match &opt.option {
                ast::ColumnOption::PrimaryKey(_) => is_col_pk = true,
                ast::ColumnOption::NotNull => not_null = true,
                ast::ColumnOption::Unique(_) => unique = true,
                ast::ColumnOption::Check(chk) => col_checks.push((*chk.expr).clone()),
                ast::ColumnOption::Default(e) => {
                    if let Some(norm) = normalize_constant_default(e, mapped_ty) {
                        default_expr = Some(norm);
                    } else {
                        warnings.push(MigrationWarning {
                            object_type: "default".into(),
                            object_name: format!("{target_name}.{cname}"),
                            message: format!(
                                "non-constant or type-mismatched DEFAULT ({e}) skipped"
                            ),
                        });
                    }
                }
                ast::ColumnOption::ForeignKey(fk) => {
                    if let Some(spec) =
                        extract_sqlite_fk(fk, vec![cname_lower.clone()], &target_name, warnings)
                    {
                        foreign_keys.push(spec);
                    }
                }
                ast::ColumnOption::DialectSpecific(tokens)
                    if tokens.len() == 1
                        && tokens[0].to_string().eq_ignore_ascii_case("AUTOINCREMENT") =>
                {
                    autoincrement = true;
                }
                ast::ColumnOption::Collation(coll) => {
                    warnings.push(MigrationWarning {
                        object_type: "collation".into(),
                        object_name: format!("{target_name}.{cname}"),
                        message: format!(
                            "SQLite COLLATE {coll} ignored (OpenDB uses binary UTF-8)"
                        ),
                    });
                }
                ast::ColumnOption::Generated { .. } => {
                    warnings.push(MigrationWarning {
                        object_type: "column".into(),
                        object_name: format!("{target_name}.{cname}"),
                        message: "generated column treated as materialized column".into(),
                    });
                }
                _ => {}
            }
        }
        if is_col_pk {
            inline_pk_cols.push(cname_lower.clone());
        }
        let is_pk = is_col_pk || (table_pk_cols.len() == 1 && table_pk_cols[0] == cname_lower);
        let is_integer_pk = is_pk && exact_int && !without_rowid;
        if autoincrement && is_integer_pk {
            has_autoincrement = true;
        }
        cols.push(SqliteColumnDef {
            name: cname,
            data_type: mapped_ty,
            is_integer_pk,
            autoincrement: autoincrement && is_integer_pk,
            not_null: not_null || is_integer_pk,
            unique,
            default_expr,
            checks: col_checks,
        });
    }

    let primary_key_cols = if !table_pk_cols.is_empty() {
        table_pk_cols
    } else {
        inline_pk_cols
    };
    for pk_col in &primary_key_cols {
        if let Some(col) = cols.iter_mut().find(|c| c.name.to_lowercase() == *pk_col) {
            col.not_null = true;
        }
    }

    let record_to_table_col = if without_rowid && !primary_key_cols.is_empty() {
        let mut perm = Vec::with_capacity(cols.len());
        let mut seen = vec![false; cols.len()];
        for pk_name in &primary_key_cols {
            if let Some(idx) = cols.iter().position(|c| c.name.to_lowercase() == *pk_name)
                && !seen[idx]
            {
                seen[idx] = true;
                perm.push(idx);
            }
        }
        for (idx, flag) in seen.iter().enumerate() {
            if !flag {
                perm.push(idx);
            }
        }
        Some(perm)
    } else {
        None
    };

    Ok(SqliteTableSpec {
        target_name,
        rootpage: 0,
        columns: cols,
        primary_key_cols,
        unique_constraints,
        checks: table_checks,
        foreign_keys,
        has_autoincrement,
        record_to_table_col,
    })
}

fn validate_and_toposort_specs(
    mut specs: Vec<SqliteTableSpec>,
    warnings: &mut Vec<MigrationWarning>,
) -> Vec<SqliteTableSpec> {
    let by_name: HashMap<String, SqliteTableSpec> = specs
        .iter()
        .map(|s| (s.target_name.clone(), s.clone()))
        .collect();

    // Validate FK targets exist, have compatible types & parent unique/PK keys.
    for spec in &mut specs {
        let mut valid_fks = Vec::new();
        for mut fk in std::mem::take(&mut spec.foreign_keys) {
            let Some(parent) = by_name.get(&fk.ref_table) else {
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: spec.target_name.clone(),
                    message: format!(
                        "FK target table '{}' not in migration set; FK dropped",
                        fk.ref_table
                    ),
                });
                continue;
            };
            if fk.ref_columns.is_empty() {
                if parent.primary_key_cols.len() == fk.columns.len() {
                    fk.ref_columns = parent.primary_key_cols.clone();
                } else {
                    warnings.push(MigrationWarning {
                        object_type: "foreign_key".into(),
                        object_name: spec.target_name.clone(),
                        message: format!(
                            "FK target '{}' lacks matching PK columns; FK dropped",
                            fk.ref_table
                        ),
                    });
                    continue;
                }
            }
            if !parent.has_unique_key(&fk.ref_columns) {
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: spec.target_name.clone(),
                    message: format!(
                        "FK target '{}({})' lacks UNIQUE/PK constraint; FK dropped",
                        fk.ref_table,
                        fk.ref_columns.join(",")
                    ),
                });
                continue;
            }
            let types_ok = fk.columns.len() == fk.ref_columns.len()
                && fk.columns.iter().zip(&fk.ref_columns).all(|(c, rc)| {
                    spec.column_type(c).is_some() && spec.column_type(c) == parent.column_type(rc)
                });
            if !types_ok {
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: spec.target_name.clone(),
                    message: format!(
                        "FK column types incompatible with '{}'; FK dropped",
                        fk.ref_table
                    ),
                });
                continue;
            }
            valid_fks.push(fk);
        }
        spec.foreign_keys = valid_fks;
    }

    // Kahn's topological sort (parent precedes child; self-references ignored).
    let n = specs.len();
    let idx_map: HashMap<String, usize> = specs
        .iter()
        .enumerate()
        .map(|(i, s)| (s.target_name.clone(), i))
        .collect();
    let mut indegree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (child_idx, spec) in specs.iter().enumerate() {
        let mut seen_parents = HashSet::new();
        for fk in &spec.foreign_keys {
            if let Some(&parent_idx) = idx_map.get(&fk.ref_table)
                && parent_idx != child_idx
                && seen_parents.insert(parent_idx)
            {
                indegree[child_idx] += 1;
                dependents[parent_idx].push(child_idx);
            }
        }
    }

    let mut queue: VecDeque<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    let mut order = Vec::with_capacity(n);
    let mut placed = vec![false; n];
    while let Some(u) = queue.pop_front() {
        placed[u] = true;
        order.push(u);
        for &v in &dependents[u] {
            indegree[v] -= 1;
            if indegree[v] == 0 {
                queue.push_back(v);
            }
        }
    }

    if order.len() < n {
        // Multi-table FK cycle: strip FKs involving unresolved tables so DDL succeeds cleanly.
        let unplaced_names: HashSet<String> = (0..n)
            .filter(|&i| !placed[i])
            .map(|i| specs[i].target_name.clone())
            .collect();
        for (i, is_placed) in placed.iter().enumerate() {
            if !is_placed {
                specs[i]
                    .foreign_keys
                    .retain(|fk| !unplaced_names.contains(&fk.ref_table));
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: specs[i].target_name.clone(),
                    message: "cyclic FK dependency broken (FK omitted)".into(),
                });
                order.push(i);
            }
        }
    }

    let mut ordered_specs = Vec::with_capacity(n);
    let mut slots: Vec<Option<SqliteTableSpec>> = specs.into_iter().map(Some).collect();
    for idx in order {
        if let Some(s) = slots[idx].take() {
            ordered_specs.push(s);
        }
    }
    ordered_specs
}

fn build_create_table_sql(spec: &SqliteTableSpec, include_checks: bool) -> String {
    let use_inline_pk = spec.primary_key_cols.len() == 1
        && (spec.has_autoincrement
            || spec
                .columns
                .iter()
                .find(|c| c.name.to_lowercase() == spec.primary_key_cols[0])
                .is_some_and(|c| c.is_integer_pk));

    let mut parts: Vec<String> = Vec::with_capacity(spec.columns.len() + 4);
    for col in &spec.columns {
        let dt = col.data_type.unwrap_or(DataType::Text);
        let mut decl = format!("{} {}", quote_ident(&col.name), opendb_sql_type(dt));
        let col_lower = col.name.to_lowercase();
        let is_this_inline_pk = use_inline_pk && spec.primary_key_cols[0] == col_lower;
        if is_this_inline_pk {
            decl.push_str(" PRIMARY KEY");
            if col.autoincrement {
                decl.push_str(" AUTOINCREMENT");
            }
        } else if col.not_null {
            decl.push_str(" NOT NULL");
        }
        if col.unique && !is_this_inline_pk {
            decl.push_str(" UNIQUE");
        }
        if let Some(def) = &col.default_expr {
            decl.push_str(&format!(" DEFAULT {def}"));
        }
        if include_checks {
            for chk in &col.checks {
                decl.push_str(&format!(" CHECK ({chk})"));
            }
        }
        parts.push(decl);
    }

    if !spec.primary_key_cols.is_empty() && !use_inline_pk {
        let pk_list = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("PRIMARY KEY ({pk_list})"));
    }

    for ucols in &spec.unique_constraints {
        if ucols != &spec.primary_key_cols {
            let list = ucols
                .iter()
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!("UNIQUE ({list})"));
        }
    }

    if include_checks {
        for chk in &spec.checks {
            parts.push(format!("CHECK ({chk})"));
        }
    }

    for fk in &spec.foreign_keys {
        let cols = fk
            .columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let rcols = fk
            .ref_columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let mut clause = format!(
            "FOREIGN KEY ({cols}) REFERENCES {} ({rcols})",
            quote_ident(&fk.ref_table)
        );
        if fk.on_delete_cascade {
            clause.push_str(" ON DELETE CASCADE");
        }
        parts.push(clause);
    }

    format!(
        "CREATE TABLE {} ({})",
        quote_ident(&spec.target_name),
        parts.join(", ")
    )
}

fn strip_expr_collate(expr: ast::Expr) -> ast::Expr {
    match expr {
        ast::Expr::Collate { expr, .. } => strip_expr_collate(*expr),
        ast::Expr::Nested(inner) => ast::Expr::Nested(Box::new(strip_expr_collate(*inner))),
        other => other,
    }
}

fn prepare_index_sql(raw_sql: &str, expected_table: &str) -> Result<String> {
    let (stmt, _) = opendb_sql::relational_syntax(raw_sql)?;
    let ast::Statement::CreateIndex(mut ci) = *stmt else {
        return Err(Error::Invalid("expected CREATE INDEX".into()));
    };
    let name_ident = ci
        .name
        .as_ref()
        .and_then(|n| n.0.last())
        .and_then(|p| p.as_ident())
        .map(normalize_sqlite_ident)
        .ok_or_else(|| Error::Invalid("CREATE INDEX missing name".into()))?;
    ci.name = Some(ast::ObjectName(vec![ast::ObjectNamePart::Identifier(
        ast::Ident::new(name_ident),
    )]));
    ci.table_name = ast::ObjectName(vec![ast::ObjectNamePart::Identifier(ast::Ident::new(
        expected_table.to_string(),
    ))]);
    for col in &mut ci.columns {
        let stripped = strip_expr_collate(col.column.expr.clone());
        col.column.expr = stripped;
    }
    ci.if_not_exists = true;
    Ok(ast::Statement::CreateIndex(ci).to_string())
}

fn coerce_sqlite_value(v: Value, target: DataType) -> Result<Value> {
    if v == Value::Null || v.data_type() == Some(target) {
        return Ok(v);
    }
    match (v, target) {
        (Value::Integer(i), DataType::Boolean) => Ok(Value::Boolean(i != 0)),
        (Value::Float(f), DataType::Integer) => Ok(Value::Integer(f as i64)),
        (Value::Blob(b), DataType::Text) => {
            Ok(Value::Text(String::from_utf8_lossy(&b).into_owned()))
        }
        (other, target) => Ok(coerce_value(other, target)),
    }
}

pub(crate) fn validate_sqlite_file(path: &Path) -> Result<()> {
    SqliteReader::open(path).map(|_| ())
}

pub(crate) fn read_sqlite_table(path: &Path, table_name: &str) -> Result<TableData> {
    let mut reader = SqliteReader::open(path)?;
    let inv = reader.list_schema_objects()?;
    let target = table_name.to_lowercase();
    let meta = inv
        .tables
        .into_iter()
        .find(|m| m.name.to_lowercase() == target)
        .ok_or_else(|| Error::Invalid(format!("table '{table_name}' not found in SQLite file")))?;
    let mut warnings = Vec::new();
    let mut spec = reader.resolve_table_spec(&meta, &mut warnings)?;
    spec.rootpage = meta.rootpage;

    let columns: Vec<(String, DataType)> = spec
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.data_type.unwrap_or(DataType::Text)))
        .collect();
    let mut rows = Vec::new();
    reader.stream_table_rows(&spec, |row| {
        rows.push(row);
        Ok(())
    })?;
    Ok(TableData { columns, rows })
}

fn opendb_sql_type(ty: DataType) -> &'static str {
    match ty {
        DataType::Integer => "INTEGER",
        DataType::Float => "DOUBLE",
        DataType::Boolean => "BOOLEAN",
        DataType::Text => "TEXT",
        DataType::Blob => "BLOB",
    }
}

fn estimate_row_bytes(row: &[Value]) -> usize {
    row.iter().fold(64, |acc, v| {
        acc.saturating_add(match v {
            Value::Text(s) => s.len(),
            Value::Blob(b) => b.len(),
            _ => 16,
        })
    })
}

fn load_filtered_sqlite_specs(
    reader: &mut SqliteReader,
    inv: &SqliteSchemaInventory,
    options: &MigrationOptions,
    warnings: &mut Vec<MigrationWarning>,
) -> Result<Vec<SqliteTableSpec>> {
    let filter_set: HashSet<String> = options.tables.iter().map(|t| t.to_lowercase()).collect();
    let available: HashSet<String> = inv.tables.iter().map(|t| t.name.to_lowercase()).collect();
    for requested in &filter_set {
        if !available.contains(requested) {
            return Err(Error::Invalid(format!(
                "table '{requested}' not found in SQLite file"
            )));
        }
    }

    let mut specs = Vec::new();
    for meta in &inv.tables {
        let lower = meta.name.to_lowercase();
        if !filter_set.is_empty() && !filter_set.contains(&lower) {
            continue;
        }
        let mut spec = reader.resolve_table_spec(meta, warnings)?;
        spec.rootpage = meta.rootpage;
        specs.push(spec);
    }
    Ok(validate_and_toposort_specs(specs, warnings))
}

impl Database {
    /// Inspects a SQLite3 database (including live `-wal`) without creating or modifying
    /// any target `.odb` file, returning expected tables, row counts, indexes, views,
    /// sequences, and compatibility warnings.
    pub fn assess_sqlite(
        sqlite_path: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        let mut reader = SqliteReader::open(sqlite_path.as_ref())?;
        let inv = reader.list_schema_objects()?;
        let mut warnings = inv.warnings.clone();
        let specs = load_filtered_sqlite_specs(&mut reader, &inv, options, &mut warnings)?;
        let selected_names: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let mut report = MigrationReport {
            dry_run: true,
            wal_frames_applied: reader.wal_frames_applied(),
            ..Default::default()
        };

        for spec in &specs {
            let mut count = 0u64;
            reader.stream_table_rows(spec, |_| {
                count = count.saturating_add(1);
                Ok(())
            })?;
            report.tables.push((spec.target_name.clone(), count));
            if options.include_sequences
                && spec.has_autoincrement
                && let Some(&seq) = inv.sequences.get(&spec.target_name)
                && seq > 0
            {
                report.sequences.push((spec.target_name.clone(), seq));
            }
        }

        if options.include_indexes {
            for idx in &inv.indexes {
                if selected_names.contains(&idx.table_name) {
                    report.indexes.push(idx.name.clone());
                }
            }
        }
        if options.include_views {
            for view in &inv.views {
                report.views.push(view.name.clone());
            }
        }
        report.warnings = warnings;
        Ok(report)
    }

    /// Reads all user tables, schemas, indexes, views, and sequences from a SQLite3 database
    /// (including live `-wal`) and imports them into this OpenDB database without libsqlite3.
    pub fn migrate_sqlite(&mut self, sqlite_path: impl AsRef<Path>) -> Result<MigrationReport> {
        self.migrate_sqlite_with_options(sqlite_path, &MigrationOptions::default())
    }

    /// Migrates a SQLite3 database with configurable batch size, table filters, dry-run,
    /// schema toggles, and streaming row-digest verification.
    pub fn migrate_sqlite_with_options(
        &mut self,
        sqlite_path: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_sqlite(sqlite_path, options);
        }

        let mut reader = SqliteReader::open(sqlite_path.as_ref())?;
        let inv = reader.list_schema_objects()?;
        let mut warnings = inv.warnings.clone();
        let specs = load_filtered_sqlite_specs(&mut reader, &inv, options, &mut warnings)?;
        let selected_names: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let caller_in_tx = self.in_transaction();
        let batch_limit = options.resolved_batch_size();
        let mut report = MigrationReport {
            dry_run: false,
            wal_frames_applied: reader.wal_frames_applied(),
            ..Default::default()
        };

        let mut digests: BTreeMap<String, (Vec<String>, u64, String)> = BTreeMap::new();

        for spec in &specs {
            let ddl = build_create_table_sql(spec, true);
            if self.execute(&ddl, &[]).is_err() {
                let fallback_ddl = build_create_table_sql(spec, false);
                self.execute(&fallback_ddl, &[])?;
                warnings.push(MigrationWarning {
                    object_type: "check".into(),
                    object_name: spec.target_name.clone(),
                    message: "unsupported CHECK expression dropped during table creation".into(),
                });
            }

            let col_count = spec.columns.len().max(1);
            let single_placeholders = vec!["?"; col_count].join(", ");
            let single_sql = format!(
                "INSERT INTO {} VALUES ({single_placeholders})",
                quote_ident(&spec.target_name)
            );
            let stmt_single = self.prepare(&single_sql)?;

            let chunk_rows = (256 / col_count).clamp(1, 32);
            let stmt_chunk = if chunk_rows > 1 {
                let row_tuple = format!("({single_placeholders})");
                let multi = vec![row_tuple; chunk_rows].join(", ");
                let chunk_sql = format!(
                    "INSERT INTO {} VALUES {multi}",
                    quote_ident(&spec.target_name)
                );
                Some(self.prepare(&chunk_sql)?)
            } else {
                None
            };

            let auto_pk_col = spec.columns.iter().position(|c| c.autoincrement);
            let mut max_auto_pk = 0i64;
            let mut total_rows = 0u64;
            let mut digest = RowDigest::new();
            let mut batch: Vec<Vec<Value>> = Vec::with_capacity(batch_limit.min(chunk_rows * 16));
            let mut batch_bytes = 0usize;

            let flush_batch = |db: &mut Database, pending: &mut Vec<Vec<Value>>| -> Result<()> {
                if pending.is_empty() {
                    return Ok(());
                }
                let owns_tx = if !caller_in_tx {
                    db.begin()?;
                    true
                } else {
                    false
                };
                let write_res = (|| -> Result<()> {
                    let mut idx = 0usize;
                    if let Some(ref sc) = stmt_chunk {
                        while idx + chunk_rows <= pending.len() {
                            let mut flat = Vec::with_capacity(chunk_rows * col_count);
                            for r in &pending[idx..idx + chunk_rows] {
                                flat.extend(r.iter().cloned());
                            }
                            db.execute_prepared(sc, &flat)?;
                            idx += chunk_rows;
                        }
                    }
                    for r in &pending[idx..] {
                        db.execute_prepared(&stmt_single, r)?;
                    }
                    Ok(())
                })();
                match write_res {
                    Ok(()) => {
                        if owns_tx {
                            db.commit()?;
                        }
                        pending.clear();
                        Ok(())
                    }
                    Err(e) => {
                        if owns_tx {
                            let _ = db.rollback();
                        }
                        Err(e)
                    }
                }
            };

            reader.stream_table_rows(spec, |row| {
                if let Some(pk_idx) = auto_pk_col
                    && let Value::Integer(pk_v) = row[pk_idx]
                    && pk_v > max_auto_pk
                {
                    max_auto_pk = pk_v;
                }
                if options.verify {
                    digest.update(&row);
                }
                batch_bytes = batch_bytes.saturating_add(estimate_row_bytes(&row));
                batch.push(row);
                total_rows = total_rows.saturating_add(1);
                if batch.len() >= batch_limit || batch_bytes >= MAX_BATCH_BYTES {
                    flush_batch(self, &mut batch)?;
                    batch_bytes = 0;
                }
                Ok(())
            })?;
            flush_batch(self, &mut batch)?;

            if options.include_sequences && spec.has_autoincrement {
                let seq_val = inv
                    .sequences
                    .get(&spec.target_name)
                    .copied()
                    .unwrap_or(0)
                    .max(max_auto_pk);
                if seq_val > 0 {
                    self.set_sql_sequence(&spec.target_name, seq_val)?;
                    report.sequences.push((spec.target_name.clone(), seq_val));
                }
            }

            report.tables.push((spec.target_name.clone(), total_rows));
            if options.verify {
                digests.insert(
                    spec.target_name.clone(),
                    (spec.col_names(), total_rows, digest.finish_hex()),
                );
            }
        }

        if options.include_indexes {
            for idx in &inv.indexes {
                if !selected_names.contains(&idx.table_name) {
                    continue;
                }
                match prepare_index_sql(&idx.sql, &idx.table_name) {
                    Ok(sql) => match self.execute(&sql, &[]) {
                        Ok(_) => report.indexes.push(idx.name.clone()),
                        Err(e) => warnings.push(MigrationWarning {
                            object_type: "index".into(),
                            object_name: idx.name.clone(),
                            message: format!("SQLite index skipped: {e}"),
                        }),
                    },
                    Err(e) => warnings.push(MigrationWarning {
                        object_type: "index".into(),
                        object_name: idx.name.clone(),
                        message: format!("unsupported SQLite index syntax skipped: {e}"),
                    }),
                }
            }
        }

        if options.include_views {
            for view in &inv.views {
                match self.execute(&view.sql, &[]) {
                    Ok(_) => report.views.push(view.name.clone()),
                    Err(e) => warnings.push(MigrationWarning {
                        object_type: "view".into(),
                        object_name: view.name.clone(),
                        message: format!("SQLite view skipped: {e}"),
                    }),
                }
            }
        }

        if options.verify {
            for (tname, (cols, expected_rows, expected_hash)) in digests {
                let v = verify_table_against_digest(
                    self,
                    &tname,
                    &cols,
                    expected_rows,
                    &expected_hash,
                )?;
                if !v.matched {
                    return Err(Error::Corrupt(format!(
                        "migration verification failed on table '{tname}': rows {}/{}, digest {}/{}",
                        v.source_rows, v.target_rows, v.source_hash, v.target_hash
                    )));
                }
                report.verified.push(v);
            }
        }

        report.warnings = warnings;
        Ok(report)
    }
}
