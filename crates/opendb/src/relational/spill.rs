//! External disk-spill operators for relational SQL queries (`ORDER BY`, `DISTINCT`,
//! `GROUP BY`, and Grace Hash Join).

use super::expr::{compare, value_bytes};
use super::query::order_value;
use super::{Result, Value};
use crate::{CancellationToken, Error, SpillOptions};
use opendb_common::{crc32c, decode_record, encode_record, sort_with_cancellation};
use std::{
    cmp::Ordering as Cmp,
    collections::BinaryHeap,
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Write},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT_SPILL_DIR: AtomicU64 = AtomicU64::new(0);
const MAX_SPILL_RECORD: usize = 32 * 1024 * 1024;
const IO_BUF_BYTES: usize = 64 * 1024;

pub(super) type PartitionEntries = Vec<(Vec<u8>, Vec<Value>)>;

#[derive(Clone, Debug)]
pub(super) struct SpillRun {
    id: u64,
    bytes: u64,
    rows: u64,
}

/// Manages temporary spill files under a private `0o700` directory with strict
/// disk-space accounting and automatic RAII cleanup.
pub(super) struct SpillSpace {
    options: SpillOptions,
    root: Option<PathBuf>,
    used: u64,
    next_file: u64,
}

impl SpillSpace {
    pub(super) fn new(options: SpillOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            options,
            root: None,
            used: 0,
            next_file: 0,
        })
    }

    pub(super) fn merge_fan_in(&self) -> usize {
        self.options.merge_fan_in.max(2)
    }

    pub(super) fn partition_count(&self) -> usize {
        self.options.merge_fan_in.clamp(4, 32)
    }

    fn ensure_dir(&mut self) -> Result<()> {
        if self.root.is_some() {
            return Ok(());
        }
        let parent = fs::canonicalize(&self.options.directory)?;
        for _ in 0..1024 {
            let seq = NEXT_SPILL_DIR.fetch_add(1, Ordering::Relaxed);
            let dir = parent.join(format!("opendb-rel-spill-{}-{seq}", std::process::id()));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&dir) {
                Ok(()) => {
                    self.root = Some(dir);
                    return Ok(());
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "unable to create unique spill directory",
        )))
    }

    fn run_path(&self, id: u64) -> PathBuf {
        self.root
            .as_ref()
            .expect("spill directory created")
            .join(format!("part-{id}.bin"))
    }

    fn reserve(&mut self, bytes: u64) -> Result<()> {
        let next = self
            .used
            .checked_add(bytes)
            .filter(|n| *n <= self.options.max_bytes)
            .ok_or_else(|| Error::Invalid("relational spill disk budget exceeded".into()))?;
        self.used = next;
        Ok(())
    }

    fn release(&mut self, bytes: u64) {
        self.used = self.used.saturating_sub(bytes);
    }

    fn create_file(&mut self) -> Result<(u64, BufWriter<File>)> {
        self.ensure_dir()?;
        let id = self.next_file;
        self.next_file = self
            .next_file
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("spill file id overflow".into()))?;
        let mut open = OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.mode(0o600);
        }
        let file = open.open(self.run_path(id))?;
        Ok((id, BufWriter::with_capacity(IO_BUF_BYTES, file)))
    }

    fn open_reader(&self, run: &SpillRun) -> Result<BufReader<File>> {
        let file = File::open(self.run_path(run.id))?;
        Ok(BufReader::with_capacity(IO_BUF_BYTES, file))
    }

    fn delete_run(&mut self, run: SpillRun) -> Result<()> {
        let path = self.run_path(run.id);
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.release(run.bytes);
        Ok(())
    }
}

impl Drop for SpillSpace {
    fn drop(&mut self) {
        if let Some(root) = &self.root {
            let _ = fs::remove_dir_all(root);
        }
        self.used = 0;
    }
}

fn write_framed_record(
    writer: &mut BufWriter<File>,
    values: &[Value],
    space: &mut SpillSpace,
    written_bytes: &mut u64,
) -> Result<()> {
    let encoded = encode_record(values)?;
    if encoded.len() > MAX_SPILL_RECORD {
        return Err(Error::Invalid("spill record exceeds 32 MiB limit".into()));
    }
    let frame_len = 4u64 + encoded.len() as u64 + 4;
    space.reserve(frame_len)?;
    let crc = crc32c(&encoded);
    writer.write_all(&(encoded.len() as u32).to_le_bytes())?;
    writer.write_all(&encoded)?;
    writer.write_all(&crc.to_le_bytes())?;
    *written_bytes = written_bytes
        .checked_add(frame_len)
        .ok_or_else(|| Error::Invalid("spill size overflow".into()))?;
    Ok(())
}

fn read_framed_record(reader: &mut BufReader<File>) -> Result<Option<Vec<Value>>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_SPILL_RECORD {
        return Err(Error::Corrupt("oversized spill record".into()));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corrupt("truncated spill record payload".into())
        } else {
            e.into()
        }
    })?;
    let mut crc_buf = [0u8; 4];
    reader.read_exact(&mut crc_buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corrupt("truncated spill record checksum".into())
        } else {
            e.into()
        }
    })?;
    if crc32c(&payload) != u32::from_le_bytes(crc_buf) {
        return Err(Error::Corrupt("spill record checksum mismatch".into()));
    }
    Ok(Some(decode_record(&payload)?))
}

#[inline]
pub(super) fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

// ---------------------------------------------------------------------------
// External Merge Sort (for ORDER BY under SpillOptions)
// ---------------------------------------------------------------------------

struct SortEntry {
    orig_idx: usize,
    keys: Vec<Value>,
    row: Vec<Value>,
}

pub(super) struct ExternalSorter {
    sort_specs: Vec<(bool, bool)>,
    chunk: Vec<SortEntry>,
    chunk_bytes: usize,
    chunk_budget: usize,
    first_non_null: Vec<Option<Value>>,
    runs: Vec<SpillRun>,
    space: SpillSpace,
    cancellation: CancellationToken,
}

impl ExternalSorter {
    pub(super) fn new(
        sort_specs: Vec<(bool, bool)>,
        memory_budget: usize,
        options: SpillOptions,
        cancellation: CancellationToken,
    ) -> Result<Self> {
        let key_count = sort_specs.len();
        Ok(Self {
            sort_specs,
            chunk: Vec::new(),
            chunk_bytes: 0,
            chunk_budget: memory_budget.max(2048),
            first_non_null: vec![None; key_count],
            runs: Vec::new(),
            space: SpillSpace::new(options)?,
            cancellation,
        })
    }

    pub(super) fn push(
        &mut self,
        orig_idx: usize,
        keys: Vec<Value>,
        row: Vec<Value>,
    ) -> Result<()> {
        self.cancellation.check()?;
        if keys.len() != self.sort_specs.len() {
            return Err(Error::Invalid("sort key width mismatch".into()));
        }
        for (col, val) in keys.iter().enumerate() {
            if *val != Value::Null {
                if let Some(first) = &self.first_non_null[col] {
                    compare(first, val)?;
                } else {
                    self.first_non_null[col] = Some(val.clone());
                }
            }
        }
        let est = 64usize
            .saturating_add(value_bytes(&keys))
            .saturating_add(value_bytes(&row));
        self.chunk_bytes = self.chunk_bytes.saturating_add(est);
        self.chunk.push(SortEntry {
            orig_idx,
            keys,
            row,
        });
        if self.chunk_bytes >= self.chunk_budget {
            self.flush_chunk()?;
        }
        Ok(())
    }

    fn compare_entries(a: &SortEntry, b: &SortEntry, specs: &[(bool, bool)]) -> Cmp {
        for ((ak, bk), &(desc, nulls_first)) in a.keys.iter().zip(&b.keys).zip(specs) {
            let ord = order_value(ak, bk, desc, nulls_first);
            if !ord.is_eq() {
                return ord;
            }
        }
        a.orig_idx.cmp(&b.orig_idx)
    }

    fn flush_chunk(&mut self) -> Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        let specs = &self.sort_specs;
        sort_with_cancellation(
            &mut self.chunk,
            |a, b| Self::compare_entries(a, b, specs),
            &self.cancellation,
        )?;
        let (id, mut writer) = self.space.create_file()?;
        let mut bytes = 0u64;
        let rows = self.chunk.len() as u64;
        for entry in self.chunk.drain(..) {
            self.cancellation.check()?;
            let mut rec = Vec::with_capacity(1 + entry.keys.len() + entry.row.len());
            rec.push(Value::Integer(entry.orig_idx as i64));
            rec.extend(entry.keys);
            rec.extend(entry.row);
            write_framed_record(&mut writer, &rec, &mut self.space, &mut bytes)?;
        }
        writer.flush()?;
        self.runs.push(SpillRun { id, bytes, rows });
        self.chunk_bytes = 0;
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<Vec<(usize, Vec<Value>)>> {
        if self.runs.is_empty() {
            let specs = &self.sort_specs;
            sort_with_cancellation(
                &mut self.chunk,
                |a, b| Self::compare_entries(a, b, specs),
                &self.cancellation,
            )?;
            return Ok(self
                .chunk
                .into_iter()
                .map(|e| (e.orig_idx, e.row))
                .collect());
        }
        self.flush_chunk()?;

        let fan_in = self.space.merge_fan_in();
        while self.runs.len() > fan_in {
            let batch: Vec<SpillRun> = self.runs.drain(..fan_in).collect();
            let merged_run = self.merge_batch_to_disk(batch)?;
            self.runs.push(merged_run);
        }
        let final_runs = std::mem::take(&mut self.runs);
        self.merge_batch_to_vec(final_runs)
    }

    fn merge_batch_safe<F>(&mut self, runs: Vec<SpillRun>, mut on_entry: F) -> Result<()>
    where
        F: FnMut(SortEntry, &mut SpillSpace) -> Result<()>,
    {
        struct HeapNode<'s> {
            entry: SortEntry,
            run_idx: usize,
            specs: &'s [(bool, bool)],
        }
        impl PartialEq for HeapNode<'_> {
            fn eq(&self, other: &Self) -> bool {
                ExternalSorter::compare_entries(&self.entry, &other.entry, self.specs).is_eq()
            }
        }
        impl Eq for HeapNode<'_> {}
        impl PartialOrd for HeapNode<'_> {
            fn partial_cmp(&self, other: &Self) -> Option<Cmp> {
                Some(self.cmp(other))
            }
        }
        impl Ord for HeapNode<'_> {
            fn cmp(&self, other: &Self) -> Cmp {
                // Reverse order so BinaryHeap acts as a min-heap.
                ExternalSorter::compare_entries(&other.entry, &self.entry, self.specs)
            }
        }

        let mut readers = Vec::with_capacity(runs.len());
        for run in &runs {
            readers.push(self.space.open_reader(run)?);
        }
        let specs = &self.sort_specs;
        let mut heap: BinaryHeap<HeapNode<'_>> = BinaryHeap::with_capacity(runs.len());
        for (run_idx, reader) in readers.iter_mut().enumerate() {
            if let Some(rec) = read_framed_record(reader)? {
                let entry = Self::decode_sort_entry_with_keys(rec, specs.len())?;
                heap.push(HeapNode {
                    entry,
                    run_idx,
                    specs,
                });
            }
        }
        while let Some(HeapNode { entry, run_idx, .. }) = heap.pop() {
            self.cancellation.check()?;
            if let Some(rec) = read_framed_record(&mut readers[run_idx])? {
                let next = Self::decode_sort_entry_with_keys(rec, specs.len())?;
                heap.push(HeapNode {
                    entry: next,
                    run_idx,
                    specs,
                });
            }
            on_entry(entry, &mut self.space)?;
        }
        drop(readers);
        for run in runs {
            self.space.delete_run(run)?;
        }
        Ok(())
    }

    fn decode_sort_entry_with_keys(mut values: Vec<Value>, key_len: usize) -> Result<SortEntry> {
        if values.len() < 1 + key_len {
            return Err(Error::Corrupt("corrupt sort spill record arity".into()));
        }
        let orig_idx = match values[0] {
            Value::Integer(v) if v >= 0 => v as usize,
            _ => return Err(Error::Corrupt("corrupt sort spill record index".into())),
        };
        let rest = values.split_off(1);
        let mut iter = rest.into_iter();
        let keys: Vec<Value> = iter.by_ref().take(key_len).collect();
        let row: Vec<Value> = iter.collect();
        Ok(SortEntry {
            orig_idx,
            keys,
            row,
        })
    }

    fn merge_batch_to_disk(&mut self, runs: Vec<SpillRun>) -> Result<SpillRun> {
        let (id, mut writer) = self.space.create_file()?;
        let mut bytes = 0u64;
        let mut rows = 0u64;
        self.merge_batch_safe(runs, |entry, space| {
            rows += 1;
            let mut rec = Vec::with_capacity(1 + entry.keys.len() + entry.row.len());
            rec.push(Value::Integer(entry.orig_idx as i64));
            rec.extend(entry.keys);
            rec.extend(entry.row);
            write_framed_record(&mut writer, &rec, space, &mut bytes)
        })?;
        writer.flush()?;
        Ok(SpillRun { id, bytes, rows })
    }

    fn merge_batch_to_vec(&mut self, runs: Vec<SpillRun>) -> Result<Vec<(usize, Vec<Value>)>> {
        let total: usize = runs.iter().map(|r| r.rows as usize).sum();
        let mut out = Vec::with_capacity(total);
        self.merge_batch_safe(runs, |entry, _| {
            out.push((entry.orig_idx, entry.row));
            Ok(())
        })?;
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// Hash Partitioner (for DISTINCT, GROUP BY, and Grace Hash Join)
// ---------------------------------------------------------------------------

fn push_partition_record(
    writers: &mut [Option<BufWriter<File>>],
    runs: &mut [Option<SpillRun>],
    space: &mut SpillSpace,
    cancellation: &CancellationToken,
    key_bytes: &[u8],
    values: &[Value],
) -> Result<()> {
    cancellation.check()?;
    let p = (fnv1a_64(key_bytes) as usize) % runs.len();
    if writers[p].is_none() {
        let (id, writer) = space.create_file()?;
        writers[p] = Some(writer);
        runs[p] = Some(SpillRun {
            id,
            bytes: 0,
            rows: 0,
        });
    }
    let writer = writers[p].as_mut().expect("partition writer");
    let run = runs[p].as_mut().expect("partition run");
    let mut rec = Vec::with_capacity(1 + values.len());
    rec.push(Value::Blob(key_bytes.to_vec()));
    rec.extend(values.iter().cloned());
    write_framed_record(writer, &rec, space, &mut run.bytes)?;
    run.rows += 1;
    Ok(())
}

fn flush_partition_writers(writers: &mut [Option<BufWriter<File>>]) -> Result<()> {
    for slot in writers.iter_mut() {
        if let Some(mut writer) = slot.take() {
            writer.flush()?;
        }
    }
    Ok(())
}

fn drain_partition_records(
    writers: &mut [Option<BufWriter<File>>],
    runs: &mut [Option<SpillRun>],
    space: &mut SpillSpace,
    cancellation: &CancellationToken,
    p: usize,
) -> Result<Vec<(Vec<u8>, Vec<Value>)>> {
    cancellation.check()?;
    if let Some(mut writer) = writers[p].take() {
        writer.flush()?;
    }
    let Some(run) = runs[p].take() else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(run.rows as usize);
    {
        let mut reader = space.open_reader(&run)?;
        while let Some(mut rec) = read_framed_record(&mut reader)? {
            cancellation.check()?;
            if rec.is_empty() {
                return Err(Error::Corrupt("empty partition spill record".into()));
            }
            let rest = rec.split_off(1);
            let key = match rec.pop().expect("len >= 1") {
                Value::Blob(b) => b,
                _ => return Err(Error::Corrupt("corrupt partition key type".into())),
            };
            out.push((key, rest));
        }
    }
    space.delete_run(run)?;
    Ok(out)
}

pub(super) struct HashPartitioner {
    writers: Vec<Option<BufWriter<File>>>,
    runs: Vec<Option<SpillRun>>,
    space: SpillSpace,
    cancellation: CancellationToken,
}

impl HashPartitioner {
    pub(super) fn new(options: SpillOptions, cancellation: CancellationToken) -> Result<Self> {
        let space = SpillSpace::new(options)?;
        let count = space.partition_count();
        Ok(Self {
            writers: (0..count).map(|_| None).collect(),
            runs: (0..count).map(|_| None).collect(),
            space,
            cancellation,
        })
    }

    pub(super) fn num_partitions(&self) -> usize {
        self.runs.len()
    }

    pub(super) fn push(&mut self, key_bytes: &[u8], values: &[Value]) -> Result<()> {
        push_partition_record(
            &mut self.writers,
            &mut self.runs,
            &mut self.space,
            &self.cancellation,
            key_bytes,
            values,
        )
    }

    pub(super) fn flush(&mut self) -> Result<()> {
        flush_partition_writers(&mut self.writers)
    }

    /// Reads all `(key_bytes, payload_values)` from partition `p` and deletes its backing file.
    pub(super) fn drain_partition(&mut self, p: usize) -> Result<PartitionEntries> {
        drain_partition_records(
            &mut self.writers,
            &mut self.runs,
            &mut self.space,
            &self.cancellation,
            p,
        )
    }
}

/// Paired hash partitioner sharing one `SpillSpace` budget for Grace Hash Join.
pub(super) struct GraceJoinPartitioner {
    left_writers: Vec<Option<BufWriter<File>>>,
    right_writers: Vec<Option<BufWriter<File>>>,
    left_runs: Vec<Option<SpillRun>>,
    right_runs: Vec<Option<SpillRun>>,
    space: SpillSpace,
    cancellation: CancellationToken,
}

impl GraceJoinPartitioner {
    pub(super) fn new(options: SpillOptions, cancellation: CancellationToken) -> Result<Self> {
        let space = SpillSpace::new(options)?;
        let count = space.partition_count();
        Ok(Self {
            left_writers: (0..count).map(|_| None).collect(),
            right_writers: (0..count).map(|_| None).collect(),
            left_runs: (0..count).map(|_| None).collect(),
            right_runs: (0..count).map(|_| None).collect(),
            space,
            cancellation,
        })
    }

    pub(super) fn num_partitions(&self) -> usize {
        self.left_runs.len()
    }

    pub(super) fn push_left(&mut self, key_bytes: &[u8], values: &[Value]) -> Result<()> {
        push_partition_record(
            &mut self.left_writers,
            &mut self.left_runs,
            &mut self.space,
            &self.cancellation,
            key_bytes,
            values,
        )
    }

    pub(super) fn push_right(&mut self, key_bytes: &[u8], values: &[Value]) -> Result<()> {
        push_partition_record(
            &mut self.right_writers,
            &mut self.right_runs,
            &mut self.space,
            &self.cancellation,
            key_bytes,
            values,
        )
    }

    pub(super) fn flush(&mut self) -> Result<()> {
        flush_partition_writers(&mut self.left_writers)?;
        flush_partition_writers(&mut self.right_writers)
    }

    pub(super) fn drain_pair(&mut self, p: usize) -> Result<(PartitionEntries, PartitionEntries)> {
        let left = drain_partition_records(
            &mut self.left_writers,
            &mut self.left_runs,
            &mut self.space,
            &self.cancellation,
            p,
        )?;
        let right = drain_partition_records(
            &mut self.right_writers,
            &mut self.right_runs,
            &mut self.space,
            &self.cancellation,
            p,
        )?;
        Ok((left, right))
    }
}
