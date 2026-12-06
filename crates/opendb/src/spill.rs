//! Query-private sorted runs. Not database storage and never needed by recovery.
mod aggregate;
use crate::{BoundQuery, CancellationToken, Error, OutputColumn, QueryOptions, Result, Value};
use crate::{
    query::{Source, compare_rows, row_bytes, validate_order_row},
    transaction::View,
};
pub(crate) use aggregate::aggregate_plan;
use opendb_common::{crc32c, decode_record, encode_record, sort_with_cancellation};
use opendb_planner::{BoundOrder, Projection};
use std::{
    cmp::Ordering,
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering as AtomicOrdering},
    },
};

const HEADER: usize = 48;
const MAX_RECORD: usize = 16 * 1024 * 1024;
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
#[derive(Clone, Debug)]
pub struct SpillOptions {
    /// Existing trusted parent directory; each query creates its own private child.
    pub directory: PathBuf,
    /// Peak bytes of live run files, including merge output while inputs still exist.
    pub max_bytes: u64,
    /// Maximum input files open for a merge, 2..32. Memory may reduce this further.
    pub merge_fan_in: usize,
}
impl Default for SpillOptions {
    fn default() -> Self {
        Self {
            directory: std::env::temp_dir(),
            max_bytes: 1024 * 1024 * 1024,
            merge_fan_in: 8,
        }
    }
}
impl SpillOptions {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_bytes < HEADER as u64 || !(2..=32).contains(&self.merge_fan_in) {
            return Err(Error::Invalid(
                "spill requires max_bytes >=48 and merge_fan_in 2..32".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
struct Run {
    id: u64,
    rows: u64,
    max_row: usize,
    bytes: u64,
}
struct Space {
    options: SpillOptions,
    root: Option<PathBuf>,
    used: u64,
    next: u64,
    quota: Arc<Quota>,
}
struct Quota {
    used: AtomicU64,
    limit: u64,
}
impl Space {
    fn new(options: SpillOptions) -> Self {
        let quota = Arc::new(Quota {
            used: AtomicU64::new(0),
            limit: options.max_bytes,
        });
        Self {
            options,
            root: None,
            used: 0,
            next: 0,
            quota,
        }
    }
    fn fork(&self) -> Self {
        Self {
            options: self.options.clone(),
            root: None,
            used: 0,
            next: 0,
            quota: self.quota.clone(),
        }
    }
    fn ensure(&mut self) -> Result<()> {
        if self.root.is_some() {
            return Ok(());
        }
        let parent = fs::canonicalize(&self.options.directory)?;
        for _ in 0..1024 {
            let id = NEXT_DIRECTORY.fetch_add(1, AtomicOrdering::Relaxed);
            let path = parent.join(format!("opendb-sort-{}-{id}", std::process::id()));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&path) {
                Ok(()) => {
                    self.root = Some(path);
                    return Ok(());
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(Error::Invalid(
            "cannot create a unique spill directory".into(),
        ))
    }
    fn path(&self, id: u64) -> PathBuf {
        self.root
            .as_ref()
            .expect("spill directory created")
            .join(format!("run-{id}.srt"))
    }
    fn reserve(&mut self, bytes: u64) -> Result<()> {
        let local = self
            .used
            .checked_add(bytes)
            .ok_or_else(|| Error::Invalid("spill size overflow".into()))?;
        let mut used = self.quota.used.load(AtomicOrdering::Relaxed);
        loop {
            let total = used
                .checked_add(bytes)
                .filter(|n| *n <= self.quota.limit)
                .ok_or_else(|| Error::Invalid("sort spill disk budget exceeded".into()))?;
            match self.quota.used.compare_exchange_weak(
                used,
                total,
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => break,
                Err(current) => used = current,
            }
        }
        self.used = local;
        Ok(())
    }
    fn release(&mut self, bytes: u64) {
        self.used -= bytes;
        self.quota.used.fetch_sub(bytes, AtomicOrdering::Relaxed);
    }
    fn delete(&mut self, run: &Run) -> Result<()> {
        fs::remove_file(self.path(run.id))?;
        self.release(run.bytes);
        Ok(())
    }
    fn cleanup(&mut self) -> Result<()> {
        if let Some(path) = &self.root {
            fs::remove_dir_all(path)?;
        }
        self.root = None;
        self.release(self.used);
        Ok(())
    }
}
impl Drop for Space {
    fn drop(&mut self) {
        if let Some(path) = &self.root {
            let _ = fs::remove_dir_all(path);
        }
        self.release(self.used);
    }
}
struct Writer {
    file: BufWriter<File>,
    run: Run,
    written: u64,
    dynamic: bool,
    columns: usize,
}
fn run_header(run: &Run, columns: usize) -> [u8; HEADER] {
    let mut header = [0u8; HEADER];
    header[..8].copy_from_slice(b"ODBSRT01");
    header[8..12].copy_from_slice(&1u32.to_le_bytes());
    header[12..14].copy_from_slice(&(columns as u16).to_le_bytes());
    header[16..24].copy_from_slice(&run.rows.to_le_bytes());
    header[24..32].copy_from_slice(&(run.max_row as u64).to_le_bytes());
    header[32..40].copy_from_slice(&run.id.to_le_bytes());
    let checksum = crc32c(&header[..44]);
    header[44..].copy_from_slice(&checksum.to_le_bytes());
    header
}
impl Writer {
    fn new(space: &mut Space, rows: u64, max_row: usize, columns: usize) -> Result<Self> {
        space.ensure()?;
        let id = space.next;
        space.next = space
            .next
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("spill run id overflow".into()))?;
        space.reserve(HEADER as u64)?;
        let mut open = OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.mode(0o600);
        }
        let mut file = BufWriter::with_capacity(4096, open.open(space.path(id))?);
        let run = Run {
            id,
            rows,
            max_row,
            bytes: HEADER as u64,
        };
        file.write_all(&run_header(&run, columns))?;
        Ok(Self {
            file,
            run,
            written: 0,
            dynamic: false,
            columns,
        })
    }
    fn dynamic(space: &mut Space, columns: usize) -> Result<Self> {
        let mut writer = Self::new(space, 0, 0, columns)?;
        writer.dynamic = true;
        Ok(writer)
    }
    fn push(&mut self, space: &mut Space, row: &[Value]) -> Result<()> {
        let payload = encode_record(row)?;
        if payload.len() > MAX_RECORD {
            return Err(Error::Invalid(
                "spill row exceeds 16 MiB encoding limit".into(),
            ));
        }
        let mut checked = Vec::with_capacity(4 + payload.len());
        checked.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        checked.extend_from_slice(&payload);
        let checksum = crc32c(&checked);
        let size = checked.len() as u64 + 4;
        space.reserve(size)?;
        self.file.write_all(&checked[..4])?;
        self.file.write_all(&checksum.to_le_bytes())?;
        self.file.write_all(&checked[4..])?;
        self.run.bytes += size;
        self.written = self
            .written
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("spill row count overflow".into()))?;
        if self.dynamic {
            self.run.max_row = self.run.max_row.max(row_bytes(row)).max(payload.len());
        }
        Ok(())
    }
    fn finish(mut self) -> Result<Run> {
        if self.dynamic {
            self.run.rows = self.written;
            self.file.flush()?;
            self.file.seek(SeekFrom::Start(0))?;
            self.file.write_all(&run_header(&self.run, self.columns))?;
        } else if self.written != self.run.rows {
            return Err(Error::Corrupt("spill writer row count mismatch".into()));
        }
        self.file.flush()?;
        Ok(self.run)
    }
}
fn exact(reader: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corrupt("truncated sort run".into())
        } else {
            e.into()
        }
    })
}
struct Reader {
    file: BufReader<File>,
    run: Run,
    left: u64,
}
impl Reader {
    fn open(space: &Space, run: &Run, columns: usize) -> Result<Self> {
        let file = File::open(space.path(run.id))?;
        if file.metadata()?.len() != run.bytes {
            return Err(Error::Corrupt("sort run file length mismatch".into()));
        }
        let mut file = BufReader::with_capacity(4096, file);
        let mut header = [0u8; HEADER];
        exact(&mut file, &mut header)?;
        let u64_at =
            |start| u64::from_le_bytes(header[start..start + 8].try_into().expect("fixed header"));
        if &header[..8] != b"ODBSRT01"
            || header[8..12] != 1u32.to_le_bytes()
            || header[12..14] != (columns as u16).to_le_bytes()
            || header[14..16] != [0; 2]
            || header[40..44] != [0; 4]
            || u64_at(16) != run.rows
            || u64_at(24) != run.max_row as u64
            || u64_at(32) != run.id
            || crc32c(&header[..44])
                != u32::from_le_bytes(header[44..].try_into().expect("fixed checksum"))
        {
            return Err(Error::Corrupt("sort run header mismatch".into()));
        }
        Ok(Self {
            file,
            run: run.clone(),
            left: run.rows,
        })
    }
    fn next(
        &mut self,
        columns: &[OutputColumn],
        order: &[BoundOrder],
    ) -> Result<Option<Vec<Value>>> {
        if self.left == 0 {
            return Ok(None);
        }
        let mut prefix = [0u8; 8];
        exact(&mut self.file, &mut prefix)?;
        let size = u32::from_le_bytes(prefix[..4].try_into().expect("length prefix")) as usize;
        if size > MAX_RECORD || size > self.run.max_row || size < 6 {
            return Err(Error::Corrupt("sort run record length".into()));
        }
        let mut checked = vec![0; size + 4];
        checked[..4].copy_from_slice(&prefix[..4]);
        exact(&mut self.file, &mut checked[4..])?;
        if crc32c(&checked) != u32::from_le_bytes(prefix[4..].try_into().expect("record checksum"))
        {
            return Err(Error::Corrupt("sort run record checksum".into()));
        }
        let row = decode_record(&checked[4..])?;
        if row.len() != columns.len()
            || row_bytes(&row) > self.run.max_row
            || row
                .iter()
                .zip(columns)
                .any(|(v, c)| v.data_type().map_or(!c.nullable, |ty| ty != c.data_type))
        {
            return Err(Error::Corrupt("sort run row schema or memory bound".into()));
        }
        validate_order_row(&row, order)?;
        self.left -= 1;
        if self.left == 0 {
            let mut trailing = [0];
            if self.file.read(&mut trailing)? != 0 {
                return Err(Error::Corrupt("trailing sort run bytes".into()));
            }
        }
        Ok(Some(row))
    }
}
struct Merge {
    readers: Vec<Reader>,
    heads: Vec<Option<Vec<Value>>>,
    heap: Vec<usize>,
}
impl Merge {
    fn less(&self, a: usize, b: usize, order: &[BoundOrder]) -> bool {
        let result = compare_rows(
            self.heads[a].as_ref().expect("heap head"),
            self.heads[b].as_ref().expect("heap head"),
            order,
        );
        result == Ordering::Less || result == Ordering::Equal && a < b
    }
    fn new(
        space: &Space,
        runs: &[Run],
        columns: &[OutputColumn],
        order: &[BoundOrder],
        token: &CancellationToken,
    ) -> Result<Self> {
        let mut this = Self {
            readers: Vec::new(),
            heads: Vec::new(),
            heap: Vec::new(),
        };
        for run in runs {
            token.check()?;
            let mut reader = Reader::open(space, run, columns.len())?;
            let row = reader.next(columns, order)?;
            let index = this.readers.len();
            this.readers.push(reader);
            this.heads.push(row);
            if this.heads[index].is_some() {
                this.heap.push(index);
                let mut child = this.heap.len() - 1;
                while child > 0 {
                    let parent = (child - 1) / 2;
                    if !this.less(this.heap[child], this.heap[parent], order) {
                        break;
                    }
                    this.heap.swap(parent, child);
                    child = parent;
                }
            }
        }
        Ok(this)
    }
    fn next(
        &mut self,
        columns: &[OutputColumn],
        order: &[BoundOrder],
        token: &CancellationToken,
    ) -> Result<Option<Vec<Value>>> {
        token.check()?;
        let Some(&index) = self.heap.first() else {
            return Ok(None);
        };
        let row = self.heads[index].take().expect("heap head");
        let next = self.readers[index].next(columns, order)?;
        if next
            .as_ref()
            .is_some_and(|next| compare_rows(&row, next, order) == Ordering::Greater)
        {
            return Err(Error::Corrupt("unsorted spill input run".into()));
        }
        self.heads[index] = next;
        if self.heads[index].is_none() {
            self.heap.swap_remove(0);
        }
        let mut parent = 0;
        loop {
            let left = parent * 2 + 1;
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let child =
                if right < self.heap.len() && self.less(self.heap[right], self.heap[left], order) {
                    right
                } else {
                    left
                };
            if !self.less(self.heap[child], self.heap[parent], order) {
                break;
            }
            self.heap.swap(parent, child);
            parent = child;
        }
        Ok(Some(row))
    }
}
struct Sorter {
    space: Space,
    levels: Vec<Vec<Run>>,
    buffer: Vec<Vec<Value>>,
    bytes: usize,
    query: QueryOptions,
    columns: Vec<OutputColumn>,
    order: Vec<BoundOrder>,
    token: CancellationToken,
}
impl Sorter {
    fn new(
        space: Space,
        query: QueryOptions,
        columns: Vec<OutputColumn>,
        order: Vec<BoundOrder>,
        token: &CancellationToken,
    ) -> Self {
        Self {
            space,
            levels: Vec::new(),
            buffer: Vec::new(),
            bytes: 0,
            query,
            columns,
            order,
            token: token.clone(),
        }
    }
    fn push(&mut self, row: Vec<Value>) -> Result<()> {
        self.token.check()?;
        validate_order_row(&row, &self.order)?;
        let cost = row_bytes(&row);
        if cost > self.query.memory_budget {
            return Err(Error::Invalid("sort row exceeds memory budget".into()));
        }
        if !self.buffer.is_empty()
            && (self.bytes + cost > self.query.memory_budget
                || self.buffer.len() >= self.query.max_buffered_rows)
        {
            self.flush()?;
        }
        self.bytes += cost;
        self.buffer.push(row);
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        sort_with_cancellation(
            &mut self.buffer,
            |a, b| compare_rows(a, b, &self.order),
            &self.token,
        )?;
        let max = self
            .buffer
            .iter()
            .map(|r| row_bytes(r))
            .max()
            .expect("nonempty buffer");
        let mut writer = Writer::new(
            &mut self.space,
            self.buffer.len() as u64,
            max,
            self.columns.len(),
        )?;
        for row in &self.buffer {
            self.token.check()?;
            writer.push(&mut self.space, row)?;
        }
        let run = writer.finish()?;
        self.buffer.clear();
        self.bytes = 0;
        self.insert_run(run, 0)
    }
    fn insert_run(&mut self, run: Run, level: usize) -> Result<()> {
        if level >= 64 {
            return Err(Error::Invalid("spill merge depth limit".into()));
        }
        if self.levels.len() <= level {
            self.levels.resize_with(level + 1, Vec::new);
        }
        self.levels[level].push(run);
        if self.levels[level].len() >= self.space.options.merge_fan_in {
            let runs = std::mem::take(&mut self.levels[level]);
            let merged = self.collapse(runs)?;
            self.insert_run(merged, level + 1)?;
        }
        Ok(())
    }
    fn collapse(&mut self, mut runs: Vec<Run>) -> Result<Run> {
        while runs.len() > 1 {
            let mut input: VecDeque<_> = runs.into();
            let mut output = Vec::new();
            while let Some(first) = input.pop_front() {
                self.token.check()?;
                let mut memory = first.max_row;
                let mut group = vec![first];
                let fan = self
                    .space
                    .options
                    .merge_fan_in
                    .min(self.query.max_buffered_rows);
                while group.len() < fan {
                    let Some(next) = input.front() else {
                        break;
                    };
                    let Some(total) = memory
                        .checked_add(next.max_row)
                        .filter(|n| *n <= self.query.memory_budget)
                    else {
                        break;
                    };
                    memory = total;
                    group.push(input.pop_front().expect("front exists"));
                }
                if group.len() == 1 {
                    if !input.is_empty() {
                        return Err(Error::Invalid(
                            "sort merge requires memory and row budget for at least two run heads"
                                .into(),
                        ));
                    }
                    output.push(group.pop().expect("one run"));
                    continue;
                }
                let rows = group.iter().try_fold(0u64, |n, r| {
                    n.checked_add(r.rows)
                        .ok_or_else(|| Error::Invalid("sort row count overflow".into()))
                })?;
                let max = group
                    .iter()
                    .map(|r| r.max_row)
                    .max()
                    .expect("nonempty group");
                let mut merger =
                    Merge::new(&self.space, &group, &self.columns, &self.order, &self.token)?;
                let mut writer = Writer::new(&mut self.space, rows, max, self.columns.len())?;
                while let Some(row) = merger.next(&self.columns, &self.order, &self.token)? {
                    writer.push(&mut self.space, &row)?;
                }
                let merged = writer.finish()?;
                drop(merger);
                for run in group {
                    self.space.delete(&run)?;
                }
                output.push(merged);
            }
            runs = output;
        }
        runs.pop()
            .ok_or_else(|| Error::Invalid("cannot merge zero sort runs".into()))
    }
    fn finish(mut self, offset: usize, limit: Option<usize>) -> Result<SortedRows> {
        self.token.check()?;
        let backend = if self.levels.iter().all(Vec::is_empty) {
            sort_with_cancellation(
                &mut self.buffer,
                |a, b| compare_rows(a, b, &self.order),
                &self.token,
            )?;
            Backend::Memory(std::mem::take(&mut self.buffer).into_iter())
        } else {
            self.flush()?;
            let runs = self.levels.iter_mut().flat_map(std::mem::take).collect();
            let run = self.collapse(runs)?;
            let reader = Reader::open(&self.space, &run, self.columns.len())?;
            Backend::Disk {
                reader: Some(reader),
                space: self.space,
            }
        };
        Ok(SortedRows {
            backend,
            columns: self.columns,
            order: self.order,
            pending: None,
            skipped: 0,
            offset,
            emitted: 0,
            limit,
        })
    }
}
enum Backend {
    Memory(std::vec::IntoIter<Vec<Value>>),
    Disk {
        reader: Option<Reader>,
        space: Space,
    },
}
pub(crate) struct SortedRows {
    backend: Backend,
    columns: Vec<OutputColumn>,
    order: Vec<BoundOrder>,
    pending: Option<Vec<Value>>,
    skipped: usize,
    offset: usize,
    emitted: usize,
    limit: Option<usize>,
}
impl SortedRows {
    fn from_run(
        space: Space,
        run: &Run,
        columns: Vec<OutputColumn>,
        order: Vec<BoundOrder>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let reader = Reader::open(&space, run, columns.len())?;
        Ok(Self {
            backend: Backend::Disk {
                reader: Some(reader),
                space,
            },
            columns,
            order,
            pending: None,
            skipped: 0,
            offset,
            emitted: 0,
            limit,
        })
    }
    fn close(&mut self) -> Result<()> {
        if let Backend::Disk { reader, space } = &mut self.backend {
            drop(reader.take());
            space.cleanup()?;
        }
        Ok(())
    }
    pub(crate) fn fill(
        &mut self,
        max_rows: usize,
        budget: usize,
        token: &CancellationToken,
    ) -> Result<(Vec<Vec<Value>>, bool)> {
        let mut output = Vec::new();
        let mut bytes = 0usize;
        while output.len() < max_rows {
            token.check()?;
            if self.limit.is_some_and(|n| self.emitted >= n) {
                self.close()?;
                return Ok((output, true));
            }
            let row = match self.pending.take() {
                Some(row) => Some(row),
                None => match &mut self.backend {
                    Backend::Memory(rows) => rows.next(),
                    Backend::Disk { reader, .. } => match reader {
                        Some(reader) => reader.next(&self.columns, &self.order)?,
                        None => None,
                    },
                },
            };
            let Some(row) = row else {
                self.close()?;
                return Ok((output, true));
            };
            if self.skipped < self.offset {
                self.skipped += 1;
                continue;
            }
            let size = row_bytes(&row);
            if size > budget {
                return Err(Error::Invalid(
                    "sort output row exceeds batch budget".into(),
                ));
            }
            if bytes + size > budget {
                self.pending = Some(row);
                break;
            }
            bytes += size;
            self.emitted += 1;
            output.push(row);
        }
        let exhausted = self.pending.is_none()
            && match &self.backend {
                Backend::Memory(rows) => rows.len() == 0,
                Backend::Disk { reader, .. } => reader.as_ref().is_none_or(|r| r.left == 0),
            };
        let done = exhausted || self.limit.is_some_and(|n| self.emitted >= n);
        if done {
            self.close()?;
        }
        token.check()?;
        Ok((output, done))
    }
}
pub(crate) fn sort_plan(
    plan: &BoundQuery,
    view: &mut View<'_>,
    query: QueryOptions,
    options: SpillOptions,
    token: &CancellationToken,
) -> Result<SortedRows> {
    if matches!(plan.projection, Projection::Aggregate { .. }) {
        return aggregate_plan(plan, view, query, options, token);
    }
    let mut sorter = Sorter::new(
        Space::new(options),
        query,
        plan.columns.clone(),
        plan.order.clone(),
        token,
    );
    opendb_executor::validate_predicate(&plan.input_types(), plan.predicate.as_ref())?;
    let mut source = Source::new(plan, view)?;
    match &plan.projection {
        Projection::Rows(columns) => {
            while let Some((batch, deleted, selection)) =
                source.next_batch_with_selection(view, &plan.table)?
            {
                token.check()?;
                let rows = match selection {
                    crate::query::BatchSelection::Selected(sel) => sel,
                    crate::query::BatchSelection::PredicateSatisfied => {
                        opendb_executor::filter_excluding(&batch, None, deleted.as_deref())?
                    }
                    crate::query::BatchSelection::Unfiltered => opendb_executor::filter_excluding(
                        &batch,
                        plan.predicate.as_ref(),
                        deleted.as_deref(),
                    )?,
                };
                for row in rows {
                    sorter.push(
                        columns
                            .iter()
                            .map(|c| batch.columns()[*c].value(row))
                            .collect::<Result<Vec<_>>>()?,
                    )?;
                }
            }
        }
        Projection::Aggregate { .. } => unreachable!("external aggregates handled above"),
    }
    sorter.finish(plan.offset, plan.limit)
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Parent(PathBuf);
    impl Parent {
        fn new() -> Self {
            let id = NEXT_DIRECTORY.fetch_add(1, AtomicOrdering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("opendb-run-unit-{}-{id}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn space(&self) -> Space {
            Space::new(SpillOptions {
                directory: self.0.clone(),
                max_bytes: 1024 * 1024,
                merge_fan_in: 3,
            })
        }
    }
    impl Drop for Parent {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn dynamic_run_rewrites_counts_maximum_and_header_checksum() {
        let parent = Parent::new();
        let mut space = parent.space();
        let columns = vec![OutputColumn {
            name: "s".into(),
            data_type: crate::DataType::Text,
            nullable: false,
        }];
        let mut writer = Writer::dynamic(&mut space, 1).unwrap();
        let rows = [
            vec![Value::Text("short".into())],
            vec![Value::Text("x".repeat(500))],
        ];
        for row in &rows {
            writer.push(&mut space, row).unwrap();
        }
        let run = writer.finish().unwrap();
        assert_eq!(run.rows, 2);
        assert_eq!(run.max_row, row_bytes(&rows[1]));
        let mut reader = Reader::open(&space, &run, 1).unwrap();
        for row in rows {
            assert_eq!(reader.next(&columns, &[]).unwrap(), Some(row));
        }
        assert!(reader.next(&columns, &[]).unwrap().is_none());
        drop(reader);
        space.delete(&run).unwrap();
        let run = Writer::dynamic(&mut space, 1).unwrap().finish().unwrap();
        assert_eq!(run.rows, 0);
        assert_eq!(run.max_row, 0);
        let mut reader = Reader::open(&space, &run, 1).unwrap();
        assert!(reader.next(&columns, &[]).unwrap().is_none());
        drop(reader);
        space.cleanup().unwrap();
        assert_eq!(space.quota.used.load(AtomicOrdering::Relaxed), 0);
    }
    #[test]
    fn forked_spaces_share_peak_quota_and_release_exactly_once() {
        let parent = Parent::new();
        let base = Space::new(SpillOptions {
            directory: parent.0.clone(),
            max_bytes: 150,
            merge_fan_in: 2,
        });
        let quota = base.quota.clone();
        let mut a = base.fork();
        let mut b = base.fork();
        a.reserve(100).unwrap();
        assert!(matches!(b.reserve(51), Err(Error::Invalid(_))));
        assert_eq!(b.used, 0);
        b.reserve(50).unwrap();
        assert_eq!(quota.used.load(AtomicOrdering::Relaxed), 150);
        a.cleanup().unwrap();
        drop(a);
        assert_eq!(quota.used.load(AtomicOrdering::Relaxed), 50);
        b.reserve(100).unwrap();
        drop(b);
        assert_eq!(quota.used.load(AtomicOrdering::Relaxed), 0);
        drop(base);
        assert_eq!(quota.used.load(AtomicOrdering::Relaxed), 0);
    }
    #[test]
    fn run_header_record_checksums_and_allocation_bounds_are_validated() {
        let parent = Parent::new();
        let mut space = parent.space();
        let row = vec![Value::Integer(42)];
        let columns = vec![OutputColumn {
            name: "id".into(),
            data_type: crate::DataType::Integer,
            nullable: false,
        }];
        let order = vec![BoundOrder {
            column: 0,
            descending: false,
            nulls_first: false,
        }];
        let mut writer = Writer::new(&mut space, 1, row_bytes(&row), 1).unwrap();
        writer.push(&mut space, &row).unwrap();
        let run = writer.finish().unwrap();
        let path = space.path(run.id);
        let original = fs::read(&path).unwrap();
        for position in [0, HEADER, HEADER + 4, original.len() - 1] {
            let mut corrupt = original.clone();
            corrupt[position] ^= 1;
            fs::write(&path, corrupt).unwrap();
            let error = match Reader::open(&space, &run, 1) {
                Ok(mut reader) => reader.next(&columns, &order).unwrap_err(),
                Err(error) => error,
            };
            assert!(matches!(error, Error::Corrupt(_)));
        }
        let mut corrupt = original;
        corrupt[HEADER..HEADER + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        fs::write(&path, corrupt).unwrap();
        assert!(matches!(
            Reader::open(&space, &run, 1)
                .unwrap()
                .next(&columns, &order),
            Err(Error::Corrupt(_))
        ));
        space.cleanup().unwrap();
        assert_eq!(fs::read_dir(&parent.0).unwrap().count(), 0);
    }
    #[test]
    fn cancellation_during_run_generation_releases_prior_runs() {
        let parent = Parent::new();
        let token = CancellationToken::new();
        let mut sorter = Sorter {
            space: parent.space(),
            levels: Vec::new(),
            buffer: Vec::new(),
            bytes: 0,
            query: QueryOptions {
                memory_budget: 4096,
                max_buffered_rows: 2,
            },
            columns: vec![OutputColumn {
                name: "id".into(),
                data_type: crate::DataType::Integer,
                nullable: false,
            }],
            order: vec![BoundOrder {
                column: 0,
                descending: false,
                nulls_first: false,
            }],
            token: token.clone(),
        };
        for id in 0..30 {
            sorter.push(vec![Value::Integer(id)]).unwrap();
        }
        assert!(sorter.space.root.is_some());
        token.cancel();
        assert!(matches!(
            sorter.push(vec![Value::Integer(31)]),
            Err(Error::Cancelled)
        ));
        drop(sorter);
        assert_eq!(fs::read_dir(&parent.0).unwrap().count(), 0);
    }
}
