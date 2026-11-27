//! Persistent unique i64 B+Tree. Node splits propagate; deletion keeps sparse nodes.
//! Mutations must run inside the caller's atomic PageStore overlay.
use opendb_common::{Decoder, Error, PageId, Result};
use opendb_row::RecordId;
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::{collections::HashSet, ops::Bound};

pub const LEAF_KIND: u16 = 3;
pub const INTERNAL_KIND: u16 = 4;
pub const ANCHOR_KIND: u16 = 5;
const HEADER: usize = 32;
const LEAF_CAPACITY: usize = (MAX_PAYLOAD - HEADER) / 24;
const INTERNAL_CAPACITY: usize = (MAX_PAYLOAD - HEADER - 8) / 16;
const MAX_HEIGHT: usize = 16;

#[derive(Debug)]
enum Node {
    Leaf {
        next: PageId,
        entries: Vec<(i64, RecordId)>,
    },
    Internal {
        keys: Vec<i64>,
        children: Vec<PageId>,
    },
}
impl Node {
    fn encode(&self, id: PageId, anchor: PageId) -> Result<Page> {
        let (kind, magic, next, count) = match self {
            Self::Leaf { next, entries } => (LEAF_KIND, b"BTL1", *next, entries.len()),
            Self::Internal { keys, .. } => (INTERNAL_KIND, b"BTI1", 0, keys.len()),
        };
        let mut bytes = Vec::with_capacity(MAX_PAYLOAD);
        bytes.extend_from_slice(magic);
        bytes.extend_from_slice(&anchor.to_le_bytes());
        bytes.extend_from_slice(&next.to_le_bytes());
        bytes.extend_from_slice(&(count as u16).to_le_bytes());
        bytes.resize(HEADER, 0);
        match self {
            Self::Leaf { entries, .. } => {
                for (key, rid) in entries {
                    bytes.extend_from_slice(&key.to_le_bytes());
                    bytes.extend_from_slice(&rid.page.to_le_bytes());
                    bytes.extend_from_slice(&rid.slot.to_le_bytes());
                    bytes.extend_from_slice(&rid.generation.to_le_bytes());
                    bytes.extend_from_slice(&0u16.to_le_bytes());
                }
            }
            Self::Internal { keys, children } => {
                bytes.extend_from_slice(&children[0].to_le_bytes());
                for (key, child) in keys.iter().zip(&children[1..]) {
                    bytes.extend_from_slice(&key.to_le_bytes());
                    bytes.extend_from_slice(&child.to_le_bytes());
                }
            }
        }
        Page::new(id, kind, bytes)
    }
    fn decode(page: &Page, anchor: PageId) -> Result<Self> {
        let (header, mut d) = node_header(page, anchor)?;
        let node = match header {
            NodeHeader::Leaf { next, count } => {
                let mut entries = Vec::with_capacity(count);
                visit_leaf(&mut d, count, |key, id| entries.push((key, id)))?;
                Self::Leaf { next, entries }
            }
            NodeHeader::Internal { count } => {
                let mut keys = Vec::with_capacity(count);
                let mut children = Vec::with_capacity(count + 1);
                children.push(0);
                children[0] = visit_internal(&mut d, count, |key, child| {
                    keys.push(key);
                    children.push(child);
                })?;
                Self::Internal { keys, children }
            }
        };
        d.finish()?;
        Ok(node)
    }
    /// Validate every field, including entries outside the requested path, but
    /// retain only the selected child or record instead of allocating a node.
    fn step(page: &Page, anchor: PageId, requested: i64) -> Result<LookupStep> {
        let (header, mut d) = node_header(page, anchor)?;
        let step = match header {
            NodeHeader::Leaf { count, .. } => {
                let mut found = None;
                visit_leaf(&mut d, count, |key, id| {
                    if key == requested {
                        found = Some(id);
                    }
                })?;
                LookupStep::Leaf(found)
            }
            NodeHeader::Internal { count } => {
                let mut selected = None;
                let first = visit_internal(&mut d, count, |key, child| {
                    if key <= requested {
                        selected = Some(child);
                    }
                })?;
                LookupStep::Child(selected.unwrap_or(first))
            }
        };
        d.finish()?;
        Ok(step)
    }
}

enum NodeHeader {
    Leaf { next: PageId, count: usize },
    Internal { count: usize },
}
#[derive(Debug)]
enum LookupStep {
    Leaf(Option<RecordId>),
    Child(PageId),
}
fn node_header(page: &Page, anchor: PageId) -> Result<(NodeHeader, Decoder<'_>)> {
    let mut d = Decoder::new(&page.payload);
    let magic = d.take(4)?;
    if d.u64()? != anchor {
        return Err(Error::Corrupt("B+Tree ownership mismatch".into()));
    }
    let next = d.u64()?;
    let count = d.u16()? as usize;
    if d.take(10)?.iter().any(|b| *b != 0) || next == 1 {
        return Err(Error::Corrupt("B+Tree reserved fields".into()));
    }
    let header = match (page.kind, magic) {
        (LEAF_KIND, b"BTL1") if count <= LEAF_CAPACITY => NodeHeader::Leaf { next, count },
        (INTERNAL_KIND, b"BTI1") if count > 0 && count <= INTERNAL_CAPACITY && next == 0 => {
            NodeHeader::Internal { count }
        }
        _ => return Err(Error::Corrupt("invalid B+Tree node".into())),
    };
    Ok((header, d))
}
fn visit_leaf(
    d: &mut Decoder<'_>,
    count: usize,
    mut accept: impl FnMut(i64, RecordId),
) -> Result<()> {
    let mut previous = None;
    let mut ordered = true;
    // The header has bounded count. Validate the complete fixed-width region
    // once, while still checking every entry, including non-target records.
    for bytes in d.take(count * 24)?.as_chunks::<24>().0 {
        let key = i64::from_le_bytes(bytes[..8].try_into().expect("fixed entry"));
        let id = RecordId {
            page: u64::from_le_bytes(bytes[8..16].try_into().expect("fixed entry")),
            slot: u16::from_le_bytes(bytes[16..18].try_into().expect("fixed entry")),
            generation: u32::from_le_bytes(bytes[18..22].try_into().expect("fixed entry")),
        };
        if id.page < 2 || id.generation == 0 || bytes[22..24] != [0, 0] {
            return Err(Error::Corrupt("invalid indexed record ID".into()));
        }
        ordered &= previous.is_none_or(|before| before < key);
        previous = Some(key);
        accept(key, id);
    }
    if !ordered {
        return Err(Error::Corrupt("unordered B+Tree leaf".into()));
    }
    Ok(())
}
fn visit_internal(
    d: &mut Decoder<'_>,
    count: usize,
    mut accept: impl FnMut(i64, PageId),
) -> Result<PageId> {
    let first = d.u64()?;
    let mut valid = first >= 2;
    let mut previous = None;
    for bytes in d.take(count * 16)?.as_chunks::<16>().0 {
        let key = i64::from_le_bytes(bytes[..8].try_into().expect("fixed entry"));
        let child = u64::from_le_bytes(bytes[8..16].try_into().expect("fixed entry"));
        valid &= child >= 2 && previous.is_none_or(|before| before < key);
        previous = Some(key);
        accept(key, child);
    }
    if !valid {
        return Err(Error::Corrupt("unordered B+Tree internal node".into()));
    }
    Ok(first)
}

#[derive(Clone, Copy, Debug)]
pub struct BTree {
    pub anchor: PageId,
}

/// Read-only ascending range cursor. The caller keeps the PageStore view stable.
/// Retains at most one decoded leaf and a constant-size cycle detector.
pub struct RangeCursor {
    tree: BTree,
    lower: i64,
    upper: i64,
    started: bool,
    done: bool,
    failed: bool,
    id: PageId,
    next: PageId,
    loaded: bool,
    entries: Vec<(i64, RecordId)>,
    position: usize,
    previous_last: Option<i64>,
    cycle_checkpoint: PageId,
    cycle_power: u64,
    cycle_distance: u64,
}
impl RangeCursor {
    fn new(tree: BTree, lower: Bound<i64>, upper: Bound<i64>) -> Self {
        let lower = match lower {
            Bound::Included(v) => Some(v),
            Bound::Excluded(v) => v.checked_add(1),
            Bound::Unbounded => Some(i64::MIN),
        };
        let upper = match upper {
            Bound::Included(v) => Some(v),
            Bound::Excluded(v) => v.checked_sub(1),
            Bound::Unbounded => Some(i64::MAX),
        };
        let done = !matches!((lower,upper),(Some(a),Some(b)) if a <= b);
        Self {
            tree,
            lower: lower.unwrap_or(i64::MAX),
            upper: upper.unwrap_or(i64::MIN),
            started: false,
            done,
            failed: false,
            id: 0,
            next: 0,
            loaded: false,
            entries: Vec::new(),
            position: 0,
            previous_last: None,
            cycle_checkpoint: 0,
            cycle_power: 1,
            cycle_distance: 0,
        }
    }
    /// Returns up to limit entries, without reading the rest of the range.
    /// A failed cursor cannot be resumed. Limits must be 1..=2048.
    pub fn next_batch(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
    ) -> Result<Vec<(i64, RecordId)>> {
        if self.failed {
            return Err(Error::Invalid(
                "B+Tree range cursor previously failed".into(),
            ));
        }
        if !(1..=2048).contains(&limit) {
            return Err(Error::Invalid("index batch size must be 1..2048".into()));
        }
        let result = self.next_inner(store, limit);
        if result.is_err() {
            self.failed = true;
            self.entries.clear();
        }
        result
    }
    fn next_inner(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
    ) -> Result<Vec<(i64, RecordId)>> {
        if self.done {
            return Ok(Vec::new());
        }
        if !self.started {
            self.id = self.tree.leaf_for(store, self.lower)?;
            self.cycle_checkpoint = self.id;
            self.started = true;
        }
        let mut output = Vec::new();
        while output.len() < limit && !self.done {
            if !self.loaded {
                let Node::Leaf { next, entries } = self.tree.load(store, self.id)? else {
                    return Err(Error::Corrupt("leaf chain targets internal node".into()));
                };
                if entries.first().is_some_and(|(key, _)| {
                    self.previous_last.is_some_and(|previous| previous >= *key)
                }) {
                    return Err(Error::Corrupt("unordered B+Tree leaf chain".into()));
                }
                if let Some((key, _)) = entries.last() {
                    self.previous_last = Some(*key);
                }
                self.position = entries.partition_point(|(key, _)| *key < self.lower);
                self.entries = entries;
                self.next = next;
                self.loaded = true;
            }
            while self.position < self.entries.len() && output.len() < limit {
                let entry = self.entries[self.position];
                if entry.0 > self.upper {
                    self.done = true;
                    break;
                }
                self.position += 1;
                output.push(entry);
                if entry.0 == self.upper {
                    self.done = true;
                    break;
                }
            }
            if self.done {
                self.entries.clear();
                break;
            }
            if self.position == self.entries.len() {
                if self.next == 0 {
                    self.done = true;
                    self.entries.clear();
                    break;
                }
                // Brent's cycle detector needs no visited-page set, including
                // chains containing arbitrarily many empty leaves after deletes.
                self.cycle_distance = self
                    .cycle_distance
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("index traversal overflow".into()))?;
                if self.next == self.cycle_checkpoint {
                    return Err(Error::Corrupt("B+Tree leaf chain cycle".into()));
                }
                if self.cycle_distance == self.cycle_power {
                    self.cycle_checkpoint = self.next;
                    self.cycle_power = self.cycle_power.saturating_mul(2);
                    self.cycle_distance = 0;
                }
                self.id = self.next;
                self.loaded = false;
                self.entries.clear();
            }
        }
        Ok(output)
    }
}
impl BTree {
    pub fn create(store: &mut impl PageStore) -> Result<Self> {
        let anchor = store.allocate_page()?;
        let root = store.allocate_page()?;
        let tree = Self { anchor };
        tree.write_node(
            store,
            root,
            &Node::Leaf {
                next: 0,
                entries: Vec::new(),
            },
        )?;
        tree.set_root(store, root)?;
        Ok(tree)
    }
    fn set_root(&self, store: &mut impl PageStore, root: PageId) -> Result<()> {
        let mut bytes = b"BTA1".to_vec();
        bytes.extend_from_slice(&root.to_le_bytes());
        store.write_owned_page(Page::new(self.anchor, ANCHOR_KIND, bytes)?)
    }
    fn root(&self, store: &mut impl PageStore) -> Result<PageId> {
        store.with_page(self.anchor, |page| {
            if page.kind != ANCHOR_KIND {
                return Err(Error::Corrupt("invalid B+Tree anchor kind".into()));
            }
            let mut d = Decoder::new(&page.payload);
            if d.take(4)? != b"BTA1" {
                return Err(Error::Corrupt("invalid B+Tree anchor magic".into()));
            }
            let root = d.u64()?;
            d.finish()?;
            if root < 2 || root == self.anchor {
                return Err(Error::Corrupt("invalid B+Tree root".into()));
            }
            Ok(root)
        })
    }
    fn load(&self, store: &mut impl PageStore, id: PageId) -> Result<Node> {
        Node::decode(&store.read_page(id)?, self.anchor)
    }
    fn write_node(&self, store: &mut impl PageStore, id: PageId, node: &Node) -> Result<()> {
        store.write_owned_page(node.encode(id, self.anchor)?)
    }
    fn leaf_for(&self, store: &mut impl PageStore, key: i64) -> Result<PageId> {
        self.leaf_node(store, key).map(|(id, _)| id)
    }
    fn leaf_node(&self, store: &mut impl PageStore, key: i64) -> Result<(PageId, Node)> {
        let mut id = self.root(store)?;
        // The height limit bounds the complete path. Keep exactly the same
        // cycle detection without allocating/hashing a set on each lookup.
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            match self.load(store, id)? {
                node @ Node::Leaf { .. } => return Ok((id, node)),
                Node::Internal { keys, children } => {
                    id = children[keys.partition_point(|v| *v <= key)];
                }
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    pub fn get(&self, store: &mut impl PageStore, key: i64) -> Result<Option<RecordId>> {
        let mut id = self.root(store)?;
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            match store.with_page(id, |page| Node::step(page, self.anchor, key))? {
                LookupStep::Leaf(found) => return Ok(found),
                LookupStep::Child(child) => id = child,
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    /// Resolve a batch of keys in input order, including misses and duplicates.
    /// A node shared by multiple search paths is decoded and validated together.
    pub fn get_many(
        &self,
        store: &mut impl PageStore,
        keys: &[i64],
    ) -> Result<Vec<Option<RecordId>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut queries: Vec<_> = keys.iter().copied().zip(0..keys.len()).collect();
        if !keys.is_sorted() {
            queries.sort_unstable_by_key(|&(key, _)| key);
        }
        let mut found = vec![None; keys.len()];
        let root = self.root(store)?;
        self.lookup_sorted(store, root, &queries, &mut found, &mut [0; MAX_HEIGHT], 0)?;
        Ok(found)
    }
    fn lookup_sorted(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        mut queries: &[(i64, usize)],
        found: &mut [Option<RecordId>],
        path: &mut [PageId; MAX_HEIGHT],
        depth: usize,
    ) -> Result<()> {
        if depth == MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
        }
        if path[..depth].contains(&id) {
            return Err(Error::Corrupt("B+Tree cycle".into()));
        }
        path[depth] = id;
        match store.with_page(id, |page| Node::decode(page, self.anchor))? {
            Node::Leaf { entries, .. } => {
                let mut entries = entries.iter().peekable();
                for &(key, index) in queries {
                    while entries.peek().is_some_and(|entry| entry.0 < key) {
                        entries.next();
                    }
                    if let Some(entry) = entries.peek()
                        && entry.0 == key
                    {
                        found[index] = Some(entry.1);
                    }
                }
            }
            Node::Internal { keys, children } => {
                while let Some(&(key, _)) = queries.first() {
                    let child = keys.partition_point(|separator| *separator <= key);
                    let end = keys.get(child).map_or(queries.len(), |&upper| {
                        queries.partition_point(|&(key, _)| key < upper)
                    });
                    let (group, rest) = queries.split_at(end);
                    self.lookup_sorted(store, children[child], group, found, path, depth + 1)?;
                    queries = rest;
                }
            }
        }
        Ok(())
    }
    pub fn insert(&self, store: &mut impl PageStore, key: i64, rid: RecordId) -> Result<()> {
        if rid.page < 2 || rid.generation == 0 {
            return Err(Error::Invalid("invalid record ID".into()));
        }
        let root = self.root(store)?;
        if let Some((separator, right)) = self.insert_node(store, root, key, rid, 0)? {
            let new_root = store.allocate_page()?;
            self.write_node(
                store,
                new_root,
                &Node::Internal {
                    keys: vec![separator],
                    children: vec![root, right],
                },
            )?;
            self.set_root(store, new_root)?;
        }
        Ok(())
    }
    /// Bulk append sorted keys to a validated rightmost leaf. Unsorted input,
    /// interior insertions and splits use the existing general tree algorithm.
    /// Like insert(), this requires the caller's statement-atomic overlay.
    // Retain canonical leaf bytes after validating every field on the path.
    fn leaf_page(&self, store: &mut impl PageStore, key: i64) -> Result<Page> {
        let mut id = self.root(store)?;
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            let page = store.read_page(id)?;
            match Node::step(&page, self.anchor, key)? {
                LookupStep::Leaf(_) => return Ok(page),
                LookupStep::Child(child) => id = child,
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    pub fn insert_batch(
        &self,
        store: &mut impl PageStore,
        input: &[(i64, RecordId)],
    ) -> Result<()> {
        if input
            .iter()
            .any(|(_, rid)| rid.page < 2 || rid.generation == 0)
        {
            return Err(Error::Invalid("invalid record ID".into()));
        }
        if !input.windows(2).all(|w| w[0].0 < w[1].0) {
            for (key, rid) in input {
                self.insert(store, *key, *rid)?;
            }
            return Ok(());
        }
        let mut position = 0;
        while position < input.len() {
            let mut page = self.leaf_page(store, input[position].0)?;
            // leaf_page validated kind, count, exact length, ordering and every RID.
            let bytes = &mut page.payload;
            let next = u64::from_le_bytes(bytes[12..20].try_into().expect("validated header"));
            let count =
                u16::from_le_bytes(bytes[20..22].try_into().expect("validated header")) as usize;
            let last = (count > 0).then(|| {
                i64::from_le_bytes(
                    bytes[HEADER + (count - 1) * 24..HEADER + (count - 1) * 24 + 8]
                        .try_into()
                        .expect("validated leaf"),
                )
            });
            if next == 0
                && last.is_none_or(|last| last < input[position].0)
                && count < LEAF_CAPACITY
            {
                let added = (LEAF_CAPACITY - count).min(input.len() - position);
                bytes.reserve(added * 24);
                for (key, rid) in &input[position..position + added] {
                    bytes.extend_from_slice(&key.to_le_bytes());
                    bytes.extend_from_slice(&rid.page.to_le_bytes());
                    bytes.extend_from_slice(&rid.slot.to_le_bytes());
                    bytes.extend_from_slice(&rid.generation.to_le_bytes());
                    bytes.extend_from_slice(&0u16.to_le_bytes());
                }
                bytes[20..22].copy_from_slice(&((count + added) as u16).to_le_bytes());
                store.write_owned_page(page)?;
                position += added;
            } else {
                let (key, rid) = input[position];
                self.insert(store, key, rid)?;
                position += 1;
            }
        }
        Ok(())
    }
    fn insert_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        key: i64,
        rid: RecordId,
        depth: usize,
    ) -> Result<Option<(i64, PageId)>> {
        if depth >= MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree height or cycle".into()));
        }
        let mut page = store.read_page(id)?;
        match Node::decode(&page, self.anchor)? {
            Node::Leaf { next, mut entries } => {
                let index = match entries.binary_search_by_key(&key, |(k, _)| *k) {
                    Ok(_) => return Err(Error::Invalid("duplicate unique index key".into())),
                    Err(index) => index,
                };
                if entries.len() < LEAF_CAPACITY {
                    // The complete node has been validated above. Insert one
                    // fixed-size entry in its canonical bytes instead of
                    // serializing every unchanged entry in the leaf again.
                    let offset = HEADER + index * 24;
                    let end = page.payload.len();
                    page.payload.resize(end + 24, 0);
                    page.payload.copy_within(offset..end, offset + 24);
                    let target = &mut page.payload[offset..offset + 24];
                    target[..8].copy_from_slice(&key.to_le_bytes());
                    target[8..16].copy_from_slice(&rid.page.to_le_bytes());
                    target[16..18].copy_from_slice(&rid.slot.to_le_bytes());
                    target[18..22].copy_from_slice(&rid.generation.to_le_bytes());
                    target[22..24].fill(0);
                    page.payload[20..22]
                        .copy_from_slice(&((entries.len() + 1) as u16).to_le_bytes());
                    store.write_owned_page(page)?;
                    return Ok(None);
                }
                entries.insert(index, (key, rid));
                // Ascending inserts cannot fill the old half of a balanced
                // split again. Seal the full rightmost leaf and start a new
                // one; interior/random insertions retain balanced splitting.
                let split = if next == 0 && index + 1 == entries.len() {
                    LEAF_CAPACITY
                } else {
                    entries.len() / 2
                };
                let right_entries = entries.split_off(split);
                let separator = right_entries[0].0;
                let right = store.allocate_page()?;
                self.write_node(
                    store,
                    right,
                    &Node::Leaf {
                        next,
                        entries: right_entries,
                    },
                )?;
                self.write_node(
                    store,
                    id,
                    &Node::Leaf {
                        next: right,
                        entries,
                    },
                )?;
                Ok(Some((separator, right)))
            }
            Node::Internal {
                mut keys,
                mut children,
            } => {
                let index = keys.partition_point(|v| *v <= key);
                if let Some((separator, right)) =
                    self.insert_node(store, children[index], key, rid, depth + 1)?
                {
                    keys.insert(index, separator);
                    children.insert(index + 1, right);
                    if keys.len() <= INTERNAL_CAPACITY {
                        self.write_node(store, id, &Node::Internal { keys, children })?;
                        return Ok(None);
                    }
                    let mid = keys.len() / 2;
                    let right_keys = keys.split_off(mid + 1);
                    let separator = keys.pop().expect("split has separator");
                    let right_children = children.split_off(mid + 1);
                    let right = store.allocate_page()?;
                    self.write_node(
                        store,
                        right,
                        &Node::Internal {
                            keys: right_keys,
                            children: right_children,
                        },
                    )?;
                    self.write_node(store, id, &Node::Internal { keys, children })?;
                    return Ok(Some((separator, right)));
                }
                Ok(None)
            }
        }
    }
    pub fn delete(&self, store: &mut impl PageStore, key: i64) -> Result<bool> {
        let (id, node) = self.leaf_node(store, key)?;
        let Node::Leaf { next, mut entries } = node else {
            unreachable!()
        };
        let Ok(index) = entries.binary_search_by_key(&key, |(k, _)| *k) else {
            return Ok(false);
        };
        entries.remove(index);
        self.write_node(store, id, &Node::Leaf { next, entries })?;
        Ok(true)
    }
    pub fn range(
        &self,
        store: &mut impl PageStore,
        lower: Bound<i64>,
        upper: Bound<i64>,
    ) -> Result<Vec<(i64, RecordId)>> {
        let mut cursor = self.range_cursor(lower, upper);
        let mut output = Vec::new();
        loop {
            let batch = cursor.next_batch(store, 1024)?;
            if batch.is_empty() {
                break;
            }
            output.extend(batch);
        }
        Ok(output)
    }
    /// Creates a lazy bounded cursor. Empty integer-domain ranges do no I/O.
    pub fn range_cursor(&self, lower: Bound<i64>, upper: Bound<i64>) -> RangeCursor {
        RangeCursor::new(*self, lower, upper)
    }
    /// Traverses every node and compares tree-order leaves with their sibling chain.
    pub fn check(&self, store: &mut impl PageStore) -> Result<usize> {
        let root = self.root(store)?;
        let mut visited = HashSet::new();
        let mut leaves = Vec::new();
        let mut leaf_depth = None;
        self.check_node(
            store,
            root,
            Bound::Unbounded,
            Bound::Unbounded,
            0,
            &mut CheckState {
                visited: &mut visited,
                leaves: &mut leaves,
                leaf_depth: &mut leaf_depth,
            },
        )?;
        for (i, (_, next)) in leaves.iter().enumerate() {
            if *next != leaves.get(i + 1).map_or(0, |(id, _)| *id) {
                return Err(Error::Corrupt("B+Tree leaf chain differs from tree".into()));
            }
        }
        Ok(visited.len())
    }
    fn check_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        lower: Bound<i64>,
        upper: Bound<i64>,
        depth: usize,
        state: &mut CheckState<'_>,
    ) -> Result<()> {
        if depth >= MAX_HEIGHT || !state.visited.insert(id) {
            return Err(Error::Corrupt(
                "B+Tree height, duplicate child or cycle".into(),
            ));
        }
        match self.load(store, id)? {
            Node::Leaf { next, entries } => {
                if state.leaf_depth.is_some_and(|v| v != depth) {
                    return Err(Error::Corrupt("unbalanced B+Tree".into()));
                }
                *state.leaf_depth = Some(depth);
                for (key, _) in entries {
                    if matches!(lower, Bound::Included(v) if key < v)
                        || matches!(upper, Bound::Excluded(v) if key >= v)
                    {
                        return Err(Error::Corrupt("B+Tree key outside parent bounds".into()));
                    }
                }
                state.leaves.push((id, next));
            }
            Node::Internal { keys, children } => {
                if keys.iter().any(|key| {
                    matches!(lower, Bound::Included(v) if *key < v)
                        || matches!(upper, Bound::Excluded(v) if *key >= v)
                }) {
                    return Err(Error::Corrupt(
                        "B+Tree separator outside parent bounds".into(),
                    ));
                }
                for (index, child) in children.into_iter().enumerate() {
                    self.check_node(
                        store,
                        child,
                        if index == 0 {
                            lower
                        } else {
                            Bound::Included(keys[index - 1])
                        },
                        if index == keys.len() {
                            upper
                        } else {
                            Bound::Excluded(keys[index])
                        },
                        depth + 1,
                        state,
                    )?;
                }
            }
        }
        Ok(())
    }
}
struct CheckState<'a> {
    visited: &'a mut HashSet<PageId>,
    leaves: &'a mut Vec<(PageId, PageId)>,
    leaf_depth: &'a mut Option<usize>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    struct Memory {
        pages: BTreeMap<PageId, Page>,
        next: PageId,
        reads: usize,
    }
    impl Memory {
        fn new() -> Self {
            Self {
                pages: BTreeMap::new(),
                next: 2,
                reads: 0,
            }
        }
    }
    impl PageStore for Memory {
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            self.reads += 1;
            self.pages
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::Corrupt("missing page".into()))
        }
        fn write_page(&mut self, page: &Page) -> Result<()> {
            self.pages.insert(page.id, page.clone());
            Ok(())
        }
        fn allocate_page(&mut self) -> Result<PageId> {
            let id = self.next;
            self.next += 1;
            self.pages.insert(id, Page::new(id, 0, vec![])?);
            Ok(id)
        }
        fn sync(&mut self) -> Result<()> {
            Ok(())
        }
    }
    fn rid(key: i64) -> RecordId {
        RecordId {
            page: key.unsigned_abs() + 2,
            slot: 0,
            generation: 1,
        }
    }

    #[test]
    fn batch_right_edge_splits_interior_fallback_duplicates_and_corruption() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        for base in (0..50000).step_by(513) {
            let entries = (base..(base + 513).min(50000))
                .map(|key| (key, rid(key)))
                .collect::<Vec<_>>();
            tree.insert_batch(&mut memory, &entries).unwrap();
        }
        tree.check(&mut memory).unwrap();
        assert_eq!(
            tree.range(&mut memory, Bound::Included(167), Bound::Excluded(350))
                .unwrap(),
            (167..350).map(|key| (key, rid(key))).collect::<Vec<_>>()
        );
        for key in [0, 167, 168, 42168, 49999] {
            assert_eq!(tree.get(&mut memory, key).unwrap(), Some(rid(key)));
        }
        for key in [0, 169, 49998] {
            tree.delete(&mut memory, key).unwrap();
        }
        tree.insert_batch(
            &mut memory,
            &[(169, rid(169)), (0, rid(0)), (49998, rid(49998))],
        )
        .unwrap();
        assert!(tree.insert_batch(&mut memory, &[(49999, rid(1))]).is_err());
        assert!(
            tree.insert_batch(&mut memory, &[(50000, rid(1)), (50000, rid(2))])
                .is_err()
        );
        tree.check(&mut memory).unwrap();
        let (leaf, _) = tree.leaf_node(&mut memory, 60000).unwrap();
        memory.pages.get_mut(&leaf).unwrap().payload[22] = 1;
        assert!(tree.insert_batch(&mut memory, &[(60000, rid(1))]).is_err());
    }

    #[test]
    fn shuffled_splits_and_ranges_match_btreemap() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let mut keys: Vec<i64> = (-1500..1500).collect();
        let mut seed = 123u64;
        for i in (1..keys.len()).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            keys.swap(i, seed as usize % (i + 1));
        }
        let mut reference = BTreeMap::new();
        for &key in &keys {
            tree.insert(&mut memory, key, rid(key)).unwrap();
            reference.insert(key, rid(key));
        }
        assert!(tree.check(&mut memory).unwrap() > 2);
        for key in -1500..1500 {
            assert_eq!(
                tree.get(&mut memory, key).unwrap(),
                reference.get(&key).copied()
            );
        }
        let mut requested = keys;
        requested.extend([i64::MAX, 42, 42, i64::MIN]);
        assert_eq!(
            tree.get_many(&mut memory, &requested).unwrap(),
            requested
                .iter()
                .map(|key| reference.get(key).copied())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            tree.range(&mut memory, Bound::Included(-8), Bound::Excluded(37))
                .unwrap(),
            reference
                .range(-8..37)
                .map(|(k, v)| (*k, *v))
                .collect::<Vec<_>>()
        );
        assert!(tree.insert(&mut memory, 0, rid(0)).is_err());
    }

    #[test]
    fn batch_search_checks_non_target_leaf_records_and_path_cycles() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let entries: Vec<_> = (0..500).map(|key| (key, rid(key))).collect();
        tree.insert_batch(&mut memory, &entries).unwrap();
        let leaf = tree.leaf_for(&mut memory, 0).unwrap();
        let offset = HEADER + 24 + 22;
        memory.pages.get_mut(&leaf).unwrap().payload[offset] = 1;
        assert!(matches!(
            tree.get_many(&mut memory, &[0, 0]),
            Err(Error::Corrupt(_))
        ));
        memory.pages.get_mut(&leaf).unwrap().payload[offset] = 0;
        let root = tree.root(&mut memory).unwrap();
        let first_child = &mut memory.pages.get_mut(&root).unwrap().payload[HEADER..HEADER + 8];
        first_child.copy_from_slice(&root.to_le_bytes());
        assert!(matches!(
            tree.get_many(&mut memory, &[0, 0]),
            Err(Error::Corrupt(_))
        ));
    }

    #[test]
    fn internal_split_and_sparse_deletion_preserve_balanced_search() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        // 50k still force an internal/root split with dense right-edge leaves.
        for key in 0..50000 {
            tree.insert(&mut memory, key, rid(key)).unwrap();
        }
        assert_eq!(
            memory
                .pages
                .values()
                .filter(|page| page.kind == LEAF_KIND)
                .count(),
            50000usize.div_ceil(LEAF_CAPACITY)
        );
        tree.insert(&mut memory, i64::MIN, rid(0)).unwrap();
        tree.insert(&mut memory, i64::MAX, rid(1)).unwrap();
        tree.check(&mut memory).unwrap();
        for key in 0..500 {
            assert!(tree.delete(&mut memory, key).unwrap());
        }
        for key in 0..500 {
            assert!(tree.get(&mut memory, key).unwrap().is_none());
        }
        assert_eq!(tree.get(&mut memory, 500).unwrap(), Some(rid(500)));
        assert_eq!(tree.get(&mut memory, i64::MIN).unwrap(), Some(rid(0)));
        tree.check(&mut memory).unwrap();
        for key in (0..500).rev() {
            tree.insert(&mut memory, key, rid(key)).unwrap();
        }
        assert_eq!(
            tree.range(&mut memory, Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .len(),
            50002
        );
        tree.check(&mut memory).unwrap();
    }

    #[test]
    fn detects_cyclic_leaf_chain() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let root = tree.root(&mut memory).unwrap();
        tree.write_node(
            &mut memory,
            root,
            &Node::Leaf {
                next: root,
                entries: vec![],
            },
        )
        .unwrap();
        assert!(
            tree.range(&mut memory, Bound::Unbounded, Bound::Unbounded)
                .is_err()
        );
        assert!(tree.check(&mut memory).is_err());
    }

    #[test]
    fn range_cursor_is_lazy_and_bounded_across_sparse_leaves_and_extremes() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let mut expected = BTreeMap::new();
        for key in 0..8000 {
            tree.insert(&mut memory, key, rid(key)).unwrap();
            expected.insert(key, rid(key));
        }
        for (key, value) in [(i64::MIN, rid(1)), (i64::MAX, rid(2))] {
            tree.insert(&mut memory, key, value).unwrap();
            expected.insert(key, value);
        }
        for key in 0..700 {
            tree.delete(&mut memory, key).unwrap();
            expected.remove(&key);
        }
        memory.reads = 0;
        let mut cursor = tree.range_cursor(Bound::Included(3000), Bound::Excluded(7000));
        assert_eq!(memory.reads, 0);
        let first = cursor.next_batch(&mut memory, 3).unwrap();
        assert_eq!(
            first.iter().map(|e| e.0).collect::<Vec<_>>(),
            vec![3000, 3001, 3002]
        );
        assert!(
            memory.reads <= 6,
            "first small batch scanned the index: {} reads",
            memory.reads
        );
        let bounds = [
            Bound::Unbounded,
            Bound::Included(i64::MIN),
            Bound::Excluded(i64::MIN),
            Bound::Included(0),
            Bound::Excluded(0),
            Bound::Included(850),
            Bound::Excluded(850),
            Bound::Included(i64::MAX),
            Bound::Excluded(i64::MAX),
        ];
        for lower in bounds {
            for upper in bounds {
                let above = |key: i64| match lower {
                    Bound::Unbounded => true,
                    Bound::Included(v) => key >= v,
                    Bound::Excluded(v) => key > v,
                };
                let below = |key: i64| match upper {
                    Bound::Unbounded => true,
                    Bound::Included(v) => key <= v,
                    Bound::Excluded(v) => key < v,
                };
                let wanted: Vec<_> = expected
                    .iter()
                    .filter(|(key, _)| above(**key) && below(**key))
                    .map(|(k, v)| (*k, *v))
                    .collect();
                let mut cursor = tree.range_cursor(lower, upper);
                let mut actual = Vec::new();
                loop {
                    let batch = cursor.next_batch(&mut memory, 37).unwrap();
                    assert!(batch.len() <= 37);
                    if batch.is_empty() {
                        break;
                    }
                    actual.extend(batch);
                }
                assert_eq!(actual, wanted, "bounds {lower:?} {upper:?}");
                assert!(cursor.next_batch(&mut memory, 37).unwrap().is_empty());
            }
        }
        memory.reads = 0;
        let mut empty = tree.range_cursor(Bound::Excluded(i64::MAX), Bound::Unbounded);
        assert!(empty.next_batch(&mut memory, 1).unwrap().is_empty());
        assert_eq!(memory.reads, 0);
    }

    #[test]
    fn range_cursor_detects_multi_empty_leaf_cycles_and_latches_failure() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let left = tree.root(&mut memory).unwrap();
        let right = memory.allocate_page().unwrap();
        tree.write_node(
            &mut memory,
            left,
            &Node::Leaf {
                next: right,
                entries: vec![],
            },
        )
        .unwrap();
        tree.write_node(
            &mut memory,
            right,
            &Node::Leaf {
                next: left,
                entries: vec![],
            },
        )
        .unwrap();
        let mut cursor = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
        assert!(cursor.next_batch(&mut memory, 0).is_err());
        assert!(matches!(
            cursor.next_batch(&mut memory, 1),
            Err(Error::Corrupt(_))
        ));
        assert!(matches!(
            cursor.next_batch(&mut memory, 1),
            Err(Error::Invalid(_))
        ));
        tree.write_node(
            &mut memory,
            right,
            &Node::Internal {
                keys: vec![1],
                children: vec![left, left],
            },
        )
        .unwrap();
        let mut cursor = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
        assert!(matches!(
            cursor.next_batch(&mut memory, 1),
            Err(Error::Corrupt(_))
        ));
    }
    #[test]
    fn fixed_path_retains_cycle_and_exact_height_bound_checks() {
        for depth in [MAX_HEIGHT, MAX_HEIGHT + 1] {
            let mut memory = Memory::new();
            let tree = BTree::create(&mut memory).unwrap();
            let root = tree.root(&mut memory).unwrap();
            let mut ids = vec![root];
            for _ in 1..depth {
                ids.push(memory.allocate_page().unwrap());
            }
            for (level, id) in ids.iter().copied().enumerate() {
                let node = if level + 1 == depth {
                    Node::Leaf {
                        next: 0,
                        entries: vec![(0, rid(0))],
                    }
                } else {
                    Node::Internal {
                        keys: vec![1],
                        children: vec![ids[level + 1], ids[level + 1]],
                    }
                };
                tree.write_node(&mut memory, id, &node).unwrap();
            }
            if depth == MAX_HEIGHT {
                assert_eq!(tree.get(&mut memory, 0).unwrap(), Some(rid(0)));
            } else {
                assert!(matches!(tree.get(&mut memory, 0), Err(Error::Corrupt(_))));
            }
            let last = ids[depth - 1];
            tree.write_node(
                &mut memory,
                last,
                &Node::Internal {
                    keys: vec![1],
                    children: vec![root, root],
                },
            )
            .unwrap();
            assert!(matches!(tree.get(&mut memory, 0), Err(Error::Corrupt(_))));
        }
    }
    #[test]
    fn lookup_step_and_owned_decoder_reject_all_mutated_or_truncated_fields() {
        let anchor = 2;
        let pages = [
            Node::Leaf {
                next: 9,
                entries: vec![(1, rid(1)), (3, rid(3)), (7, rid(7))],
            }
            .encode(3, anchor)
            .unwrap(),
            Node::Internal {
                keys: vec![3, 7],
                children: vec![3, 4, 5],
            }
            .encode(6, anchor)
            .unwrap(),
        ];
        for page in pages {
            for length in 0..page.payload.len() {
                let mut bad = page.clone();
                bad.payload.truncate(length);
                assert_eq!(
                    Node::decode(&bad, anchor).is_ok(),
                    Node::step(&bad, anchor, 3).is_ok()
                );
            }
            for offset in 0..page.payload.len() {
                let mut bad = page.clone();
                bad.payload[offset] ^= 0x80;
                for key in [-1, 1, 3, 7, 100] {
                    let owned = Node::decode(&bad, anchor);
                    let step = Node::step(&bad, anchor, key);
                    assert_eq!(owned.is_ok(), step.is_ok(), "offset {offset}, key {key}");
                    if let (Ok(node), Ok(step)) = (owned, step) {
                        match (node, step) {
                            (Node::Leaf { entries, .. }, LookupStep::Leaf(found)) => assert_eq!(
                                found,
                                entries.iter().find(|(k, _)| *k == key).map(|(_, id)| *id)
                            ),
                            (Node::Internal { keys, children }, LookupStep::Child(child)) => {
                                assert_eq!(child, children[keys.partition_point(|v| *v <= key)])
                            }
                            _ => panic!("node kind changed"),
                        }
                    }
                }
            }
            let mut trailing = page.clone();
            trailing.payload.push(0);
            assert!(Node::step(&trailing, anchor, 0).is_err());
        }
    }
    #[test]
    fn canonical_batch_append_matches_scalar_pages_and_rejects_unselected_corruption() {
        let mut batch = Memory::new();
        let mut scalar = Memory::new();
        let a = BTree::create(&mut batch).unwrap();
        let b = BTree::create(&mut scalar).unwrap();
        for start in (0..2000).step_by(50) {
            let entries = (start..start + 50).map(|k| (k, rid(k))).collect::<Vec<_>>();
            a.insert_batch(&mut batch, &entries).unwrap();
            for (k, id) in entries {
                b.insert(&mut scalar, k, id).unwrap();
            }
        }
        assert_eq!(a.check(&mut batch).unwrap(), b.check(&mut scalar).unwrap());
        for key in 0..2000 {
            assert_eq!(a.get(&mut batch, key).unwrap(), Some(rid(key)));
        }
        assert_eq!(batch.pages.len(), scalar.pages.len());
        for (id, page) in &batch.pages {
            assert_eq!(page.payload, scalar.pages[id].payload);
        }
        let leaf = a.leaf_page(&mut batch, 2000).unwrap();
        let mut bad = leaf.clone();
        bad.payload[HEADER + 22] = 1;
        batch.pages.insert(bad.id, bad);
        assert!(a.insert_batch(&mut batch, &[(2000, rid(2000))]).is_err());
    }
}

#[cfg(test)]
mod fixed_entry_tests {
    use super::*;
    #[test]
    fn fixed_entries_reject_all_truncations_trailing_bytes_and_off_path_damage() {
        let leaf = Node::Leaf {
            next: 0,
            entries: vec![
                (
                    1,
                    RecordId {
                        page: 10,
                        slot: 0,
                        generation: 1,
                    },
                ),
                (
                    2,
                    RecordId {
                        page: 11,
                        slot: 1,
                        generation: 2,
                    },
                ),
                (
                    3,
                    RecordId {
                        page: 12,
                        slot: 2,
                        generation: 3,
                    },
                ),
            ],
        }
        .encode(5, 2)
        .unwrap();
        let internal = Node::Internal {
            keys: vec![1, 2, 3],
            children: vec![4, 5, 6, 7],
        }
        .encode(8, 2)
        .unwrap();
        for original in [&leaf, &internal] {
            for len in 0..original.payload.len() {
                let mut bad = original.clone();
                bad.payload.truncate(len);
                assert!(Node::step(&bad, 2, 1).is_err());
                assert!(Node::decode(&bad, 2).is_err());
            }
            let mut bad = original.clone();
            bad.payload.push(0);
            assert!(Node::step(&bad, 2, 1).is_err());
        }
        for range in [
            HEADER + 2 * 24 + 8..HEADER + 2 * 24 + 16,
            HEADER + 2 * 24 + 18..HEADER + 2 * 24 + 22,
            HEADER + 2 * 24 + 22..HEADER + 2 * 24 + 24,
        ] {
            let mut bad = leaf.clone();
            bad.payload[range.clone()].fill(0);
            if range.end == HEADER + 3 * 24 {
                bad.payload[range.start] = 1;
            }
            assert!(Node::step(&bad, 2, 1).is_err());
        }
        let mut bad = internal.clone();
        bad.payload[HEADER + 8 + 2 * 16 + 8..HEADER + 8 + 3 * 16].fill(0);
        assert!(Node::step(&bad, 2, i64::MIN).is_err());
    }
}
