use crate::{
    CancellationToken, ColumnBatch, ColumnSnapshot, Database, Error, PageStore, Result, Table,
};
use opendb_column::{ColumnSegment, SegmentRef};
use std::sync::Arc;

impl Database {
    /// Atomically publishes a consistent immutable analytical copy of the complete heap.
    /// Heap remains authoritative. Appends preserve the covered prefix; bounded
    /// primary-key updates/deletes use an overlay. Unsupported mutations and
    /// public raw writes invalidate automatic snapshot selection.
    pub fn refresh_column_snapshot(&mut self, name: &str) -> Result<ColumnSnapshot> {
        self.mutate(|view, catalog| {
            let table = catalog.table(name)?.clone();
            let covered = current_snapshot(&table).zip(
                table
                    .column_snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.boundary),
            );
            if let Some((snapshot, _)) = covered
                && snapshot.revision == table.revision
                && (table.primary_key.is_none()
                    || table
                        .column_snapshot
                        .as_ref()
                        .is_some_and(|snapshot| snapshot.overlay.is_some()))
            {
                return Ok(snapshot);
            }
            // Existing CAT4 prefixes have no physical-order requirement. Check
            // once before upgrading a PK table to the bounded-update protocol.
            if covered.is_some()
                && table.primary_key.is_some()
                && table
                    .column_snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.overlay.is_none())
            {
                let mut cursor = table.heap().cursor();
                while cursor.visit_batch(view, 2048, |_, _| Ok(()))? != 0 {}
                if !cursor.physical_monotonic() {
                    return Err(Error::Unsupported(
                        "covered updates require monotonic heap page allocation".into(),
                    ));
                }
            }
            let types: Vec<_> = table
                .schema
                .columns
                .iter()
                .map(|column| column.data_type)
                .collect();
            let mut heap = covered.map_or_else(
                || table.heap().cursor(),
                |(_, boundary)| table.heap().cursor_after(boundary),
            );
            let nullable: Vec<_> = table
                .schema
                .columns
                .iter()
                .map(|column| column.nullable)
                .collect();
            let shadow = crate::overlay::Shadow::load(view, &table)?;
            let mut seen = std::collections::HashSet::new();
            let mut entries = if let Some((snapshot, _)) = covered {
                let references = snapshot.references(view)?;
                let mut entries = Vec::new();
                for entry in references {
                    let reusable = view.columns.inspect_metadata(
                        (entry.segment.table_id, entry.segment.anchor),
                        |batch| {
                            validate_batch(&table, batch)?;
                            if batch.row_count() != entry.rows as usize {
                                return Err(Error::Corrupt(
                                    "reused segment row count mismatch".into(),
                                ));
                            }
                            match table.primary_key.as_ref() {
                                Some(pk) if !shadow.keys.is_empty() => {
                                    Ok(!shadow.intersects(batch, pk.column)?)
                                }
                                _ => Ok(true),
                            }
                        },
                    )?;
                    if reusable == Some(true) {
                        entries.push(entry);
                        continue;
                    }
                    let batch = view.load_column(entry.segment)?;
                    validate_batch(&table, &batch)?;
                    if batch.row_count() != entry.rows as usize {
                        return Err(Error::Corrupt("reused segment row count mismatch".into()));
                    }
                    if let Some(pk) = &table.primary_key {
                        let affected = shadow.affected_rows(&batch, pk.column)?;
                        if affected.is_empty() {
                            entries.push(entry);
                            continue;
                        }
                        for (_, key, _) in &affected {
                            if !seen.insert(*key) {
                                return Err(Error::Corrupt(
                                    "duplicate shadow key in base snapshot".into(),
                                ));
                            }
                        }
                        let batch =
                            crate::overlay::Shadow::apply_affected(view, &table, batch, &affected)?;
                        if batch.row_count() > 0 {
                            let segment = crate::ColumnSegment::create(view, table.id, &batch)?;
                            entries.push(SegmentRef {
                                segment,
                                rows: batch.row_count() as u32,
                            });
                        }
                    } else {
                        entries.push(entry);
                    }
                }
                entries
            } else {
                Vec::new()
            };
            if seen.len() != shadow.keys.len() {
                return Err(Error::Corrupt(
                    "overlay key absent from base snapshot".into(),
                ));
            }
            let mut tail_rows = 0u64;
            let mut builder = opendb_column::RowBatchBuilder::new(&types, &nullable, 2048)?;
            loop {
                if heap.visit_batch(view, 2048, |_, bytes| builder.push_record(bytes))? == 0 {
                    break;
                }
                let (segment, rows) = builder.with_batch(|batch| {
                    Ok((
                        crate::ColumnSegment::create(view, table.id, batch)?,
                        batch.row_count() as u32,
                    ))
                })?;
                tail_rows += rows as u64;
                entries.push(SegmentRef { segment, rows });
            }
            if covered.is_some() && tail_rows != crate::overlay::tail_rows(&table) {
                return Err(Error::Corrupt(
                    "incremental refresh tail count mismatch".into(),
                ));
            }
            let snapshot = ColumnSnapshot::create(view, table.id, table.revision, &entries)?;
            let boundary = heap.end_position().ok_or_else(|| {
                Error::Corrupt("snapshot scan did not reach physical heap end".into())
            })?;
            if table.primary_key.is_some() && !heap.physical_monotonic() {
                return Err(Error::Unsupported(
                    "covered updates require monotonic heap page allocation".into(),
                ));
            }
            catalog.publish_append_snapshot(
                view,
                table.id,
                table.revision,
                snapshot.root,
                boundary,
            )?;
            view.columns.retain_table(
                table.id,
                &entries.iter().map(|entry| entry.segment.anchor).collect(),
            );
            Ok(snapshot)
        })
    }
}

pub(crate) fn current_snapshot(table: &Table) -> Option<ColumnSnapshot> {
    table
        .column_snapshot
        .as_ref()
        .filter(|snapshot| snapshot.usable_at(table.revision))
        .map(|snapshot| ColumnSnapshot {
            root: snapshot.root,
            table_id: table.id,
            revision: snapshot.revision,
        })
}
/// Validate persisted watermark semantics before returning a reopened handle.
/// No PK lookups or materialized table: count physical-prefix and tail rows.
pub(crate) fn validate_coverage(view: &mut impl PageStore, table: &Table) -> Result<()> {
    let Some(snapshot) = table.column_snapshot.as_ref() else {
        return Ok(());
    };
    let Some(boundary) = snapshot.boundary else {
        return Ok(());
    };
    let page = view.read_page(snapshot.root)?;
    if page.kind != opendb_column::SNAPSHOT_MANIFEST_KIND {
        return Err(Error::Corrupt("not a snapshot manifest".into()));
    }
    let mut decoder = opendb_common::Decoder::new(&page.payload);
    if decoder.take(4)? != b"CSP1"
        || decoder.u64()? != snapshot.root
        || decoder.u64()? != table.id
        || decoder.u64()? != snapshot.revision
    {
        return Err(Error::Corrupt("covered snapshot identity mismatch".into()));
    }
    let expected = decoder.u64()?;
    let shadow = crate::overlay::Shadow::load(view, table)?;
    let mut deleted = 0u64;
    for id in &shadow.records {
        if crate::overlay::Shadow::current_row(view, table, *id)?.is_none() {
            deleted += 1;
        }
    }
    let expected = expected
        .checked_sub(deleted)
        .ok_or_else(|| Error::Corrupt("overlay deletes exceed base rows".into()))?;
    for (part, (mut cursor, expected)) in [
        (table.heap().cursor_prefix(boundary), expected),
        (
            table.heap().cursor_after(boundary),
            crate::overlay::tail_rows(table),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut rows = 0u64;
        loop {
            let count = cursor.visit_batch(view, 2048, |_, _| Ok(()))?;
            if count == 0 {
                break;
            }
            rows = rows
                .checked_add(count as u64)
                .filter(|rows| *rows <= expected)
                .ok_or_else(|| Error::Corrupt("coverage row count exceeds watermark".into()))?;
        }
        if rows != expected {
            return Err(Error::Corrupt(
                "coverage row count differs from watermark".into(),
            ));
        }
        if snapshot.overlay.is_some() && !cursor.physical_monotonic() {
            return Err(Error::Corrupt(
                "overlay coverage has nonmonotonic heap pages".into(),
            ));
        }
        if part == 0
            && shadow
                .records
                .iter()
                .any(|id| !cursor.visited_page(id.page))
        {
            return Err(Error::Corrupt(
                "overlay record is outside reachable prefix".into(),
            ));
        }
    }
    Ok(())
}
pub(crate) fn validate_batch(table: &Table, batch: &ColumnBatch) -> Result<()> {
    validate_projected_batch(table, batch, None)
}
pub(crate) fn validate_projected_batch(
    table: &Table,
    batch: &ColumnBatch,
    retained: Option<&[bool]>,
) -> Result<()> {
    if batch.columns().len() != table.schema.columns.len() {
        return Err(Error::Corrupt(
            "snapshot column count differs from schema".into(),
        ));
    }
    for (idx, (vector, column)) in batch
        .columns()
        .iter()
        .zip(&table.schema.columns)
        .enumerate()
    {
        if vector.data_type() != column.data_type {
            return Err(Error::Corrupt(
                "snapshot column type differs from schema".into(),
            ));
        }
        let materialized = retained.is_none_or(|mask| mask.get(idx).copied().unwrap_or(true));
        if materialized && !column.nullable && vector.null_count() != 0 {
            return Err(Error::Corrupt("snapshot violates NOT NULL".into()));
        }
    }
    Ok(())
}
pub(crate) fn check_snapshot(
    view: &mut impl PageStore,
    table: &Table,
    snapshot: ColumnSnapshot,
    compare_heap: bool,
    cancellation: &CancellationToken,
) -> Result<()> {
    check_snapshot_with(
        view,
        table,
        snapshot,
        compare_heap,
        cancellation,
        |store, segment| Ok(Arc::new(segment.load(store)?)),
    )
}

pub(crate) fn check_snapshot_with<S: PageStore>(
    view: &mut S,
    table: &Table,
    snapshot: ColumnSnapshot,
    compare_heap: bool,
    cancellation: &CancellationToken,
    mut load: impl FnMut(&mut S, ColumnSegment) -> Result<Arc<ColumnBatch>>,
) -> Result<()> {
    let mut columns = snapshot.cursor();
    let boundary = table
        .column_snapshot
        .as_ref()
        .filter(|published| {
            published.root == snapshot.root && published.revision == snapshot.revision
        })
        .and_then(|published| published.boundary);
    let mut heap = if compare_heap && let Some(boundary) = boundary {
        table.heap().cursor_prefix(boundary)
    } else {
        table.heap().cursor()
    };
    let shadow = if compare_heap && boundary.is_some() {
        crate::overlay::Shadow::load(view, table)?
    } else {
        crate::overlay::Shadow::default()
    };
    if !shadow.keys.is_empty() {
        let pk = table
            .primary_key
            .as_ref()
            .ok_or_else(|| Error::Corrupt("overlay has no PK".into()))?;
        let meta = table
            .column_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.overlay)
            .expect("overlay present");
        crate::BTree {
            anchor: meta.anchor,
        }
        .check(view)?;
        let primary = crate::BTree { anchor: pk.anchor };
        let boundary = boundary.expect("covered prefix");
        let heap = table.heap();
        let mut seen = std::collections::HashSet::new();
        let mut previous = None;
        while let Some(batch) = columns.next_batch_with(view, &mut load)? {
            cancellation.check()?;
            validate_batch(table, &batch)?;
            let vector = batch
                .columns()
                .get(pk.column)
                .filter(|column| {
                    column.data_type() == crate::DataType::Integer && column.null_count() == 0
                })
                .ok_or_else(|| Error::Corrupt("primary key is not an integer".into()))?;
            let keys = vector.integer_values()?;
            let unshadowed: Vec<_> = keys
                .iter()
                .copied()
                .filter(|key| !shadow.keys.contains_key(key))
                .collect();
            let mut indexed = primary.get_many(view, &unshadowed)?.into_iter();
            let mut heap_ids = Vec::with_capacity(unshadowed.len());
            let mut heap_rows = Vec::with_capacity(unshadowed.len());
            for (row, &key) in keys.iter().enumerate() {
                cancellation.check()?;
                let id = if let Some(id) = shadow.keys.get(&key) {
                    if !seen.insert(key) {
                        return Err(Error::Corrupt("duplicate overlay key in snapshot".into()));
                    }
                    *id
                } else {
                    let id = indexed
                        .next()
                        .expect("one lookup for every unshadowed key")
                        .ok_or_else(|| {
                            Error::Corrupt(
                                "unshadowed snapshot key absent from current index".into(),
                            )
                        })?;
                    if !crate::overlay::in_prefix(id, boundary) || shadow.ids.contains(&id) {
                        return Err(Error::Corrupt(
                            "unshadowed snapshot aliases an overlay or tail record".into(),
                        ));
                    }
                    heap_ids.push(id);
                    heap_rows.push(row);
                    id
                };
                let position = (id.page, id.slot);
                if previous.is_some_and(|previous| previous >= position) {
                    return Err(Error::Corrupt(
                        "snapshot overlay changes physical row order".into(),
                    ));
                }
                previous = Some(position);
            }
            let mut heap_rows = heap_rows.into_iter();
            heap.visit_covered(view, &heap_ids, |bytes| {
                cancellation.check()?;
                let row = heap_rows.next().expect("one row for every covered ID");
                let bytes = bytes
                    .ok_or_else(|| Error::Corrupt("unshadowed snapshot row deleted".into()))?;
                if !batch.matches_record(row, bytes)? {
                    return Err(Error::Corrupt(
                        "unshadowed snapshot differs from heap".into(),
                    ));
                }
                Ok(())
            })?;
        }
        if seen.len() != shadow.keys.len() {
            return Err(Error::Corrupt("overlay key absent from snapshot".into()));
        }
        return Ok(());
    }
    while let Some(batch) = columns.next_batch_with(view, &mut load)? {
        cancellation.check()?;
        validate_batch(table, &batch)?;
        if compare_heap {
            let mut row = 0;
            heap.visit_batch(view, batch.row_count(), |_, bytes| {
                cancellation.check()?;
                if !batch.matches_record(row, bytes)? {
                    return Err(Error::Corrupt(
                        "current snapshot differs from authoritative heap".into(),
                    ));
                }
                row += 1;
                Ok(())
            })?;
            if row != batch.row_count() {
                return Err(Error::Corrupt(
                    "current snapshot has more rows than heap".into(),
                ));
            }
        }
    }
    if compare_heap && heap.visit_batch(view, 1, |_, _| Ok(()))? != 0 {
        return Err(Error::Corrupt("current snapshot omits heap rows".into()));
    }
    Ok(())
}
