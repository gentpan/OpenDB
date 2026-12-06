//! Durable secondary indexes. Prefixes use collision-checked hash buckets;
//! integer final columns use native ordered B+Trees, including duplicate chains.
use super::{
    expr::{key, truth},
    schema::{UniqueRule, fields},
    *,
};
use crate::{BTree, Column, PageStore, RecordId, Schema};
use std::{collections::HashSet, ops::Bound};
pub(crate) const INDEX_META: &str = "__opendb_sql_indexes";
pub(crate) const INDEX_FEATURE: u64 = 64;
#[derive(Clone, Debug)]
pub(crate) struct IndexDef {
    pub id: i64,
    pub name: String,
    pub table: String,
    pub columns: Vec<usize>,
    pub predicate: Option<ast::Expr>,
    pub unique: bool,
    pub buckets: crate::Table,
    pub prefixes: crate::Table,
    pub entries: crate::Table,
    pub ordered: bool,
}
fn err(s: &str) -> Error {
    Error::Corrupt(s.into())
}
fn quoted(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
pub(crate) fn ptr(id: Option<RecordId>) -> Value {
    match id {
        None => Value::Blob(vec![]),
        Some(id) => {
            let mut b = vec![];
            b.extend_from_slice(&id.page.to_le_bytes());
            b.extend_from_slice(&id.slot.to_le_bytes());
            b.extend_from_slice(&id.generation.to_le_bytes());
            Value::Blob(b)
        }
    }
}
pub(crate) fn unptr(v: &Value) -> Result<Option<RecordId>> {
    let Value::Blob(b) = v else {
        return Err(err("index pointer type"));
    };
    if b.is_empty() {
        return Ok(None);
    }
    if b.len() != 14 {
        return Err(err("index pointer length"));
    }
    let id = RecordId {
        page: u64::from_le_bytes(b[..8].try_into().unwrap()),
        slot: u16::from_le_bytes(b[8..10].try_into().unwrap()),
        generation: u32::from_le_bytes(b[10..14].try_into().unwrap()),
    };
    if id.page < 2 || id.generation == 0 {
        return Err(err("invalid index pointer"));
    }
    Ok(Some(id))
}
fn hash(bytes: &[u8]) -> i64 {
    bytes.iter().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    }) as i64
}
fn schema(name: &str, cols: &[(&str, DataType)]) -> Schema {
    Schema {
        name: name.into(),
        columns: cols
            .iter()
            .map(|(n, t)| Column {
                name: (*n).into(),
                data_type: *t,
                nullable: false,
            })
            .collect(),
    }
}
const BUCKET_COLS: &[(&str, DataType)] = &[("hash", DataType::Integer), ("head", DataType::Blob)];
const PREFIX_COLS: &[(&str, DataType)] = &[
    ("key", DataType::Blob),
    ("tree", DataType::Integer),
    ("next", DataType::Blob),
];
const ENTRY_COLS: &[(&str, DataType)] = &[
    ("key", DataType::Blob),
    ("target", DataType::Blob),
    ("next", DataType::Blob),
];
fn native_get(db: &mut Database, table: &crate::Table, id: RecordId) -> Result<Vec<Value>> {
    db.get(&table.schema.name, id)?
        .ok_or_else(|| err("index points to missing native row"))
}
fn index_row(view: &mut impl PageStore, table: &crate::Table, id: RecordId) -> Result<Vec<Value>> {
    let bytes = table
        .heap()
        .get(view, id)?
        .ok_or_else(|| err("index points to missing native row"))?;
    crate::decode_table_row(table, &bytes)
}

mod batch_delete;

impl IndexDef {
    pub(crate) fn split(&self, values: &[Value]) -> Result<(Vec<u8>, i64, Vec<u8>)> {
        let selected = self
            .columns
            .iter()
            .map(|i| values[*i].clone())
            .collect::<Vec<_>>();
        let full = key(&selected)?;
        if self.ordered {
            let (last, prefix) = selected.split_last().ok_or_else(|| err("empty index"))?;
            match last {
                Value::Integer(n) => Ok((key(prefix)?, *n, full)),
                Value::Null => Ok((key(&selected)?, 0, full)),
                _ => Err(err("integer index key type")),
            }
        } else {
            Ok((full.clone(), 0, full))
        }
    }
    fn prefix(&self, db: &mut Database, bytes: &[u8]) -> Result<Option<(RecordId, Vec<Value>)>> {
        db.read(|view| self.lookup_prefix(view, bytes))
    }
    pub(crate) fn lookup_prefix(
        &self,
        view: &mut impl PageStore,
        bytes: &[u8],
    ) -> Result<Option<(RecordId, Vec<Value>)>> {
        let pk = self
            .buckets
            .primary_key
            .as_ref()
            .ok_or_else(|| err("index bucket primary key missing"))?;
        let hash = hash(bytes);
        let Some(id) = (BTree { anchor: pk.anchor }).get(view, hash)? else {
            return Ok(None);
        };
        let bucket = crate::indexed_row(view, &self.buckets, pk, hash, id)?;
        let mut head = unptr(&bucket[1])?;
        let mut seen = HashSet::new();
        while let Some(id) = head {
            if !seen.insert(id) {
                return Err(err("index prefix cycle"));
            }
            let row = index_row(view, &self.prefixes, id)?;
            if matches!(&row[0],Value::Blob(k) if k==bytes) {
                return Ok(Some((id, row)));
            }
            head = unptr(&row[2])?;
        }
        Ok(None)
    }
    pub(crate) fn tree(&self, db: &mut Database, prefix: &[u8]) -> Result<Option<IndexTree>> {
        let Some((id, row)) = self.prefix(db, prefix)? else {
            return Ok(None);
        };
        let Value::Integer(root) = row[1] else {
            return Err(err("index tree type"));
        };
        let features = db
            .pending
            .as_ref()
            .map_or(db.info().feature_flags, |p| p.changes.features);
        if root <= 0 && features & 256 == 0 {
            return Err(err("inline index lacks required feature"));
        }
        let single = if root < 0 {
            let rid = inline_id(root)?;
            let entry = native_get(db, &self.entries, rid)?;
            let Value::Blob(full) = &entry[0] else {
                return Err(err("inline key type"));
            };
            let values = crate::decode_record(full)?;
            if values.len() != self.columns.len() {
                return Err(err("inline key width"));
            }
            let last = if self.ordered {
                match values.last() {
                    Some(Value::Integer(n)) => *n,
                    Some(Value::Null) => 0,
                    _ => return Err(err("inline ordered key")),
                }
            } else {
                0
            };
            Some((last, rid))
        } else if root == 1 {
            return Err(err("invalid index root"));
        } else {
            None
        };
        Ok(Some(IndexTree {
            root,
            prefixes: self.prefixes.clone(),
            id,
            row,
            single,
        }))
    }
}
impl Engine<'_> {
    pub(crate) fn indexes(&mut self, table: Option<&str>) -> Result<Vec<IndexDef>> {
        if !self.db.has_sql_indexes() {
            return Ok(vec![]);
        }
        if let Some(cached) = &self.index_cache {
            return Ok(cached
                .iter()
                .filter(|i| table.is_none_or(|t| i.table == t))
                .cloned()
                .collect());
        }
        let mut out = vec![];
        let mut names = HashSet::new();
        for (_, row) in self.mutation_records(INDEX_META)? {
            let [
                Value::Integer(id),
                Value::Text(name),
                Value::Text(sql),
                Value::Text(target),
                Value::Text(bucket),
                Value::Text(prefix),
                Value::Text(entries),
            ] = row.values.as_slice()
            else {
                return Err(err("index metadata shape"));
            };
            if *id < 1 || !names.insert(name.clone()) {
                return Err(err("duplicate/invalid index metadata"));
            }
            let (s, count) =
                opendb_sql::relational_syntax(sql).map_err(|_| err("index definition syntax"))?;
            let ast::Statement::CreateIndex(def) = *s else {
                return Err(err("index definition statement"));
            };
            if count != 0
                || def.name.as_ref().map(object).transpose()?.as_ref() != Some(name)
                || object(&def.table_name)? != *target
            {
                return Err(err("index definition identity"));
            }
            let source = self.db.active_catalog().table(target)?.clone();
            let cols = index_columns(&def, &source.schema)?;
            let buckets = self.db.active_catalog().table(bucket)?.clone();
            let prefixes = self.db.active_catalog().table(prefix)?.clone();
            let entry = self.db.active_catalog().table(entries)?.clone();
            if buckets.schema != schema(bucket, BUCKET_COLS)
                || prefixes.schema != schema(prefix, PREFIX_COLS)
                || entry.schema != schema(entries, ENTRY_COLS)
                || buckets.primary_key.as_ref().map(|p| p.column) != Some(0)
            {
                return Err(err("index physical schema mismatch"));
            }
            self.validate_expr_opt(def.predicate.as_ref(), &source.schema)?;
            out.push(IndexDef {
                id: *id,
                name: name.clone(),
                table: target.clone(),
                ordered: cols
                    .last()
                    .is_some_and(|i| source.schema.columns[*i].data_type == DataType::Integer),
                columns: cols,
                predicate: def.predicate.clone(),
                unique: def.unique,
                buckets,
                prefixes,
                entries: entry,
            });
        }
        self.index_cache = Some(out.clone());
        Ok(out
            .into_iter()
            .filter(|i| table.is_none_or(|t| i.table == t))
            .collect())
    }
    fn validate_expr_opt(&self, e: Option<&ast::Expr>, s: &Schema) -> Result<()> {
        if let Some(e) = e {
            if !super::schema::deterministic(e) {
                return unsupported("index predicate expression");
            }
            self.validate_expr(e, &fields(s), &[])?;
        }
        Ok(())
    }
    pub(super) fn create_index(
        &mut self,
        def: &ast::CreateIndex,
        automatic: bool,
    ) -> Result<StatementResult> {
        if !self.parameters.is_empty() {
            return unsupported("index parameters");
        }
        let name = object(
            def.name
                .as_ref()
                .ok_or_else(|| Error::Invalid("index name required".into()))?,
        )?;
        if !automatic && name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved index name".into()));
        }
        for old in self.indexes(None)? {
            if old.name == name {
                if def.if_not_exists {
                    return Ok(StatementResult::default());
                }
                return Err(Error::Invalid("index already exists".into()));
            }
        }
        let target = object(&def.table_name)?;
        if target.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved index target".into()));
        }
        let source = self.db.active_catalog().table(&target)?.clone();
        let columns = index_columns(def, &source.schema)?;
        self.validate_expr_opt(def.predicate.as_ref(), &source.schema)?;
        self.manage_native_table(&target)?;
        if !self.db.has_sql_indexes() {
            self.db.raw_create_table_with_primary_key(
                schema(
                    INDEX_META,
                    &[
                        ("id", DataType::Integer),
                        ("name", DataType::Text),
                        ("definition", DataType::Text),
                        ("table_name", DataType::Text),
                        ("buckets", DataType::Text),
                        ("prefixes", DataType::Text),
                        ("entries", DataType::Text),
                    ],
                ),
                "id",
            )?;
            self.db.mutate(|view, _| {
                view.changes.features |= INDEX_FEATURE;
                Ok(())
            })?;
        }
        let id = self
            .indexes(None)?
            .iter()
            .map(|i| i.id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("index identifiers exhausted".into()))?;
        let nonce = self.db.tables().map(|t| t.id).max().unwrap_or(0) + 1;
        let bn = format!("__opendb_ix_{nonce}_b");
        let pn = format!("__opendb_ix_{nonce}_p");
        let en = format!("__opendb_ix_{nonce}_e");
        let buckets = self
            .db
            .raw_create_table_with_primary_key(schema(&bn, BUCKET_COLS), "hash")?;
        let prefixes = self.db.raw_create_table(schema(&pn, PREFIX_COLS))?;
        let entries = self.db.raw_create_table(schema(&en, ENTRY_COLS))?;
        let index = IndexDef {
            id,
            name: name.clone(),
            table: target.clone(),
            ordered: columns
                .last()
                .is_some_and(|i| source.schema.columns[*i].data_type == DataType::Integer),
            columns,
            predicate: def.predicate.clone(),
            unique: def.unique,
            buckets,
            prefixes,
            entries,
        };
        if index.unique || source.analytics.is_none() {
            let mut cursor = source.heap().cursor();
            loop {
                self.budget.step()?;
                let batch = self.db.read(|v| cursor.next_batch(v, 128))?;
                if batch.is_empty() {
                    break;
                }
                for (rid, bytes) in batch {
                    let values = crate::decode_table_row(&source, &bytes)?;
                    self.index_insert(&index, rid, &values)?;
                }
            }
            if index.unique && source.analytics.is_some() {
                let manifest = self.db.load_analytics_manifest(&source)?;
                for leaf in &manifest.leaves {
                    for seg in &leaf.segments {
                        if seg.live_rows == 0 {
                            continue;
                        }
                        let (batch, bitmap) = self.db.read(|view| {
                            let batch = seg.segment.load(view)?;
                            let bitmap = if seg.del_page != 0 {
                                Some(opendb_column::DeletionBitmap::decode(
                                    &view.read_page(seg.del_page)?,
                                    source.id,
                                    seg.segment_id,
                                )?)
                            } else {
                                None
                            };
                            Ok((batch, bitmap))
                        })?;
                        for row_idx in 0..batch.row_count() {
                            if bitmap.as_ref().is_some_and(|b| b.is_deleted(row_idx)) {
                                continue;
                            }
                            self.budget.step()?;
                            let values = batch.row(row_idx)?;
                            self.index_insert(
                                &index,
                                crate::analytics::cold_record_id(seg.segment_id, row_idx),
                                &values,
                            )?;
                        }
                    }
                }
            }
        }
        self.index_cache = None;
        self.db.raw_insert(
            INDEX_META,
            &[
                Value::Integer(id),
                Value::Text(name),
                Value::Text(ast::Statement::CreateIndex(def.clone()).to_string()),
                Value::Text(target),
                Value::Text(bn),
                Value::Text(pn),
                Value::Text(en),
            ],
        )?;
        self.tables.clear();
        Ok(StatementResult::default())
    }
    pub(super) fn auto_indexes(&mut self, r: &super::schema::Rules) -> Result<()> {
        for (n, u) in r.unique.iter().enumerate() {
            if r.primary == u.columns
                && r.primary.len() == 1
                && r.schema.columns[r.primary[0]].data_type == DataType::Integer
            {
                continue;
            }
            let name = format!("__opendb_auto_{}_{}", r.schema.name, n);
            let cols = u
                .columns
                .iter()
                .map(|i| quoted(&r.schema.columns[*i].name))
                .collect::<Vec<_>>()
                .join(",");
            let (s, _) = opendb_sql::relational_syntax(&format!(
                "CREATE UNIQUE INDEX {} ON {}({cols})",
                quoted(&name),
                quoted(&r.schema.name)
            ))?;
            let ast::Statement::CreateIndex(def) = *s else {
                unreachable!()
            };
            self.create_index(&def, true)?;
        }
        Ok(())
    }
    fn index_applies(&mut self, index: &IndexDef, values: &[Value]) -> Result<bool> {
        match &index.predicate {
            None => Ok(true),
            Some(p) => {
                let s = self.db.active_catalog().table(&index.table)?.schema.clone();
                Ok(truth(
                    &self.eval(p, &Eval::new(fields(&s), self.budget.row(values.to_vec())?))?,
                )? == Some(true))
            }
        }
    }
    pub(super) fn index_lookup(
        &mut self,
        index: &IndexDef,
        values: &[Value],
    ) -> Result<Vec<RecordId>> {
        if !self.index_applies(index, values)? {
            return Ok(vec![]);
        }
        let (prefix, last, full) = index.split(values)?;
        let Some(tree) = index.tree(self.db, &prefix)? else {
            return Ok(vec![]);
        };
        let mut head = tree.get(self.db, last)?;
        let mut seen = HashSet::new();
        let mut out = vec![];
        while let Some(id) = head {
            self.budget.step()?;
            if !seen.insert(id) {
                return Err(err("index entry cycle"));
            }
            let row = native_get(self.db, &index.entries, id)?;
            if !matches!(&row[0],Value::Blob(k) if k==&full) {
                return Err(err("index entry key mismatch"));
            }
            let target = unptr(&row[1])?.ok_or_else(|| err("index target missing"))?;
            let current = self
                .db
                .get(&index.table, target)?
                .ok_or_else(|| err("index target deleted"))?;
            if index.split(&current)?.2 != full || !self.index_applies(index, &current)? {
                return Err(err("index target differs from indexed key"));
            }
            out.push(target);
            head = unptr(&row[2])?;
        }
        Ok(out)
    }
    fn index_insert(&mut self, index: &IndexDef, target: RecordId, values: &[Value]) -> Result<()> {
        if !self.index_applies(index, values)? {
            return Ok(());
        }
        let (prefix, last, full) = index.split(values)?;
        let tree = if let Some(tree) = index.tree(self.db, &prefix)? {
            tree
        } else {
            let old = self
                .db
                .get_by_key(&index.buckets.schema.name, hash(&prefix))?;
            let head = old
                .as_ref()
                .map(|r| r[1].clone())
                .unwrap_or_else(|| ptr(None));
            self.db.mutate(|view, _| {
                view.changes.features |= 256;
                Ok(())
            })?;
            let rid = self.db.raw_insert(
                &index.prefixes.schema.name,
                &[Value::Blob(prefix.clone()), Value::Integer(0), head],
            )?;
            if old.is_some() {
                let bucket = self
                    .find_key(
                        &index.buckets.schema.name,
                        &[0],
                        &[Value::Integer(hash(&prefix))],
                        None,
                        None,
                    )?
                    .ok_or_else(|| err("missing index bucket"))?
                    .0;
                self.db.raw_update(
                    &index.buckets.schema.name,
                    bucket,
                    &[Value::Integer(hash(&prefix)), ptr(Some(rid))],
                )?;
            } else {
                self.db.raw_insert(
                    &index.buckets.schema.name,
                    &[Value::Integer(hash(&prefix)), ptr(Some(rid))],
                )?;
            }
            index
                .tree(self.db, &prefix)?
                .ok_or_else(|| err("created index prefix missing"))?
        };
        let head = tree.get(self.db, last)?;
        if index.unique
            && !index.columns.iter().any(|i| values[*i] == Value::Null)
            && head.is_some()
        {
            return Err(Error::Invalid("unique index constraint failed".into()));
        }
        let rid = self.db.raw_insert(
            &index.entries.schema.name,
            &[Value::Blob(full), ptr(Some(target)), ptr(head)],
        )?;
        tree.replace(self.db, last, Some(rid))?;
        Ok(())
    }
    pub(crate) fn index_remove(
        &mut self,
        index: &IndexDef,
        target: RecordId,
        values: &[Value],
    ) -> Result<()> {
        if !self.index_applies(index, values)? {
            return Ok(());
        }
        let (prefix, last, full) = index.split(values)?;
        let tree = index
            .tree(self.db, &prefix)?
            .ok_or_else(|| err("missing index prefix"))?;
        let mut current = tree.get(self.db, last)?;
        let mut previous = None;
        let mut seen = HashSet::new();
        while let Some(id) = current {
            self.budget.step()?;
            if !seen.insert(id) {
                return Err(err("index removal cycle"));
            }
            let row = native_get(self.db, &index.entries, id)?;
            if !matches!(&row[0],Value::Blob(k) if k==&full) {
                return Err(err("index removal key mismatch"));
            }
            if unptr(&row[1])? == Some(target) {
                let next = unptr(&row[2])?;
                if let Some(prior) = previous {
                    let mut row = native_get(self.db, &index.entries, prior)?;
                    row[2] = ptr(next);
                    self.db
                        .raw_update(&index.entries.schema.name, prior, &row)?;
                } else {
                    tree.replace(self.db, last, next)?;
                }
                self.db.raw_delete(&index.entries.schema.name, id)?;
                return Ok(());
            }
            previous = Some(id);
            current = unptr(&row[2])?;
        }
        Err(err("index entry missing for live row"))
    }
    pub(super) fn indexes_insert(
        &mut self,
        name: &str,
        id: RecordId,
        values: &[Value],
    ) -> Result<()> {
        let has_analytics = self.db.active_catalog().table(name)?.analytics.is_some();
        for index in self.indexes(Some(name))? {
            if has_analytics && !index.unique {
                continue;
            }
            self.index_insert(&index, id, values)?;
        }
        Ok(())
    }
    pub(super) fn indexes_remove(
        &mut self,
        name: &str,
        id: RecordId,
        values: &[Value],
    ) -> Result<()> {
        let has_analytics = self.db.active_catalog().table(name)?.analytics.is_some();
        for index in self.indexes(Some(name))? {
            if has_analytics && !index.unique {
                continue;
            }
            self.index_remove(&index, id, values)?;
        }
        Ok(())
    }
    pub(super) fn index_rules(&mut self, name: &str, unique: &mut Vec<UniqueRule>) -> Result<()> {
        for index in self.indexes(Some(name))? {
            if !index.unique {
                continue;
            }
            if let Some(u) = unique
                .iter_mut()
                .find(|u| u.columns == index.columns && u.predicate == index.predicate)
            {
                u.index_id = Some(index.id);
            } else {
                unique.push(UniqueRule {
                    columns: index.columns,
                    predicate: index.predicate,
                    index_id: Some(index.id),
                });
            }
        }
        Ok(())
    }
    pub(super) fn rebuild_indexes(&mut self, name: &str) -> Result<()> {
        let indices = self.indexes(Some(name))?;
        for index in indices {
            // Retain allocated native pages but replace current roots atomically. Old
            // native tables remain structurally valid, just as retired column segments do.
            let rows = self.mutation_records(INDEX_META)?;
            let (meta_id, mut row) = rows
                .into_iter()
                .find(|(_, r)| r.values[0] == Value::Integer(index.id))
                .map(|(id, r)| (id, r.values.clone()))
                .ok_or_else(|| err("index catalog entry"))?;
            let nonce = self.db.tables().map(|t| t.id).max().unwrap_or(0) + 1;
            let bn = format!("__opendb_ix_{nonce}_b");
            let pn = format!("__opendb_ix_{nonce}_p");
            let en = format!("__opendb_ix_{nonce}_e");
            let mut fresh = index.clone();
            fresh.buckets = self
                .db
                .raw_create_table_with_primary_key(schema(&bn, BUCKET_COLS), "hash")?;
            fresh.prefixes = self.db.raw_create_table(schema(&pn, PREFIX_COLS))?;
            fresh.entries = self.db.raw_create_table(schema(&en, ENTRY_COLS))?;
            let source = self.db.active_catalog().table(name)?.clone();
            if index.unique || source.analytics.is_none() {
                let mut cursor = source.heap().cursor();
                loop {
                    let batch = self.db.read(|v| cursor.next_batch(v, 128))?;
                    if batch.is_empty() {
                        break;
                    }
                    for (id, bytes) in batch {
                        self.budget.step()?;
                        self.index_insert(&fresh, id, &crate::decode_table_row(&source, &bytes)?)?;
                    }
                }
            }
            row[4] = Value::Text(bn);
            row[5] = Value::Text(pn);
            row[6] = Value::Text(en);
            self.db.sql_update_row(INDEX_META, meta_id, &row)?;
            self.db.drop_table_storage(&index.buckets.schema.name)?;
            self.db.drop_table_storage(&index.prefixes.schema.name)?;
            self.db.drop_table_storage(&index.entries.schema.name)?;
            self.index_cache = None;
        }
        Ok(())
    }
    pub(super) fn drop_index(&mut self, name: &str, if_exists: bool) -> Result<()> {
        if name.starts_with("__opendb_") {
            return Err(Error::Invalid(
                "cannot drop constraint or reserved index".into(),
            ));
        }
        self.drop_index_internal(name, if_exists)
    }
    pub(super) fn drop_index_internal(&mut self, name: &str, if_exists: bool) -> Result<()> {
        if !self.db.has_sql_indexes() {
            if if_exists {
                return Ok(());
            }
            return Err(Error::Invalid(format!("unknown index {name}")));
        }
        let rows = self.mutation_records(INDEX_META)?;
        let Some((meta_id, row)) = rows
            .into_iter()
            .find(|(_, r)| matches!(&r.values[1], Value::Text(n) if n == name))
        else {
            if if_exists {
                return Ok(());
            }
            return Err(Error::Invalid(format!("unknown index {name}")));
        };
        let [
            _,
            _,
            _,
            _,
            Value::Text(bn),
            Value::Text(pn),
            Value::Text(en),
        ] = row.values.as_slice()
        else {
            return Err(err("index metadata shape"));
        };
        let (bn, pn, en) = (bn.clone(), pn.clone(), en.clone());
        self.db.raw_delete(INDEX_META, meta_id)?;
        self.index_cache = None;
        self.db.fast_insert_cache.clear();
        self.db.drop_table_storage(&bn)?;
        self.db.drop_table_storage(&pn)?;
        self.db.drop_table_storage(&en)?;
        Ok(())
    }
    pub(super) fn rename_table_in_indexes(
        &mut self,
        old_table: &str,
        new_table: &str,
    ) -> Result<()> {
        if !self.db.has_sql_indexes() {
            return Ok(());
        }
        for (meta_id, row) in self.mutation_records(INDEX_META)? {
            let mut vals = row.values.clone();
            let [
                Value::Integer(_),
                Value::Text(_),
                Value::Text(sql),
                Value::Text(target),
                ..,
            ] = vals.as_slice()
            else {
                return Err(err("index metadata shape"));
            };
            if target != old_table {
                continue;
            }
            let (s, _) =
                opendb_sql::relational_syntax(sql).map_err(|_| err("index definition syntax"))?;
            let ast::Statement::CreateIndex(mut def) = *s else {
                return Err(err("index definition statement"));
            };
            def.table_name = ast::ObjectName::from(vec![ast::Ident::with_quote('"', new_table)]);
            vals[2] = Value::Text(ast::Statement::CreateIndex(def).to_string());
            vals[3] = Value::Text(new_table.to_string());
            self.db.sql_update_row(INDEX_META, meta_id, &vals)?;
        }
        self.index_cache = None;
        Ok(())
    }
    pub(super) fn rename_column_in_indexes(
        &mut self,
        table: &str,
        old_col: &str,
        new_col: &str,
    ) -> Result<()> {
        if !self.db.has_sql_indexes() {
            return Ok(());
        }
        for (meta_id, row) in self.mutation_records(INDEX_META)? {
            let mut vals = row.values.clone();
            let [
                Value::Integer(_),
                Value::Text(_),
                Value::Text(sql),
                Value::Text(target),
                ..,
            ] = vals.as_slice()
            else {
                return Err(err("index metadata shape"));
            };
            if target != table {
                continue;
            }
            let (s, _) =
                opendb_sql::relational_syntax(sql).map_err(|_| err("index definition syntax"))?;
            let ast::Statement::CreateIndex(mut def) = *s else {
                return Err(err("index definition statement"));
            };
            let mut changed = false;
            for ic in &mut def.columns {
                if let ast::Expr::Identifier(id) = &mut ic.column.expr
                    && ident(id) == old_col
                {
                    *id = ast::Ident::with_quote('"', new_col);
                    changed = true;
                }
            }
            if let Some(pred) = &mut def.predicate {
                super::schema::rename_ident_in_expr(pred, old_col, new_col);
                changed = true;
            }
            if changed {
                vals[2] = Value::Text(ast::Statement::CreateIndex(def).to_string());
                self.db.sql_update_row(INDEX_META, meta_id, &vals)?;
            }
        }
        self.index_cache = None;
        Ok(())
    }
}
fn index_columns(def: &ast::CreateIndex, schema: &Schema) -> Result<Vec<usize>> {
    if def.using.is_some()
        || def.concurrently
        || def.r#async
        || !def.include.is_empty()
        || def.nulls_distinct.is_some()
        || !def.with.is_empty()
        || !def.index_options.is_empty()
        || !def.alter_options.is_empty()
    {
        return Err(Error::Unsupported("index modifier".into()));
    }
    let mut cols = vec![];
    for c in &def.columns {
        if c.operator_class.is_some()
            || c.column.with_fill.is_some()
            || c.column.options.nulls_first.is_some()
            || matches!(c.column.options.sort, Some(ast::OrderBySort::Using(_)))
        {
            return Err(Error::Unsupported("index column modifier".into()));
        }
        let ast::Expr::Identifier(id) = &c.column.expr else {
            return Err(Error::Unsupported("index expression".into()));
        };
        let name = ident(id);
        let i = schema
            .columns
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| Error::Invalid("unknown index column".into()))?;
        if cols.contains(&i) {
            return Err(Error::Invalid("duplicate index column".into()));
        }
        cols.push(i);
    }
    if cols.is_empty() {
        return Err(Error::Invalid("empty index".into()));
    }
    Ok(cols)
}
impl Database {
    pub(crate) fn has_sql_indexes(&self) -> bool {
        self.active_catalog()
            .tables()
            .any(|t| t.schema.name == INDEX_META)
    }
}

pub(crate) fn canonical_key(v: &[Value]) -> Result<Vec<u8>> {
    key(v)
}

impl Database {
    pub(crate) fn secondary_plan(
        &mut self,
        plan: &mut crate::BoundQuery,
        sample_heap: bool,
    ) -> Result<()> {
        // Binding already chose an explicit usable analytical snapshot for a
        // broad scan. Without selectivity statistics a secondary index must not
        // replace that vector path with per-row heap/index validation. Exact
        // and narrow primary accesses still precede snapshots during binding.
        if !self.has_sql_indexes()
            || matches!(
                plan.access_path,
                crate::AccessPath::PrimaryKeyLookup(_)
                    | crate::AccessPath::Empty
                    | crate::AccessPath::ColumnSnapshot { .. }
                    | crate::AccessPath::Analytics { .. }
            )
            || opendb_planner::narrow_primary_key_range(&plan.access_path)
        {
            return Ok(());
        }
        let bounds = crate::secondary::Bounds::from(plan.predicate.as_ref());
        let has_analytics = plan.table.analytics.is_some();
        let mut engine = Engine::new(self, &[], QueryOptions::default(), CancellationToken::new());
        let mut best = None;
        for index in engine.indexes(Some(&plan.table.schema.name))? {
            if has_analytics && !index.unique {
                continue;
            }
            let mut partial = None;
            if let Some(expr) = &index.predicate {
                let sql = format!("SELECT * FROM {} WHERE {expr}", quoted(&index.table));
                let Ok(opendb_sql::Command::Query(query)) = opendb_sql::parse(&sql, &[]) else {
                    continue;
                };
                let Ok(bound) = opendb_planner::bind(&plan.table, &query, &[]) else {
                    continue;
                };
                let Some(p) = bound.predicate else {
                    continue;
                };
                if !bounds.implies(&p) {
                    continue;
                }
                partial = Some(p);
            }
            let prefix_columns = if index.ordered {
                &index.columns[..index.columns.len() - 1]
            } else {
                &index.columns[..]
            };
            let mut values = vec![];
            let mut complete = true;
            for i in prefix_columns {
                if let Some(v) = bounds.equal.get(i) {
                    if *v == Value::Null {
                        complete = false;
                        break;
                    }
                    values.push(v.clone());
                } else {
                    complete = false;
                    break;
                }
            }
            if !complete {
                continue;
            }
            let (lower, upper) = if index.ordered {
                let i = *index.columns.last().unwrap();
                if (prefix_columns.is_empty() || plan.table.schema.columns[i].nullable)
                    && !bounds.lower.contains_key(&i)
                    && !bounds.upper.contains_key(&i)
                    && !bounds.equal.contains_key(&i)
                {
                    continue;
                }
                (
                    bounds.lower.get(&i).copied().unwrap_or(Bound::Unbounded),
                    bounds.upper.get(&i).copied().unwrap_or(Bound::Unbounded),
                )
            } else {
                (Bound::Included(0), Bound::Included(0))
            };
            let prefix = key(&values)?;
            let Some(tree) = index.tree(engine.db, &prefix)? else {
                plan.access_path = crate::AccessPath::Empty;
                plan.secondary = None;
                return Ok(());
            };
            let access = opendb_planner::SecondaryAccess {
                name: index.name.clone(),
                prefixes: index.prefixes.clone(),
                entries: index.entries.clone(),
                tree: tree.root as u64,
                single_key: tree.single.map(|p| p.0),
                prefix,
                columns: index.columns.clone(),
                ordered: index.ordered,
                lower,
                upper,
                partial,
            };
            if best
                .as_ref()
                .is_none_or(|old: &opendb_planner::SecondaryAccess| {
                    old.columns.len() < access.columns.len()
                })
            {
                best = Some(access);
            }
        }
        if let Some(access) = best {
            // A popular equality prefix and a broad time range can cover most
            // of a large heap. Such an index scan decodes both an index entry
            // and its heap row for every result. Use a bounded physical-prefix
            // sample as a cost hint; it never changes the complete predicate.
            // Small tables and bounded row lookups retain their index path.
            let bounded_rows = matches!(plan.projection, opendb_planner::Projection::Rows(_))
                && plan
                    .limit
                    .is_some_and(|n| n.saturating_add(plan.offset) <= 1024);
            if sample_heap
                && !bounded_rows
                && broad_secondary_sample(engine.db, &plan.table, &access)?
            {
                plan.access_path = crate::AccessPath::HeapScan;
                plan.secondary = None;
                return Ok(());
            }
            plan.access_path = crate::AccessPath::SecondaryIndex(access.name.clone());
            plan.secondary = Some(access);
        }
        Ok(())
    }
    pub(crate) fn validate_sql_indexes(
        &mut self,
        cancellation: &CancellationToken,
        deep: bool,
    ) -> Result<()> {
        let present = self.has_sql_indexes();
        let features = self
            .pending
            .as_ref()
            .map_or(self.info().feature_flags, |p| p.changes.features);
        if (features & INDEX_FEATURE != 0) != present
            || (features & 256 != 0 && !present)
            || (present && !self.has_sql_schema())
        {
            return Err(err("index feature/catalog mismatch"));
        }
        if !present {
            return Ok(());
        }
        self.validate_sql_indexes_with_options(
            cancellation,
            deep,
            QueryOptions {
                memory_budget: 1024 * 1024 * 1024,
                max_buffered_rows: 8_000_000,
            },
        )
    }
    fn validate_sql_indexes_with_options(
        &mut self,
        cancellation: &CancellationToken,
        deep: bool,
        options: QueryOptions,
    ) -> Result<()> {
        let mut engine = Engine::new(self, &[], options, cancellation.clone());
        let definitions = engine.indexes(None)?;
        let mut physical = HashSet::new();
        for index in definitions {
            for table in [&index.buckets, &index.prefixes, &index.entries] {
                if !table.schema.name.starts_with("__opendb_ix_") || !physical.insert(table.id) {
                    return Err(err("index physical ownership overlap"));
                }
            }
            if !deep {
                continue;
            }
            let mut prefix_count = 0u64;
            let mut entry_count = 0u64;
            // Bucket directories can contain millions of distinct prefixes.
            // Validate one bounded heap batch, never a complete relation.
            let mut bucket_cursor = index.buckets.heap().cursor();
            loop {
                engine.budget.step()?;
                let buckets = engine.db.read(|v| bucket_cursor.next_batch(v, 128))?;
                if buckets.is_empty() {
                    break;
                }
                for (_, encoded) in buckets {
                    let bucket = crate::decode_table_row(&index.buckets, &encoded)?;
                    let Value::Integer(bucket_hash) = bucket[0] else {
                        return Err(err("index bucket hash"));
                    };
                    let mut current = unptr(&bucket[1])?;
                    let mut seen_prefix = HashSet::new();
                    let mut prefix_keys = HashSet::new();
                    let mut charges = vec![];
                    while let Some(id) = current {
                        engine.budget.step()?;
                        if !seen_prefix.insert(id) {
                            return Err(err("index prefix cycle"));
                        }
                        prefix_count += 1;
                        let prefix = native_get(engine.db, &index.prefixes, id)?;
                        let Value::Blob(bytes) = &prefix[0] else {
                            return Err(err("index prefix value"));
                        };
                        if hash(bytes) != bucket_hash || !prefix_keys.insert(bytes.clone()) {
                            return Err(err("index prefix hash/uniqueness mismatch"));
                        }
                        charges.push(engine.budget.charge(bytes.len().saturating_add(96))?);
                        let tree = index
                            .tree(engine.db, bytes)?
                            .ok_or_else(|| err("missing checked prefix"))?;
                        tree.check(engine.db)?;
                        let mut range = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
                        loop {
                            let heads = engine.db.read(|v| range.next_batch(v, 128))?;
                            if heads.is_empty() {
                                break;
                            }
                            for (last, head) in heads {
                                let mut next = Some(head);
                                let mut seen = HashSet::new();
                                let mut targets = HashSet::new();
                                let mut target_charges = vec![];
                                let mut unique_count = 0;
                                while let Some(node) = next {
                                    engine.budget.step()?;
                                    if !seen.insert(node) {
                                        return Err(err("index entry cycle"));
                                    }
                                    entry_count += 1;
                                    let entry = native_get(engine.db, &index.entries, node)?;
                                    let target = unptr(&entry[1])?
                                        .ok_or_else(|| err("empty index target"))?;
                                    let values = engine
                                        .db
                                        .get(&index.table, target)?
                                        .ok_or_else(|| err("index target not live"))?;
                                    if !targets.insert(target) {
                                        return Err(err("duplicate target in index bucket"));
                                    }
                                    target_charges.push(engine.budget.charge(96)?);
                                    let (actual, actual_last, full) = index.split(&values)?;
                                    if actual != *bytes
                                        || actual_last != last
                                        || !matches!(&entry[0],Value::Blob(k) if k==&full)
                                        || !engine.index_applies(&index, &values)?
                                    {
                                        return Err(err("index entry inconsistent with source"));
                                    }
                                    if index.unique
                                        && !index.columns.iter().any(|i| values[*i] == Value::Null)
                                    {
                                        unique_count += 1;
                                        if unique_count > 1 {
                                            return Err(err("duplicate unique index key"));
                                        }
                                    }
                                    next = unptr(&entry[2])?;
                                }
                            }
                        }
                        current = unptr(&prefix[2])?;
                    }
                }
            }
            let native_count = |db: &mut Database, name: &str| -> Result<u64> {
                let mut q = crate::Query::new(name);
                q.select = vec![crate::SelectItem::aggregate(
                    crate::AggregateExpr::CountStar,
                    "n",
                )];
                let r = db.query(&q, &[], QueryOptions::default())?;
                match r.rows[0][0] {
                    Value::Integer(n) if n >= 0 => Ok(n as u64),
                    _ => Err(err("index count")),
                }
            };
            if native_count(engine.db, &index.prefixes.schema.name)? != prefix_count
                || native_count(engine.db, &index.entries.schema.name)? != entry_count
            {
                return Err(err("unreachable physical index records"));
            }
            let source = engine.db.active_catalog().table(&index.table)?.clone();
            let mut expected = 0u64;
            if index.unique || source.analytics.is_none() {
                let mut cursor = source.heap().cursor();
                loop {
                    let rows = engine.db.read(|v| cursor.next_batch(v, 128))?;
                    if rows.is_empty() {
                        break;
                    }
                    for (id, bytes) in rows {
                        engine.budget.step()?;
                        let values = crate::decode_table_row(&source, &bytes)?;
                        if !engine.index_applies(&index, &values)? {
                            continue;
                        }
                        expected += 1;
                        let _ = id;
                    }
                }
            }
            if index.unique
                && let Some(analytics) = &source.analytics
            {
                if index.predicate.is_none() {
                    expected += analytics.cold_live_rows;
                } else {
                    let manifest = engine.db.load_analytics_manifest(&source)?;
                    for leaf in &manifest.leaves {
                        for seg in &leaf.segments {
                            let (batch, bitmap) = engine.db.read(|view| {
                                let batch = seg.segment.load(view)?;
                                let bitmap = if seg.del_page != 0 {
                                    Some(opendb_column::DeletionBitmap::decode(
                                        &view.read_page(seg.del_page)?,
                                        source.id,
                                        seg.segment_id,
                                    )?)
                                } else {
                                    None
                                };
                                Ok((batch, bitmap))
                            })?;
                            for row_idx in 0..batch.row_count() {
                                if bitmap.as_ref().is_some_and(|b| b.is_deleted(row_idx)) {
                                    continue;
                                }
                                engine.budget.step()?;
                                let values = batch.row(row_idx)?;
                                if engine.index_applies(&index, &values)? {
                                    expected += 1;
                                }
                            }
                        }
                    }
                }
            }
            if expected != entry_count {
                return Err(err("index/source row count mismatch"));
            }
        }
        Ok(())
    }
}

fn broad_secondary_sample(
    db: &mut Database,
    table: &crate::Table,
    access: &opendb_planner::SecondaryAccess,
) -> Result<bool> {
    let mut cursor = table.heap().cursor();
    let mut count = 0usize;
    let mut matches = 0usize;
    let mut bytes_read = 0usize;
    db.read(|view| {
        while count < 1024 && bytes_read < 2 * 1024 * 1024 {
            let n = cursor.visit_batch(view, 64, |_, encoded| {
                count += 1;
                bytes_read = bytes_read.saturating_add(encoded.len());
                let values = crate::decode_table_row(table, encoded)?;
                let width = access.columns.len() - usize::from(access.ordered);
                let prefix = access.columns[..width]
                    .iter()
                    .map(|i| values[*i].clone())
                    .collect::<Vec<_>>();
                if key(&prefix)? != access.prefix {
                    return Ok(());
                }
                if access.ordered {
                    let Value::Integer(last) = values[*access.columns.last().unwrap()] else {
                        return Ok(());
                    };
                    let lower = match access.lower {
                        Bound::Unbounded => true,
                        Bound::Included(n) => last >= n,
                        Bound::Excluded(n) => last > n,
                    };
                    let upper = match access.upper {
                        Bound::Unbounded => true,
                        Bound::Included(n) => last <= n,
                        Bound::Excluded(n) => last < n,
                    };
                    if !lower || !upper {
                        return Ok(());
                    }
                }
                if opendb_executor::matches_row(&values, access.partial.as_ref())? {
                    matches += 1;
                }
                Ok(())
            })?;
            if n == 0 {
                break;
            }
        }
        Ok(())
    })?;
    Ok(count >= 1024 && matches * 4 >= count)
}

impl Engine<'_> {
    pub(super) fn prefix_key(
        &mut self,
        index: &IndexDef,
        values: &[Value],
        exclude: Option<RecordId>,
    ) -> Result<Option<(RecordId, Row)>> {
        let prefix = key(values)?;
        let Some(tree) = index.tree(self.db, &prefix)? else {
            return Ok(None);
        };
        let mut cursor = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
        while let Some((_, head)) = self.db.read(|v| cursor.next_batch(v, 1))?.pop() {
            let mut head = Some(head);
            let mut seen = HashSet::new();
            while let Some(id) = head {
                self.budget.step()?;
                if !seen.insert(id) {
                    return Err(err("index entry cycle"));
                }
                let entry = native_get(self.db, &index.entries, id)?;
                let target = unptr(&entry[1])?.ok_or_else(|| err("missing index target"))?;
                let current = self
                    .db
                    .get(&index.table, target)?
                    .ok_or_else(|| err("missing index row"))?;
                if index.split(&current)?.0 != prefix {
                    return Err(err("index prefix mismatch"));
                }
                if Some(target) != exclude {
                    return Ok(Some((target, self.budget.row(current)?)));
                }
                head = unptr(&entry[2])?;
            }
        }
        Ok(None)
    }
}

// A singleton prefix stores its entry ID directly. Promotion allocates the
// existing ordered BTree only when a second distinct integer key is present.
fn pack_inline(id: RecordId) -> Option<i64> {
    if id.page > u32::MAX as u64 || id.slot > 255 || id.generation == 0 || id.generation > 0x7fffff
    {
        return None;
    }
    Some(((1u64 << 63) | (id.page << 31) | ((id.slot as u64) << 23) | id.generation as u64) as i64)
}
pub(crate) fn inline_id(root: i64) -> Result<RecordId> {
    if root >= 0 {
        return Err(err("expected inline index reference"));
    };
    let bits = root as u64;
    let id = RecordId {
        page: (bits >> 31) & 0xffff_ffff,
        slot: ((bits >> 23) & 255) as u16,
        generation: (bits & 0x7fffff) as u32,
    };
    if id.page < 2 || id.generation == 0 {
        return Err(err("invalid inline index reference"));
    }
    Ok(id)
}
pub(crate) struct IndexTree {
    root: i64,
    prefixes: crate::Table,
    id: RecordId,
    row: Vec<Value>,
    single: Option<(i64, RecordId)>,
}
impl IndexTree {
    fn get(&self, db: &mut Database, key: i64) -> Result<Option<RecordId>> {
        if self.root >= 2 {
            db.read(|v| {
                (BTree {
                    anchor: self.root as u64,
                })
                .get(v, key)
            })
        } else {
            Ok(self.single.filter(|p| p.0 == key).map(|p| p.1))
        }
    }
    fn replace(&self, db: &mut Database, key: i64, value: Option<RecordId>) -> Result<()> {
        if self.root >= 2 {
            return db.mutate(|v, _| {
                let tree = BTree {
                    anchor: self.root as u64,
                };
                if tree.get(v, key)?.is_some() {
                    tree.delete(v, key)?;
                }
                if let Some(id) = value {
                    tree.insert(v, key, id)?;
                }
                Ok(())
            });
        }
        let mut row = self.row.clone();
        if value.is_none() {
            if self.single.is_none_or(|p| p.0 != key) {
                return Ok(());
            };
            row[1] = Value::Integer(0);
        } else if let Some(packed) = value.and_then(pack_inline)
            && self.single.is_none_or(|p| p.0 == key)
        {
            row[1] = Value::Integer(packed);
        } else {
            let tree = db.mutate(|v, _| {
                let tree = BTree::create(v)?;
                if let Some((old, id)) = self.single
                    && old != key
                {
                    tree.insert(v, old, id)?;
                }
                if let Some(id) = value {
                    tree.insert(v, key, id)?;
                }
                Ok(tree)
            })?;
            row[1] = Value::Integer(tree.anchor as i64);
        }
        db.mutate(|v, _| {
            v.changes.features |= 256;
            Ok(())
        })?;
        db.raw_update(&self.prefixes.schema.name, self.id, &row)
    }
    fn check(&self, db: &mut Database) -> Result<()> {
        if self.root >= 2 {
            db.read(|v| {
                (BTree {
                    anchor: self.root as u64,
                })
                .check(v)
            })
            .map(|_| ())
        } else {
            let features = db
                .pending
                .as_ref()
                .map_or(db.info().feature_flags, |p| p.changes.features);
            if features & 256 == 0 {
                return Err(err("inline index lacks required feature"));
            };
            Ok(())
        }
    }
    fn range_cursor(&self, lower: Bound<i64>, upper: Bound<i64>) -> IndexRange {
        IndexRange::new(self.root, self.single.map(|p| p.0), lower, upper)
    }
}
pub(crate) enum IndexRange {
    Tree(opendb_index::RangeCursor),
    Single(Option<(i64, RecordId)>),
}
impl IndexRange {
    pub(crate) fn new(root: i64, key: Option<i64>, lower: Bound<i64>, upper: Bound<i64>) -> Self {
        if root >= 2 {
            return Self::Tree(
                BTree {
                    anchor: root as u64,
                }
                .range_cursor(lower, upper),
            );
        }
        let value = key.and_then(|key| {
            let inside = match lower {
                Bound::Included(n) => key >= n,
                Bound::Excluded(n) => key > n,
                Bound::Unbounded => true,
            } && match upper {
                Bound::Included(n) => key <= n,
                Bound::Excluded(n) => key < n,
                Bound::Unbounded => true,
            };
            if inside {
                inline_id(root).ok().map(|id| (key, id))
            } else {
                None
            }
        });
        Self::Single(value)
    }
    pub(crate) fn next_batch(
        &mut self,
        view: &mut crate::transaction::View<'_>,
        limit: usize,
    ) -> Result<Vec<(i64, RecordId)>> {
        match self {
            Self::Tree(t) => t.next_batch(view, limit),
            Self::Single(v) => Ok(v.take().into_iter().collect()),
        }
    }
}

#[cfg(test)]
mod integrity_streaming_tests {
    use super::*;
    #[test]
    fn many_unique_prefixes_fit_a_small_validation_budget() {
        let path = std::env::temp_dir().join(format!(
            "opendb-streamed-index-check-{}.odb",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let mut db = Database::create(&path).unwrap();
        db.execute("CREATE TABLE events(id INTEGER PRIMARY KEY,site INTEGER NOT NULL,visitor TEXT NOT NULL)",&[]).unwrap();
        db.execute("CREATE INDEX visitors ON events(site,visitor)", &[])
            .unwrap();
        for batch in 0..40 {
            db.execute("BEGIN", &[]).unwrap();
            for n in 0..50 {
                let id = batch * 50 + n;
                db.execute(
                    &format!("INSERT INTO events VALUES({id},1,'visitor-{id}')"),
                    &[],
                )
                .unwrap();
            }
            db.execute("COMMIT", &[]).unwrap();
        }
        db.validate_sql_indexes_with_options(
            &CancellationToken::new(),
            true,
            QueryOptions {
                memory_budget: 64 * 1024,
                ..QueryOptions::default()
            },
        )
        .unwrap();
        db.check().unwrap();
        db.close().unwrap();
        std::fs::remove_file(path).unwrap();
    }
}
