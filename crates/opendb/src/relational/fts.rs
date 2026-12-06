//! Native Okapi BM25 full-text search index over persistent internal tables.

use super::*;
use crate::{Column, Schema};
use opendb_common::{decode_record, encode_record};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(crate) const FTS_META: &str = "__opendb_fts_meta";
const MAX_CHUNK_POSTINGS: usize = 1024;
const DEFAULT_K1: f64 = 1.2;
const DEFAULT_B: f64 = 0.75;

#[derive(Clone, Debug)]
pub(crate) struct FtsIndexMeta {
    pub meta_id: crate::RecordId,
    pub table_name: String,
    pub id_col: String,
    pub text_cols: Vec<String>,
    pub doc_count: i64,
    pub total_tokens: i64,
    pub docs_table: String,
    pub postings_table: String,
}

fn is_stopword(token: &str) -> bool {
    matches!(
        token,
        "a" | "an"
            | "and"
            | "are"
            | "as"
            | "at"
            | "be"
            | "but"
            | "by"
            | "for"
            | "from"
            | "has"
            | "have"
            | "he"
            | "in"
            | "is"
            | "it"
            | "its"
            | "of"
            | "on"
            | "or"
            | "that"
            | "the"
            | "to"
            | "was"
            | "were"
            | "will"
            | "with"
    )
}

pub(crate) fn tokenize(text: &str) -> Vec<String> {
    let mut raw = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            for lc in ch.to_lowercase() {
                current.push(lc);
            }
        } else if !current.is_empty() {
            raw.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        raw.push(current);
    }
    let filtered: Vec<String> = raw
        .iter()
        .filter(|tok| !is_stopword(tok))
        .cloned()
        .collect();
    if filtered.is_empty() { raw } else { filtered }
}

fn encode_postings_chunk(entries: &[(&[u8], u32)]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(4 + entries.len() * 16);
    let count = u32::try_from(entries.len())
        .map_err(|_| Error::Invalid("FTS posting chunk overflow".into()))?;
    out.extend_from_slice(&count.to_le_bytes());
    for &(doc_key, tf) in entries {
        let len = u32::try_from(doc_key.len())
            .map_err(|_| Error::Invalid("FTS doc key length overflow".into()))?;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(doc_key);
        out.extend_from_slice(&tf.to_le_bytes());
    }
    Ok(out)
}

fn decode_postings_chunk(blob: &[u8]) -> Result<Vec<(Vec<u8>, u32)>> {
    if blob.len() < 4 {
        return Err(Error::Corrupt("truncated FTS posting chunk".into()));
    }
    let count = u32::from_le_bytes(blob[..4].try_into().expect("4 bytes")) as usize;
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count.min(MAX_CHUNK_POSTINGS * 2));
    for _ in 0..count {
        if pos + 4 > blob.len() {
            return Err(Error::Corrupt("truncated FTS doc key length".into()));
        }
        let len = u32::from_le_bytes(blob[pos..pos + 4].try_into().expect("4 bytes")) as usize;
        pos += 4;
        if pos + len + 4 > blob.len() {
            return Err(Error::Corrupt("truncated FTS posting entry".into()));
        }
        let doc_key = blob[pos..pos + len].to_vec();
        pos += len;
        let tf = u32::from_le_bytes(blob[pos..pos + 4].try_into().expect("4 bytes"));
        pos += 4;
        out.push((doc_key, tf));
    }
    if pos != blob.len() {
        return Err(Error::Corrupt("trailing bytes in FTS posting chunk".into()));
    }
    Ok(out)
}

fn fts_meta_schema() -> Schema {
    Schema {
        name: FTS_META.into(),
        columns: vec![
            Column {
                name: "table_name".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            Column {
                name: "id_col".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            Column {
                name: "cols_json".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            Column {
                name: "doc_count".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            Column {
                name: "total_tokens".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            Column {
                name: "docs_table".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            Column {
                name: "postings_table".into(),
                data_type: DataType::Text,
                nullable: false,
            },
        ],
    }
}

fn docs_table_schema(name: &str) -> Schema {
    Schema {
        name: name.into(),
        columns: vec![
            Column {
                name: "doc_id".into(),
                data_type: DataType::Blob,
                nullable: false,
            },
            Column {
                name: "doc_len".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
        ],
    }
}

fn postings_table_schema(name: &str) -> Schema {
    Schema {
        name: name.into(),
        columns: vec![
            Column {
                name: "term".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            Column {
                name: "df".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            Column {
                name: "postings".into(),
                data_type: DataType::Blob,
                nullable: false,
            },
        ],
    }
}

impl Database {
    pub(crate) fn has_fts_meta(&self) -> bool {
        self.active_catalog()
            .tables()
            .any(|t| t.schema.name == FTS_META)
    }

    pub(crate) fn fts_meta_revision(&self) -> u64 {
        self.active_catalog()
            .table(FTS_META)
            .map(|t| t.revision)
            .unwrap_or(0)
    }

    pub(crate) fn has_fts_index_fast(&mut self, table_name: &str) -> bool {
        if !self.has_fts_meta() {
            return false;
        }
        let Ok(table) = self.active_catalog().table(FTS_META).cloned() else {
            return false;
        };
        let mut cursor = table.heap().cursor();
        loop {
            let Ok(batch) = self.read(|view| cursor.next_batch(view, 64)) else {
                return false;
            };
            if batch.is_empty() {
                return false;
            }
            for (_, encoded) in batch {
                if let Ok(vals) = crate::decode_table_row(&table, &encoded)
                    && let Some(Value::Text(tname)) = vals.first()
                    && tname == table_name
                {
                    return true;
                }
            }
        }
    }
}

impl Engine<'_> {
    fn ensure_fts_meta(&mut self) -> Result<()> {
        if !self.db.has_fts_meta() {
            self.db.raw_create_table(fts_meta_schema())?;
        }
        Ok(())
    }

    pub(super) fn list_fts_metas(&mut self) -> Result<Vec<FtsIndexMeta>> {
        if !self.db.has_fts_meta() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for (meta_id, row) in self.mutation_records(FTS_META)? {
            let [
                Value::Text(table_name),
                Value::Text(id_col),
                Value::Text(cols_json),
                Value::Integer(doc_count),
                Value::Integer(total_tokens),
                Value::Text(docs_table),
                Value::Text(postings_table),
            ] = row.values.as_slice()
            else {
                return Err(Error::Corrupt("FTS metadata shape mismatch".into()));
            };
            let text_cols: Vec<String> = serde_json::from_str(cols_json)
                .map_err(|_| Error::Corrupt("invalid FTS columns metadata".into()))?;
            out.push(FtsIndexMeta {
                meta_id,
                table_name: table_name.clone(),
                id_col: id_col.clone(),
                text_cols,
                doc_count: *doc_count,
                total_tokens: *total_tokens,
                docs_table: docs_table.clone(),
                postings_table: postings_table.clone(),
            });
        }
        Ok(out)
    }

    fn find_fts_meta(&mut self, table_name: &str) -> Result<Option<FtsIndexMeta>> {
        let lower = table_name.to_lowercase();
        Ok(self
            .list_fts_metas()?
            .into_iter()
            .find(|m| m.table_name == lower))
    }

    fn next_fts_table_names(&mut self, table_name: &str) -> Result<(String, String)> {
        let existing = self.list_fts_metas()?;
        let table_id = self.db.active_catalog().table(table_name)?.id;
        let mut seq = table_id
            .wrapping_mul(100)
            .wrapping_add(existing.len() as u64);
        loop {
            let docs = format!("__opendb_fts_d_{seq}");
            let postings = format!("__opendb_fts_p_{seq}");
            if self.db.active_catalog().table(&docs).is_err()
                && self.db.active_catalog().table(&postings).is_err()
            {
                return Ok((docs, postings));
            }
            seq += 1;
        }
    }

    pub(super) fn call_create_fts_index(&mut self, args: &[ast::FunctionArg]) -> Result<()> {
        if args.len() < 3 {
            return Err(Error::Invalid(
                "create_fts_index requires (table, id_col, text_col, ...)".into(),
            ));
        }
        let ctx = self.empty_eval()?;
        let mut strs = Vec::with_capacity(args.len());
        for arg in args {
            let e = super::expr::arg_expr(arg)?;
            let Value::Text(s) = self.eval(e, &ctx)? else {
                return Err(Error::Invalid(
                    "create_fts_index expects text arguments".into(),
                ));
            };
            strs.push(s.to_lowercase());
        }
        let table_name = strs[0].clone();
        if table_name.starts_with("__opendb_") {
            return Err(Error::Invalid("cannot index internal table".into()));
        }
        let id_col = strs[1].clone();
        let text_cols = strs[2..].to_vec();
        self.build_or_rebuild_fts_index(&table_name, &id_col, &text_cols)?;
        self.db.fast_insert_cache.clear();
        Ok(())
    }

    pub(super) fn call_drop_fts_index(&mut self, args: &[ast::FunctionArg]) -> Result<()> {
        if args.len() != 1 {
            return Err(Error::Invalid("drop_fts_index expects (table)".into()));
        }
        let ctx = self.empty_eval()?;
        let Value::Text(raw_name) = self.eval(super::expr::arg_expr(&args[0])?, &ctx)? else {
            return Err(Error::Invalid("drop_fts_index expects table name".into()));
        };
        let table_name = raw_name.to_lowercase();
        let Some(meta) = self.find_fts_meta(&table_name)? else {
            return Err(Error::Invalid(format!(
                "no FTS index on table '{table_name}'"
            )));
        };
        self.remove_fts_meta(&meta)?;
        self.db.fast_insert_cache.clear();
        Ok(())
    }

    pub(super) fn drop_fts_index_if_exists(&mut self, table_name: &str) -> Result<()> {
        if let Some(meta) = self.find_fts_meta(table_name)? {
            self.remove_fts_meta(&meta)?;
            self.db.fast_insert_cache.clear();
        }
        Ok(())
    }

    pub(super) fn refresh_fts_if_indexed(&mut self, table_name: &str) -> Result<()> {
        if !self.db.has_fts_meta() {
            return Ok(());
        }
        if let Some(meta) = self.find_fts_meta(table_name)? {
            self.build_or_rebuild_fts_index(&meta.table_name, &meta.id_col, &meta.text_cols)?;
        }
        Ok(())
    }

    fn remove_fts_meta(&mut self, meta: &FtsIndexMeta) -> Result<()> {
        self.db.raw_delete(FTS_META, meta.meta_id)?;
        if self.db.active_catalog().table(&meta.docs_table).is_ok() {
            self.db.drop_table_storage(&meta.docs_table)?;
        }
        if self.db.active_catalog().table(&meta.postings_table).is_ok() {
            self.db.drop_table_storage(&meta.postings_table)?;
        }
        Ok(())
    }

    fn build_or_rebuild_fts_index(
        &mut self,
        table_name: &str,
        id_col: &str,
        text_cols: &[String],
    ) -> Result<()> {
        self.ensure_fts_meta()?;
        let schema = self.db.active_catalog().table(table_name)?.schema.clone();
        let id_idx = schema
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(id_col))
            .ok_or_else(|| Error::Invalid(format!("unknown FTS id column '{id_col}'")))?;
        let mut text_indices = Vec::with_capacity(text_cols.len());
        for col in text_cols {
            let idx = schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(col))
                .ok_or_else(|| Error::Invalid(format!("unknown FTS column '{col}'")))?;
            text_indices.push(idx);
        }

        if let Some(old) = self.find_fts_meta(table_name)? {
            self.remove_fts_meta(&old)?;
        }

        let prev_proj = self.source_projection.take();
        let prev_filter = self.source_filter.take();
        let prev_tables = std::mem::take(&mut self.tables);
        let rel_res = self.native_table(table_name);
        self.tables = prev_tables;
        self.source_projection = prev_proj;
        self.source_filter = prev_filter;
        let rel = rel_res?;

        let (docs_table, postings_table) = self.next_fts_table_names(table_name)?;
        self.db.raw_create_table(docs_table_schema(&docs_table))?;
        self.db
            .raw_create_table(postings_table_schema(&postings_table))?;

        let mut doc_count = 0i64;
        let mut total_tokens = 0i64;
        let mut inverted: BTreeMap<String, Vec<(Vec<u8>, u32)>> = BTreeMap::new();
        let mut seen_ids: HashSet<Vec<u8>> = HashSet::new();
        let mut doc_rows = Vec::with_capacity(rel.rows.len());

        for row in &rel.rows {
            self.budget.step()?;
            let id_val = &row.values[id_idx];
            if *id_val == Value::Null {
                continue;
            }
            let doc_key = encode_record(std::slice::from_ref(id_val))?;
            if !seen_ids.insert(doc_key.clone()) {
                return Err(Error::Invalid(format!(
                    "FTS id column '{id_col}' contains duplicate value"
                )));
            }
            let mut combined = String::new();
            for (k, &col_idx) in text_indices.iter().enumerate() {
                if k > 0 {
                    combined.push(' ');
                }
                match &row.values[col_idx] {
                    Value::Text(s) => combined.push_str(s),
                    Value::Null => {}
                    other => combined.push_str(&super::expr::text(other)),
                }
            }
            let tokens = tokenize(&combined);
            let dl = tokens.len() as i64;
            doc_count += 1;
            total_tokens += dl;

            let mut tf_map: HashMap<String, u32> = HashMap::new();
            for tok in tokens {
                *tf_map.entry(tok).or_insert(0) += 1;
            }
            for (term, tf) in tf_map {
                inverted
                    .entry(term)
                    .or_default()
                    .push((doc_key.clone(), tf));
            }
            doc_rows.push(vec![Value::Blob(doc_key), Value::Integer(dl)]);
        }

        if !doc_rows.is_empty() {
            self.db.raw_insert_batch(&docs_table, &doc_rows)?;
        }

        let mut posting_rows = Vec::new();
        for (term, list) in &inverted {
            let df = list.len() as i64;
            for chunk in list.chunks(MAX_CHUNK_POSTINGS) {
                self.budget.step()?;
                let pairs: Vec<(&[u8], u32)> =
                    chunk.iter().map(|(k, tf)| (k.as_slice(), *tf)).collect();
                let blob = encode_postings_chunk(&pairs)?;
                posting_rows.push(vec![
                    Value::Text(term.clone()),
                    Value::Integer(df),
                    Value::Blob(blob),
                ]);
            }
        }
        if !posting_rows.is_empty() {
            self.db.raw_insert_batch(&postings_table, &posting_rows)?;
        }

        let cols_json = serde_json::to_string(text_cols)
            .map_err(|_| Error::Invalid("unable to serialize FTS columns".into()))?;
        self.db.raw_insert(
            FTS_META,
            &[
                Value::Text(table_name.into()),
                Value::Text(id_col.into()),
                Value::Text(cols_json),
                Value::Integer(doc_count),
                Value::Integer(total_tokens),
                Value::Text(docs_table),
                Value::Text(postings_table),
            ],
        )?;
        Ok(())
    }

    pub(super) fn fts_search_function(&mut self, args: &[ast::FunctionArg]) -> Result<Relation> {
        let mut table_arg: Option<String> = None;
        let mut query_arg: Option<String> = None;
        let mut k1 = DEFAULT_K1;
        let mut b = DEFAULT_B;
        let mut conjunctive = false;
        let empty = self.empty_eval()?;

        for arg in args {
            match super::expr::parse_fn_arg(arg)? {
                super::expr::ParsedFnArg::Positional(e) => {
                    let val = self.eval(e, &empty)?;
                    if table_arg.is_none() {
                        let Value::Text(t) = val else {
                            return Err(Error::Invalid(
                                "fts_search expects table name text".into(),
                            ));
                        };
                        table_arg = Some(t.to_lowercase());
                    } else if query_arg.is_none() {
                        let Value::Text(q) = val else {
                            return Err(Error::Invalid("fts_search expects query text".into()));
                        };
                        query_arg = Some(q);
                    } else {
                        return Err(Error::Invalid(
                            "too many positional arguments in fts_search".into(),
                        ));
                    }
                }
                super::expr::ParsedFnArg::Named(key, e) => {
                    let val = self.eval(e, &empty)?;
                    match key.as_str() {
                        "k1" => {
                            k1 = match val {
                                Value::Float(v) => v,
                                Value::Integer(v) => v as f64,
                                _ => {
                                    return Err(Error::Invalid(
                                        "fts_search k1 must be numeric".into(),
                                    ));
                                }
                            };
                            if !k1.is_finite() || k1 < 0.0 {
                                return Err(Error::Invalid(
                                    "fts_search k1 must be finite >= 0".into(),
                                ));
                            }
                        }
                        "b" => {
                            b = match val {
                                Value::Float(v) => v,
                                Value::Integer(v) => v as f64,
                                _ => {
                                    return Err(Error::Invalid(
                                        "fts_search b must be numeric".into(),
                                    ));
                                }
                            };
                            if !b.is_finite() || !(0.0..=1.0).contains(&b) {
                                return Err(Error::Invalid("fts_search b must be in 0..=1".into()));
                            }
                        }
                        "conjunctive" => {
                            let Value::Boolean(flag) = val else {
                                return Err(Error::Invalid(
                                    "fts_search conjunctive must be boolean".into(),
                                ));
                            };
                            conjunctive = flag;
                        }
                        _ => return unsupported(&format!("fts_search option '{key}'")),
                    }
                }
            }
        }

        let table_name = table_arg
            .ok_or_else(|| Error::Invalid("fts_search requires table name and query".into()))?;
        let query_text =
            query_arg.ok_or_else(|| Error::Invalid("fts_search requires query text".into()))?;

        let meta = self
            .find_fts_meta(&table_name)?
            .ok_or_else(|| Error::Invalid(format!("no FTS index on table '{table_name}'")))?;
        let id_type = self
            .db
            .active_catalog()
            .table(&meta.table_name)?
            .schema
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&meta.id_col))
            .map_or(DataType::Text, |c| c.data_type);
        let fields = Arc::new(vec![
            Field {
                qualifier: Some("fts_search".into()),
                name: "doc_id".into(),
                data_type: id_type,
                nullable: false,
            },
            Field {
                qualifier: Some("fts_search".into()),
                name: "score".into(),
                data_type: DataType::Float,
                nullable: false,
            },
        ]);
        if self.describing {
            return Ok(Relation {
                fields,
                rows: Vec::new(),
            });
        }

        let query_tokens = tokenize(&query_text);
        if query_tokens.is_empty() || meta.doc_count <= 0 {
            return Ok(Relation {
                fields,
                rows: Vec::new(),
            });
        }

        let mut query_tf: HashMap<String, usize> = HashMap::new();
        for tok in query_tokens {
            *query_tf.entry(tok).or_insert(0) += 1;
        }
        let n = meta.doc_count as f64;
        let avgdl = (meta.total_tokens.max(1) as f64) / n;

        let mut doc_lengths: HashMap<Vec<u8>, f64> = HashMap::new();
        for (_, row) in self.mutation_records(&meta.docs_table)? {
            let [Value::Blob(doc_key), Value::Integer(dl)] = row.values.as_slice() else {
                return Err(Error::Corrupt("corrupt FTS docs record".into()));
            };
            doc_lengths.insert(doc_key.clone(), (*dl).max(0) as f64);
        }

        let mut scores: HashMap<Vec<u8>, (f64, usize)> = HashMap::new();
        for (_, row) in self.mutation_records(&meta.postings_table)? {
            let [Value::Text(term), Value::Integer(df), Value::Blob(blob)] = row.values.as_slice()
            else {
                return Err(Error::Corrupt("corrupt FTS postings record".into()));
            };
            let Some(&q_mult) = query_tf.get(term) else {
                continue;
            };
            let df_f = (*df).max(0) as f64;
            let idf = (((n - df_f + 0.5) / (df_f + 0.5)) + 1.0).ln();
            let entries = decode_postings_chunk(blob)?;
            for (doc_key, tf) in entries {
                let Some(&dl) = doc_lengths.get(&doc_key) else {
                    continue;
                };
                let tf_f = f64::from(tf);
                let norm = k1 * (1.0 - b + b * (dl / avgdl));
                let bm25 = idf * ((tf_f * (k1 + 1.0)) / (tf_f + norm)) * (q_mult as f64);
                let entry = scores.entry(doc_key).or_insert((0.0, 0));
                entry.0 += bm25;
                entry.1 += 1;
            }
        }

        let required_terms = query_tf.len();
        let mut ranked: Vec<(Vec<u8>, f64)> = scores
            .into_iter()
            .filter(|(_, (_, matched))| !conjunctive || *matched >= required_terms)
            .map(|(doc_key, (score, _))| (doc_key, score))
            .collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut rows = Vec::with_capacity(ranked.len());
        for (doc_key, score) in ranked {
            let mut decoded = decode_record(&doc_key)?;
            let doc_id = decoded
                .pop()
                .ok_or_else(|| Error::Corrupt("empty FTS doc key".into()))?;
            rows.push(self.budget.row(vec![doc_id, Value::Float(score)])?);
        }
        Ok(Relation { fields, rows })
    }
}
