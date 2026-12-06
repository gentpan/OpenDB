//! Zero-ETL local file and glob I/O formats (CSV, TSV, JSON, NDJSON, Apache Parquet).
pub mod csv;
pub mod duckdb;
pub mod export;
pub mod json;
pub mod migrate;
pub mod mysql;
pub mod parquet;
pub mod postgres;
pub mod sqlite;
mod wire_crypto;

use opendb_common::{DataType, Error, Result, Value};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

const MAX_GLOB_FILES: usize = 4096;
const MAX_GLOB_DEPTH: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FileFormat {
    Csv,
    Json,
    Ndjson,
    Parquet,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParquetCodec {
    Uncompressed,
    Snappy,
    Lz4Raw,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct FormatOptions {
    pub format: Option<FileFormat>,
    pub header: Option<bool>,
    pub delimiter: Option<char>,
    pub quote: Option<char>,
    pub null_str: Option<String>,
    pub compression: Option<ParquetCodec>,
    pub column_types: Option<Vec<DataType>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TableData {
    pub columns: Vec<(String, DataType)>,
    pub rows: Vec<Vec<Value>>,
}

pub(crate) fn read_file_or_glob(pattern: &str, opts: &FormatOptions) -> Result<TableData> {
    let paths = expand_glob(pattern)?;
    let mut parts = Vec::with_capacity(paths.len());
    for p in &paths {
        let fmt = detect_format(p, opts.format)?;
        let td = match fmt {
            FileFormat::Csv => csv::read_csv_file(p, opts)?,
            FileFormat::Json | FileFormat::Ndjson => json::read_json_file(p, opts)?,
            FileFormat::Parquet => parquet::read_parquet_file(p)?,
        };
        parts.push(td);
    }
    unify_tables(parts)
}

pub(crate) fn write_file(path: &Path, data: &TableData, opts: &FormatOptions) -> Result<u64> {
    let fmt = detect_format(path, opts.format)?;
    match fmt {
        FileFormat::Csv => csv::write_csv_file(path, data, opts),
        FileFormat::Json | FileFormat::Ndjson => json::write_json_file(path, data, fmt),
        FileFormat::Parquet => parquet::write_parquet_file(path, data, opts),
    }
}

pub(super) fn detect_format(path: &Path, explicit: Option<FileFormat>) -> Result<FileFormat> {
    if let Some(f) = explicit {
        return Ok(f);
    }
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    match ext.as_str() {
        "csv" | "tsv" => Ok(FileFormat::Csv),
        "json" => Ok(FileFormat::Json),
        "ndjson" | "jsonl" => Ok(FileFormat::Ndjson),
        "parquet" | "pq" => Ok(FileFormat::Parquet),
        _ => Err(Error::Invalid(format!(
            "cannot infer file format from extension for '{}'; specify FORMAT option",
            path.display()
        ))),
    }
}

fn unify_tables(parts: Vec<TableData>) -> Result<TableData> {
    if parts.is_empty() {
        return Ok(TableData {
            columns: Vec::new(),
            rows: Vec::new(),
        });
    }
    if parts.len() == 1 {
        return Ok(parts.into_iter().next().expect("single table"));
    }

    let mut col_names: Vec<String> = Vec::new();
    let mut col_index: HashMap<String, usize> = HashMap::new();
    let mut col_types: Vec<DataType> = Vec::new();

    for part in &parts {
        if part.columns.is_empty() && part.rows.is_empty() {
            continue;
        }
        for (name, ty) in &part.columns {
            if let Some(&idx) = col_index.get(name) {
                col_types[idx] = csv::widen_type(col_types[idx], *ty);
            } else {
                let idx = col_names.len();
                col_names.push(name.clone());
                col_index.insert(name.clone(), idx);
                col_types.push(*ty);
            }
        }
    }

    let width = col_names.len();
    let mut all_rows = Vec::new();
    for part in parts {
        if part.columns.is_empty() {
            continue;
        }
        let target_indices: Vec<usize> = part.columns.iter().map(|(n, _)| col_index[n]).collect();
        for row in part.rows {
            let mut unified = vec![Value::Null; width];
            for (src_idx, val) in row.into_iter().enumerate() {
                let dst_idx = target_indices[src_idx];
                unified[dst_idx] = coerce_value(val, col_types[dst_idx]);
            }
            all_rows.push(unified);
        }
    }

    let columns = col_names.into_iter().zip(col_types).collect();
    Ok(TableData {
        columns,
        rows: all_rows,
    })
}

pub(crate) fn coerce_value(v: Value, target: DataType) -> Value {
    if v == Value::Null || v.data_type() == Some(target) {
        return v;
    }
    match (v, target) {
        (Value::Integer(i), DataType::Float) => Value::Float(i as f64),
        (Value::Boolean(b), DataType::Integer) => Value::Integer(i64::from(b)),
        (Value::Boolean(b), DataType::Float) => Value::Float(if b { 1.0 } else { 0.0 }),
        (other, DataType::Text) => Value::Text(super::relational::expr::text(&other)),
        (Value::Text(s), DataType::Blob) => Value::Blob(s.into_bytes()),
        (other, _) => other,
    }
}

pub(super) fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.exists() {
        return Err(Error::Invalid(format!(
            "output directory does not exist: '{}'",
            parent.display()
        )));
    }
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("output");
    let pid = std::process::id();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tmp_path = parent.join(format!(".{file_name}.opendb_tmp_{pid}_{nonce}"));
    let write_res = (|| -> Result<()> {
        let mut f = std::fs::File::create(&tmp_path)
            .map_err(|e| Error::Invalid(format!("failed to create '{}': {e}", path.display())))?;
        f.write_all(bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp_path, path)
            .map_err(|e| Error::Invalid(format!("failed to write '{}': {e}", path.display())))?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

fn has_glob_meta(s: &str) -> bool {
    s.contains('*') || s.contains('?') || s.contains('[')
}

pub(crate) fn expand_glob(pattern: &str) -> Result<Vec<PathBuf>> {
    if pattern.is_empty() {
        return Err(Error::Invalid("empty file path".into()));
    }
    if !has_glob_meta(pattern) {
        let p = PathBuf::from(pattern);
        if !p.exists() {
            return Err(Error::Invalid(format!("file not found: '{pattern}'")));
        }
        return Ok(vec![p]);
    }

    let pat_path = Path::new(pattern);
    let mut prefix = PathBuf::new();
    let mut segs: Vec<String> = Vec::new();
    let mut in_glob = false;

    for comp in pat_path.components() {
        match comp {
            Component::Prefix(p) if !in_glob => prefix.push(p.as_os_str()),
            Component::RootDir if !in_glob => prefix.push(Component::RootDir.as_os_str()),
            Component::CurDir | Component::ParentDir if !in_glob => prefix.push(comp.as_os_str()),
            Component::Normal(s) => {
                let s_str = s
                    .to_str()
                    .ok_or_else(|| Error::Invalid("non-UTF-8 path component in glob".into()))?;
                if !in_glob && !has_glob_meta(s_str) {
                    prefix.push(s);
                } else {
                    in_glob = true;
                    segs.push(s_str.to_string());
                }
            }
            _ => {
                in_glob = true;
                segs.push(comp.as_os_str().to_string_lossy().into_owned());
            }
        }
    }

    let root = if prefix.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        prefix
    };
    if !root.exists() {
        return Err(Error::Invalid(format!(
            "glob directory does not exist: '{}'",
            root.display()
        )));
    }

    let mut matched = Vec::new();
    walk_glob(&root, &segs, 0, 0, &mut matched)?;
    matched.sort();
    matched.dedup();
    if matched.is_empty() {
        return Err(Error::Invalid(format!(
            "no files matched pattern '{pattern}'"
        )));
    }
    Ok(matched)
}

fn walk_glob(
    dir: &Path,
    segs: &[String],
    seg_idx: usize,
    depth: usize,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    if depth > MAX_GLOB_DEPTH {
        return Err(Error::Invalid("glob recursion depth limit exceeded".into()));
    }
    if out.len() >= MAX_GLOB_FILES {
        return Err(Error::Invalid("glob file count limit exceeded".into()));
    }
    if seg_idx >= segs.len() {
        if dir.is_file() {
            out.push(dir.to_path_buf());
        }
        return Ok(());
    }

    let pat = &segs[seg_idx];
    if pat == "**" {
        walk_glob(dir, segs, seg_idx + 1, depth, out)?;
        if dir.is_dir() {
            let entries = std::fs::read_dir(dir)
                .map_err(|e| Error::Invalid(format!("cannot list '{}': {e}", dir.display())))?;
            for entry in entries {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() {
                    walk_glob(&path, segs, seg_idx, depth + 1, out)?;
                }
            }
        }
        return Ok(());
    }

    if !dir.is_dir() {
        return Ok(());
    }
    let entries = std::fs::read_dir(dir)
        .map_err(|e| Error::Invalid(format!("cannot list '{}': {e}", dir.display())))?;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if glob_match_segment(pat, name_str) {
            let p = entry.path();
            if seg_idx + 1 == segs.len() {
                if p.is_file() {
                    if out.len() >= MAX_GLOB_FILES {
                        return Err(Error::Invalid("glob file count limit exceeded".into()));
                    }
                    out.push(p);
                }
            } else if p.is_dir() {
                walk_glob(&p, segs, seg_idx + 1, depth + 1, out)?;
            }
        }
    }
    Ok(())
}

fn glob_match_segment(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None::<usize>, 0usize);

    while ti < t.len() {
        if pi < p.len() && p[pi] == '?' {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < p.len() && p[pi] == '[' {
            if let Some((matched, next_pi)) = match_char_class(&p, pi, t[ti]) {
                if matched {
                    pi = next_pi;
                    ti += 1;
                    continue;
                }
            } else if p[pi] == t[ti] {
                pi += 1;
                ti += 1;
                continue;
            }
            if let Some(sp) = star_pi {
                star_ti += 1;
                ti = star_ti;
                pi = sp + 1;
            } else {
                return false;
            }
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn match_char_class(p: &[char], start: usize, ch: char) -> Option<(bool, usize)> {
    let mut i = start + 1;
    let negated = if p.get(i) == Some(&'^') || p.get(i) == Some(&'!') {
        i += 1;
        true
    } else {
        false
    };
    let mut hit = false;
    let mut first = true;
    while i < p.len() {
        if p[i] == ']' && !first {
            return Some((hit != negated, i + 1));
        }
        first = false;
        let c = p[i];
        i += 1;
        if p.get(i) == Some(&'-') && p.get(i + 1).is_some_and(|&nx| nx != ']') {
            let hi = p[i + 1];
            i += 2;
            if c <= ch && ch <= hi {
                hit = true;
            }
        } else if c == ch {
            hit = true;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("opendb_io_{tag}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn csv_tsv_json_ndjson_roundtrips() {
        let dir = temp_dir("formats");
        let data = TableData {
            columns: vec![
                ("id".into(), DataType::Integer),
                ("score".into(), DataType::Float),
                ("name".into(), DataType::Text),
                ("active".into(), DataType::Boolean),
            ],
            rows: vec![
                vec![
                    Value::Integer(1),
                    Value::Float(12.5),
                    Value::Text("hello, \"world\"".into()),
                    Value::Boolean(true),
                ],
                vec![
                    Value::Integer(2),
                    Value::Null,
                    Value::Text("line1\nline2".into()),
                    Value::Boolean(false),
                ],
            ],
        };

        let csv_path = dir.join("test.csv");
        write_file(&csv_path, &data, &FormatOptions::default()).unwrap();
        let back_csv =
            read_file_or_glob(csv_path.to_str().unwrap(), &FormatOptions::default()).unwrap();
        assert_eq!(back_csv, data);

        let tsv_path = dir.join("test.tsv");
        write_file(&tsv_path, &data, &FormatOptions::default()).unwrap();
        let back_tsv =
            read_file_or_glob(tsv_path.to_str().unwrap(), &FormatOptions::default()).unwrap();
        assert_eq!(back_tsv, data);

        let json_path = dir.join("test.json");
        write_file(&json_path, &data, &FormatOptions::default()).unwrap();
        let back_json =
            read_file_or_glob(json_path.to_str().unwrap(), &FormatOptions::default()).unwrap();
        assert_table_eq_by_name(&back_json, &data);

        let ndjson_path = dir.join("test.ndjson");
        write_file(&ndjson_path, &data, &FormatOptions::default()).unwrap();
        let back_nd =
            read_file_or_glob(ndjson_path.to_str().unwrap(), &FormatOptions::default()).unwrap();
        assert_table_eq_by_name(&back_nd, &data);

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn assert_table_eq_by_name(actual: &TableData, expected: &TableData) {
        assert_eq!(actual.rows.len(), expected.rows.len());
        assert_eq!(actual.columns.len(), expected.columns.len());
        for (c_name, c_ty) in &expected.columns {
            let a_idx = actual
                .columns
                .iter()
                .position(|(n, _)| n == c_name)
                .unwrap();
            let e_idx = expected
                .columns
                .iter()
                .position(|(n, _)| n == c_name)
                .unwrap();
            assert_eq!(actual.columns[a_idx].1, *c_ty);
            for r in 0..expected.rows.len() {
                assert_eq!(actual.rows[r][a_idx], expected.rows[r][e_idx]);
            }
        }
    }

    #[test]
    fn glob_and_schema_unification() {
        let dir = temp_dir("glob");
        let f1 = dir.join("part_1.csv");
        let f2 = dir.join("part_2.csv");
        std::fs::write(&f1, "id,val\n1,10\n").unwrap();
        std::fs::write(&f2, "id,val,extra\n2,20.5,ok\n").unwrap();

        let pat = format!("{}/*.csv", dir.display());
        let res = read_file_or_glob(&pat, &FormatOptions::default()).unwrap();
        assert_eq!(
            res.columns,
            vec![
                ("id".into(), DataType::Integer),
                ("val".into(), DataType::Float),
                ("extra".into(), DataType::Text),
            ]
        );
        assert_eq!(
            res.rows,
            vec![
                vec![Value::Integer(1), Value::Float(10.0), Value::Null],
                vec![
                    Value::Integer(2),
                    Value::Float(20.5),
                    Value::Text("ok".into())
                ],
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
