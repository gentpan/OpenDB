//! JSON array and NDJSON / JSON Lines streaming reader and writer.
use super::{FileFormat, FormatOptions, TableData, csv::widen_type};
use opendb_common::{DataType, Error, Result, Value};
use std::collections::HashMap;
use std::path::Path;

pub(super) fn read_json_file(path: &Path, _opts: &FormatOptions) -> Result<TableData> {
    let bytes = std::fs::read(path)
        .map_err(|e| Error::Invalid(format!("failed to read JSON '{}': {e}", path.display())))?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Invalid(format!("JSON '{}' is not valid UTF-8", path.display())))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(TableData {
            columns: Vec::new(),
            rows: Vec::new(),
        });
    }

    let objects: Vec<serde_json::Map<String, serde_json::Value>> = if trimmed.starts_with('[') {
        let arr: Vec<serde_json::Value> = serde_json::from_str(trimmed)
            .map_err(|e| Error::Invalid(format!("invalid JSON array '{}': {e}", path.display())))?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let serde_json::Value::Object(map) = item else {
                return Err(Error::Invalid("JSON input elements must be objects".into()));
            };
            out.push(map);
        }
        out
    } else {
        let mut out = Vec::new();
        for (line_no, line) in trimmed.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let val: serde_json::Value = serde_json::from_str(line).map_err(|e| {
                Error::Invalid(format!(
                    "invalid NDJSON line {} in '{}': {e}",
                    line_no + 1,
                    path.display()
                ))
            })?;
            let serde_json::Value::Object(map) = val else {
                return Err(Error::Invalid("NDJSON lines must be JSON objects".into()));
            };
            out.push(map);
        }
        out
    };

    if objects.is_empty() {
        return Ok(TableData {
            columns: Vec::new(),
            rows: Vec::new(),
        });
    }

    let mut col_names: Vec<String> = Vec::new();
    let mut col_index: HashMap<String, usize> = HashMap::new();
    let mut col_types: Vec<Option<DataType>> = Vec::new();

    for obj in &objects {
        for (k, v) in obj {
            let idx = if let Some(&i) = col_index.get(k) {
                i
            } else {
                let i = col_names.len();
                col_names.push(k.clone());
                col_index.insert(k.clone(), i);
                col_types.push(None);
                i
            };
            if let Some(ty) = json_value_type(v) {
                col_types[idx] = Some(match col_types[idx] {
                    None => ty,
                    Some(prev) => widen_type(prev, ty),
                });
            }
        }
    }

    let final_types: Vec<DataType> = col_types
        .into_iter()
        .map(|t| t.unwrap_or(DataType::Text))
        .collect();
    let width = col_names.len();

    let mut rows = Vec::with_capacity(objects.len());
    for obj in objects {
        let mut row = vec![Value::Null; width];
        for (k, v) in obj {
            if let Some(&idx) = col_index.get(&k) {
                row[idx] = json_to_opendb(&v, final_types[idx]);
            }
        }
        rows.push(row);
    }

    let columns = col_names.into_iter().zip(final_types).collect();
    Ok(TableData { columns, rows })
}

pub(super) fn write_json_file(path: &Path, data: &TableData, format: FileFormat) -> Result<u64> {
    let mut buf = Vec::with_capacity(data.rows.len().saturating_mul(96).max(64));
    match format {
        FileFormat::Json => {
            let arr: Vec<serde_json::Value> = data
                .rows
                .iter()
                .map(|row| row_to_json_obj(&data.columns, row))
                .collect();
            serde_json::to_writer(&mut buf, &arr)
                .map_err(|e| Error::Invalid(format!("JSON write error: {e}")))?;
            buf.push(b'\n');
        }
        FileFormat::Ndjson => {
            for row in &data.rows {
                let obj = row_to_json_obj(&data.columns, row);
                serde_json::to_writer(&mut buf, &obj)
                    .map_err(|e| Error::Invalid(format!("NDJSON write error: {e}")))?;
                buf.push(b'\n');
            }
        }
        _ => return Err(Error::Invalid("unexpected non-JSON format".into())),
    }
    super::atomic_write_bytes(path, &buf)?;
    Ok(data.rows.len() as u64)
}

fn row_to_json_obj(columns: &[(String, DataType)], row: &[Value]) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(columns.len());
    for ((name, _), val) in columns.iter().zip(row.iter()) {
        let jv = match val {
            Value::Null => serde_json::Value::Null,
            Value::Boolean(b) => serde_json::Value::Bool(*b),
            Value::Integer(i) => serde_json::Value::Number((*i).into()),
            Value::Float(f) => serde_json::Number::from_f64(*f)
                .map_or(serde_json::Value::Null, serde_json::Value::Number),
            Value::Text(s) => serde_json::Value::String(s.clone()),
            Value::Blob(b) => {
                let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
                serde_json::Value::String(hex)
            }
        };
        map.insert(name.clone(), jv);
    }
    serde_json::Value::Object(map)
}

fn json_value_type(v: &serde_json::Value) -> Option<DataType> {
    match v {
        serde_json::Value::Null => None,
        serde_json::Value::Bool(_) => Some(DataType::Boolean),
        serde_json::Value::Number(n) => {
            if n.as_i64().is_some() {
                Some(DataType::Integer)
            } else {
                Some(DataType::Float)
            }
        }
        _ => Some(DataType::Text),
    }
}

fn json_to_opendb(v: &serde_json::Value, target: DataType) -> Value {
    if v.is_null() {
        return Value::Null;
    }
    match target {
        DataType::Boolean => v
            .as_bool()
            .map(Value::Boolean)
            .unwrap_or_else(|| Value::Text(v.to_string())),
        DataType::Integer => {
            if let Some(i) = v.as_i64() {
                Value::Integer(i)
            } else if let Some(b) = v.as_bool() {
                Value::Integer(i64::from(b))
            } else {
                Value::Text(v.to_string())
            }
        }
        DataType::Float => v
            .as_f64()
            .filter(|f| f.is_finite())
            .map(Value::Float)
            .unwrap_or_else(|| Value::Text(v.to_string())),
        DataType::Text => match v {
            serde_json::Value::String(s) => Value::Text(s.clone()),
            other => Value::Text(other.to_string()),
        },
        DataType::Blob => match v {
            serde_json::Value::String(s) => Value::Blob(s.as_bytes().to_vec()),
            other => Value::Blob(other.to_string().into_bytes()),
        },
    }
}
