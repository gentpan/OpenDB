//! RFC 4180 compliant streaming CSV/TSV parser and writer with schema inference.
use super::{FormatOptions, TableData};
use opendb_common::{DataType, Error, Result, Value};
use std::io::Write;
use std::path::Path;

pub(super) fn read_csv_file(path: &Path, opts: &FormatOptions) -> Result<TableData> {
    let bytes = std::fs::read(path)
        .map_err(|e| Error::Invalid(format!("failed to read CSV '{}': {e}", path.display())))?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Invalid(format!("CSV '{}' is not valid UTF-8", path.display())))?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);

    let delim = opts.delimiter.unwrap_or_else(|| {
        let is_tsv = path
            .extension()
            .and_then(|s| s.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("tsv"));
        if is_tsv { '\t' } else { ',' }
    });
    let quote = opts.quote.unwrap_or('"');
    let null_str = opts.null_str.as_deref().unwrap_or("");

    let raw_rows = parse_records(text, delim, quote)?;
    if raw_rows.is_empty() {
        return Ok(TableData {
            columns: Vec::new(),
            rows: Vec::new(),
        });
    }

    let width = raw_rows.iter().map(Vec::len).max().unwrap_or(0);
    if width == 0 {
        return Ok(TableData {
            columns: Vec::new(),
            rows: Vec::new(),
        });
    }

    let has_header = match opts.header {
        Some(h) => h,
        None => infer_has_header(&raw_rows),
    };

    let (col_names, data_rows) = if has_header {
        let mut names = Vec::with_capacity(width);
        let hdr = &raw_rows[0];
        for i in 0..width {
            let candidate = hdr.get(i).map_or("", String::as_str).trim();
            if candidate.is_empty() {
                names.push(format!("column{i}"));
            } else {
                names.push(candidate.to_string());
            }
        }
        (names, &raw_rows[1..])
    } else {
        let names = (0..width).map(|i| format!("column{i}")).collect();
        (names, &raw_rows[..])
    };

    let final_types: Vec<DataType> = if let Some(ref forced) = opts.column_types
        && forced.len() >= width
    {
        forced[..width].to_vec()
    } else {
        // Infer column types across sampled data rows
        let sample_limit = data_rows.len().min(1024);
        let mut types = vec![None::<DataType>; width];
        for row in &data_rows[..sample_limit] {
            for (c, cell) in row.iter().enumerate() {
                if let Some(inferred) = infer_cell_type(cell, null_str) {
                    types[c] = Some(match types[c] {
                        None => inferred,
                        Some(prev) => widen_type(prev, inferred),
                    });
                }
            }
        }
        // Check remainder beyond sample_limit if a later value cannot fit narrowed type -> widen to Text/Float cleanly
        for row in &data_rows[sample_limit..] {
            for (c, cell) in row.iter().enumerate() {
                if let Some(inferred) = infer_cell_type(cell, null_str) {
                    types[c] = Some(match types[c] {
                        None => inferred,
                        Some(prev) => widen_type(prev, inferred),
                    });
                }
            }
        }
        types
            .into_iter()
            .map(|t| t.unwrap_or(DataType::Text))
            .collect()
    };

    let mut out_rows = Vec::with_capacity(data_rows.len());
    for raw in data_rows {
        let mut row = Vec::with_capacity(width);
        for (c, &ty) in final_types.iter().enumerate().take(width) {
            let cell = raw.get(c).map_or("", String::as_str);
            row.push(parse_cell(cell, ty, null_str));
        }
        out_rows.push(row);
    }

    let columns = col_names.into_iter().zip(final_types).collect();
    Ok(TableData {
        columns,
        rows: out_rows,
    })
}

pub(super) fn write_csv_file(path: &Path, data: &TableData, opts: &FormatOptions) -> Result<u64> {
    let delim = opts.delimiter.unwrap_or_else(|| {
        let is_tsv = path
            .extension()
            .and_then(|s| s.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("tsv"));
        if is_tsv { '\t' } else { ',' }
    });
    let quote = opts.quote.unwrap_or('"');
    let header = opts.header.unwrap_or(true);
    let null_str = opts.null_str.as_deref().unwrap_or("");

    let mut buf = Vec::with_capacity(data.rows.len().saturating_mul(64).max(256));
    if header {
        for (i, (name, _)) in data.columns.iter().enumerate() {
            if i > 0 {
                let mut tmp = [0u8; 4];
                buf.write_all(delim.encode_utf8(&mut tmp).as_bytes())?;
            }
            write_csv_field(&mut buf, name, delim, quote)?;
        }
        buf.write_all(b"\n")?;
    }

    for row in &data.rows {
        for (i, val) in row.iter().enumerate() {
            if i > 0 {
                let mut tmp = [0u8; 4];
                buf.write_all(delim.encode_utf8(&mut tmp).as_bytes())?;
            }
            match val {
                Value::Null => write_csv_field(&mut buf, null_str, delim, quote)?,
                Value::Boolean(b) => buf.write_all(if *b { b"true" } else { b"false" })?,
                Value::Integer(n) => write!(buf, "{n}")?,
                Value::Float(f) => write!(buf, "{f}")?,
                Value::Text(s) => write_csv_field(&mut buf, s, delim, quote)?,
                Value::Blob(b) => {
                    let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
                    write_csv_field(&mut buf, &hex, delim, quote)?;
                }
            }
        }
        buf.write_all(b"\n")?;
    }

    super::atomic_write_bytes(path, &buf)?;
    Ok(data.rows.len() as u64)
}

fn write_csv_field(buf: &mut Vec<u8>, field: &str, delim: char, quote: char) -> Result<()> {
    let needs_quotes = field.contains(delim)
        || field.contains(quote)
        || field.contains('\n')
        || field.contains('\r');
    if !needs_quotes {
        buf.write_all(field.as_bytes())?;
        return Ok(());
    }
    let mut qbuf = [0u8; 4];
    let qbytes = quote.encode_utf8(&mut qbuf).as_bytes();
    buf.write_all(qbytes)?;
    for ch in field.chars() {
        if ch == quote {
            buf.write_all(qbytes)?;
            buf.write_all(qbytes)?;
        } else {
            let mut cbuf = [0u8; 4];
            buf.write_all(ch.encode_utf8(&mut cbuf).as_bytes())?;
        }
    }
    buf.write_all(qbytes)?;
    Ok(())
}

fn parse_records(input: &str, delim: char, quote: char) -> Result<Vec<Vec<String>>> {
    let chars: Vec<char> = input.chars().collect();
    let mut records = Vec::new();
    let mut i = 0usize;
    let n = chars.len();

    while i < n {
        let mut row = Vec::new();
        loop {
            if i < n && chars[i] == quote {
                i += 1;
                let mut field = String::new();
                let mut closed = false;
                while i < n {
                    if chars[i] == quote {
                        if i + 1 < n && chars[i + 1] == quote {
                            field.push(quote);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        field.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(Error::Invalid("unterminated quoted CSV field".into()));
                }
                row.push(field);
                while i < n && chars[i] != delim && chars[i] != '\n' && chars[i] != '\r' {
                    if !chars[i].is_whitespace() {
                        return Err(Error::Invalid(
                            "unexpected character after quoted CSV field".into(),
                        ));
                    }
                    i += 1;
                }
            } else {
                let mut field = String::new();
                while i < n && chars[i] != delim && chars[i] != '\n' && chars[i] != '\r' {
                    field.push(chars[i]);
                    i += 1;
                }
                row.push(field);
            }

            if i < n && chars[i] == delim {
                i += 1;
                continue;
            }
            if i < n && chars[i] == '\r' {
                i += 1;
            }
            if i < n && chars[i] == '\n' {
                i += 1;
            }
            break;
        }
        records.push(row);
    }
    Ok(records)
}

fn infer_has_header(rows: &[Vec<String>]) -> bool {
    let Some(first) = rows.first() else {
        return false;
    };
    if first.is_empty() {
        return false;
    }
    // If every cell in the first row is non-empty and none parse as numeric or boolean,
    // treat the first row as header column names.
    for cell in first {
        let s = cell.trim();
        if s.is_empty() {
            return false;
        }
        if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("false") {
            return false;
        }
        if s.parse::<i64>().is_ok() || s.parse::<f64>().is_ok() {
            return false;
        }
    }
    true
}

fn infer_cell_type(cell: &str, null_str: &str) -> Option<DataType> {
    let trimmed = cell.trim();
    if trimmed == null_str || trimmed.is_empty() {
        return None;
    }
    if trimmed.eq_ignore_ascii_case("true") || trimmed.eq_ignore_ascii_case("false") {
        return Some(DataType::Boolean);
    }
    if trimmed.parse::<i64>().is_ok() {
        return Some(DataType::Integer);
    }
    if let Ok(f) = trimmed.parse::<f64>()
        && f.is_finite()
    {
        return Some(DataType::Float);
    }
    Some(DataType::Text)
}

pub(super) fn widen_type(a: DataType, b: DataType) -> DataType {
    if a == b {
        return a;
    }
    match (a, b) {
        (DataType::Integer, DataType::Float) | (DataType::Float, DataType::Integer) => {
            DataType::Float
        }
        (DataType::Boolean, DataType::Integer) | (DataType::Integer, DataType::Boolean) => {
            DataType::Integer
        }
        _ => DataType::Text,
    }
}

fn parse_cell(cell: &str, ty: DataType, null_str: &str) -> Value {
    let trimmed = cell.trim();
    if cell == null_str || trimmed.is_empty() && null_str.is_empty() {
        return Value::Null;
    }
    if !null_str.is_empty() && trimmed == null_str {
        return Value::Null;
    }
    match ty {
        DataType::Boolean => {
            if trimmed.eq_ignore_ascii_case("true") {
                Value::Boolean(true)
            } else if trimmed.eq_ignore_ascii_case("false") {
                Value::Boolean(false)
            } else {
                Value::Text(cell.to_string())
            }
        }
        DataType::Integer => trimmed
            .parse::<i64>()
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::Text(cell.to_string())),
        DataType::Float => trimmed
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(Value::Float)
            .unwrap_or_else(|| Value::Text(cell.to_string())),
        DataType::Text => Value::Text(cell.to_string()),
        DataType::Blob => {
            if let Some(hex) = trimmed
                .strip_prefix("\\x")
                .or_else(|| trimmed.strip_prefix("0x"))
                && let Ok(bytes) = super::migrate::decode_hex_bytes(hex)
            {
                return Value::Blob(bytes);
            }
            if !trimmed.is_empty()
                && trimmed.len().is_multiple_of(2)
                && trimmed.bytes().all(|b| b.is_ascii_hexdigit())
                && let Ok(bytes) = super::migrate::decode_hex_bytes(trimmed)
            {
                return Value::Blob(bytes);
            }
            Value::Blob(cell.as_bytes().to_vec())
        }
    }
}
