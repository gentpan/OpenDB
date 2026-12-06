//! Extended scalar, date/time, JSON, regex-glue, and statistical aggregate functions.
use super::expr::{compare, from_json, key, numeric, text, to_json, truth};
use super::*;
use chrono::{Datelike, Duration, Months, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use std::{
    cmp::Ordering as Cmp,
    collections::HashSet,
    sync::atomic::{AtomicU64, Ordering},
};

static PRNG_STATE: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);

#[derive(Clone, Copy, Debug)]
pub(super) struct IntervalSpec {
    pub months: i32,
    pub days: i64,
    pub micros: i64,
}

fn next_random_u64() -> u64 {
    let mut cur = PRNG_STATE.load(Ordering::Relaxed);
    loop {
        if cur == 0x9e37_79b9_7f4a_7c15 {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64);
            let _ = PRNG_STATE.compare_exchange_weak(
                cur,
                nanos ^ 0x517c_c1b7_2722_0a95,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
        cur = PRNG_STATE.load(Ordering::Relaxed);
        let mut z = cur.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        if PRNG_STATE
            .compare_exchange_weak(cur, z.wrapping_add(1), Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return z;
        }
    }
}

fn utc_now_naive() -> NaiveDateTime {
    let dur = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = i64::try_from(dur.as_secs()).unwrap_or(0);
    chrono::DateTime::from_timestamp(secs, dur.subsec_nanos()).map_or_else(
        || {
            NaiveDate::from_ymd_opt(1970, 1, 1)
                .expect("epoch")
                .and_hms_opt(0, 0, 0)
                .expect("midnight")
        },
        |dt| dt.naive_utc(),
    )
}

pub(super) fn parse_naive_dt(v: &Value) -> Result<NaiveDateTime> {
    match v {
        Value::Integer(ts) => chrono::DateTime::from_timestamp(*ts, 0)
            .map(|dt| dt.naive_utc())
            .ok_or_else(|| Error::Invalid("timestamp out of range".into())),
        Value::Float(f) if f.is_finite() => {
            let secs = f.trunc() as i64;
            let nanos = ((f.fract().abs()) * 1_000_000_000.0).round() as u32;
            let nanos = nanos.min(999_999_999);
            chrono::DateTime::from_timestamp(secs, nanos)
                .map(|dt| dt.naive_utc())
                .ok_or_else(|| Error::Invalid("timestamp out of range".into()))
        }
        Value::Text(s) => parse_dt_str(s.trim()),
        _ => Err(Error::Invalid("invalid date/timestamp operand".into())),
    }
}

fn parse_dt_str(s: &str) -> Result<NaiveDateTime> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(dt.naive_utc());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(dt);
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(d.and_hms_opt(0, 0, 0).expect("midnight"));
    }
    if let Ok(t) = NaiveTime::parse_from_str(s, "%H:%M:%S%.f") {
        let today = utc_now_naive().date();
        return Ok(today.and_time(t));
    }
    Err(Error::Invalid(format!("cannot parse timestamp: {s}")))
}

pub(crate) fn format_dt(dt: NaiveDateTime) -> String {
    let nanos = dt.and_utc().timestamp_subsec_nanos();
    if nanos == 0 {
        dt.format("%Y-%m-%d %H:%M:%S").to_string()
    } else {
        let ms = dt.format("%Y-%m-%d %H:%M:%S%.f").to_string();
        ms.trim_end_matches('0').trim_end_matches('.').to_string()
    }
}

pub(super) fn parse_interval(
    spec: &str,
    unit: Option<&ast::DateTimeField>,
) -> Result<IntervalSpec> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err(Error::Invalid("empty INTERVAL".into()));
    }
    if let Some(u) = unit {
        let num_str = trimmed;
        if let Ok(n) = num_str.parse::<i64>() {
            return interval_from_unit(n, &u.to_string().to_ascii_lowercase());
        }
    }
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.is_empty() || !parts.len().is_multiple_of(2) {
        if let Ok(t) = NaiveTime::parse_from_str(trimmed, "%H:%M:%S") {
            let micros =
                ((t.hour() as i64) * 3600 + (t.minute() as i64) * 60 + (t.second() as i64))
                    * 1_000_000;
            return Ok(IntervalSpec {
                months: 0,
                days: 0,
                micros,
            });
        }
        return Err(Error::Invalid(format!("invalid INTERVAL '{spec}'")));
    }
    let mut total = IntervalSpec {
        months: 0,
        days: 0,
        micros: 0,
    };
    for pair in parts.as_chunks::<2>().0 {
        let qty: i64 = pair[0]
            .parse()
            .map_err(|_| Error::Invalid(format!("invalid INTERVAL number '{}'", pair[0])))?;
        let part = interval_from_unit(qty, &pair[1].to_ascii_lowercase())?;
        total.months = total
            .months
            .checked_add(part.months)
            .ok_or_else(|| Error::Invalid("INTERVAL overflow".into()))?;
        total.days = total
            .days
            .checked_add(part.days)
            .ok_or_else(|| Error::Invalid("INTERVAL overflow".into()))?;
        total.micros = total
            .micros
            .checked_add(part.micros)
            .ok_or_else(|| Error::Invalid("INTERVAL overflow".into()))?;
    }
    Ok(total)
}

fn interval_from_unit(qty: i64, unit: &str) -> Result<IntervalSpec> {
    let mut spec = IntervalSpec {
        months: 0,
        days: 0,
        micros: 0,
    };
    match unit {
        "year" | "years" | "yr" | "yrs" | "y" => {
            spec.months = i32::try_from(qty.saturating_mul(12))
                .map_err(|_| Error::Invalid("INTERVAL years overflow".into()))?;
        }
        "quarter" | "quarters" => {
            spec.months = i32::try_from(qty.saturating_mul(3))
                .map_err(|_| Error::Invalid("INTERVAL quarters overflow".into()))?;
        }
        "month" | "months" | "mon" | "mons" => {
            spec.months = i32::try_from(qty)
                .map_err(|_| Error::Invalid("INTERVAL months overflow".into()))?;
        }
        "week" | "weeks" | "wk" | "wks" | "w" => {
            spec.days = qty
                .checked_mul(7)
                .ok_or_else(|| Error::Invalid("INTERVAL weeks overflow".into()))?;
        }
        "day" | "days" | "d" => spec.days = qty,
        "hour" | "hours" | "hr" | "hrs" | "h" => {
            spec.micros = qty
                .checked_mul(3_600_000_000)
                .ok_or_else(|| Error::Invalid("INTERVAL hours overflow".into()))?;
        }
        "minute" | "minutes" | "min" | "mins" | "m" => {
            spec.micros = qty
                .checked_mul(60_000_000)
                .ok_or_else(|| Error::Invalid("INTERVAL minutes overflow".into()))?;
        }
        "second" | "seconds" | "sec" | "secs" | "s" => {
            spec.micros = qty
                .checked_mul(1_000_000)
                .ok_or_else(|| Error::Invalid("INTERVAL seconds overflow".into()))?;
        }
        "millisecond" | "milliseconds" | "ms" => {
            spec.micros = qty
                .checked_mul(1_000)
                .ok_or_else(|| Error::Invalid("INTERVAL ms overflow".into()))?;
        }
        "microsecond" | "microseconds" | "us" => spec.micros = qty,
        _ => return Err(Error::Invalid(format!("unknown INTERVAL unit '{unit}'"))),
    }
    Ok(spec)
}

pub(super) fn apply_interval(
    dt: NaiveDateTime,
    interval: IntervalSpec,
    subtract: bool,
) -> Result<NaiveDateTime> {
    let sign = if subtract { -1 } else { 1 };
    let m = interval.months * sign;
    let d = interval.days * (sign as i64);
    let us = interval.micros * (sign as i64);

    let shifted_date = if m >= 0 {
        dt.date().checked_add_months(Months::new(m as u32))
    } else {
        dt.date().checked_sub_months(Months::new((-m) as u32))
    }
    .ok_or_else(|| Error::Invalid("timestamp out of range after month shift".into()))?;

    let mut out = shifted_date.and_time(dt.time());
    out = out
        .checked_add_signed(Duration::days(d))
        .ok_or_else(|| Error::Invalid("timestamp out of range after day shift".into()))?;
    out = out
        .checked_add_signed(Duration::microseconds(us))
        .ok_or_else(|| Error::Invalid("timestamp out of range after microsecond shift".into()))?;
    Ok(out)
}

pub(super) fn eval_date_part(part: &str, v: &Value) -> Result<Value> {
    if *v == Value::Null {
        return Ok(Value::Null);
    }
    let dt = parse_naive_dt(v)?;
    let p = part.trim().to_ascii_lowercase();
    Ok(match p.as_str() {
        "year" | "years" => Value::Integer(i64::from(dt.year())),
        "quarter" | "quarters" => Value::Integer(i64::from((dt.month0() / 3) + 1)),
        "month" | "months" => Value::Integer(i64::from(dt.month())),
        "week" | "weeks" => Value::Integer(i64::from(dt.iso_week().week())),
        "day" | "days" => Value::Integer(i64::from(dt.day())),
        "dow" | "dayofweek" => Value::Integer(i64::from(dt.weekday().num_days_from_sunday())),
        "isodow" => Value::Integer(i64::from(dt.weekday().num_days_from_monday() + 1)),
        "doy" | "dayofyear" => Value::Integer(i64::from(dt.ordinal())),
        "hour" | "hours" => Value::Integer(i64::from(dt.hour())),
        "minute" | "minutes" => Value::Integer(i64::from(dt.minute())),
        "second" | "seconds" => Value::Integer(i64::from(dt.second())),
        "epoch" => {
            let utc = dt.and_utc();
            if utc.timestamp_subsec_nanos() == 0 {
                Value::Integer(utc.timestamp())
            } else {
                Value::Float(utc.timestamp() as f64 + (utc.timestamp_subsec_nanos() as f64 / 1e9))
            }
        }
        "century" => Value::Integer(i64::from((dt.year() - 1) / 100 + 1)),
        "decade" => Value::Integer(i64::from(dt.year() / 10)),
        _ => return Err(Error::Invalid(format!("unsupported date part '{part}'"))),
    })
}

pub(super) fn eval_date_trunc(part: &str, v: &Value) -> Result<Value> {
    if *v == Value::Null {
        return Ok(Value::Null);
    }
    let dt = parse_naive_dt(v)?;
    let truncated = match part.trim().to_ascii_lowercase().as_str() {
        "year" | "years" => {
            NaiveDate::from_ymd_opt(dt.year(), 1, 1).and_then(|d| d.and_hms_opt(0, 0, 0))
        }
        "quarter" | "quarters" => {
            let qm = ((dt.month() - 1) / 3) * 3 + 1;
            NaiveDate::from_ymd_opt(dt.year(), qm, 1).and_then(|d| d.and_hms_opt(0, 0, 0))
        }
        "month" | "months" => {
            NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1).and_then(|d| d.and_hms_opt(0, 0, 0))
        }
        "week" | "weeks" => {
            let days_from_mon = i64::from(dt.weekday().num_days_from_monday());
            dt.date()
                .checked_sub_signed(Duration::days(days_from_mon))
                .and_then(|d| d.and_hms_opt(0, 0, 0))
        }
        "day" | "days" => dt.date().and_hms_opt(0, 0, 0),
        "hour" | "hours" => dt.date().and_hms_opt(dt.hour(), 0, 0),
        "minute" | "minutes" => dt.date().and_hms_opt(dt.hour(), dt.minute(), 0),
        "second" | "seconds" => dt.date().and_hms_opt(dt.hour(), dt.minute(), dt.second()),
        _ => {
            return Err(Error::Invalid(format!(
                "unsupported DATE_TRUNC part '{part}'"
            )));
        }
    }
    .ok_or_else(|| Error::Invalid("DATE_TRUNC out of range".into()))?;
    Ok(Value::Text(format_dt(truncated)))
}

pub(super) fn eval_date_diff(part: &str, start: &Value, end: &Value) -> Result<Value> {
    if *start == Value::Null || *end == Value::Null {
        return Ok(Value::Null);
    }
    let s = parse_naive_dt(start)?;
    let e = parse_naive_dt(end)?;
    let dur = e.signed_duration_since(s);
    Ok(Value::Integer(
        match part.trim().to_ascii_lowercase().as_str() {
            "year" | "years" => i64::from(e.year() - s.year()),
            "quarter" | "quarters" => {
                let eq = i64::from(e.year()) * 4 + i64::from((e.month() - 1) / 3);
                let sq = i64::from(s.year()) * 4 + i64::from((s.month() - 1) / 3);
                eq - sq
            }
            "month" | "months" => {
                (i64::from(e.year()) * 12 + i64::from(e.month()))
                    - (i64::from(s.year()) * 12 + i64::from(s.month()))
            }
            "week" | "weeks" => {
                let sw = s
                    .date()
                    .checked_sub_signed(Duration::days(i64::from(
                        s.weekday().num_days_from_monday(),
                    )))
                    .unwrap_or(s.date());
                let ew = e
                    .date()
                    .checked_sub_signed(Duration::days(i64::from(
                        e.weekday().num_days_from_monday(),
                    )))
                    .unwrap_or(e.date());
                ew.signed_duration_since(sw).num_days() / 7
            }
            "day" | "days" => e.date().signed_duration_since(s.date()).num_days(),
            "hour" | "hours" => dur.num_hours(),
            "minute" | "minutes" => dur.num_minutes(),
            "second" | "seconds" => dur.num_seconds(),
            _ => {
                return Err(Error::Invalid(format!(
                    "unsupported DATE_DIFF part '{part}'"
                )));
            }
        },
    ))
}

pub(super) fn json_arrow(doc: &Value, path_key: &Value, unquote: bool) -> Result<Value> {
    if *doc == Value::Null || *path_key == Value::Null {
        return Ok(Value::Null);
    }
    let mut json: serde_json::Value =
        serde_json::from_str(&text(doc)).map_err(|_| Error::Invalid("malformed JSON".into()))?;
    match path_key {
        Value::Integer(idx) => {
            let Some(arr) = json.as_array() else {
                return Ok(Value::Null);
            };
            let pos = if *idx >= 0 {
                usize::try_from(*idx).ok()
            } else {
                arr.len().checked_sub(idx.unsigned_abs() as usize)
            };
            let Some(next) = pos.and_then(|i| arr.get(i)) else {
                return Ok(Value::Null);
            };
            json = next.clone();
        }
        Value::Text(p) => {
            if p == "$" {
                // root
            } else if let Some(rest) = p.strip_prefix("$.") {
                for seg in rest.split('.') {
                    if let Some((field, bracket)) = seg.split_once('[') {
                        if !field.is_empty() {
                            let Some(next) = json.get(field) else {
                                return Ok(Value::Null);
                            };
                            json = next.clone();
                        }
                        if let Some(idx_str) = bracket.strip_suffix(']')
                            && let Ok(i) = idx_str.parse::<usize>()
                        {
                            let Some(next) = json.get(i) else {
                                return Ok(Value::Null);
                            };
                            json = next.clone();
                        } else {
                            return Ok(Value::Null);
                        }
                    } else if let Some(next) = json.get(seg) {
                        json = next.clone();
                    } else {
                        return Ok(Value::Null);
                    }
                }
            } else if let Some(rest) = p.strip_prefix("$[")
                && let Some(idx_str) = rest.strip_suffix(']')
                && let Ok(i) = idx_str.parse::<usize>()
            {
                let Some(next) = json.get(i) else {
                    return Ok(Value::Null);
                };
                json = next.clone();
            } else {
                // DuckDB bare key lookup
                let Some(next) = json.get(p) else {
                    return Ok(Value::Null);
                };
                json = next.clone();
            }
        }
        _ => return Ok(Value::Null),
    }
    if unquote {
        Ok(from_json(&json))
    } else if json.is_null() {
        Ok(Value::Null)
    } else {
        Ok(Value::Text(json.to_string()))
    }
}

pub(super) fn eval_cast_value(
    v: Value,
    data_type: &ast::DataType,
    try_cast: bool,
) -> Result<Value> {
    if v == Value::Null {
        return Ok(Value::Null);
    }
    let res = cast_value_inner(v, data_type);
    if try_cast {
        match res {
            Ok(val) => Ok(val),
            Err(e @ (Error::Cancelled | Error::Io(_))) => Err(e),
            Err(_) => Ok(Value::Null),
        }
    } else {
        res
    }
}

fn cast_value_inner(v: Value, data_type: &ast::DataType) -> Result<Value> {
    let t = data_type.to_string().to_ascii_lowercase();
    let base = t.split('(').next().unwrap_or(t.as_str()).trim();
    if base.contains("char") || base == "text" || base == "string" {
        Ok(Value::Text(text(&v)))
    } else if base == "boolean" || base == "bool" {
        match v {
            Value::Boolean(b) => Ok(Value::Boolean(b)),
            Value::Integer(i) => Ok(Value::Boolean(i != 0)),
            Value::Float(f) if f.is_finite() => Ok(Value::Boolean(f != 0.0)),
            Value::Text(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "1" | "yes" | "on" => Ok(Value::Boolean(true)),
                "false" | "f" | "0" | "no" | "off" => Ok(Value::Boolean(false)),
                _ => Err(Error::Invalid("boolean CAST".into())),
            },
            _ => Err(Error::Invalid("boolean CAST".into())),
        }
    } else if base == "blob" || base == "bytea" || base == "varbinary" {
        match v {
            Value::Blob(b) => Ok(Value::Blob(b)),
            Value::Text(s) => Ok(Value::Blob(s.into_bytes())),
            _ => Err(Error::Invalid("blob CAST".into())),
        }
    } else if base == "date" {
        let dt = parse_naive_dt(&v)?;
        Ok(Value::Text(dt.date().format("%Y-%m-%d").to_string()))
    } else if base == "timestamp" || base == "datetime" {
        let dt = parse_naive_dt(&v)?;
        Ok(Value::Text(format_dt(dt)))
    } else if base.contains("int") {
        match v {
            Value::Integer(i) => Ok(Value::Integer(i)),
            Value::Boolean(b) => Ok(Value::Integer(i64::from(b))),
            Value::Float(f) if f >= i64::MIN as f64 && f < (i64::MAX as f64) => {
                Ok(Value::Integer(f as i64))
            }
            Value::Text(s) => Ok(Value::Integer(
                s.trim()
                    .parse()
                    .map_err(|_| Error::Invalid("integer CAST".into()))?,
            )),
            _ => Err(Error::Invalid("integer CAST".into())),
        }
    } else if base.contains("double")
        || base == "real"
        || base.contains("float")
        || base == "numeric"
        || base == "decimal"
    {
        let f = match v {
            Value::Text(s) => s
                .trim()
                .parse()
                .map_err(|_| Error::Invalid("float CAST".into()))?,
            Value::Boolean(b) => {
                if b {
                    1.0
                } else {
                    0.0
                }
            }
            other => numeric(&other)?,
        };
        if !f.is_finite() {
            return Err(Error::Invalid("nonfinite CAST".into()));
        }
        Ok(Value::Float(f))
    } else {
        unsupported("CAST type")
    }
}

pub(super) fn trim_str(s: &str, chars: Option<&str>, mode: Option<ast::TrimWhereField>) -> String {
    let predicate = |c: char| -> bool {
        match chars {
            Some(set) => set.contains(c),
            None => c == ' ',
        }
    };
    match mode {
        Some(ast::TrimWhereField::Leading) => s.trim_start_matches(predicate).to_string(),
        Some(ast::TrimWhereField::Trailing) => s.trim_end_matches(predicate).to_string(),
        _ => s.trim_matches(predicate).to_string(),
    }
}

pub(super) fn scalar_ext(name: &str, v: &[Value]) -> Result<Value> {
    // Functions that allow NULL arguments
    match name {
        "concat" => {
            let mut out = String::new();
            for val in v {
                if *val != Value::Null {
                    out.push_str(&text(val));
                }
            }
            return Ok(Value::Text(out));
        }
        "concat_ws" => {
            let [sep, rest @ ..] = v else {
                return Err(Error::Invalid("CONCAT_WS requires separator".into()));
            };
            if *sep == Value::Null {
                return Ok(Value::Null);
            }
            let sep_s = text(sep);
            let pieces: Vec<String> = rest
                .iter()
                .filter(|x| **x != Value::Null)
                .map(text)
                .collect();
            return Ok(Value::Text(pieces.join(&sep_s)));
        }
        "greatest" | "least" => {
            if v.is_empty() {
                return Err(Error::Invalid("GREATEST/LEAST requires arguments".into()));
            }
            let is_greatest = name == "greatest";
            let mut best: Option<Value> = None;
            for item in v {
                if *item == Value::Null {
                    continue;
                }
                best = Some(match best {
                    None => item.clone(),
                    Some(cur) => {
                        let c = compare(item, &cur)?;
                        if (is_greatest && c.is_gt()) || (!is_greatest && c.is_lt()) {
                            item.clone()
                        } else {
                            cur
                        }
                    }
                });
            }
            return Ok(best.unwrap_or(Value::Null));
        }
        "json_array" => {
            let arr: Vec<serde_json::Value> = v.iter().map(to_json).collect();
            return Ok(Value::Text(
                serde_json::to_string(&arr)
                    .map_err(|_| Error::Invalid("JSON serialization error".into()))?,
            ));
        }
        "json_object" => {
            if !v.len().is_multiple_of(2) {
                return Err(Error::Invalid("JSON_OBJECT requires even arguments".into()));
            }
            let mut map = serde_json::Map::new();
            for pair in v.as_chunks::<2>().0 {
                if pair[0] == Value::Null {
                    return Err(Error::Invalid("JSON_OBJECT key cannot be NULL".into()));
                }
                map.insert(text(&pair[0]), to_json(&pair[1]));
            }
            return Ok(Value::Text(
                serde_json::to_string(&serde_json::Value::Object(map))
                    .map_err(|_| Error::Invalid("JSON serialization error".into()))?,
            ));
        }
        "to_json" => {
            if v.len() != 1 {
                return Err(Error::Invalid("TO_JSON expects 1 argument".into()));
            }
            return Ok(Value::Text(to_json(&v[0]).to_string()));
        }
        _ => {}
    }

    if !matches!(
        name,
        "json_extract" | "json_type" | "json_valid" | "json_array_length" | "json_keys"
    ) && v.contains(&Value::Null)
    {
        return Ok(Value::Null);
    }

    match (name, v) {
        ("current_date", []) => Ok(Value::Text(
            utc_now_naive().date().format("%Y-%m-%d").to_string(),
        )),
        ("current_time", []) => Ok(Value::Text(
            utc_now_naive().time().format("%H:%M:%S").to_string(),
        )),
        ("current_timestamp" | "localtime" | "localtimestamp" | "now", []) => Ok(Value::Text(
            utc_now_naive().format("%Y-%m-%d %H:%M:%S").to_string(),
        )),
        ("date", [x]) => Ok(Value::Text(
            parse_naive_dt(x)?.date().format("%Y-%m-%d").to_string(),
        )),
        ("time", [x]) => Ok(Value::Text(
            parse_naive_dt(x)?.time().format("%H:%M:%S").to_string(),
        )),
        ("datetime", [x]) => Ok(Value::Text(format_dt(parse_naive_dt(x)?))),
        ("to_timestamp", [x]) => Ok(Value::Text(format_dt(parse_naive_dt(x)?))),
        ("epoch" | "unixepoch", [x]) => eval_date_part("epoch", x),
        ("date_trunc", [Value::Text(part), x]) => eval_date_trunc(part, x),
        ("date_part", [Value::Text(part), x]) => eval_date_part(part, x),
        ("date_diff" | "datediff", [Value::Text(part), a, b]) => eval_date_diff(part, a, b),
        ("strftime", [a, b]) => {
            let (fmt, val) = match (a, b) {
                (Value::Text(fa), _) if fa.contains('%') => (fa.as_str(), b),
                (_, Value::Text(fb)) if fb.contains('%') => (fb.as_str(), a),
                (Value::Text(fa), _) => (fa.as_str(), b),
                _ => return Err(Error::Invalid("STRFTIME format must be text".into())),
            };
            let dt = parse_naive_dt(val)?;
            if chrono::format::StrftimeItems::new(fmt)
                .any(|i| matches!(i, chrono::format::Item::Error))
            {
                return Ok(Value::Null);
            }
            Ok(Value::Text(dt.format(fmt).to_string()))
        }
        ("strptime", [Value::Text(s), Value::Text(fmt)]) => {
            let dt = NaiveDateTime::parse_from_str(s.trim(), fmt)
                .or_else(|_| {
                    NaiveDate::parse_from_str(s.trim(), fmt)
                        .map(|d| d.and_hms_opt(0, 0, 0).expect("midnight"))
                })
                .map_err(|_| Error::Invalid("STRPTIME parse failure".into()))?;
            Ok(Value::Text(format_dt(dt)))
        }
        // String functions
        ("trim" | "btrim", [s, chars]) => {
            Ok(Value::Text(trim_str(&text(s), Some(&text(chars)), None)))
        }
        ("ltrim", [s]) => Ok(Value::Text(trim_str(
            &text(s),
            None,
            Some(ast::TrimWhereField::Leading),
        ))),
        ("ltrim", [s, chars]) => Ok(Value::Text(trim_str(
            &text(s),
            Some(&text(chars)),
            Some(ast::TrimWhereField::Leading),
        ))),
        ("rtrim", [s]) => Ok(Value::Text(trim_str(
            &text(s),
            None,
            Some(ast::TrimWhereField::Trailing),
        ))),
        ("rtrim", [s, chars]) => Ok(Value::Text(trim_str(
            &text(s),
            Some(&text(chars)),
            Some(ast::TrimWhereField::Trailing),
        ))),
        ("char_length" | "character_length", [s]) => {
            Ok(Value::Integer(text(s).chars().count() as i64))
        }
        ("octet_length", [Value::Blob(b)]) => Ok(Value::Integer(b.len() as i64)),
        ("octet_length", [s]) => Ok(Value::Integer(text(s).len() as i64)),
        ("bit_length", [Value::Blob(b)]) => Ok(Value::Integer((b.len() * 8) as i64)),
        ("bit_length", [s]) => Ok(Value::Integer((text(s).len() * 8) as i64)),
        ("split_part", [s, delim, Value::Integer(idx)]) => {
            let s = text(s);
            let d = text(delim);
            if *idx == 0 {
                return Err(Error::Invalid("SPLIT_PART index cannot be zero".into()));
            }
            let parts: Vec<&str> = if d.is_empty() {
                vec![s.as_str()]
            } else {
                s.split(&d).collect()
            };
            let picked = if *idx > 0 {
                parts.get((*idx - 1) as usize).copied().unwrap_or("")
            } else {
                let rev = idx.unsigned_abs() as usize;
                parts
                    .len()
                    .checked_sub(rev)
                    .and_then(|p| parts.get(p))
                    .copied()
                    .unwrap_or("")
            };
            Ok(Value::Text(picked.to_string()))
        }
        ("reverse", [s]) => Ok(Value::Text(text(s).chars().rev().collect())),
        ("repeat", [s, Value::Integer(n)]) => {
            if *n < 0 {
                return Err(Error::Invalid("REPEAT count must be non-negative".into()));
            }
            let s = text(s);
            let count = usize::try_from(*n).unwrap_or(usize::MAX);
            if s.len().saturating_mul(count) > 16 * 1024 * 1024 {
                return Err(Error::Invalid("REPEAT output exceeds 16 MiB".into()));
            }
            Ok(Value::Text(s.repeat(count)))
        }
        ("lpad" | "rpad", [s, Value::Integer(width), rest @ ..]) if rest.len() <= 1 => {
            if *width < 0 {
                return Ok(Value::Text(String::new()));
            }
            let target = usize::try_from(*width).unwrap_or(usize::MAX).min(1_048_576);
            let pad = rest.first().map_or_else(|| " ".to_string(), text);
            let pad_chars: Vec<char> = if pad.is_empty() {
                vec![' ']
            } else {
                pad.chars().collect()
            };
            let chars: Vec<char> = text(s).chars().collect();
            if chars.len() >= target {
                return Ok(Value::Text(chars[..target].iter().collect()));
            }
            let need = target - chars.len();
            let mut pad_buf = Vec::with_capacity(need);
            for i in 0..need {
                pad_buf.push(pad_chars[i % pad_chars.len()]);
            }
            let out: String = if name == "lpad" {
                pad_buf.into_iter().chain(chars).collect()
            } else {
                chars.into_iter().chain(pad_buf).collect()
            };
            Ok(Value::Text(out))
        }
        ("left", [s, Value::Integer(n)]) => {
            let chars: Vec<char> = text(s).chars().collect();
            let take = if *n >= 0 {
                (*n as usize).min(chars.len())
            } else {
                chars.len().saturating_sub(n.unsigned_abs() as usize)
            };
            Ok(Value::Text(chars[..take].iter().collect()))
        }
        ("right", [s, Value::Integer(n)]) => {
            let chars: Vec<char> = text(s).chars().collect();
            let take = if *n >= 0 {
                (*n as usize).min(chars.len())
            } else {
                chars.len().saturating_sub(n.unsigned_abs() as usize)
            };
            Ok(Value::Text(chars[chars.len() - take..].iter().collect()))
        }
        ("replace", [s, from, to]) => {
            let s = text(s);
            let from = text(from);
            let to = text(to);
            if from.is_empty() {
                Ok(Value::Text(s))
            } else {
                Ok(Value::Text(s.replace(&from, &to)))
            }
        }
        ("starts_with" | "prefix", [s, p]) => Ok(Value::Boolean(text(s).starts_with(&text(p)))),
        ("ends_with" | "suffix", [s, p]) => Ok(Value::Boolean(text(s).ends_with(&text(p)))),
        ("contains", [s, sub]) => Ok(Value::Boolean(text(s).contains(&text(sub)))),
        ("strpos" | "instr" | "position", [a, b]) => {
            // Note: STRPOS(haystack, needle) / INSTR(haystack, needle) vs POSITION handled in eval_inner
            let hay = text(a);
            let ned = text(b);
            let pos = if ned.is_empty() {
                1
            } else if let Some(byte_idx) = hay.find(&ned) {
                (hay[..byte_idx].chars().count() + 1) as i64
            } else {
                0
            };
            Ok(Value::Integer(pos))
        }
        ("ascii", [s]) => Ok(text(s)
            .chars()
            .next()
            .map_or(Value::Integer(0), |c| Value::Integer(c as u32 as i64))),
        ("chr", [Value::Integer(code)]) => {
            let c = u32::try_from(*code)
                .ok()
                .and_then(char::from_u32)
                .ok_or_else(|| Error::Invalid("invalid CHR codepoint".into()))?;
            Ok(Value::Text(c.to_string()))
        }
        ("hex", [Value::Blob(b)]) => {
            Ok(Value::Text(b.iter().map(|x| format!("{x:02X}")).collect()))
        }
        ("hex", [Value::Integer(i)]) => Ok(Value::Text(format!("{i:X}"))),
        ("hex", [s]) => Ok(Value::Text(
            text(s)
                .as_bytes()
                .iter()
                .map(|x| format!("{x:02X}"))
                .collect(),
        )),
        ("unhex", [Value::Text(s)]) => {
            if !s.len().is_multiple_of(2) || !s.is_ascii() {
                return Err(Error::Invalid("invalid UNHEX input".into()));
            }
            let bytes: Result<Vec<u8>> = (0..s.len())
                .step_by(2)
                .map(|i| {
                    u8::from_str_radix(&s[i..i + 2], 16)
                        .map_err(|_| Error::Invalid("invalid UNHEX hex digit".into()))
                })
                .collect();
            Ok(Value::Blob(bytes?))
        }
        ("initcap", [s]) => {
            let mut out = String::new();
            let mut new_word = true;
            for ch in text(s).chars() {
                if ch.is_alphanumeric() {
                    if new_word {
                        for uc in ch.to_uppercase() {
                            out.push(uc);
                        }
                        new_word = false;
                    } else {
                        for lc in ch.to_lowercase() {
                            out.push(lc);
                        }
                    }
                } else {
                    out.push(ch);
                    new_word = true;
                }
            }
            Ok(Value::Text(out))
        }
        ("translate", [s, from, to]) => {
            let fc: Vec<char> = text(from).chars().collect();
            let tc: Vec<char> = text(to).chars().collect();
            let mut out = String::new();
            for ch in text(s).chars() {
                if let Some(pos) = fc.iter().position(|&c| c == ch) {
                    if let Some(&rep) = tc.get(pos) {
                        out.push(rep);
                    }
                } else {
                    out.push(ch);
                }
            }
            Ok(Value::Text(out))
        }
        ("printf" | "format", [Value::Text(fmt), args @ ..]) => eval_printf(fmt, args),
        // Math functions
        ("pi", []) => Ok(Value::Float(std::f64::consts::PI)),
        ("random", []) => {
            let u = (next_random_u64() >> 11) as f64 / ((1u64 << 53) as f64);
            Ok(Value::Float(u))
        }
        ("power" | "pow", [a, b]) => finite_float(numeric(a)?.powf(numeric(b)?)),
        ("sqrt", [a]) => {
            let x = numeric(a)?;
            if x < 0.0 {
                return Err(Error::Invalid("SQRT domain error".into()));
            }
            finite_float(x.sqrt())
        }
        ("cbrt", [a]) => finite_float(numeric(a)?.cbrt()),
        ("exp", [a]) => finite_float(numeric(a)?.exp()),
        ("ln", [a]) => {
            let x = numeric(a)?;
            if x <= 0.0 {
                return Err(Error::Invalid("LN domain error".into()));
            }
            finite_float(x.ln())
        }
        ("log" | "log10", [a]) => {
            let x = numeric(a)?;
            if x <= 0.0 {
                return Err(Error::Invalid("LOG10 domain error".into()));
            }
            finite_float(x.log10())
        }
        ("log2", [a]) => {
            let x = numeric(a)?;
            if x <= 0.0 {
                return Err(Error::Invalid("LOG2 domain error".into()));
            }
            finite_float(x.log2())
        }
        ("log", [base, a]) => {
            let b = numeric(base)?;
            let x = numeric(a)?;
            if b <= 0.0 || b == 1.0 || x <= 0.0 {
                return Err(Error::Invalid("LOG domain error".into()));
            }
            finite_float(x.log(b))
        }
        ("sin", [a]) => finite_float(numeric(a)?.sin()),
        ("cos", [a]) => finite_float(numeric(a)?.cos()),
        ("tan", [a]) => finite_float(numeric(a)?.tan()),
        ("asin", [a]) => finite_float(numeric(a)?.asin()),
        ("acos", [a]) => finite_float(numeric(a)?.acos()),
        ("atan", [a]) => finite_float(numeric(a)?.atan()),
        ("atan2", [y, x]) => finite_float(numeric(y)?.atan2(numeric(x)?)),
        ("degrees", [a]) => finite_float(numeric(a)?.to_degrees()),
        ("radians", [a]) => finite_float(numeric(a)?.to_radians()),
        ("sign", [Value::Integer(i)]) => Ok(Value::Integer(i.signum())),
        ("sign", [a]) => {
            let x = numeric(a)?;
            Ok(Value::Float(if x > 0.0 {
                1.0
            } else if x < 0.0 {
                -1.0
            } else {
                0.0
            }))
        }
        ("trunc", [a]) => finite_float(numeric(a)?.trunc()),
        ("trunc", [a, Value::Integer(digits)]) => {
            let factor = 10f64.powi(i32::try_from(*digits).unwrap_or(0).clamp(-30, 30));
            finite_float((numeric(a)? * factor).trunc() / factor)
        }
        ("round", [a, Value::Integer(digits)]) => {
            let factor = 10f64.powi(i32::try_from(*digits).unwrap_or(0).clamp(-30, 30));
            finite_float((numeric(a)? * factor).round() / factor)
        }
        ("mod", [Value::Integer(a), Value::Integer(b)]) => {
            if *b == 0 {
                Ok(Value::Null)
            } else {
                Ok(Value::Integer(a % b))
            }
        }
        ("mod", [a, b]) => {
            let bv = numeric(b)?;
            if bv == 0.0 {
                Ok(Value::Null)
            } else {
                finite_float(numeric(a)? % bv)
            }
        }
        ("isnan", [Value::Float(f)]) => Ok(Value::Boolean(f.is_nan())),
        ("isnan", [_]) => Ok(Value::Boolean(false)),
        ("isinf", [Value::Float(f)]) => Ok(Value::Boolean(f.is_infinite())),
        ("isinf", [_]) => Ok(Value::Boolean(false)),
        ("isfinite", [Value::Float(f)]) => Ok(Value::Boolean(f.is_finite())),
        ("isfinite", [Value::Integer(_)]) => Ok(Value::Boolean(true)),
        ("unix_timestamp", []) => Ok(Value::Integer(utc_now_naive().and_utc().timestamp())),
        ("unix_timestamp", [x]) => Ok(Value::Integer(parse_naive_dt(x)?.and_utc().timestamp())),
        ("from_unixtime", [x]) => Ok(Value::Text(format_dt(parse_naive_dt(x)?))),
        ("from_unixtime", [x, Value::Text(fmt)]) => {
            let dt = parse_naive_dt(x)?;
            if chrono::format::StrftimeItems::new(fmt)
                .any(|i| matches!(i, chrono::format::Item::Error))
            {
                return Ok(Value::Null);
            }
            Ok(Value::Text(dt.format(fmt).to_string()))
        }
        // JSON helpers
        ("json_array_length", [doc]) => json_array_length_impl(doc, None),
        ("json_array_length", [doc, Value::Text(path)]) => {
            json_array_length_impl(doc, Some(path.as_str()))
        }
        ("json_keys", [doc]) => json_keys_impl(doc, None),
        ("json_keys", [doc, Value::Text(path)]) => json_keys_impl(doc, Some(path.as_str())),
        _ => unsupported(&format!("function {name} or its argument types")),
    }
}

fn finite_float(f: f64) -> Result<Value> {
    if f.is_nan() {
        return Err(Error::Invalid("numeric domain error (NaN)".into()));
    }
    if !f.is_finite() {
        return Err(Error::Invalid("floating point overflow".into()));
    }
    Ok(Value::Float(f))
}

fn json_array_length_impl(doc: &Value, path: Option<&str>) -> Result<Value> {
    if *doc == Value::Null {
        return Ok(Value::Null);
    }
    let target = if let Some(p) = path {
        let extracted = json_arrow(doc, &Value::Text(p.to_string()), false)?;
        let Value::Text(s) = extracted else {
            return Ok(Value::Null);
        };
        serde_json::from_str::<serde_json::Value>(&s)
            .map_err(|_| Error::Invalid("malformed JSON".into()))?
    } else {
        serde_json::from_str::<serde_json::Value>(&text(doc))
            .map_err(|_| Error::Invalid("malformed JSON".into()))?
    };
    Ok(target
        .as_array()
        .map_or(Value::Null, |a| Value::Integer(a.len() as i64)))
}

fn json_keys_impl(doc: &Value, path: Option<&str>) -> Result<Value> {
    if *doc == Value::Null {
        return Ok(Value::Null);
    }
    let target = if let Some(p) = path {
        let extracted = json_arrow(doc, &Value::Text(p.to_string()), false)?;
        let Value::Text(s) = extracted else {
            return Ok(Value::Null);
        };
        serde_json::from_str::<serde_json::Value>(&s)
            .map_err(|_| Error::Invalid("malformed JSON".into()))?
    } else {
        serde_json::from_str::<serde_json::Value>(&text(doc))
            .map_err(|_| Error::Invalid("malformed JSON".into()))?
    };
    let Some(obj) = target.as_object() else {
        return Ok(Value::Null);
    };
    let keys: Vec<serde_json::Value> = obj.keys().cloned().map(serde_json::Value::String).collect();
    Ok(Value::Text(serde_json::to_string(&keys).map_err(|_| {
        Error::Invalid("JSON serialization error".into())
    })?))
}

fn eval_printf(fmt: &str, args: &[Value]) -> Result<Value> {
    let chars: Vec<char> = fmt.chars().collect();
    let mut out = String::new();
    let mut i = 0usize;
    let mut arg_idx = 0usize;
    while i < chars.len() {
        if chars[i] != '%' {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        if i + 1 < chars.len() && chars[i + 1] == '%' {
            out.push('%');
            i += 2;
            continue;
        }
        i += 1;
        let mut zero_pad = false;
        while i < chars.len() && chars[i] == '0' {
            zero_pad = true;
            i += 1;
        }
        let mut width: Option<usize> = None;
        while i < chars.len() && chars[i].is_ascii_digit() {
            width = Some(width.unwrap_or(0) * 10 + (chars[i] as usize - '0' as usize));
            i += 1;
        }
        let mut prec: Option<usize> = None;
        if i < chars.len() && chars[i] == '.' {
            i += 1;
            let mut p = 0usize;
            while i < chars.len() && chars[i].is_ascii_digit() {
                p = p * 10 + (chars[i] as usize - '0' as usize);
                i += 1;
            }
            prec = Some(p);
        }
        let Some(&spec) = chars.get(i) else {
            return Err(Error::Invalid("incomplete PRINTF format".into()));
        };
        i += 1;
        let arg = args.get(arg_idx).unwrap_or(&Value::Null);
        arg_idx += 1;
        let formatted = match spec {
            's' => text(arg),
            'd' | 'i' => match arg {
                Value::Integer(n) => n.to_string(),
                Value::Float(f) => (*f as i64).to_string(),
                Value::Null => "0".into(),
                other => text(other),
            },
            'f' | 'F' => {
                let x = if *arg == Value::Null {
                    0.0
                } else {
                    numeric(arg)?
                };
                format!("{x:.prec$}", prec = prec.unwrap_or(6))
            }
            'x' | 'X' => {
                let n = match arg {
                    Value::Integer(n) => *n,
                    Value::Null => 0,
                    _ => numeric(arg)? as i64,
                };
                if spec == 'x' {
                    format!("{n:x}")
                } else {
                    format!("{n:X}")
                }
            }
            _ => {
                return Err(Error::Invalid(format!(
                    "unsupported PRINTF specifier %{spec}"
                )));
            }
        };
        if let Some(w) = width
            && formatted.len() < w
        {
            let ch = if zero_pad { '0' } else { ' ' };
            for _ in 0..(w - formatted.len()) {
                out.push(ch);
            }
        }
        out.push_str(&formatted);
    }
    Ok(Value::Text(out))
}

pub(super) fn statistical_aggregate(
    name: &str,
    values: &[Value],
    extra: &[Value],
    within_group_p: Option<f64>,
) -> Result<Value> {
    match name {
        "string_agg" | "group_concat" => {
            let mut joined = Vec::new();
            let mut sep: Option<String> = None;
            for (idx, val) in values.iter().enumerate() {
                if *val == Value::Null {
                    continue;
                }
                if sep.is_none()
                    && let Some(e) = extra.get(idx)
                    && *e != Value::Null
                {
                    sep = Some(text(e));
                }
                joined.push(text(val));
            }
            if joined.is_empty() {
                return Ok(Value::Null);
            }
            Ok(Value::Text(joined.join(sep.as_deref().unwrap_or(","))))
        }
        "bool_and" | "every" => {
            let mut seen = false;
            let mut all_true = true;
            for v in values {
                if let Some(b) = truth(v)? {
                    seen = true;
                    all_true &= b;
                }
            }
            Ok(if seen {
                Value::Boolean(all_true)
            } else {
                Value::Null
            })
        }
        "bool_or" => {
            let mut seen = false;
            let mut any_true = false;
            for v in values {
                if let Some(b) = truth(v)? {
                    seen = true;
                    any_true |= b;
                }
            }
            Ok(if seen {
                Value::Boolean(any_true)
            } else {
                Value::Null
            })
        }
        "any_value" | "first" => Ok(values
            .iter()
            .find(|v| **v != Value::Null)
            .cloned()
            .unwrap_or(Value::Null)),
        "last" => Ok(values
            .iter()
            .rev()
            .find(|v| **v != Value::Null)
            .cloned()
            .unwrap_or(Value::Null)),
        "arg_min" | "min_by" | "arg_max" | "max_by" => {
            let is_min = matches!(name, "arg_min" | "min_by");
            let mut best: Option<(&Value, &Value)> = None;
            for (val, ord) in values.iter().zip(extra.iter()) {
                if *val == Value::Null || *ord == Value::Null {
                    continue;
                }
                best = Some(match best {
                    None => (val, ord),
                    Some((bv, bo)) => {
                        let c = compare(ord, bo)?;
                        if (is_min && c.is_lt()) || (!is_min && c.is_gt()) {
                            (val, ord)
                        } else {
                            (bv, bo)
                        }
                    }
                });
            }
            Ok(best.map_or(Value::Null, |(v, _)| v.clone()))
        }
        "list" | "array_agg" => {
            let arr: Vec<serde_json::Value> = values.iter().map(to_json).collect();
            Ok(Value::Text(serde_json::to_string(&arr).map_err(|_| {
                Error::Invalid("LIST aggregate serialization".into())
            })?))
        }
        "stddev" | "stddev_samp" | "stddev_pop" | "variance" | "var_samp" | "var_pop" => {
            let is_pop = matches!(name, "stddev_pop" | "var_pop");
            let is_std = matches!(name, "stddev" | "stddev_samp" | "stddev_pop");
            let mut n = 0u64;
            let mut mean = 0.0f64;
            let mut m2 = 0.0f64;
            for v in values {
                if *v == Value::Null {
                    continue;
                }
                let x = numeric(v)?;
                n += 1;
                let delta = x - mean;
                mean += delta / (n as f64);
                let delta2 = x - mean;
                m2 += delta * delta2;
            }
            if n == 0 || (!is_pop && n < 2) {
                return Ok(Value::Null);
            }
            let denom = if is_pop { n as f64 } else { (n - 1) as f64 };
            let var = (m2 / denom).max(0.0);
            let res = if is_std { var.sqrt() } else { var };
            Ok(Value::Float(res))
        }
        "median" => {
            let mut nums = Vec::new();
            for v in values {
                if *v != Value::Null {
                    nums.push(numeric(v)?);
                }
            }
            if nums.is_empty() {
                return Ok(Value::Null);
            }
            nums.sort_by(|a, b| a.total_cmp(b));
            let mid = nums.len() / 2;
            let med = if nums.len().is_multiple_of(2) {
                0.5 * (nums[mid - 1] + nums[mid])
            } else {
                nums[mid]
            };
            Ok(Value::Float(med))
        }
        "percentile_cont" | "quantile_cont" | "quantile" => {
            let p = if let Some(p) = within_group_p {
                p
            } else if let Some(ev) = extra.iter().find(|v| **v != Value::Null) {
                numeric(ev)?
            } else {
                return Ok(Value::Null);
            };
            if !(0.0..=1.0).contains(&p) || !p.is_finite() {
                return Err(Error::Invalid(
                    "quantile fraction must be in [0.0, 1.0]".into(),
                ));
            }
            let mut nums = Vec::new();
            for v in values {
                if *v != Value::Null {
                    nums.push(numeric(v)?);
                }
            }
            if nums.is_empty() {
                return Ok(Value::Null);
            }
            nums.sort_by(|a, b| a.total_cmp(b));
            if nums.len() == 1 {
                return Ok(Value::Float(nums[0]));
            }
            let pos = p * ((nums.len() - 1) as f64);
            let lo = pos.floor() as usize;
            let hi = pos.ceil() as usize;
            let frac = pos - (lo as f64);
            let res = nums[lo] + frac * (nums[hi] - nums[lo]);
            Ok(Value::Float(res))
        }
        "percentile_disc" | "quantile_disc" => {
            let p = if let Some(p) = within_group_p {
                p
            } else if let Some(ev) = extra.iter().find(|v| **v != Value::Null) {
                numeric(ev)?
            } else {
                return Ok(Value::Null);
            };
            if !(0.0..=1.0).contains(&p) || !p.is_finite() {
                return Err(Error::Invalid(
                    "quantile fraction must be in [0.0, 1.0]".into(),
                ));
            }
            let mut nonnull: Vec<&Value> = values.iter().filter(|v| **v != Value::Null).collect();
            if nonnull.is_empty() {
                return Ok(Value::Null);
            }
            for x in &nonnull[1..] {
                compare(nonnull[0], x)?;
            }
            nonnull.sort_by(|a, b| compare(a, b).unwrap_or(Cmp::Equal));
            if p == 0.0 {
                return Ok(nonnull[0].clone());
            }
            let idx = ((p * (nonnull.len() as f64)).ceil() as usize)
                .saturating_sub(1)
                .min(nonnull.len() - 1);
            Ok(nonnull[idx].clone())
        }
        "approx_count_distinct" => hll_approx_count_distinct(values),
        _ => unsupported("aggregate"),
    }
}

/// Pure safe Rust HyperLogLog cardinality estimator (p=12, 4096 registers).
fn hll_approx_count_distinct(values: &[Value]) -> Result<Value> {
    const P: usize = 12;
    const M: usize = 1 << P; // 4096
    let mut regs = [0u8; M];
    let mut exact_check = HashSet::new();
    let mut non_null = 0usize;

    for v in values {
        if *v == Value::Null {
            continue;
        }
        non_null += 1;
        let k = key(std::slice::from_ref(v))?;
        if exact_check.len() <= 64 {
            exact_check.insert(k.clone());
        }
        // FNV-1a 64-bit followed by SplitMix64 finalizer
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for &b in &k {
            h ^= b as u64;
            h = h.wrapping_mul(0x1000_0000_01b3);
        }
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^= h >> 31;

        let idx = (h >> (64 - P)) as usize;
        let rem = (h << P) | (1u64 << (P - 1));
        let rho = (rem.leading_zeros() + 1) as u8;
        if rho > regs[idx] {
            regs[idx] = rho;
        }
    }

    if non_null == 0 {
        return Ok(Value::Integer(0));
    }
    if exact_check.len() <= 64 {
        return Ok(Value::Integer(exact_check.len() as i64));
    }

    let alpha_m = 0.7213 / (1.0 + 1.079 / (M as f64));
    let mut sum = 0.0f64;
    let mut zeros = 0usize;
    for &r in &regs {
        if r == 0 {
            zeros += 1;
        }
        sum += 2.0f64.powi(-(r as i32));
    }
    let m_f = M as f64;
    let raw = alpha_m * m_f * m_f / sum;
    let est = if raw <= 2.5 * m_f && zeros > 0 {
        m_f * (m_f / (zeros as f64)).ln()
    } else {
        raw
    };
    Ok(Value::Integer(est.round() as i64))
}
