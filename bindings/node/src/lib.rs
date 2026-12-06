//! Node-API boundary. Handles are tagged before unwrap; no Rust pointers cross JS workers.
#![deny(unsafe_op_in_unsafe_fn)]
use napi_sys::*;
use opendb::{
    CancellationToken, Database, Error, OpenOptions, PreparedStatement, StatementResult,
    StreamOptions, Value,
};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    ffi::{CString, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

type R<T> = Result<T, Failure>;
struct Failure(&'static str, String);
impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        let code = match &e {
            Error::Io(_) => "ODB_IO",
            Error::Locked => "ODB_LOCKED",
            Error::Cancelled => "ODB_CANCELLED",
            Error::Corrupt(_) => "ODB_CORRUPT",
            Error::Unsupported(_) => "ODB_UNSUPPORTED",
            Error::Invalid(_) => "ODB_INVALID",
        };
        Self(code, e.to_string())
    }
}
fn invalid(s: &str) -> Failure {
    Failure("ODB_INVALID", s.into())
}
fn check(s: napi_status) -> R<()> {
    if s == Status::napi_ok {
        Ok(())
    } else {
        Err(Failure("ODB_NAPI", format!("Node-API status {s}")))
    }
}
const DB_TAG: napi_type_tag = napi_type_tag {
    lower: 0x6f70656e64626462,
    upper: 0x4e6f646541504931,
};
const STMT_TAG: napi_type_tag = napi_type_tag {
    lower: 0x6f70656e64627374,
    upper: 0x4e6f646541504931,
};
struct Db {
    value: RefCell<Option<Database>>,
    poisoned: Cell<bool>,
}
struct Stmt {
    value: RefCell<Option<PreparedStatement>>,
}
static TOKENS: OnceLock<Mutex<HashMap<u64, CancellationToken>>> = OnceLock::new();
static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);
fn tokens() -> &'static Mutex<HashMap<u64, CancellationToken>> {
    TOKENS.get_or_init(|| Mutex::new(HashMap::new()))
}

unsafe fn kind(env: napi_env, v: napi_value) -> R<i32> {
    let mut t = 0;
    check(unsafe { napi_typeof(env, v, &mut t) })?;
    Ok(t)
}
unsafe fn string(env: napi_env, v: napi_value) -> R<String> {
    if unsafe { kind(env, v)? } != ValueType::napi_string {
        return Err(invalid("expected string"));
    }
    let mut len = 0;
    check(unsafe { napi_get_value_string_utf8(env, v, ptr::null_mut(), 0, &mut len) })?;
    let mut buf = vec![0u8; len + 1];
    let mut written = 0;
    check(unsafe {
        napi_get_value_string_utf8(env, v, buf.as_mut_ptr().cast(), buf.len(), &mut written)
    })?;
    buf.truncate(written);
    String::from_utf8(buf).map_err(|_| invalid("invalid UTF-8"))
}
unsafe fn js_string(env: napi_env, s: &str) -> R<napi_value> {
    let mut v = ptr::null_mut();
    check(unsafe { napi_create_string_utf8(env, s.as_ptr().cast(), s.len() as isize, &mut v) })?;
    Ok(v)
}
unsafe fn object(env: napi_env) -> R<napi_value> {
    let mut v = ptr::null_mut();
    check(unsafe { napi_create_object(env, &mut v) })?;
    Ok(v)
}
unsafe fn set(env: napi_env, o: napi_value, key: &str, v: napi_value) -> R<()> {
    let k = CString::new(key).unwrap();
    check(unsafe { napi_set_named_property(env, o, k.as_ptr(), v) })
}
unsafe fn get(env: napi_env, o: napi_value, key: &str) -> R<napi_value> {
    let k = CString::new(key).unwrap();
    let mut v = ptr::null_mut();
    check(unsafe { napi_get_named_property(env, o, k.as_ptr(), &mut v) })?;
    Ok(v)
}
unsafe fn js_bool(env: napi_env, b: bool) -> R<napi_value> {
    let mut v = ptr::null_mut();
    check(unsafe { napi_get_boolean(env, b, &mut v) })?;
    Ok(v)
}
unsafe fn js_u64(env: napi_env, n: u64) -> R<napi_value> {
    let mut v = ptr::null_mut();
    check(unsafe { napi_create_bigint_uint64(env, n, &mut v) })?;
    Ok(v)
}
unsafe fn uint(env: napi_env, v: napi_value) -> R<u64> {
    let mut n = 0;
    let mut exact = false;
    check(unsafe { napi_get_value_bigint_uint64(env, v, &mut n, &mut exact) })?;
    if !exact {
        return Err(invalid("invalid token"));
    }
    Ok(n)
}
// A Rust slice cannot race writes from another JS thread. Node-API's arraybuffer
// predicate is false for SharedArrayBuffer, including Buffer.from(shared).
unsafe fn reject_shared(env: napi_env, v: napi_value) -> R<()> {
    let mut t = 0;
    let mut len = 0;
    let mut data = ptr::null_mut();
    let mut backing = ptr::null_mut();
    let mut offset = 0;
    check(unsafe {
        napi_get_typedarray_info(
            env,
            v,
            &mut t,
            &mut len,
            &mut data,
            &mut backing,
            &mut offset,
        )
    })?;
    if t != TypedarrayType::uint8_array {
        return Err(invalid("blob must be Buffer or Uint8Array"));
    }
    let mut ordinary = false;
    check(unsafe { napi_is_arraybuffer(env, backing, &mut ordinary) })?;
    if !ordinary {
        return Err(invalid(
            "SharedArrayBuffer-backed blobs are not supported; copy into a private Buffer",
        ));
    }
    Ok(())
}

unsafe fn byte_vec(env: napi_env, v: napi_value) -> R<Option<Vec<u8>>> {
    let mut yes = false;
    check(unsafe { napi_is_buffer(env, v, &mut yes) })?;
    if yes {
        unsafe {
            reject_shared(env, v)?;
        }
        let mut data = ptr::null_mut();
        let mut len = 0;
        check(unsafe { napi_get_buffer_info(env, v, &mut data, &mut len) })?;
        let bytes = if len == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(data.cast::<u8>(), len) }.to_vec()
        };
        return Ok(Some(bytes));
    }
    check(unsafe { napi_is_typedarray(env, v, &mut yes) })?;
    if yes {
        unsafe {
            reject_shared(env, v)?;
        }
        let mut t = 0;
        let mut len = 0;
        let mut data = ptr::null_mut();
        let mut backing = ptr::null_mut();
        let mut offset = 0;
        check(unsafe {
            napi_get_typedarray_info(
                env,
                v,
                &mut t,
                &mut len,
                &mut data,
                &mut backing,
                &mut offset,
            )
        })?;
        if t != TypedarrayType::uint8_array {
            return Err(invalid("blob must be Buffer or Uint8Array"));
        }
        let bytes = if len == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(data.cast::<u8>(), len) }.to_vec()
        };
        return Ok(Some(bytes));
    }
    Ok(None)
}

unsafe fn opt_u64(env: napi_env, obj: napi_value, key: &str) -> R<Option<u64>> {
    let prop = unsafe { get(env, obj, key)? };
    let k = unsafe { kind(env, prop)? };
    if matches!(k, ValueType::napi_undefined | ValueType::napi_null) {
        return Ok(None);
    }
    if k != ValueType::napi_number {
        return Err(invalid(&format!("{key} must be a non-negative integer")));
    }
    let mut n = 0.0;
    check(unsafe { napi_get_value_double(env, prop, &mut n) })?;
    if !n.is_finite() || n < 0.0 || n.fract() != 0.0 || n > 9007199254740991.0 {
        return Err(invalid(&format!(
            "{key} must be a safe non-negative integer"
        )));
    }
    Ok(Some(n as u64))
}

unsafe fn open_options(env: napi_env, v: napi_value) -> R<OpenOptions> {
    if unsafe { kind(env, v)? } != ValueType::napi_object {
        return Err(invalid("options must be an object"));
    }
    let mut is_arr = false;
    check(unsafe { napi_is_array(env, v, &mut is_arr) })?;
    if is_arr {
        return Err(invalid("options must be a plain object"));
    }
    let mut out = OpenOptions::default();
    let pass_val = unsafe { get(env, v, "passphrase")? };
    let pass_kind = unsafe { kind(env, pass_val)? };
    let mut has_pass = false;
    if !matches!(pass_kind, ValueType::napi_undefined | ValueType::napi_null) {
        out = out.passphrase(unsafe { string(env, pass_val)? });
        has_pass = true;
    }
    let key_val = unsafe { get(env, v, "rawKey")? };
    let key_kind = unsafe { kind(env, key_val)? };
    if !matches!(key_kind, ValueType::napi_undefined | ValueType::napi_null) {
        if has_pass {
            return Err(invalid("specify at most one of passphrase or rawKey"));
        }
        if key_kind != ValueType::napi_object {
            return Err(invalid("rawKey must be a 32-byte Buffer or Uint8Array"));
        }
        let mut bytes = unsafe { byte_vec(env, key_val)? }
            .ok_or_else(|| invalid("rawKey must be a 32-byte Buffer or Uint8Array"))?;
        if bytes.len() != 32 {
            bytes.fill(0);
            return Err(invalid("rawKey must be exactly 32 bytes"));
        }
        let mut raw = [0u8; 32];
        raw.copy_from_slice(&bytes);
        bytes.fill(0);
        out = out.encryption_key(raw);
        raw.fill(0);
    }
    if let Some(ms) = unsafe { opt_u64(env, v, "busyTimeoutMs")? }.filter(|&n| n > 0) {
        out = out.busy_timeout(Duration::from_millis(ms));
    }
    if let Some(pages) = unsafe { opt_u64(env, v, "cachePages")? }.filter(|&n| n > 0) {
        let pages = usize::try_from(pages).map_err(|_| invalid("cachePages overflow"))?;
        out = out.cache_pages(pages);
    }
    if let Some(bytes) = unsafe { opt_u64(env, v, "columnCacheBytes")? }.filter(|&n| n > 0) {
        let bytes = usize::try_from(bytes).map_err(|_| invalid("columnCacheBytes overflow"))?;
        out = out.column_cache_bytes(bytes);
    }
    Ok(out)
}

unsafe fn value(env: napi_env, v: napi_value) -> R<Value> {
    match unsafe { kind(env, v)? } {
        ValueType::napi_null => Ok(Value::Null),
        ValueType::napi_boolean => {
            let mut b = false;
            check(unsafe { napi_get_value_bool(env, v, &mut b) })?;
            Ok(Value::Boolean(b))
        }
        ValueType::napi_bigint => {
            let mut n = 0;
            let mut exact = false;
            check(unsafe { napi_get_value_bigint_int64(env, v, &mut n, &mut exact) })?;
            if !exact {
                return Err(invalid("BigInt is outside signed 64-bit range"));
            }
            Ok(Value::Integer(n))
        }
        ValueType::napi_number => {
            let mut n = 0.;
            check(unsafe { napi_get_value_double(env, v, &mut n) })?;
            if !n.is_finite() {
                return Err(invalid("number must be finite"));
            }
            if n.fract() == 0. {
                if n.abs() > 9007199254740991. {
                    return Err(invalid(
                        "unsafe integer Number; pass BigInt or float(value)",
                    ));
                }
                Ok(Value::Integer(n as i64))
            } else {
                Ok(Value::Float(n))
            }
        }
        ValueType::napi_string => Ok(Value::Text(unsafe { string(env, v)? })),
        ValueType::napi_object => {
            if let Some(bytes) = unsafe { byte_vec(env, v)? } {
                return Ok(Value::Blob(bytes));
            }
            let marker = unsafe { get(env, v, "type")? };
            if unsafe { kind(env, marker)? } == ValueType::napi_string
                && unsafe { string(env, marker)? } == "float64"
            {
                let x = unsafe { get(env, v, "value")? };
                if unsafe { kind(env, x)? } != ValueType::napi_number {
                    return Err(invalid("float64 value must be number"));
                }
                let mut n = 0.;
                check(unsafe { napi_get_value_double(env, x, &mut n) })?;
                if !n.is_finite() {
                    return Err(invalid("float64 must be finite"));
                }
                return Ok(Value::Float(n));
            }
            Err(invalid("unsupported parameter object"))
        }
        _ => Err(invalid("unsupported parameter type")),
    }
}
unsafe fn params(env: napi_env, v: napi_value) -> R<Vec<Value>> {
    let mut yes = false;
    check(unsafe { napi_is_array(env, v, &mut yes) })?;
    if !yes {
        return Err(invalid("parameters must be an array"));
    }
    let mut len = 0;
    check(unsafe { napi_get_array_length(env, v, &mut len) })?;
    if len > 256 {
        return Err(invalid("maximum 256 SQL parameters"));
    }
    let mut out = Vec::with_capacity(len as usize);
    for i in 0..len {
        let mut x = ptr::null_mut();
        check(unsafe { napi_get_element(env, v, i, &mut x) })?;
        out.push(unsafe { value(env, x)? });
    }
    Ok(out)
}
unsafe fn js_value(env: napi_env, x: &Value) -> R<napi_value> {
    let mut v = ptr::null_mut();
    match x {
        Value::Null => check(unsafe { napi_get_null(env, &mut v) })?,
        Value::Integer(n) => check(unsafe { napi_create_bigint_int64(env, *n, &mut v) })?,
        Value::Boolean(b) => return unsafe { js_bool(env, *b) },
        Value::Float(n) => check(unsafe { napi_create_double(env, *n, &mut v) })?,
        Value::Text(s) => return unsafe { js_string(env, s) },
        Value::Blob(b) => check(unsafe {
            napi_create_buffer_copy(env, b.len(), b.as_ptr().cast(), ptr::null_mut(), &mut v)
        })?,
    };
    Ok(v)
}
unsafe fn array(env: napi_env, len: usize) -> R<napi_value> {
    let mut v = ptr::null_mut();
    check(unsafe { napi_create_array_with_length(env, len, &mut v) })?;
    Ok(v)
}
unsafe fn result(env: napi_env, r: StatementResult) -> R<napi_value> {
    let out = unsafe { object(env)? };
    let columns = unsafe { array(env, r.columns.len())? };
    for (i, c) in r.columns.iter().enumerate() {
        let v = unsafe { object(env)? };
        unsafe {
            set(env, v, "name", js_string(env, &c.name)?)?;
            set(
                env,
                v,
                "type",
                js_string(env, &format!("{:?}", c.data_type))?,
            )?;
            set(env, v, "nullable", js_bool(env, c.nullable)?)?;
            check(napi_set_element(env, columns, i as u32, v))?;
        }
    }
    let rows = unsafe { array(env, r.rows.len())? };
    for (i, row) in r.rows.iter().enumerate() {
        let v = unsafe { array(env, row.len())? };
        for (j, x) in row.iter().enumerate() {
            unsafe {
                check(napi_set_element(env, v, j as u32, js_value(env, x)?))?;
            }
        }
        unsafe {
            check(napi_set_element(env, rows, i as u32, v))?;
        }
    }
    unsafe {
        set(env, out, "columns", columns)?;
        set(env, out, "rows", rows)?;
        set(env, out, "affectedRows", js_u64(env, r.affected_rows)?)?;
        if let Some(p) = r.access_path {
            set(env, out, "accessPath", js_string(env, &format!("{p:?}"))?)?;
        }
    }
    Ok(out)
}

unsafe extern "C" fn finalize_db(_: napi_env, data: *mut c_void, _: *mut c_void) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        drop(unsafe { Box::from_raw(data.cast::<Db>()) });
    }));
}
unsafe extern "C" fn finalize_stmt(_: napi_env, data: *mut c_void, _: *mut c_void) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        drop(unsafe { Box::from_raw(data.cast::<Stmt>()) });
    }));
}
unsafe fn wrap<T>(
    env: napi_env,
    x: T,
    tag: &napi_type_tag,
    finalizer: napi_finalize,
) -> R<napi_value> {
    let out = unsafe { object(env)? };
    check(unsafe { napi_type_tag_object(env, out, tag) })?;
    let p = Box::into_raw(Box::new(x));
    if let Err(e) = check(unsafe {
        napi_wrap(
            env,
            out,
            p.cast(),
            finalizer,
            ptr::null_mut(),
            ptr::null_mut(),
        )
    }) {
        drop(unsafe { Box::from_raw(p) });
        return Err(e);
    }
    Ok(out)
}
unsafe fn unwrap<'a, T>(env: napi_env, v: napi_value, tag: &napi_type_tag) -> R<&'a T> {
    let mut yes = false;
    check(unsafe { napi_check_object_type_tag(env, v, tag, &mut yes) })?;
    if !yes {
        return Err(invalid("invalid native handle type"));
    }
    let mut p = ptr::null_mut();
    check(unsafe { napi_unwrap(env, v, &mut p) })?;
    if p.is_null() {
        return Err(invalid("missing native handle"));
    }
    Ok(unsafe { &*p.cast::<T>() })
}
fn with_db<T>(handle: &Db, f: impl FnOnce(&mut Database) -> opendb::Result<T>) -> R<T> {
    if handle.poisoned.get() {
        return Err(Failure(
            "ODB_PANIC",
            "connection poisoned by native panic; close it".into(),
        ));
    }
    let mut slot = handle
        .value
        .try_borrow_mut()
        .map_err(|_| invalid("connection is busy"))?;
    let db = slot.as_mut().ok_or_else(|| invalid("database is closed"))?;
    match catch_unwind(AssertUnwindSafe(|| f(db))) {
        Ok(v) => v.map_err(Into::into),
        Err(_) => {
            handle.poisoned.set(true);
            Err(Failure(
                "ODB_PANIC",
                "native operation panicked; connection poisoned".into(),
            ))
        }
    }
}

unsafe fn dispatch(env: napi_env, info: napi_callback_info) -> R<napi_value> {
    let mut argv = [ptr::null_mut(); 5];
    let mut count = argv.len();
    let mut data = ptr::null_mut();
    check(unsafe {
        napi_get_cb_info(
            env,
            info,
            &mut count,
            argv.as_mut_ptr(),
            ptr::null_mut(),
            &mut data,
        )
    })?;
    let op = data as usize;
    let expected = match op {
        0 | 1 | 2 | 5 | 7 | 9 | 10 | 15 | 16 | 17 => 1,
        3 | 6 | 14 | 18 => 3,
        4 | 8 | 13 => 2,
        11 => 4,
        12 => 0,
        _ => return Err(invalid("unknown operation")),
    };
    if count < expected {
        return Err(invalid("missing arguments"));
    }
    match op {
        0 | 1 => {
            let path = unsafe { string(env, argv[0])? };
            let maybe_opts = if count >= 2 {
                let k = unsafe { kind(env, argv[1])? };
                if matches!(k, ValueType::napi_undefined | ValueType::napi_null) {
                    None
                } else {
                    Some(unsafe { open_options(env, argv[1])? })
                }
            } else {
                None
            };
            let db = match (op, maybe_opts) {
                (0, Some(opts)) => Database::create_with_options(path, opts),
                (_, Some(opts)) => Database::open_with_options(path, opts),
                (0, None) => Database::create(path),
                (_, None) => Database::open(path),
            }?;
            unsafe {
                wrap(
                    env,
                    Db {
                        value: RefCell::new(Some(db)),
                        poisoned: Cell::new(false),
                    },
                    &DB_TAG,
                    Some(finalize_db),
                )
            }
        }
        2 => {
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let db = handle
                .value
                .try_borrow_mut()
                .map_err(|_| invalid("connection is busy"))?
                .take();
            if let Some(db) = db {
                db.close()?;
            }
            unsafe { js_bool(env, true) }
        }
        3 | 6 => {
            let parameters = unsafe { params(env, argv[2])? };
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let r = if op == 3 {
                let sql = unsafe { string(env, argv[1])? };
                with_db(handle, |db| db.execute(&sql, &parameters))?
            } else {
                let stmt = unsafe { unwrap::<Stmt>(env, argv[1], &STMT_TAG)? };
                let borrowed = stmt
                    .value
                    .try_borrow()
                    .map_err(|_| invalid("statement is busy"))?;
                let stmt = borrowed
                    .as_ref()
                    .ok_or_else(|| invalid("statement is closed"))?;
                with_db(handle, |db| db.execute_prepared(stmt, &parameters))?
            };
            unsafe { result(env, r) }
        }
        4 => {
            let sql = unsafe { string(env, argv[1])? };
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let stmt = with_db(handle, |db| db.prepare(&sql))?;
            unsafe {
                wrap(
                    env,
                    Stmt {
                        value: RefCell::new(Some(stmt)),
                    },
                    &STMT_TAG,
                    Some(finalize_stmt),
                )
            }
        }
        5 => {
            let s = unsafe { unwrap::<Stmt>(env, argv[0], &STMT_TAG)? };
            let s = s
                .value
                .try_borrow()
                .map_err(|_| invalid("statement is busy"))?;
            unsafe {
                js_u64(
                    env,
                    s.as_ref()
                        .ok_or_else(|| invalid("statement is closed"))?
                        .parameter_count() as u64,
                )
            }
        }
        7 => {
            let s = unsafe { unwrap::<Stmt>(env, argv[0], &STMT_TAG)? };
            s.value
                .try_borrow_mut()
                .map_err(|_| invalid("statement is busy"))?
                .take();
            unsafe { js_bool(env, true) }
        }
        8 => {
            let action = unsafe { string(env, argv[1])? };
            let h = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let b = with_db(h, |db| {
                match action.as_str() {
                    "begin" => db.begin()?,
                    "commit" => db.commit()?,
                    "rollback" => db.rollback()?,
                    "checkpoint" => db.checkpoint()?,
                    "inTransaction" => return Ok(db.in_transaction()),
                    _ => return Err(Error::Invalid("unknown action".into())),
                };
                Ok(true)
            })?;
            unsafe { js_bool(env, b) }
        }
        9 | 10 => {
            let id = unsafe { uint(env, argv[0])? };
            let mut map = tokens()
                .lock()
                .map_err(|_| invalid("token registry poisoned"))?;
            if op == 9 {
                if let Some(t) = map.get(&id) {
                    t.cancel();
                }
            } else {
                map.remove(&id);
            }
            unsafe { js_bool(env, true) }
        }
        11 => {
            let sql = unsafe { string(env, argv[1])? };
            let parameters = unsafe { params(env, argv[2])? };
            let id = unsafe { uint(env, argv[3])? };
            let token = tokens()
                .lock()
                .map_err(|_| invalid("token registry poisoned"))?
                .get(&id)
                .cloned()
                .ok_or_else(|| invalid("unknown cancellation token"))?;
            let h = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let r = with_db(h, |db| {
                let options = StreamOptions {
                    cancellation: token,
                    ..StreamOptions::default()
                };
                let max_rows = options.query.max_buffered_rows;
                let max_bytes = options.query.memory_budget;
                let mut stream = db.stream_sql(&sql, &parameters, options)?;
                let columns = stream.columns().to_vec();
                let access_path = Some(stream.access_path().clone());
                let mut rows = Vec::new();
                let mut bytes = 0usize;
                while let Some(batch) = stream.next_batch()? {
                    for row in batch {
                        bytes = bytes.saturating_add(
                            24 + row
                                .iter()
                                .map(|v| match v {
                                    Value::Text(s) => 24 + s.len(),
                                    Value::Blob(b) => 24 + b.len(),
                                    _ => 24,
                                })
                                .sum::<usize>(),
                        );
                        if rows.len() >= max_rows || bytes > max_bytes {
                            return Err(Error::Invalid(
                                "Node query materialization budget exceeded".into(),
                            ));
                        }
                        rows.push(row);
                    }
                }
                Ok(StatementResult {
                    columns,
                    rows,
                    affected_rows: 0,
                    access_path,
                })
            })?;
            unsafe { result(env, r) }
        }
        12 => {
            // Saturate permanently instead of wrapping and reusing a live ID.
            let mut id = NEXT_TOKEN.load(Ordering::Relaxed);
            loop {
                let next = id
                    .checked_add(1)
                    .ok_or_else(|| invalid("token IDs exhausted"))?;
                match NEXT_TOKEN.compare_exchange_weak(
                    id,
                    next,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(current) => id = current,
                }
            }
            let value = unsafe { js_u64(env, id)? };
            tokens()
                .lock()
                .map_err(|_| invalid("token registry poisoned"))?
                .insert(id, CancellationToken::new());
            Ok(value)
        }
        13 => {
            let destination = unsafe { string(env, argv[1])? };
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            with_db(handle, |db| db.backup(&destination))?;
            unsafe { js_bool(env, true) }
        }
        14 => {
            let action = unsafe { string(env, argv[1])? };
            let name = unsafe { string(env, argv[2])? };
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            with_db(handle, |db| match action.as_str() {
                "savepoint" => db.savepoint(&name),
                "release" => db.release_savepoint(&name),
                "rollbackTo" => db.rollback_to_savepoint(&name),
                _ => Err(Error::Invalid("unknown savepoint action".into())),
            })?;
            unsafe { js_bool(env, true) }
        }
        15 => {
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let pages = with_db(handle, |db| db.check())?;
            unsafe { js_u64(env, pages) }
        }
        16 => {
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let inf = with_db(handle, |db| Ok(db.info()))?;
            let out = unsafe { object(env)? };
            let mut abi = ptr::null_mut();
            let mut fmt = ptr::null_mut();
            let mut ps = ptr::null_mut();
            check(unsafe { napi_create_uint32(env, 0, &mut abi) })?;
            check(unsafe { napi_create_uint32(env, inf.format_version, &mut fmt) })?;
            check(unsafe { napi_create_uint32(env, inf.page_size as u32, &mut ps) })?;
            let mut hex = String::with_capacity(32);
            for b in inf.uuid {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{b:02x}");
            }
            unsafe {
                set(env, out, "abiVersion", abi)?;
                set(env, out, "formatVersion", fmt)?;
                set(env, out, "pageSize", ps)?;
                set(env, out, "pageCount", js_u64(env, inf.page_count)?)?;
                set(env, out, "catalogRoot", js_u64(env, inf.catalog_root)?)?;
                set(env, out, "generation", js_u64(env, inf.generation)?)?;
                set(env, out, "uuid", js_string(env, &hex)?)?;
            }
            Ok(out)
        }
        17 => {
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let snap = with_db(handle, |db| db.read_snapshot())?;
            unsafe {
                wrap(
                    env,
                    Db {
                        value: RefCell::new(Some(snap)),
                        poisoned: Cell::new(false),
                    },
                    &DB_TAG,
                    Some(finalize_db),
                )
            }
        }
        18 => {
            let sql = unsafe { string(env, argv[1])? };
            let parameters = unsafe { params(env, argv[2])? };
            let handle = unsafe { unwrap::<Db>(env, argv[0], &DB_TAG)? };
            let r = with_db(handle, |db| db.describe_sql(&sql, &parameters))?;
            let columns = unsafe { array(env, r.columns.len())? };
            for (i, c) in r.columns.iter().enumerate() {
                let v = unsafe { object(env)? };
                unsafe {
                    set(env, v, "name", js_string(env, &c.name)?)?;
                    set(
                        env,
                        v,
                        "type",
                        js_string(env, &format!("{:?}", c.data_type))?,
                    )?;
                    set(env, v, "nullable", js_bool(env, c.nullable)?)?;
                    check(napi_set_element(env, columns, i as u32, v))?;
                }
            }
            Ok(columns)
        }
        _ => unreachable!(),
    }
}
unsafe fn throw(env: napi_env, e: Failure) {
    let mut pending = false;
    if unsafe { napi_is_exception_pending(env, &mut pending) } == Status::napi_ok && pending {
        return;
    }
    let code = CString::new(e.0).unwrap();
    let msg = CString::new(e.1.replace('\0', "\\0")).unwrap();
    unsafe {
        napi_throw_error(env, code.as_ptr(), msg.as_ptr());
    }
}
unsafe extern "C" fn callback(env: napi_env, info: napi_callback_info) -> napi_value {
    match catch_unwind(AssertUnwindSafe(|| unsafe { dispatch(env, info) })) {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            unsafe { throw(env, e) };
            ptr::null_mut()
        }
        Err(_) => {
            unsafe {
                throw(
                    env,
                    Failure("ODB_PANIC", "panic contained at Node-API boundary".into()),
                )
            };
            ptr::null_mut()
        }
    }
}
#[unsafe(no_mangle)]
/// Registers callbacks in the current Node environment.
///
/// # Safety
/// Called only by Node with its live environment and exports object. Neither
/// handle may be retained or used outside this environment's owning thread.
pub unsafe extern "C" fn napi_register_module_v1(env: napi_env, exports: napi_value) -> napi_value {
    let r = catch_unwind(AssertUnwindSafe(|| -> R<()> {
        for (id, name) in [
            "create",
            "open",
            "close",
            "execute",
            "prepare",
            "parameterCount",
            "executePrepared",
            "finalize",
            "control",
            "cancelToken",
            "releaseToken",
            "query",
            "createToken",
            "backup",
            "savepoint",
            "check",
            "info",
            "readSnapshot",
            "describe",
        ]
        .iter()
        .enumerate()
        {
            let mut v = ptr::null_mut();
            unsafe {
                check(napi_create_function(
                    env,
                    name.as_ptr().cast(),
                    name.len() as isize,
                    Some(callback),
                    id as *mut c_void,
                    &mut v,
                ))?;
                set(env, exports, name, v)?;
            }
        }
        Ok(())
    }));
    match r {
        Ok(Ok(())) => exports,
        Ok(Err(e)) => {
            unsafe { throw(env, e) };
            ptr::null_mut()
        }
        Err(_) => {
            unsafe {
                throw(
                    env,
                    Failure("ODB_PANIC", "module initialization panicked".into()),
                )
            };
            ptr::null_mut()
        }
    }
}
