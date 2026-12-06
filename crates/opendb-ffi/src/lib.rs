//! Experimental C ABI v0. All pointers are owned or borrowed as specified in opendb.h.
//! Handles are not safe for concurrent access; callers must synchronize their use.
mod arrow;

use opendb::{
    CancellationToken, Column, ColumnBatch, ColumnVector, DataType, Database, Error, IntegerSlice,
    OpenOptions, OutputColumn, QueryOptions, QueryStream, RecordValue, Result, Schema,
    SingleRowResult, StreamBatch, StreamOptions, TextDictionaryView, Value,
};
use std::{
    cell::RefCell,
    ffi::{CStr, CString, c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr, slice,
    sync::Arc,
};

pub const ODB_OK: i32 = 0;
pub const ODB_INVALID: i32 = 1;
pub const ODB_IO: i32 = 2;
pub const ODB_LOCKED: i32 = 3;
pub const ODB_CORRUPT: i32 = 4;
pub const ODB_UNSUPPORTED: i32 = 5;
pub const ODB_PANIC: i32 = 6;
pub const ODB_CANCELLED: i32 = 7;

/// Opaque C handle. Never expose or copy its Rust layout.
pub struct OdbDatabase {
    db: Database,
    failed: bool,
}
/// Owned query row. Borrowed value buffers live until odb_row_free.
pub struct OdbRow {
    values: Vec<Value>,
}
#[allow(clippy::large_enum_variant)]
pub(crate) enum ResultStorage {
    Materialized(opendb::StatementResult),
    SingleRow(SingleRowResult),
    Columnar {
        columns: Vec<OutputColumn>,
        batch: std::sync::Arc<ColumnBatch>,
        projection: Vec<usize>,
        rows: Option<std::sync::Arc<[usize]>>,
        offset: usize,
        len: usize,
    },
}

/// Owned SQL result, independent of the database handle.
pub struct OdbResult {
    pub(crate) storage: ResultStorage,
}
/// Owned parsed SQL, usable with any exclusively accessed database handle.
pub struct OdbStatement {
    statement: opendb::PreparedStatement,
}
pub struct OdbCancellation {
    token: CancellationToken,
}
pub type OdbBatchCallback = unsafe extern "C" fn(*mut c_void, *const OdbResult) -> i32;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct OdbStreamOptions {
    pub batch_rows: usize,
    pub memory_budget: usize,
    pub max_buffered_rows: usize,
    pub cancellation: *const OdbCancellation,
    pub callback: Option<OdbBatchCallback>,
    pub context: *mut c_void,
}
#[repr(C)]
pub struct OdbSpillOptions {
    pub directory: *const c_char,
    pub max_bytes: u64,
    pub merge_fan_in: usize,
}

#[repr(C)]
pub struct OdbResultColumn {
    pub name: *const u8,
    pub name_len: usize,
    pub data_type: u32,
    pub nullable: u32,
}

#[repr(C)]
pub struct OdbColumn {
    pub name: *const c_char,
    pub data_type: u32,
    pub nullable: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct OdbValue {
    pub tag: u32,
    pub integer: i64,
    pub floating: f64,
    pub data: *const u8,
    pub len: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct OdbRecordId {
    pub page: u64,
    pub generation: u32,
    pub slot: u16,
    pub reserved: u16,
}
#[repr(C)]
pub struct OdbInfo {
    pub abi_version: u32,
    pub format_version: u32,
    pub page_size: u32,
    pub reserved: u32,
    pub page_count: u64,
    pub catalog_root: u64,
    pub generation: u64,
    pub uuid: [u8; 16],
}

std::thread_local! { static LAST_ERROR: RefCell<CString> = RefCell::new(CString::default()); }
fn set_error(message: &str) {
    let message = message.replace('\0', "\\0");
    LAST_ERROR.with(|error| *error.borrow_mut() = CString::new(message).expect("NUL escaped"));
}
pub(crate) fn boundary(operation: impl FnOnce() -> Result<()>) -> i32 {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => {
            // Preserve the success-clears-error contract without rebuilding an
            // already empty CString on every result cell/accessor call.
            LAST_ERROR.with(|error| {
                if !error.borrow().as_bytes().is_empty() {
                    *error.borrow_mut() = CString::default();
                }
            });
            ODB_OK
        }
        Ok(Err(error)) => {
            let code = match &error {
                Error::Io(_) => ODB_IO,
                Error::Locked => ODB_LOCKED,
                Error::Cancelled => ODB_CANCELLED,
                Error::Corrupt(_) => ODB_CORRUPT,
                Error::Unsupported(_) => ODB_UNSUPPORTED,
                Error::Invalid(_) => ODB_INVALID,
            };
            set_error(&error.to_string());
            code
        }
        Err(_) => {
            set_error("Rust panic contained at C ABI boundary");
            ODB_PANIC
        }
    }
}

// All unsafe helpers require the caller's C ABI contract. No attempt can make an
// arbitrary dangling/misaligned C pointer safe; NULL/length validation is additional.
unsafe fn text<'a>(pointer: *const c_char) -> Result<&'a str> {
    if pointer.is_null() {
        return Err(Error::Invalid("NULL UTF-8 string".into()));
    }
    // SAFETY: caller promises a live, NUL-terminated string for the call.
    unsafe { CStr::from_ptr(pointer) }
        .to_str()
        .map_err(|_| Error::Invalid("string must be UTF-8".into()))
}
unsafe fn handle<'a>(pointer: *mut OdbDatabase) -> Result<&'a mut OdbDatabase> {
    // SAFETY: caller promises an exclusively accessed live handle returned by this library.
    let connection =
        unsafe { pointer.as_mut() }.ok_or_else(|| Error::Invalid("NULL database handle".into()))?;
    if connection.failed {
        return Err(Error::Invalid(
            "handle failed after panic; close and reopen".into(),
        ));
    }
    Ok(connection)
}
fn with_database(
    pointer: *mut OdbDatabase,
    operation: impl FnOnce(&mut Database) -> Result<()>,
) -> i32 {
    boundary(|| {
        // SAFETY: public entry points carry the handle ownership contract.
        let connection = unsafe { handle(pointer)? };
        match catch_unwind(AssertUnwindSafe(|| operation(&mut connection.db))) {
            Ok(result) => result,
            Err(panic) => {
                connection.failed = true;
                std::panic::resume_unwind(panic)
            }
        }
    })
}

/// # Safety
/// out must point to writable handle storage; path must be live NUL-terminated UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_create(path: *const c_char, out: *mut *mut OdbDatabase) -> i32 {
    unsafe { open_impl(path, ptr::null(), out, true) }
}
/// # Safety
/// Same pointer requirements as odb_create. Opening may perform WAL recovery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_open(path: *const c_char, out: *mut *mut OdbDatabase) -> i32 {
    unsafe { open_impl(path, ptr::null(), out, false) }
}

/// C-compatible open/create configuration matching `odb_open_options_t`.
#[repr(C)]
pub struct OdbOpenOptions {
    pub struct_size: u32,
    pub cache_pages: u32,
    pub column_cache_bytes: u64,
    pub busy_timeout_ms: u64,
    pub passphrase: *const c_char,
    pub raw_key: *const u8,
    pub raw_key_len: usize,
}

unsafe fn parse_open_options(options: *const OdbOpenOptions) -> Result<OpenOptions> {
    let Some(foreign) = (unsafe { options.as_ref() }) else {
        return Ok(OpenOptions::default());
    };
    if foreign.struct_size != std::mem::size_of::<OdbOpenOptions>() as u32 {
        return Err(Error::Invalid(
            "invalid odb_open_options_t struct_size".into(),
        ));
    }
    if !foreign.passphrase.is_null() && !foreign.raw_key.is_null() {
        return Err(Error::Invalid(
            "specify at most one of passphrase or raw_key".into(),
        ));
    }
    let mut out = OpenOptions::default();
    if foreign.cache_pages != 0 {
        out = out.cache_pages(foreign.cache_pages as usize);
    }
    if foreign.column_cache_bytes != 0 {
        let bytes = usize::try_from(foreign.column_cache_bytes)
            .map_err(|_| Error::Invalid("column_cache_bytes overflow".into()))?;
        out = out.column_cache_bytes(bytes);
    }
    if foreign.busy_timeout_ms != 0 {
        out = out.busy_timeout(std::time::Duration::from_millis(foreign.busy_timeout_ms));
    }
    if !foreign.passphrase.is_null() {
        out = out.passphrase(unsafe { text(foreign.passphrase)? });
    } else if !foreign.raw_key.is_null() {
        if foreign.raw_key_len != 32 {
            return Err(Error::Invalid("raw_key_len must be 32 bytes".into()));
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(unsafe { slice::from_raw_parts(foreign.raw_key, 32) });
        out = out.encryption_key(key);
        key.fill(0);
    } else if foreign.raw_key_len != 0 {
        return Err(Error::Invalid(
            "non-zero raw_key_len requires non-NULL raw_key".into(),
        ));
    }
    Ok(out)
}

/// # Safety
/// Same requirements as odb_create; options may be NULL or a live initialized `odb_open_options_t`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_create_with_options(
    path: *const c_char,
    options: *const OdbOpenOptions,
    out: *mut *mut OdbDatabase,
) -> i32 {
    unsafe { open_impl(path, options, out, true) }
}

/// # Safety
/// Same requirements as odb_open; options may be NULL or a live initialized `odb_open_options_t`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_open_with_options(
    path: *const c_char,
    options: *const OdbOpenOptions,
    out: *mut *mut OdbDatabase,
) -> i32 {
    unsafe { open_impl(path, options, out, false) }
}

unsafe fn open_impl(
    path: *const c_char,
    options: *const OdbOpenOptions,
    out: *mut *mut OdbDatabase,
    create: bool,
) -> i32 {
    boundary(|| {
        if out.is_null() {
            return Err(Error::Invalid("NULL output handle".into()));
        }
        // SAFETY: out is writable according to the caller contract.
        unsafe { out.write(ptr::null_mut()) };
        let path = unsafe { text(path)? };
        let opts = unsafe { parse_open_options(options)? };
        let db = if create {
            Database::create_with_options(path, opts)?
        } else {
            Database::open_with_options(path, opts)?
        };
        let connection = Box::new(OdbDatabase { db, failed: false });
        unsafe { out.write(Box::into_raw(connection)) };
        Ok(())
    })
}

/// # Safety
/// The non-NULL handle must be live and exclusively owned. Consumed on every return.
/// NULL is allowed. Never reuse or close a consumed handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_close(pointer: *mut OdbDatabase) -> i32 {
    boundary(|| {
        if pointer.is_null() {
            return Ok(());
        }
        // SAFETY: takes ownership of the Box returned by open_impl, exactly once.
        let connection = unsafe { *Box::from_raw(pointer) };
        connection.db.close()
    })
}

/// # Safety
/// pointer is an exclusively accessed writer handle; out points to writable
/// handle storage. The returned read-only handle may run on another thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_read_snapshot(
    pointer: *mut OdbDatabase,
    out: *mut *mut OdbDatabase,
) -> i32 {
    with_database(pointer, |db| {
        if out.is_null() {
            return Err(Error::Invalid("NULL snapshot output".into()));
        }
        unsafe { *out = ptr::null_mut() };
        let reader = db.read_snapshot()?;
        unsafe {
            *out = Box::into_raw(Box::new(OdbDatabase {
                db: reader,
                failed: false,
            }))
        };
        Ok(())
    })
}

macro_rules! transaction_call {
    ($name:ident, $method:ident) => {
        /// # Safety
        /// pointer must be a live database handle with no concurrent calls.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(pointer: *mut OdbDatabase) -> i32 {
            with_database(pointer, |db| db.$method())
        }
    };
}
transaction_call!(odb_begin, begin);
transaction_call!(odb_commit, commit);
transaction_call!(odb_rollback, rollback);
transaction_call!(odb_checkpoint, checkpoint);

/// # Safety
/// pointer must be an exclusively accessed live database handle; name is live NUL-terminated UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_savepoint(pointer: *mut OdbDatabase, name: *const c_char) -> i32 {
    with_database(pointer, |db| db.savepoint(unsafe { text(name)? }))
}

/// # Safety
/// pointer must be an exclusively accessed live database handle; name is live NUL-terminated UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_release_savepoint(
    pointer: *mut OdbDatabase,
    name: *const c_char,
) -> i32 {
    with_database(pointer, |db| db.release_savepoint(unsafe { text(name)? }))
}

/// # Safety
/// pointer must be an exclusively accessed live database handle; name is live NUL-terminated UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_rollback_to_savepoint(
    pointer: *mut OdbDatabase,
    name: *const c_char,
) -> i32 {
    with_database(pointer, |db| {
        db.rollback_to_savepoint(unsafe { text(name)? })
    })
}
/// # Safety
/// pointer is exclusively accessed; table is live NUL-terminated UTF-8.
/// Explicit, synchronous maintenance; its WAL and construction costs are real.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_refresh_column_snapshot(
    pointer: *mut OdbDatabase,
    table: *const c_char,
) -> i32 {
    with_database(pointer, |db| {
        db.refresh_column_snapshot(unsafe { text(table)? })?;
        Ok(())
    })
}

/// # Safety
/// pointer is a live, exclusively accessed database handle; path is live,
/// NUL-terminated UTF-8. Existing targets and active transactions are rejected.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_backup(pointer: *mut OdbDatabase, path: *const c_char) -> i32 {
    with_database(pointer, |db| db.backup(unsafe { text(path)? }))
}

/// # Safety
/// pointer is an exclusive live handle, table is valid NUL-terminated UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_set_sql_sequence(
    pointer: *mut OdbDatabase,
    table: *const c_char,
    sequence: i64,
) -> i32 {
    with_database(pointer, |db| {
        db.set_sql_sequence(unsafe { text(table)? }, sequence)
    })
}

/// # Safety
/// Same exclusive database, SQL/parameters and owned result contract as odb_execute.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_describe(
    pointer: *mut OdbDatabase,
    sql: *const c_char,
    parameters: *const OdbValue,
    count: usize,
    out: *mut *mut OdbResult,
) -> i32 {
    if !out.is_null() {
        unsafe { out.write(ptr::null_mut()) };
    }
    with_database(pointer, |db| {
        if out.is_null() {
            return Err(Error::Invalid("NULL describe output".into()));
        }
        let values = if count == 0 {
            vec![]
        } else {
            unsafe { values(parameters, count)? }
        };
        let result = db.describe_sql(unsafe { text(sql)? }, &values)?;
        unsafe {
            out.write(Box::into_raw(Box::new(OdbResult {
                storage: ResultStorage::Materialized(result),
            })))
        };
        Ok(())
    })
}

/// # Safety
/// Same requirements as odb_backup. token is non-NULL and live until this call
/// completes; cancel may run concurrently, but free must wait for both calls.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_backup_with_cancellation(
    pointer: *mut OdbDatabase,
    path: *const c_char,
    token: *const OdbCancellation,
) -> i32 {
    with_database(pointer, |db| {
        let token = unsafe { token.as_ref() }
            .ok_or_else(|| Error::Invalid("NULL cancellation token".into()))?
            .token
            .clone();
        db.backup_with_cancellation(unsafe { text(path)? }, &token)
    })
}

/// # Safety
/// out is writable. The returned token must be freed once with cancellation_free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_cancellation_create(out: *mut *mut OdbCancellation) -> i32 {
    boundary(|| {
        if out.is_null() {
            return Err(Error::Invalid("NULL cancellation output".into()));
        }
        unsafe {
            out.write(Box::into_raw(Box::new(OdbCancellation {
                token: CancellationToken::new(),
            })))
        };
        Ok(())
    })
}
/// # Safety
/// token is live and not concurrently freed. Cancellation may be called from another
/// thread during a stream or backup, unlike operations on database/result/statement handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_cancellation_cancel(token: *const OdbCancellation) -> i32 {
    boundary(|| {
        let token = unsafe { token.as_ref() }
            .ok_or_else(|| Error::Invalid("NULL cancellation token".into()))?;
        token.token.cancel();
        Ok(())
    })
}
/// # Safety
/// Exclusively owned token; no active stream, backup or cancel calls using it. NULL is allowed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_cancellation_free(token: *mut OdbCancellation) -> i32 {
    boundary(|| {
        if !token.is_null() {
            unsafe { drop(Box::from_raw(token)) };
        }
        Ok(())
    })
}

unsafe fn stream_options(
    options: *const OdbStreamOptions,
) -> Result<(OdbStreamOptions, StreamOptions)> {
    let foreign =
        unsafe { options.as_ref() }.ok_or_else(|| Error::Invalid("NULL stream options".into()))?;
    if foreign.callback.is_none() {
        return Err(Error::Invalid("NULL stream callback".into()));
    }
    let mut options = StreamOptions::default();
    if foreign.batch_rows != 0 {
        options.batch_rows = foreign.batch_rows;
    }
    if foreign.memory_budget != 0 {
        options.query.memory_budget = foreign.memory_budget;
    }
    if foreign.max_buffered_rows != 0 {
        options.query.max_buffered_rows = foreign.max_buffered_rows;
    }
    if !foreign.cancellation.is_null() {
        options.cancellation = unsafe { &*foreign.cancellation }.token.clone();
    }
    Ok((*foreign, options))
}
unsafe fn deliver_stream(
    mut stream: QueryStream<'_>,
    options: OdbStreamOptions,
    delivered: *mut u64,
) -> Result<()> {
    let callback = options.callback.expect("callback validated");
    let columns = stream.columns().to_vec();
    let mut count = 0u64;
    while let Some(batch) = stream.next_stream_batch()? {
        count = count
            .checked_add(batch.len() as u64)
            .ok_or_else(|| Error::Invalid("stream row count overflow".into()))?;
        let storage = match batch {
            StreamBatch::Columnar {
                batch,
                projection,
                rows,
                offset,
                len,
            } => ResultStorage::Columnar {
                columns: columns.clone(),
                batch,
                projection,
                rows,
                offset,
                len,
            },
            StreamBatch::Rows(rows) => ResultStorage::Materialized(opendb::StatementResult {
                columns: columns.clone(),
                rows,
                ..Default::default()
            }),
        };
        let borrowed = OdbResult { storage };
        let stop = unsafe { callback(options.context, &borrowed) };
        unsafe { delivered.write(count) };
        if stop != 0 {
            break;
        }
    }
    Ok(())
}
unsafe fn with_spill(
    mut options: StreamOptions,
    foreign: *const OdbSpillOptions,
) -> Result<StreamOptions> {
    let mut spill = opendb::SpillOptions::default();
    if let Some(foreign) = unsafe { foreign.as_ref() } {
        if !foreign.directory.is_null() {
            spill.directory = std::path::PathBuf::from(unsafe { text(foreign.directory)? });
        }
        if foreign.max_bytes != 0 {
            spill.max_bytes = foreign.max_bytes;
        }
        if foreign.merge_fan_in != 0 {
            spill.merge_fan_in = foreign.merge_fan_in;
        }
    }
    options.spill = Some(spill);
    Ok(options)
}
/// # Safety
/// Same callback/pointer contracts as execute_stream. spill may be NULL for defaults,
/// otherwise its UTF-8 directory and struct must remain live during this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_execute_stream_spill(
    pointer: *mut OdbDatabase,
    sql: *const c_char,
    input: *const OdbValue,
    count: usize,
    options: *const OdbStreamOptions,
    spill: *const OdbSpillOptions,
    delivered: *mut u64,
) -> i32 {
    with_database(pointer, |db| {
        if delivered.is_null() {
            return Err(Error::Invalid("NULL delivered-row output".into()));
        }
        unsafe { delivered.write(0) };
        let (foreign, options) = unsafe { stream_options(options)? };
        let options = unsafe { with_spill(options, spill)? };
        let parameters = if count == 0 {
            Vec::new()
        } else {
            unsafe { values(input, count)? }
        };
        let stream = db.stream_sql(unsafe { text(sql)? }, &parameters, options)?;
        unsafe { deliver_stream(stream, foreign, delivered) }
    })
}
/// # Safety
/// Same as statement_stream plus the spill pointer requirements of execute_stream_spill.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_statement_stream_spill(
    pointer: *mut OdbDatabase,
    statement: *const OdbStatement,
    input: *const OdbValue,
    count: usize,
    options: *const OdbStreamOptions,
    spill: *const OdbSpillOptions,
    delivered: *mut u64,
) -> i32 {
    with_database(pointer, |db| {
        if delivered.is_null() {
            return Err(Error::Invalid("NULL delivered-row output".into()));
        }
        unsafe { delivered.write(0) };
        let statement =
            unsafe { statement.as_ref() }.ok_or_else(|| Error::Invalid("NULL statement".into()))?;
        let (foreign, options) = unsafe { stream_options(options)? };
        let options = unsafe { with_spill(options, spill)? };
        let parameters = if count == 0 {
            Vec::new()
        } else {
            unsafe { values(input, count)? }
        };
        let stream = db.stream_prepared(&statement.statement, &parameters, options)?;
        unsafe { deliver_stream(stream, foreign, delivered) }
    })
}
/// # Safety
/// All inputs follow execute's contracts; options and delivered are valid pointers.
/// Callback/result/context must follow the streaming lifetime and no-reentrancy
/// contract in opendb.h. Only SELECT is accepted; no mutation occurs on rejection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_execute_stream(
    pointer: *mut OdbDatabase,
    sql: *const c_char,
    input: *const OdbValue,
    count: usize,
    options: *const OdbStreamOptions,
    delivered: *mut u64,
) -> i32 {
    with_database(pointer, |db| {
        if delivered.is_null() {
            return Err(Error::Invalid("NULL delivered-row output".into()));
        }
        unsafe { delivered.write(0) };
        let (foreign, options) = unsafe { stream_options(options)? };
        let parameters = if count == 0 {
            Vec::new()
        } else {
            unsafe { values(input, count)? }
        };
        let stream = db.stream_sql(unsafe { text(sql)? }, &parameters, options)?;
        unsafe { deliver_stream(stream, foreign, delivered) }
    })
}
/// # Safety
/// Same as execute_stream, plus a live prepared statement for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_statement_stream(
    pointer: *mut OdbDatabase,
    statement: *const OdbStatement,
    input: *const OdbValue,
    count: usize,
    options: *const OdbStreamOptions,
    delivered: *mut u64,
) -> i32 {
    with_database(pointer, |db| {
        if delivered.is_null() {
            return Err(Error::Invalid("NULL delivered-row output".into()));
        }
        unsafe { delivered.write(0) };
        let statement =
            unsafe { statement.as_ref() }.ok_or_else(|| Error::Invalid("NULL statement".into()))?;
        let (foreign, options) = unsafe { stream_options(options)? };
        let parameters = if count == 0 {
            Vec::new()
        } else {
            unsafe { values(input, count)? }
        };
        let stream = db.stream_prepared(&statement.statement, &parameters, options)?;
        unsafe { deliver_stream(stream, foreign, delivered) }
    })
}

/// # Safety
/// Live exclusive database, NUL-terminated UTF-8 SQL, readable count-sized input
/// (NULL allowed for zero count), writable output pointer. Free success with odb_result_free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_execute(
    pointer: *mut OdbDatabase,
    sql: *const c_char,
    input: *const OdbValue,
    count: usize,
    out: *mut *mut OdbResult,
) -> i32 {
    with_database(pointer, |db| {
        if out.is_null() {
            return Err(Error::Invalid("NULL SQL result output".into()));
        }
        unsafe { out.write(ptr::null_mut()) };
        let parameters = if count == 0 {
            Vec::new()
        } else {
            unsafe { values(input, count)? }
        };
        let result = db.execute(unsafe { text(sql)? }, &parameters)?;
        unsafe {
            out.write(Box::into_raw(Box::new(OdbResult {
                storage: ResultStorage::Materialized(result),
            })))
        };
        Ok(())
    })
}

/// # Safety
/// Exclusive live database, NUL-terminated UTF-8 SQL, writable statement output.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_prepare(
    pointer: *mut OdbDatabase,
    sql: *const c_char,
    out: *mut *mut OdbStatement,
) -> i32 {
    with_database(pointer, |db| {
        if out.is_null() {
            return Err(Error::Invalid("NULL statement output".into()));
        }
        unsafe { out.write(ptr::null_mut()) };
        let statement = db.prepare(unsafe { text(sql)? })?;
        unsafe { out.write(Box::into_raw(Box::new(OdbStatement { statement }))) };
        Ok(())
    })
}
/// # Safety
/// Live statement and writable aligned count output.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_statement_parameter_count(
    statement: *const OdbStatement,
    count: *mut usize,
) -> i32 {
    boundary(|| {
        if statement.is_null() || count.is_null() {
            return Err(Error::Invalid("NULL statement/count".into()));
        }
        unsafe { count.write((*statement).statement.parameter_count()) };
        Ok(())
    })
}
/// # Safety
/// Exclusive live database, live statement, readable count-sized parameters
/// (NULL allowed for zero count), writable result output. Does not consume statement.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_statement_execute(
    pointer: *mut OdbDatabase,
    statement: *const OdbStatement,
    input: *const OdbValue,
    count: usize,
    out: *mut *mut OdbResult,
) -> i32 {
    with_database(pointer, |db| {
        if out.is_null() {
            return Err(Error::Invalid("NULL SQL result output".into()));
        }
        unsafe { out.write(ptr::null_mut()) };
        if statement.is_null() {
            return Err(Error::Invalid("NULL statement".into()));
        }
        let statement = unsafe { &(*statement).statement };
        let storage = if count == 1 && !input.is_null() && unsafe { (*input).tag } == 1 {
            let key = unsafe { (*input).integer };
            if let Some(single) =
                db.execute_prepared_point_fast(statement, key, QueryOptions::default())?
            {
                ResultStorage::SingleRow(single)
            } else {
                ResultStorage::Materialized(db.execute_prepared(statement, &[Value::Integer(key)])?)
            }
        } else if count == 0 {
            ResultStorage::Materialized(db.execute_prepared(statement, &[])?)
        } else if statement.is_parameter_insert() {
            let mut buf = [RecordValue::Null; 256];
            let len = unsafe { fill_borrowed_values(input, count, &mut buf)? };
            if let Some(result) = db.execute_prepared_insert_borrowed(statement, &buf[..len])? {
                ResultStorage::Materialized(result)
            } else {
                let owned: Vec<Value> = buf[..len]
                    .iter()
                    .copied()
                    .map(RecordValue::into_owned)
                    .collect();
                ResultStorage::Materialized(db.execute_prepared(statement, &owned)?)
            }
        } else {
            let parameters = unsafe { values(input, count)? };
            ResultStorage::Materialized(db.execute_prepared(statement, &parameters)?)
        };
        unsafe { out.write(Box::into_raw(Box::new(OdbResult { storage }))) };
        Ok(())
    })
}
/// # Safety
/// Exclusively owned live statement, freed exactly once. NULL is allowed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_statement_free(statement: *mut OdbStatement) -> i32 {
    boundary(|| {
        if !statement.is_null() {
            unsafe { drop(Box::from_raw(statement)) };
        }
        Ok(())
    })
}

/// # Safety
/// Live result and writable, aligned outputs. Outputs are written on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_shape(
    result: *const OdbResult,
    rows: *mut usize,
    columns: *mut usize,
    affected: *mut u64,
) -> i32 {
    boundary(|| {
        if result.is_null() || rows.is_null() || columns.is_null() || affected.is_null() {
            return Err(Error::Invalid("NULL SQL result/shape output".into()));
        }
        match &unsafe { &*result }.storage {
            ResultStorage::Materialized(result) => unsafe {
                rows.write(result.rows.len());
                columns.write(result.columns.len());
                affected.write(result.affected_rows);
            },
            ResultStorage::SingleRow(single) => unsafe {
                rows.write(usize::from(single.row.is_some()));
                columns.write(single.columns.len());
                affected.write(0);
            },
            ResultStorage::Columnar {
                columns: cols, len, ..
            } => unsafe {
                rows.write(*len);
                columns.write(cols.len());
                affected.write(0);
            },
        }
        Ok(())
    })
}

/// # Safety
/// Live result, valid column index, writable output. Name bytes borrowed until result_free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_column(
    result: *const OdbResult,
    index: usize,
    out: *mut OdbResultColumn,
) -> i32 {
    boundary(|| {
        if result.is_null() || out.is_null() {
            return Err(Error::Invalid("NULL SQL result/column output".into()));
        }
        let cols: &[OutputColumn] = match &unsafe { &*result }.storage {
            ResultStorage::Materialized(result) => result.columns.as_slice(),
            ResultStorage::SingleRow(single) => &single.columns,
            ResultStorage::Columnar { columns, .. } => columns.as_slice(),
        };
        let column = cols
            .get(index)
            .ok_or_else(|| Error::Invalid("SQL result column out of bounds".into()))?;
        unsafe {
            out.write(OdbResultColumn {
                name: column.name.as_ptr(),
                name_len: column.name.len(),
                data_type: column.data_type as u32,
                nullable: u32::from(column.nullable),
            });
        }
        Ok(())
    })
}

/// Copy a bounded, row-major window of value descriptors. Text/blob bytes stay
/// borrowed from result until it is freed (or the stream callback returns).
/// # Safety
/// Result is live; output points to capacity writable OdbValues, exclusively
/// accessed for this call. Returned byte pointers must never be mutated/freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_values(
    result: *const OdbResult,
    first_row: usize,
    row_count: usize,
    output: *mut OdbValue,
    capacity: usize,
) -> i32 {
    boundary(|| {
        if result.is_null() {
            return Err(Error::Invalid("NULL SQL result".into()));
        }
        match &unsafe { &*result }.storage {
            ResultStorage::SingleRow(single) => {
                let total_rows = usize::from(single.row.is_some());
                first_row
                    .checked_add(row_count)
                    .filter(|end| *end <= total_rows)
                    .ok_or_else(|| Error::Invalid("SQL row window out of bounds".into()))?;
                let count = row_count
                    .checked_mul(single.columns.len())
                    .ok_or_else(|| Error::Invalid("SQL value count overflow".into()))?;
                if count > capacity || count > 65536 || (count != 0 && output.is_null()) {
                    return Err(Error::Invalid("SQL value output capacity invalid".into()));
                }
                if row_count == 1
                    && let Some(row) = &single.row
                {
                    let slice = row.as_slice();
                    if slice.len() != single.columns.len() {
                        return Err(Error::Corrupt("SQL result row width mismatch".into()));
                    }
                    for (index, value) in slice.iter().enumerate() {
                        unsafe {
                            output.add(index).write(borrowed_value(value));
                        }
                    }
                }
            }
            ResultStorage::Materialized(result) => {
                let end = first_row
                    .checked_add(row_count)
                    .filter(|end| *end <= result.rows.len())
                    .ok_or_else(|| Error::Invalid("SQL row window out of bounds".into()))?;
                let count = row_count
                    .checked_mul(result.columns.len())
                    .ok_or_else(|| Error::Invalid("SQL value count overflow".into()))?;
                if count > capacity || count > 65536 || (count != 0 && output.is_null()) {
                    return Err(Error::Invalid("SQL value output capacity invalid".into()));
                }
                if result.rows[first_row..end]
                    .iter()
                    .any(|row| row.len() != result.columns.len())
                {
                    return Err(Error::Corrupt("SQL result row width mismatch".into()));
                }
                let mut index = 0;
                for row in &result.rows[first_row..end] {
                    for value in row {
                        unsafe {
                            output.add(index).write(borrowed_value(value));
                        }
                        index += 1;
                    }
                }
            }
            ResultStorage::Columnar {
                columns,
                batch,
                projection,
                rows,
                offset,
                len,
            } => {
                first_row
                    .checked_add(row_count)
                    .filter(|end| *end <= *len)
                    .ok_or_else(|| Error::Invalid("SQL row window out of bounds".into()))?;
                let ncols = columns.len();
                let count = row_count
                    .checked_mul(ncols)
                    .ok_or_else(|| Error::Invalid("SQL value count overflow".into()))?;
                if count > capacity || count > 65536 || (count != 0 && output.is_null()) {
                    return Err(Error::Invalid("SQL value output capacity invalid".into()));
                }
                if projection.len() != ncols {
                    return Err(Error::Corrupt(
                        "SQL result projection width mismatch".into(),
                    ));
                }
                let batch_cols = batch.columns();
                for &col_idx in projection {
                    if col_idx >= batch_cols.len() {
                        return Err(Error::Corrupt("SQL result projection out of bounds".into()));
                    }
                }
                if count == 0 {
                    return Ok(());
                }
                let start_pos = offset
                    .checked_add(first_row)
                    .ok_or_else(|| Error::Invalid("SQL row offset overflow".into()))?;
                let end_pos = start_pos
                    .checked_add(row_count)
                    .ok_or_else(|| Error::Invalid("SQL row offset overflow".into()))?;
                let selected_slice = match rows {
                    Some(selected) => {
                        let sub = selected.get(start_pos..end_pos).ok_or_else(|| {
                            Error::Corrupt("SQL selection slice out of bounds".into())
                        })?;
                        for &sr in sub {
                            if sr >= batch.row_count() {
                                return Err(Error::Corrupt(
                                    "SQL selection row out of bounds".into(),
                                ));
                            }
                        }
                        Some(sub)
                    }
                    None => {
                        if end_pos > batch.row_count() {
                            return Err(Error::Corrupt("SQL batch slice out of bounds".into()));
                        }
                        None
                    }
                };
                let mut fast_cols = Vec::with_capacity(ncols);
                let probe = selected_slice.map_or(start_pos, |s| s[0]);
                for &col_idx in projection {
                    let col = &batch_cols[col_idx];
                    let validity = col.validity_bitmap();
                    let fast = match col.data_type() {
                        DataType::Integer => match col.integer_slice()? {
                            IntegerSlice::I64(vals) => FastCol::IntI64(vals),
                            IntegerSlice::U8 { base, offsets } => FastCol::IntU8 { base, offsets },
                            IntegerSlice::U16 { base, offsets } => {
                                FastCol::IntU16 { base, offsets }
                            }
                            IntegerSlice::U32 { base, offsets } => {
                                FastCol::IntU32 { base, offsets }
                            }
                            IntegerSlice::Sequence { start, step, .. } => {
                                FastCol::IntSeq { start, step }
                            }
                        },
                        DataType::Boolean => FastCol::Bool(col.boolean_values()?),
                        DataType::Float => FastCol::Float(col.float_values()?),
                        DataType::Text => {
                            if col.is_placeholder() {
                                return Err(Error::Corrupt(
                                    "SQL result references placeholder".into(),
                                ));
                            }
                            match col.text_dictionary_view() {
                                Some(TextDictionaryView::ArcsU16 { values, codes }) => {
                                    FastCol::TextArcsU16 { values, codes }
                                }
                                Some(TextDictionaryView::ArenaU8 {
                                    arena,
                                    offsets,
                                    codes,
                                }) => FastCol::TextArenaU8 {
                                    arena,
                                    offsets,
                                    codes,
                                },
                                Some(TextDictionaryView::ArenaU16 {
                                    arena,
                                    offsets,
                                    codes,
                                }) => FastCol::TextArenaU16 {
                                    arena,
                                    offsets,
                                    codes,
                                },
                                None => {
                                    col.text_str(probe)?;
                                    FastCol::TextGeneric(col)
                                }
                            }
                        }
                        DataType::Blob => {
                            col.blob_value(probe)?;
                            FastCol::BlobGeneric(col)
                        }
                    };
                    fast_cols.push((fast, validity));
                }
                const TILE: usize = 64;
                let mut tile_start = 0usize;
                while tile_start < row_count {
                    let tile_end = (tile_start + TILE).min(row_count);
                    let tile_len = tile_end - tile_start;
                    for (col_pos, &(fast, validity)) in fast_cols.iter().enumerate() {
                        let dst_col = unsafe { output.add(tile_start * ncols + col_pos) };
                        unsafe {
                            match (selected_slice, validity) {
                                (None, None) => write_tile_contiguous(
                                    fast,
                                    start_pos + tile_start,
                                    tile_len,
                                    ncols,
                                    dst_col,
                                )?,
                                (Some(sel), None) => write_tile_selected(
                                    fast,
                                    &sel[tile_start..tile_end],
                                    ncols,
                                    dst_col,
                                )?,
                                (None, Some(bits)) => write_tile_contiguous_nullable(
                                    fast,
                                    bits,
                                    start_pos + tile_start,
                                    tile_len,
                                    ncols,
                                    dst_col,
                                )?,
                                (Some(sel), Some(bits)) => write_tile_selected_nullable(
                                    fast,
                                    bits,
                                    &sel[tile_start..tile_end],
                                    ncols,
                                    dst_col,
                                )?,
                            }
                        }
                    }
                    tile_start = tile_end;
                }
            }
        }
        Ok(())
    })
}

/// # Safety
/// Live result and writable output. Returns an independent owned row; free with row_free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_row(
    result: *const OdbResult,
    index: usize,
    out: *mut *mut OdbRow,
) -> i32 {
    boundary(|| {
        if out.is_null() {
            return Err(Error::Invalid("NULL SQL row output".into()));
        }
        unsafe { out.write(ptr::null_mut()) };
        if result.is_null() {
            return Err(Error::Invalid("NULL SQL result".into()));
        }
        let values = match &unsafe { &*result }.storage {
            ResultStorage::Materialized(result) => result
                .rows
                .get(index)
                .ok_or_else(|| Error::Invalid("SQL row index out of bounds".into()))?
                .clone(),
            ResultStorage::SingleRow(single) => single
                .row
                .as_ref()
                .filter(|_| index == 0)
                .ok_or_else(|| Error::Invalid("SQL row index out of bounds".into()))?
                .as_slice()
                .to_vec(),
            ResultStorage::Columnar {
                batch,
                projection,
                rows,
                offset,
                len,
                ..
            } => {
                if index >= *len {
                    return Err(Error::Invalid("SQL row index out of bounds".into()));
                }
                let src_row = match rows {
                    Some(selected) => selected[offset + index],
                    None => offset + index,
                };
                let cols = batch.columns();
                projection
                    .iter()
                    .map(|&col_idx| cols[col_idx].value(src_row))
                    .collect::<Result<Vec<_>>>()?
            }
        };
        unsafe { out.write(Box::into_raw(Box::new(OdbRow { values }))) };
        Ok(())
    })
}

/// # Safety
/// Live exclusively owned result, freed exactly once. NULL is allowed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_free(result: *mut OdbResult) -> i32 {
    boundary(|| {
        if !result.is_null() {
            unsafe { drop(Box::from_raw(result)) };
        }
        Ok(())
    })
}

/// # Safety
/// pointer is live/exclusive; output points to writable aligned OdbInfo.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_info(pointer: *mut OdbDatabase, output: *mut OdbInfo) -> i32 {
    with_database(pointer, |db| {
        if output.is_null() {
            return Err(Error::Invalid("NULL info output".into()));
        }
        let info = db.info();
        unsafe {
            output.write(OdbInfo {
                abi_version: 0,
                format_version: info.format_version,
                page_size: info.page_size as u32,
                reserved: 0,
                page_count: info.page_count,
                catalog_root: info.catalog_root,
                generation: info.generation,
                uuid: info.uuid,
            })
        };
        Ok(())
    })
}

/// # Safety
/// Strings and the count-sized column array must be readable for the call.
/// primary_key may be NULL; all other names are NUL-terminated UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_create_table(
    pointer: *mut OdbDatabase,
    name: *const c_char,
    columns: *const OdbColumn,
    count: usize,
    primary_key: *const c_char,
) -> i32 {
    with_database(pointer, |db| {
        if count == 0 || count > 256 || columns.is_null() {
            return Err(Error::Invalid(
                "column array must contain 1..256 entries".into(),
            ));
        }
        let mut decoded = Vec::new();
        for column in unsafe { slice::from_raw_parts(columns, count) } {
            if column.nullable > 1 {
                return Err(Error::Invalid("nullable must be 0 or 1".into()));
            }
            let ty = u8::try_from(column.data_type)
                .map_err(|_| Error::Invalid("type tag out of range".into()))?;
            let data_type =
                DataType::from_tag(ty).map_err(|_| Error::Invalid("unknown column type".into()))?;
            decoded.push(Column {
                name: unsafe { text(column.name)? }.to_owned(),
                data_type,
                nullable: column.nullable != 0,
            });
        }
        let schema = Schema {
            name: unsafe { text(name)? }.to_owned(),
            columns: decoded,
        };
        if primary_key.is_null() {
            db.create_table(schema)?;
        } else {
            db.create_table_with_primary_key(schema, unsafe { text(primary_key)? })?;
        }
        Ok(())
    })
}

unsafe fn fill_borrowed_values<'a>(
    pointer: *const OdbValue,
    count: usize,
    out: &mut [RecordValue<'a>; 256],
) -> Result<usize> {
    if count == 0 || count > 256 || pointer.is_null() {
        return Err(Error::Invalid(
            "value array must contain 1..256 entries".into(),
        ));
    }
    let mut input_bytes = 0usize;
    for (idx, value) in unsafe { slice::from_raw_parts(pointer, count) }
        .iter()
        .enumerate()
    {
        out[idx] = match value.tag {
            0 => RecordValue::Null,
            1 => RecordValue::Integer(value.integer),
            2 => match value.integer {
                0 => RecordValue::Boolean(false),
                1 => RecordValue::Boolean(true),
                _ => return Err(Error::Invalid("boolean must be 0 or 1".into())),
            },
            3 => RecordValue::Float(value.floating),
            4 | 5 => {
                input_bytes = input_bytes
                    .checked_add(value.len)
                    .filter(|n| *n <= 16 * 1024 * 1024)
                    .ok_or_else(|| Error::Invalid("bound value buffers exceed 16 MiB".into()))?;
                if value.len > 8 * 1024 * 1024 {
                    return Err(Error::Invalid(
                        "value exceeds 8 MiB logical record limit".into(),
                    ));
                }
                let bytes = if value.len == 0 {
                    &[][..]
                } else {
                    if value.data.is_null() {
                        return Err(Error::Invalid("NULL nonempty value buffer".into()));
                    }
                    unsafe { slice::from_raw_parts(value.data, value.len) }
                };
                if value.tag == 4 {
                    RecordValue::Text(
                        std::str::from_utf8(bytes)
                            .map_err(|_| Error::Invalid("text value must be UTF-8".into()))?,
                    )
                } else {
                    RecordValue::Blob(bytes)
                }
            }
            _ => return Err(Error::Invalid("unknown value tag".into())),
        };
    }
    Ok(count)
}

unsafe fn values(pointer: *const OdbValue, count: usize) -> Result<Vec<Value>> {
    let mut buf = [RecordValue::Null; 256];
    let len = unsafe { fill_borrowed_values(pointer, count, &mut buf)? };
    Ok(buf[..len]
        .iter()
        .copied()
        .map(RecordValue::into_owned)
        .collect())
}

/// # Safety
/// The handle, table string, values array and writable output must be live/aligned.
/// Buffers are borrowed only during the call; output is written on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_insert(
    pointer: *mut OdbDatabase,
    table: *const c_char,
    input: *const OdbValue,
    count: usize,
    output: *mut OdbRecordId,
) -> i32 {
    with_database(pointer, |db| {
        if output.is_null() {
            return Err(Error::Invalid("NULL record ID output".into()));
        }
        let values = unsafe { values(input, count)? };
        let id = db.insert(unsafe { text(table)? }, &values)?;
        unsafe {
            output.write(OdbRecordId {
                page: id.page,
                generation: id.generation,
                slot: id.slot,
                reserved: 0,
            })
        };
        Ok(())
    })
}

/// # Safety
/// The handle/table are live; out points to writable row-pointer storage.
/// Success with NULL row means no match. Release each non-NULL row with odb_row_free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_get_by_key(
    pointer: *mut OdbDatabase,
    table: *const c_char,
    key: i64,
    out: *mut *mut OdbRow,
) -> i32 {
    with_database(pointer, |db| {
        if out.is_null() {
            return Err(Error::Invalid("NULL row output".into()));
        }
        unsafe { out.write(ptr::null_mut()) };
        if let Some(values) = db.get_by_key(unsafe { text(table)? }, key)? {
            unsafe { out.write(Box::into_raw(Box::new(OdbRow { values }))) };
        }
        Ok(())
    })
}

/// # Safety
/// row must be a live row handle and length a writable aligned size_t pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_row_len(row: *const OdbRow, length: *mut usize) -> i32 {
    boundary(|| {
        if row.is_null() || length.is_null() {
            return Err(Error::Invalid("NULL row or length output".into()));
        }
        unsafe { length.write((*row).values.len()) };
        Ok(())
    })
}

#[inline]
fn odb_null() -> OdbValue {
    OdbValue {
        tag: 0,
        integer: 0,
        floating: 0.0,
        data: ptr::null(),
        len: 0,
    }
}

#[inline]
fn odb_int(v: i64) -> OdbValue {
    OdbValue {
        tag: 1,
        integer: v,
        floating: 0.0,
        data: ptr::null(),
        len: 0,
    }
}

#[inline]
fn odb_bool(v: bool) -> OdbValue {
    OdbValue {
        tag: 2,
        integer: i64::from(v),
        floating: 0.0,
        data: ptr::null(),
        len: 0,
    }
}

#[inline]
fn odb_float(v: f64) -> OdbValue {
    OdbValue {
        tag: 3,
        integer: 0,
        floating: v,
        data: ptr::null(),
        len: 0,
    }
}

#[inline]
fn odb_text(s: &str) -> OdbValue {
    OdbValue {
        tag: 4,
        integer: 0,
        floating: 0.0,
        data: s.as_ptr(),
        len: s.len(),
    }
}

#[inline]
fn odb_blob(b: &[u8]) -> OdbValue {
    OdbValue {
        tag: 5,
        integer: 0,
        floating: 0.0,
        data: b.as_ptr(),
        len: b.len(),
    }
}

#[derive(Clone, Copy)]
enum FastCol<'a> {
    IntI64(&'a [i64]),
    IntU8 {
        base: i64,
        offsets: &'a [u8],
    },
    IntU16 {
        base: i64,
        offsets: &'a [u16],
    },
    IntU32 {
        base: i64,
        offsets: &'a [u32],
    },
    IntSeq {
        start: i64,
        step: i64,
    },
    TextArcsU16 {
        values: &'a [Arc<str>],
        codes: &'a [u16],
    },
    TextArenaU8 {
        arena: &'a str,
        offsets: &'a [u32],
        codes: &'a [u8],
    },
    TextArenaU16 {
        arena: &'a str,
        offsets: &'a [u32],
        codes: &'a [u16],
    },
    TextGeneric(&'a ColumnVector),
    Bool(&'a [bool]),
    Float(&'a [f64]),
    BlobGeneric(&'a ColumnVector),
}

#[inline]
unsafe fn write_tile_contiguous(
    col: FastCol<'_>,
    start: usize,
    len: usize,
    stride: usize,
    dst: *mut OdbValue,
) -> Result<()> {
    match col {
        FastCol::IntI64(vals) => {
            let slice = &vals[start..start + len];
            for (r, &v) in slice.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_int(v)) };
            }
        }
        FastCol::IntU8 { base, offsets } => {
            let slice = &offsets[start..start + len];
            for (r, &off) in slice.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_int(base + i64::from(off))) };
            }
        }
        FastCol::IntU16 { base, offsets } => {
            let slice = &offsets[start..start + len];
            for (r, &off) in slice.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_int(base + i64::from(off))) };
            }
        }
        FastCol::IntU32 { base, offsets } => {
            let slice = &offsets[start..start + len];
            for (r, &off) in slice.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_int(base + i64::from(off))) };
            }
        }
        FastCol::IntSeq { start: s0, step } => {
            let mut val = s0.wrapping_add((start as i64).wrapping_mul(step));
            for r in 0..len {
                unsafe { dst.add(r * stride).write(odb_int(val)) };
                val = val.wrapping_add(step);
            }
        }
        FastCol::TextArenaU8 {
            arena,
            offsets,
            codes,
        } => {
            let slice = &codes[start..start + len];
            for (r, &c) in slice.iter().enumerate() {
                let idx = c as usize;
                let s = &arena[offsets[idx] as usize..offsets[idx + 1] as usize];
                unsafe { dst.add(r * stride).write(odb_text(s)) };
            }
        }
        FastCol::TextArenaU16 {
            arena,
            offsets,
            codes,
        } => {
            let slice = &codes[start..start + len];
            for (r, &c) in slice.iter().enumerate() {
                let idx = c as usize;
                let s = &arena[offsets[idx] as usize..offsets[idx + 1] as usize];
                unsafe { dst.add(r * stride).write(odb_text(s)) };
            }
        }
        FastCol::TextArcsU16 { values, codes } => {
            let slice = &codes[start..start + len];
            for (r, &c) in slice.iter().enumerate() {
                unsafe {
                    dst.add(r * stride)
                        .write(odb_text(values[c as usize].as_ref()))
                };
            }
        }
        FastCol::TextGeneric(vec) => {
            for r in 0..len {
                let v = match vec.text_str(start + r)? {
                    Some(s) => odb_text(s),
                    None => odb_null(),
                };
                unsafe { dst.add(r * stride).write(v) };
            }
        }
        FastCol::Bool(vals) => {
            let slice = &vals[start..start + len];
            for (r, &v) in slice.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_bool(v)) };
            }
        }
        FastCol::Float(vals) => {
            let slice = &vals[start..start + len];
            for (r, &v) in slice.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_float(v)) };
            }
        }
        FastCol::BlobGeneric(vec) => {
            for r in 0..len {
                let v = match vec.blob_value(start + r)? {
                    Some(b) => odb_blob(b),
                    None => odb_null(),
                };
                unsafe { dst.add(r * stride).write(v) };
            }
        }
    }
    Ok(())
}

#[inline]
unsafe fn write_tile_selected(
    col: FastCol<'_>,
    sel: &[usize],
    stride: usize,
    dst: *mut OdbValue,
) -> Result<()> {
    match col {
        FastCol::IntI64(vals) => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_int(vals[sr])) };
            }
        }
        FastCol::IntU8 { base, offsets } => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe {
                    dst.add(r * stride)
                        .write(odb_int(base + i64::from(offsets[sr])))
                };
            }
        }
        FastCol::IntU16 { base, offsets } => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe {
                    dst.add(r * stride)
                        .write(odb_int(base + i64::from(offsets[sr])))
                };
            }
        }
        FastCol::IntU32 { base, offsets } => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe {
                    dst.add(r * stride)
                        .write(odb_int(base + i64::from(offsets[sr])))
                };
            }
        }
        FastCol::IntSeq { start, step } => {
            for (r, &sr) in sel.iter().enumerate() {
                let v = start.wrapping_add((sr as i64).wrapping_mul(step));
                unsafe { dst.add(r * stride).write(odb_int(v)) };
            }
        }
        FastCol::TextArenaU8 {
            arena,
            offsets,
            codes,
        } => {
            for (r, &sr) in sel.iter().enumerate() {
                let idx = codes[sr] as usize;
                let s = &arena[offsets[idx] as usize..offsets[idx + 1] as usize];
                unsafe { dst.add(r * stride).write(odb_text(s)) };
            }
        }
        FastCol::TextArenaU16 {
            arena,
            offsets,
            codes,
        } => {
            for (r, &sr) in sel.iter().enumerate() {
                let idx = codes[sr] as usize;
                let s = &arena[offsets[idx] as usize..offsets[idx + 1] as usize];
                unsafe { dst.add(r * stride).write(odb_text(s)) };
            }
        }
        FastCol::TextArcsU16 { values, codes } => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe {
                    dst.add(r * stride)
                        .write(odb_text(values[codes[sr] as usize].as_ref()))
                };
            }
        }
        FastCol::TextGeneric(vec) => {
            for (r, &sr) in sel.iter().enumerate() {
                let v = match vec.text_str(sr)? {
                    Some(s) => odb_text(s),
                    None => odb_null(),
                };
                unsafe { dst.add(r * stride).write(v) };
            }
        }
        FastCol::Bool(vals) => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_bool(vals[sr])) };
            }
        }
        FastCol::Float(vals) => {
            for (r, &sr) in sel.iter().enumerate() {
                unsafe { dst.add(r * stride).write(odb_float(vals[sr])) };
            }
        }
        FastCol::BlobGeneric(vec) => {
            for (r, &sr) in sel.iter().enumerate() {
                let v = match vec.blob_value(sr)? {
                    Some(b) => odb_blob(b),
                    None => odb_null(),
                };
                unsafe { dst.add(r * stride).write(v) };
            }
        }
    }
    Ok(())
}

macro_rules! tile_write_nullable {
    ($col:expr, $bits:expr, $stride:expr, $dst:expr, $iter:expr) => {
        match $col {
            FastCol::IntI64(vals) => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_int(vals[sr])
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::IntU8 { base, offsets } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_int(base + i64::from(offsets[sr]))
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::IntU16 { base, offsets } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_int(base + i64::from(offsets[sr]))
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::IntU32 { base, offsets } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_int(base + i64::from(offsets[sr]))
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::IntSeq { start: s0, step } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_int(s0.wrapping_add((sr as i64).wrapping_mul(step)))
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::TextArenaU8 {
                arena,
                offsets,
                codes,
            } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        let idx = codes[sr] as usize;
                        odb_text(&arena[offsets[idx] as usize..offsets[idx + 1] as usize])
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::TextArenaU16 {
                arena,
                offsets,
                codes,
            } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        let idx = codes[sr] as usize;
                        odb_text(&arena[offsets[idx] as usize..offsets[idx + 1] as usize])
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::TextArcsU16 { values, codes } => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_text(values[codes[sr] as usize].as_ref())
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::TextGeneric(vec) => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        match vec.text_str(sr)? {
                            Some(s) => odb_text(s),
                            None => odb_null(),
                        }
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::Bool(vals) => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_bool(vals[sr])
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::Float(vals) => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        odb_float(vals[sr])
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
            FastCol::BlobGeneric(vec) => {
                for (r, sr) in $iter {
                    let v = if $bits[sr >> 3] & (1 << (sr & 7)) == 0 {
                        odb_null()
                    } else {
                        match vec.blob_value(sr)? {
                            Some(b) => odb_blob(b),
                            None => odb_null(),
                        }
                    };
                    unsafe { $dst.add(r * $stride).write(v) };
                }
            }
        }
    };
}

#[inline]
unsafe fn write_tile_contiguous_nullable(
    col: FastCol<'_>,
    bits: &[u8],
    start: usize,
    len: usize,
    stride: usize,
    dst: *mut OdbValue,
) -> Result<()> {
    tile_write_nullable!(col, bits, stride, dst, (0..len).map(|r| (r, start + r)));
    Ok(())
}

#[inline]
unsafe fn write_tile_selected_nullable(
    col: FastCol<'_>,
    bits: &[u8],
    sel: &[usize],
    stride: usize,
    dst: *mut OdbValue,
) -> Result<()> {
    tile_write_nullable!(col, bits, stride, dst, sel.iter().copied().enumerate());
    Ok(())
}

fn borrowed_value(value: &Value) -> OdbValue {
    let mut encoded = OdbValue {
        tag: 0,
        integer: 0,
        floating: 0.0,
        data: ptr::null(),
        len: 0,
    };
    match value {
        Value::Null => {}
        Value::Integer(v) => {
            encoded.tag = 1;
            encoded.integer = *v;
        }
        Value::Boolean(v) => {
            encoded.tag = 2;
            encoded.integer = i64::from(*v);
        }
        Value::Float(v) => {
            encoded.tag = 3;
            encoded.floating = *v;
        }
        Value::Text(v) => {
            encoded.tag = 4;
            encoded.data = v.as_ptr();
            encoded.len = v.len();
        }
        Value::Blob(v) => {
            encoded.tag = 5;
            encoded.data = v.as_ptr();
            encoded.len = v.len();
        }
    }
    encoded
}

/// # Safety
/// row must be live; output writable. Returned data is borrowed until odb_row_free.
/// Never free/mutate returned buffers. The row may outlive the database handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_row_value(
    row: *const OdbRow,
    index: usize,
    output: *mut OdbValue,
) -> i32 {
    boundary(|| {
        if row.is_null() || output.is_null() {
            return Err(Error::Invalid("NULL row or value output".into()));
        }
        let row = unsafe { &*row };
        let value = row
            .values
            .get(index)
            .ok_or_else(|| Error::Invalid("row column out of bounds".into()))?;
        let encoded = borrowed_value(value);
        unsafe { output.write(encoded) };
        Ok(())
    })
}

/// # Safety
/// A non-NULL row must be exclusively owned and freed exactly once; NULL is allowed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_row_free(row: *mut OdbRow) -> i32 {
    boundary(|| {
        if !row.is_null() {
            unsafe { drop(Box::from_raw(row)) };
        }
        Ok(())
    })
}

/// # Safety
/// The handle is live/exclusive and output points to writable aligned u64 storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_check(pointer: *mut OdbDatabase, output: *mut u64) -> i32 {
    with_database(pointer, |db| {
        if output.is_null() {
            return Err(Error::Invalid("NULL check output".into()));
        }
        let count = db.check()?;
        unsafe { output.write(count) };
        Ok(())
    })
}

/// Copies thread-local last error, including trailing NUL, and returns required size.
/// # Safety
/// If non-NULL, buffer must be writable for capacity bytes. NULL permits size queries.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_error_message(buffer: *mut c_char, capacity: usize) -> usize {
    catch_unwind(AssertUnwindSafe(|| {
        LAST_ERROR.with(|error| {
            let message = error.borrow();
            let bytes = message.as_bytes_with_nul();
            if !buffer.is_null() && capacity > 0 {
                let copy = (bytes.len() - 1).min(capacity - 1);
                unsafe {
                    ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.cast::<u8>(), copy);
                    buffer.add(copy).write(0);
                }
            }
            bytes.len()
        })
    }))
    .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_borrowed_result_values_validate_before_writing() {
        let values = vec![
            Value::Null,
            Value::Integer(-7),
            Value::Boolean(true),
            Value::Float(1.25),
            Value::Text("中文\0text".into()),
            Value::Blob(vec![0, 255]),
        ];
        let result = OdbResult {
            storage: ResultStorage::Materialized(opendb::StatementResult {
                columns: (0..values.len())
                    .map(|i| opendb::OutputColumn {
                        name: i.to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                    })
                    .collect(),
                rows: vec![values.clone(), values.clone()],
                ..Default::default()
            }),
        };
        let sentinel = borrowed_value(&Value::Integer(123));
        let mut out = [sentinel; 12];
        assert_eq!(
            unsafe { odb_result_values(&result, 0, 2, out.as_mut_ptr(), 11) },
            ODB_INVALID
        );
        assert!(out.iter().all(|v| v.integer == 123));
        assert_eq!(
            unsafe { odb_result_values(&result, usize::MAX, 2, out.as_mut_ptr(), 12) },
            ODB_INVALID
        );
        assert_eq!(
            unsafe { odb_result_values(&result, 0, 1, ptr::null_mut(), 6) },
            ODB_INVALID
        );
        assert_eq!(
            unsafe { odb_result_values(ptr::null(), 0, 0, ptr::null_mut(), 0) },
            ODB_INVALID
        );
        assert_eq!(
            unsafe { odb_result_values(&result, 2, 0, ptr::null_mut(), 0) },
            ODB_OK
        );
        assert_eq!(
            unsafe { odb_result_values(&result, 0, 2, out.as_mut_ptr(), 12) },
            ODB_OK
        );
        let ResultStorage::Materialized(ref inner) = result.storage else {
            unreachable!();
        };
        for (i, value) in inner.rows.iter().flatten().enumerate() {
            let expected = borrowed_value(value);
            assert_eq!(out[i].tag, expected.tag);
            assert_eq!(out[i].integer, expected.integer);
            assert_eq!(out[i].floating, expected.floating);
            assert_eq!(out[i].data, expected.data);
            assert_eq!(out[i].len, expected.len);
        }
        let mut malformed = result;
        malformed.storage = match malformed.storage {
            ResultStorage::Materialized(mut r) => {
                r.rows[1].pop();
                ResultStorage::Materialized(r)
            }
            _ => unreachable!(),
        };
        out.fill(sentinel);
        assert_eq!(
            unsafe { odb_result_values(&malformed, 0, 2, out.as_mut_ptr(), 12) },
            ODB_CORRUPT
        );
        assert!(out.iter().all(|v| v.integer == 123));
    }
    #[test]
    fn null_arguments_and_panic_boundary_return_errors() {
        assert_eq!(unsafe { odb_begin(ptr::null_mut()) }, ODB_INVALID);
        assert_eq!(
            unsafe { odb_backup(ptr::null_mut(), ptr::null()) },
            ODB_INVALID
        );
        assert_eq!(
            unsafe { odb_backup_with_cancellation(ptr::null_mut(), ptr::null(), ptr::null()) },
            ODB_INVALID
        );
        assert_eq!(
            unsafe { odb_create(ptr::null(), ptr::null_mut()) },
            ODB_INVALID
        );
        assert_eq!(boundary(|| panic!("test panic")), ODB_PANIC);
        let size = unsafe { odb_error_message(ptr::null_mut(), 0) };
        assert!(size > 1);
        let mut bytes: [c_char; 5] = [1; 5];
        assert_eq!(unsafe { odb_error_message(bytes.as_mut_ptr(), 5) }, size);
        assert_eq!(bytes[4], 0);
        assert_eq!(unsafe { odb_close(ptr::null_mut()) }, ODB_OK);
        let mut count = 0;
        assert_eq!(
            unsafe { odb_statement_parameter_count(ptr::null(), &mut count) },
            ODB_INVALID
        );
        assert_eq!(unsafe { odb_statement_free(ptr::null_mut()) }, ODB_OK);
    }
    #[test]
    fn invalid_foreign_values_are_rejected() {
        let input = [OdbValue {
            tag: 4,
            integer: 0,
            floating: 0.0,
            data: ptr::null(),
            len: 5,
        }];
        assert!(unsafe { values(input.as_ptr(), 1) }.is_err());
        assert!(unsafe { values(ptr::null(), 0) }.is_err());
    }
    #[test]
    fn success_reuses_empty_error_and_preserves_thread_local_error_contract() {
        set_error("parent failure");
        let parent = LAST_ERROR.with(|e| e.borrow().as_bytes().to_vec());
        std::thread::spawn(|| {
            assert_eq!(
                boundary(|| Err(Error::Invalid("child failure".into()))),
                ODB_INVALID
            );
            assert!(unsafe { odb_error_message(ptr::null_mut(), 0) } > 1);
            assert_eq!(boundary(|| Ok(())), ODB_OK);
            assert_eq!(unsafe { odb_error_message(ptr::null_mut(), 0) }, 1);
        })
        .join()
        .unwrap();
        assert_eq!(LAST_ERROR.with(|e| e.borrow().as_bytes().to_vec()), parent);
        assert_eq!(boundary(|| Ok(())), ODB_OK);
        let pointer = LAST_ERROR.with(|e| e.borrow().as_ptr());
        for _ in 0..1000 {
            assert_eq!(boundary(|| Ok(())), ODB_OK);
            assert_eq!(LAST_ERROR.with(|e| e.borrow().as_ptr()), pointer);
        }
        assert_eq!(unsafe { odb_error_message(ptr::null_mut(), 0) }, 1);
        assert_eq!(boundary(|| panic!("contained")), ODB_PANIC);
        assert!(unsafe { odb_error_message(ptr::null_mut(), 0) } > 1);
        assert_eq!(boundary(|| Ok(())), ODB_OK);
        assert_eq!(unsafe { odb_error_message(ptr::null_mut(), 0) }, 1);
    }
    #[test]
    fn columnar_stream_result_values_and_rows_match_all_types_and_nulls() {
        let dir = std::env::temp_dir().join(format!(
            "opendb-ffi-columnar-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = CString::new(dir.join("test.odb").to_str().unwrap()).unwrap();
        let mut db: *mut OdbDatabase = ptr::null_mut();
        assert_eq!(unsafe { odb_create(path.as_ptr(), &mut db) }, ODB_OK);

        let ddl = CString::new(
            "CREATE TABLE t(id BIGINT PRIMARY KEY, small INTEGER NOT NULL, ok BOOLEAN, score DOUBLE, tag TEXT, raw BLOB)",
        )
        .unwrap();
        let mut res: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, ddl.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);

        let ins = CString::new("INSERT INTO t VALUES (?,?,?,?,?,?)").unwrap();
        let mut ins_stmt: *mut OdbStatement = ptr::null_mut();
        assert_eq!(
            unsafe { odb_prepare(db, ins.as_ptr(), &mut ins_stmt) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_begin(db) }, ODB_OK);
        for i in 0..32i64 {
            let tag = format!("k-{}", i % 4);
            let blob = [i as u8, 255u8];
            let vals = [
                OdbValue {
                    tag: 1,
                    integer: i,
                    floating: 0.0,
                    data: ptr::null(),
                    len: 0,
                },
                OdbValue {
                    tag: 1,
                    integer: i % 5,
                    floating: 0.0,
                    data: ptr::null(),
                    len: 0,
                },
                if i % 3 == 0 {
                    odb_null()
                } else {
                    odb_bool(i % 2 == 0)
                },
                if i % 4 == 0 {
                    odb_null()
                } else {
                    odb_float(i as f64 * 1.5)
                },
                if i % 5 == 0 {
                    odb_null()
                } else {
                    odb_text(&tag)
                },
                if i % 6 == 0 {
                    odb_null()
                } else {
                    odb_blob(&blob)
                },
            ];
            let mut r: *mut OdbResult = ptr::null_mut();
            assert_eq!(
                unsafe { odb_statement_execute(db, ins_stmt, vals.as_ptr(), 6, &mut r) },
                ODB_OK
            );
            assert_eq!(unsafe { odb_result_free(r) }, ODB_OK);
        }
        assert_eq!(unsafe { odb_commit(db) }, ODB_OK);
        assert_eq!(unsafe { odb_statement_free(ins_stmt) }, ODB_OK);

        let compact = CString::new("CALL opendb_compact_analytics('t')").unwrap();
        let mut cr: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, compact.as_ptr(), ptr::null(), 0, &mut cr) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(cr) }, ODB_OK);

        #[derive(Default)]
        struct Capture {
            seen_ids: Vec<i64>,
            checked_window: bool,
        }
        unsafe extern "C" fn capture_cb(ctx: *mut c_void, batch: *const OdbResult) -> i32 {
            let cap = unsafe { &mut *(ctx as *mut Capture) };
            let mut rows = 0usize;
            let mut cols = 0usize;
            let mut affected = 0u64;
            assert_eq!(
                unsafe { odb_result_shape(batch, &mut rows, &mut cols, &mut affected) },
                ODB_OK
            );
            assert_eq!(cols, 6);
            assert!(rows > 0);
            let mut out = vec![odb_null(); rows * cols];
            assert_eq!(
                unsafe { odb_result_values(batch, 0, rows, out.as_mut_ptr(), out.len()) },
                ODB_OK
            );
            for r in 0..rows {
                let row = &out[r * cols..(r + 1) * cols];
                assert_eq!(row[0].tag, 1);
                let i = row[0].integer;
                assert_eq!(row[1].integer, i % 5);
                if i % 3 == 0 {
                    assert_eq!(row[2].tag, 0);
                } else {
                    assert_eq!(row[2].tag, 2);
                    assert_eq!(row[2].integer, i64::from(i % 2 == 0));
                }
                if i % 4 == 0 {
                    assert_eq!(row[3].tag, 0);
                } else {
                    assert_eq!(row[3].tag, 3);
                    assert_eq!(row[3].floating, i as f64 * 1.5);
                }
                if i % 5 == 0 {
                    assert_eq!(row[4].tag, 0);
                } else {
                    assert_eq!(row[4].tag, 4);
                    let got = std::str::from_utf8(unsafe {
                        slice::from_raw_parts(row[4].data, row[4].len)
                    })
                    .unwrap();
                    assert_eq!(got, format!("k-{}", i % 4));
                }
                if i % 6 == 0 {
                    assert_eq!(row[5].tag, 0);
                } else {
                    assert_eq!(row[5].tag, 5);
                    let got = unsafe { slice::from_raw_parts(row[5].data, row[5].len) };
                    assert_eq!(got, &[i as u8, 255u8]);
                }
                cap.seen_ids.push(i);
            }
            if rows >= 4 {
                // Verify windowed odb_result_values (first_row = 2) and odb_result_row match.
                let mut win = vec![odb_null(); 2 * cols];
                assert_eq!(
                    unsafe { odb_result_values(batch, 2, 2, win.as_mut_ptr(), win.len()) },
                    ODB_OK
                );
                let mut single_row: *mut OdbRow = ptr::null_mut();
                assert_eq!(unsafe { odb_result_row(batch, 2, &mut single_row) }, ODB_OK);
                let mut cell = odb_null();
                assert_eq!(unsafe { odb_row_value(single_row, 0, &mut cell) }, ODB_OK);
                assert_eq!(cell.integer, win[0].integer);
                assert_eq!(unsafe { odb_row_free(single_row) }, ODB_OK);
                cap.checked_window = true;
            }
            0
        }

        let sel = CString::new("SELECT id, small, ok, score, tag, raw FROM t").unwrap();
        let mut cap = Capture::default();
        let opts = OdbStreamOptions {
            batch_rows: 16,
            memory_budget: 1024 * 1024,
            max_buffered_rows: 1024,
            cancellation: ptr::null(),
            callback: Some(capture_cb),
            context: (&mut cap as *mut Capture).cast::<c_void>(),
        };
        let mut delivered = 0u64;
        assert_eq!(
            unsafe { odb_execute_stream(db, sel.as_ptr(), ptr::null(), 0, &opts, &mut delivered) },
            ODB_OK
        );
        assert_eq!(delivered, 32);
        assert_eq!(cap.seen_ids, (0..32i64).collect::<Vec<_>>());
        assert!(cap.checked_window);

        assert_eq!(unsafe { odb_close(db) }, ODB_OK);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prepared_point_fast_and_unprepared_execute_match_full_sql() {
        let dir = std::env::temp_dir().join(format!(
            "opendb-ffi-point-fast-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = CString::new(dir.join("test.odb").to_str().unwrap()).unwrap();
        let mut db: *mut OdbDatabase = ptr::null_mut();
        assert_eq!(unsafe { odb_create(path.as_ptr(), &mut db) }, ODB_OK);

        let ddl = CString::new(
            "CREATE TABLE events(id BIGINT PRIMARY KEY, site_id BIGINT NOT NULL, url TEXT NOT NULL, ts BIGINT NOT NULL, val DOUBLE)",
        )
        .unwrap();
        let mut res: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, ddl.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);

        let ins = CString::new("INSERT INTO events VALUES (?,?,?,?,?)").unwrap();
        let mut ins_stmt: *mut OdbStatement = ptr::null_mut();
        assert_eq!(
            unsafe { odb_prepare(db, ins.as_ptr(), &mut ins_stmt) },
            ODB_OK
        );

        let insert_range = |start: i64, end: i64| {
            assert_eq!(unsafe { odb_begin(db) }, ODB_OK);
            for i in start..=end {
                let url = format!("/page/{}/item/{}", i % 17, i);
                let vals = [
                    OdbValue {
                        tag: 1,
                        integer: i,
                        floating: 0.0,
                        data: ptr::null(),
                        len: 0,
                    },
                    OdbValue {
                        tag: 1,
                        integer: (i % 50) + 1,
                        floating: 0.0,
                        data: ptr::null(),
                        len: 0,
                    },
                    odb_text(&url),
                    OdbValue {
                        tag: 1,
                        integer: 1_700_000_000_000i64 + i * 1000,
                        floating: 0.0,
                        data: ptr::null(),
                        len: 0,
                    },
                    odb_float(i as f64 * 0.25),
                ];
                let mut r: *mut OdbResult = ptr::null_mut();
                assert_eq!(
                    unsafe { odb_statement_execute(db, ins_stmt, vals.as_ptr(), 5, &mut r) },
                    ODB_OK
                );
                assert_eq!(unsafe { odb_result_free(r) }, ODB_OK);
            }
            assert_eq!(unsafe { odb_commit(db) }, ODB_OK);
        };
        insert_range(1, 1400);
        let compact = CString::new("CALL opendb_compact_analytics('events')").unwrap();
        let mut cr: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, compact.as_ptr(), ptr::null(), 0, &mut cr) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(cr) }, ODB_OK);
        insert_range(1401, 1500);
        assert_eq!(unsafe { odb_statement_free(ins_stmt) }, ODB_OK);

        // Projection omits PK and duplicates url to cover slot-to-column mapping.
        let sel = CString::new("SELECT url, ts, url, val FROM events WHERE id = ?").unwrap();
        let full_sel =
            CString::new("SELECT url, ts, url, val FROM events WHERE id = ? OR id = -1").unwrap();
        let mut stmt: *mut OdbStatement = ptr::null_mut();
        let mut full_stmt: *mut OdbStatement = ptr::null_mut();
        assert_eq!(unsafe { odb_prepare(db, sel.as_ptr(), &mut stmt) }, ODB_OK);
        assert_eq!(
            unsafe { odb_prepare(db, full_sel.as_ptr(), &mut full_stmt) },
            ODB_OK
        );

        let assert_lookup_matches = |id: i64| {
            let p = OdbValue {
                tag: 1,
                integer: id,
                floating: 0.0,
                data: ptr::null(),
                len: 0,
            };
            let mut fast_res: *mut OdbResult = ptr::null_mut();
            let mut slow_res: *mut OdbResult = ptr::null_mut();
            assert_eq!(
                unsafe { odb_statement_execute(db, stmt, &p, 1, &mut fast_res) },
                ODB_OK
            );
            assert_eq!(
                unsafe { odb_statement_execute(db, full_stmt, &p, 1, &mut slow_res) },
                ODB_OK
            );
            assert!(matches!(
                unsafe { &(*fast_res).storage },
                ResultStorage::SingleRow(_)
            ));

            let (mut fr, mut fc, mut fa) = (0usize, 0usize, 0u64);
            let (mut sr, mut sc, mut sa) = (0usize, 0usize, 0u64);
            assert_eq!(
                unsafe { odb_result_shape(fast_res, &mut fr, &mut fc, &mut fa) },
                ODB_OK
            );
            assert_eq!(
                unsafe { odb_result_shape(slow_res, &mut sr, &mut sc, &mut sa) },
                ODB_OK
            );
            assert_eq!((fr, fc, fa), (sr, sc, sa));
            assert_eq!(fc, 4);

            for idx in 0..fc {
                let mut fcol = OdbResultColumn {
                    name: ptr::null(),
                    name_len: 0,
                    data_type: 0,
                    nullable: 0,
                };
                let mut scol = OdbResultColumn {
                    name: ptr::null(),
                    name_len: 0,
                    data_type: 0,
                    nullable: 0,
                };
                assert_eq!(
                    unsafe { odb_result_column(fast_res, idx, &mut fcol) },
                    ODB_OK
                );
                assert_eq!(
                    unsafe { odb_result_column(slow_res, idx, &mut scol) },
                    ODB_OK
                );
                let fname = unsafe { slice::from_raw_parts(fcol.name, fcol.name_len) };
                let sname = unsafe { slice::from_raw_parts(scol.name, scol.name_len) };
                assert_eq!(fname, sname);
                assert_eq!(fcol.data_type, scol.data_type);
            }

            if fr == 1 {
                let mut fvals = [odb_null(); 4];
                let mut svals = [odb_null(); 4];
                assert_eq!(
                    unsafe { odb_result_values(fast_res, 0, 1, fvals.as_mut_ptr(), 4) },
                    ODB_OK
                );
                assert_eq!(
                    unsafe { odb_result_values(slow_res, 0, 1, svals.as_mut_ptr(), 4) },
                    ODB_OK
                );
                for i in 0..4 {
                    assert_eq!(fvals[i].tag, svals[i].tag);
                    assert_eq!(fvals[i].integer, svals[i].integer);
                    assert_eq!(fvals[i].floating.to_bits(), svals[i].floating.to_bits());
                    assert_eq!(fvals[i].len, svals[i].len);
                    let fb = if fvals[i].len > 0 {
                        unsafe { slice::from_raw_parts(fvals[i].data, fvals[i].len) }
                    } else {
                        &[]
                    };
                    let sb = if svals[i].len > 0 {
                        unsafe { slice::from_raw_parts(svals[i].data, svals[i].len) }
                    } else {
                        &[]
                    };
                    assert_eq!(fb, sb);
                }
                let mut frow: *mut OdbRow = ptr::null_mut();
                assert_eq!(unsafe { odb_result_row(fast_res, 0, &mut frow) }, ODB_OK);
                let mut cell = odb_null();
                assert_eq!(unsafe { odb_row_value(frow, 1, &mut cell) }, ODB_OK);
                assert_eq!(cell.integer, svals[1].integer);
                assert_eq!(unsafe { odb_row_free(frow) }, ODB_OK);
            } else {
                let mut fvals = [odb_null(); 4];
                assert_eq!(
                    unsafe { odb_result_values(fast_res, 0, 1, fvals.as_mut_ptr(), 4) },
                    ODB_INVALID
                );
                let mut frow: *mut OdbRow = ptr::null_mut();
                assert_eq!(
                    unsafe { odb_result_row(fast_res, 0, &mut frow) },
                    ODB_INVALID
                );
            }

            assert_eq!(unsafe { odb_result_free(fast_res) }, ODB_OK);
            assert_eq!(unsafe { odb_result_free(slow_res) }, ODB_OK);
        };

        assert_lookup_matches(42);
        assert_lookup_matches(1450);
        assert_lookup_matches(999_999);

        // Unprepared odb_execute point lookup must agree too.
        let unp_sql = CString::new("SELECT url, ts, val FROM events WHERE id = 42").unwrap();
        let mut unp_res: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, unp_sql.as_ptr(), ptr::null(), 0, &mut unp_res) },
            ODB_OK
        );
        let mut uvals = [odb_null(); 3];
        assert_eq!(
            unsafe { odb_result_values(unp_res, 0, 1, uvals.as_mut_ptr(), 3) },
            ODB_OK
        );
        let u0 = unsafe { slice::from_raw_parts(uvals[0].data, uvals[0].len) };
        assert_eq!(u0, format!("/page/{}/item/42", 42 % 17).as_bytes());
        assert_eq!(uvals[1].integer, 1_700_000_000_000i64 + 42 * 1000);
        assert_eq!(uvals[2].floating.to_bits(), (42.0f64 * 0.25).to_bits());
        assert_eq!(unsafe { odb_result_free(unp_res) }, ODB_OK);

        assert_eq!(unsafe { odb_statement_free(stmt) }, ODB_OK);
        assert_eq!(unsafe { odb_statement_free(full_stmt) }, ODB_OK);
        assert_eq!(unsafe { odb_close(db) }, ODB_OK);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn borrowed_parameter_insert_rollback_and_fallbacks() {
        static TEST_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "opendb-ffi-borrowed-ins-{}-{}",
            std::process::id(),
            TEST_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = CString::new(dir.join("db.odb").to_str().unwrap()).unwrap();
        let mut db: *mut OdbDatabase = ptr::null_mut();
        assert_eq!(unsafe { odb_create(db_path.as_ptr(), &mut db) }, ODB_OK);

        let ddl =
            CString::new("CREATE TABLE t (id BIGINT PRIMARY KEY, host TEXT NOT NULL, v DOUBLE)")
                .unwrap();
        let mut res: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, ddl.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);

        let ins_sql = CString::new("INSERT INTO t VALUES (?,?,?),(?,?,?)").unwrap();
        let mut stmt: *mut OdbStatement = ptr::null_mut();
        assert_eq!(
            unsafe { odb_prepare(db, ins_sql.as_ptr(), &mut stmt) },
            ODB_OK
        );

        let host_a = b"host_a";
        let host_b = b"host_b";
        assert_eq!(unsafe { odb_begin(db) }, ODB_OK);
        let ok_params = [
            odb_int(1),
            OdbValue {
                tag: 4,
                integer: 0,
                floating: 0.0,
                data: host_a.as_ptr(),
                len: host_a.len(),
            },
            OdbValue {
                tag: 3,
                integer: 0,
                floating: 1.5,
                data: ptr::null(),
                len: 0,
            },
            odb_int(2),
            OdbValue {
                tag: 4,
                integer: 0,
                floating: 0.0,
                data: host_b.as_ptr(),
                len: host_b.len(),
            },
            odb_null(),
        ];
        res = ptr::null_mut();
        assert_eq!(
            unsafe {
                odb_statement_execute(db, stmt, ok_params.as_ptr(), ok_params.len(), &mut res)
            },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);

        // Duplicate PK on row 2 must roll back row 1 of the failed statement only.
        let dup_params = [
            odb_int(3),
            ok_params[1],
            ok_params[2],
            odb_int(1),
            ok_params[4],
            ok_params[2],
        ];
        res = ptr::null_mut();
        assert_ne!(
            unsafe {
                odb_statement_execute(db, stmt, dup_params.as_ptr(), dup_params.len(), &mut res)
            },
            ODB_OK
        );

        // Nonfinite float must return ODB_UNSUPPORTED and preserve rows 1..=2.
        let nan_params = [
            odb_int(4),
            ok_params[1],
            OdbValue {
                tag: 3,
                integer: 0,
                floating: f64::NAN,
                data: ptr::null(),
                len: 0,
            },
            odb_int(5),
            ok_params[4],
            ok_params[2],
        ];
        res = ptr::null_mut();
        assert_eq!(
            unsafe {
                odb_statement_execute(db, stmt, nan_params.as_ptr(), nan_params.len(), &mut res)
            },
            ODB_UNSUPPORTED
        );

        // Invalid UTF-8 rejected with ODB_INVALID.
        let bad_utf8 = [0xffu8, 0xfeu8];
        let bad_params = [
            odb_int(6),
            OdbValue {
                tag: 4,
                integer: 0,
                floating: 0.0,
                data: bad_utf8.as_ptr(),
                len: bad_utf8.len(),
            },
            ok_params[2],
            odb_int(7),
            ok_params[4],
            ok_params[2],
        ];
        res = ptr::null_mut();
        assert_eq!(
            unsafe {
                odb_statement_execute(db, stmt, bad_params.as_ptr(), bad_params.len(), &mut res)
            },
            ODB_INVALID
        );

        // NULL PK falls back to normal SQL error cleanly.
        let null_pk_params = [
            odb_null(),
            ok_params[1],
            ok_params[2],
            odb_int(8),
            ok_params[4],
            ok_params[2],
        ];
        res = ptr::null_mut();
        assert_ne!(
            unsafe {
                odb_statement_execute(
                    db,
                    stmt,
                    null_pk_params.as_ptr(),
                    null_pk_params.len(),
                    &mut res,
                )
            },
            ODB_OK
        );

        assert_eq!(unsafe { odb_commit(db) }, ODB_OK);
        let mut live_rows = 0u64;
        assert_eq!(unsafe { odb_check(db, &mut live_rows) }, ODB_OK);
        assert!(live_rows >= 2);

        let cnt_sql = CString::new("SELECT COUNT(*) FROM t").unwrap();
        res = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, cnt_sql.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        let mut cell = odb_null();
        assert_eq!(
            unsafe { odb_result_values(res, 0, 1, &mut cell, 1) },
            ODB_OK
        );
        assert_eq!(cell.integer, 2);
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);

        assert_eq!(unsafe { odb_statement_free(stmt) }, ODB_OK);
        assert_eq!(unsafe { odb_close(db) }, ODB_OK);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ffi_open_with_options_encryption_roundtrip() {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "opendb-ffi-crypt-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = CString::new(dir.join("enc.odb").to_str().unwrap()).unwrap();
        let pass = CString::new("ffi-secret-key").unwrap();
        let wrong_pass = CString::new("wrong-key").unwrap();
        let opts = OdbOpenOptions {
            struct_size: std::mem::size_of::<OdbOpenOptions>() as u32,
            cache_pages: 32,
            column_cache_bytes: 0,
            busy_timeout_ms: 500,
            passphrase: pass.as_ptr(),
            raw_key: ptr::null(),
            raw_key_len: 0,
        };
        let mut db: *mut OdbDatabase = ptr::null_mut();
        assert_eq!(
            unsafe { odb_create_with_options(db_path.as_ptr(), &opts, &mut db) },
            ODB_OK
        );
        let ddl = CString::new("CREATE TABLE secrets(id BIGINT PRIMARY KEY, note TEXT)").unwrap();
        let mut res: *mut OdbResult = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, ddl.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);
        let dml = CString::new("INSERT INTO secrets VALUES (1, 'CLASSIFIED_FFI_PAYLOAD')").unwrap();
        res = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, dml.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);
        assert_eq!(unsafe { odb_checkpoint(db) }, ODB_OK);
        assert_eq!(unsafe { odb_close(db) }, ODB_OK);

        // Plaintext secret must never appear on disk.
        let disk = std::fs::read(dir.join("enc.odb")).unwrap();
        assert!(
            !disk
                .windows(b"CLASSIFIED_FFI_PAYLOAD".len())
                .any(|w| w == b"CLASSIFIED_FFI_PAYLOAD")
        );

        // Missing passphrase fails cleanly.
        let mut bad_db: *mut OdbDatabase = ptr::null_mut();
        assert_eq!(
            unsafe { odb_open(db_path.as_ptr(), &mut bad_db) },
            ODB_INVALID
        );
        assert!(bad_db.is_null());

        // Wrong passphrase fails cleanly.
        let wrong_opts = OdbOpenOptions {
            passphrase: wrong_pass.as_ptr(),
            ..opts
        };
        assert_eq!(
            unsafe { odb_open_with_options(db_path.as_ptr(), &wrong_opts, &mut bad_db) },
            ODB_INVALID
        );
        assert!(bad_db.is_null());

        // Correct passphrase reopens and reads decrypted row.
        assert_eq!(
            unsafe { odb_open_with_options(db_path.as_ptr(), &opts, &mut db) },
            ODB_OK
        );
        let q = CString::new("SELECT note FROM secrets WHERE id = 1").unwrap();
        res = ptr::null_mut();
        assert_eq!(
            unsafe { odb_execute(db, q.as_ptr(), ptr::null(), 0, &mut res) },
            ODB_OK
        );
        let mut cell = odb_null();
        assert_eq!(
            unsafe { odb_result_values(res, 0, 1, &mut cell, 1) },
            ODB_OK
        );
        let slice = unsafe { slice::from_raw_parts(cell.data, cell.len) };
        assert_eq!(slice, b"CLASSIFIED_FFI_PAYLOAD");
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);
        assert_eq!(unsafe { odb_close(db) }, ODB_OK);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
