//! Experimental C ABI v0. All pointers are owned or borrowed as specified in opendb.h.
//! Handles are not safe for concurrent access; callers must synchronize their use.
use opendb::{
    CancellationToken, Column, DataType, Database, Error, QueryStream, Result, Schema,
    StreamOptions, Value,
};
use std::{
    cell::RefCell,
    ffi::{CStr, CString, c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr, slice,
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
/// Owned SQL result, independent of the database handle.
pub struct OdbResult {
    result: opendb::StatementResult,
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
fn boundary(operation: impl FnOnce() -> Result<()>) -> i32 {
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
    unsafe { open_impl(path, out, true) }
}
/// # Safety
/// Same pointer requirements as odb_create. Opening may perform WAL recovery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_open(path: *const c_char, out: *mut *mut OdbDatabase) -> i32 {
    unsafe { open_impl(path, out, false) }
}
unsafe fn open_impl(path: *const c_char, out: *mut *mut OdbDatabase, create: bool) -> i32 {
    boundary(|| {
        if out.is_null() {
            return Err(Error::Invalid("NULL output handle".into()));
        }
        // SAFETY: out is writable according to the caller contract.
        unsafe { out.write(ptr::null_mut()) };
        let path = unsafe { text(path)? };
        let db = if create {
            Database::create(path)?
        } else {
            Database::open(path)?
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
    while let Some(rows) = stream.next_batch()? {
        count = count
            .checked_add(rows.len() as u64)
            .ok_or_else(|| Error::Invalid("stream row count overflow".into()))?;
        let borrowed = OdbResult {
            result: opendb::StatementResult {
                columns: columns.clone(),
                rows,
                ..Default::default()
            },
        };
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
        unsafe { out.write(Box::into_raw(Box::new(OdbResult { result }))) };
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
        let parameters = if count == 0 {
            Vec::new()
        } else {
            unsafe { values(input, count)? }
        };
        let statement = unsafe { &(*statement).statement };
        let result = db.execute_prepared(statement, &parameters)?;
        unsafe { out.write(Box::into_raw(Box::new(OdbResult { result }))) };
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
        let result = unsafe { &(*result).result };
        unsafe {
            rows.write(result.rows.len());
            columns.write(result.columns.len());
            affected.write(result.affected_rows);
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
        let result = unsafe { &(*result).result };
        let column = result
            .columns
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
        let result = unsafe { &(*result).result };
        let values = result
            .rows
            .get(index)
            .ok_or_else(|| Error::Invalid("SQL row index out of bounds".into()))?
            .clone();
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

unsafe fn values(pointer: *const OdbValue, count: usize) -> Result<Vec<Value>> {
    if count == 0 || count > 256 || pointer.is_null() {
        return Err(Error::Invalid(
            "value array must contain 1..256 entries".into(),
        ));
    }
    let mut values = Vec::new();
    for value in unsafe { slice::from_raw_parts(pointer, count) } {
        let decoded = match value.tag {
            0 => Value::Null,
            1 => Value::Integer(value.integer),
            2 => match value.integer {
                0 => Value::Boolean(false),
                1 => Value::Boolean(true),
                _ => return Err(Error::Invalid("boolean must be 0 or 1".into())),
            },
            3 => Value::Float(value.floating),
            4 | 5 => {
                if value.len > opendb::MAX_PAYLOAD {
                    return Err(Error::Invalid("value exceeds page payload".into()));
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
                    Value::Text(
                        std::str::from_utf8(bytes)
                            .map_err(|_| Error::Invalid("text value must be UTF-8".into()))?
                            .to_owned(),
                    )
                } else {
                    Value::Blob(bytes.to_vec())
                }
            }
            _ => return Err(Error::Invalid("unknown value tag".into())),
        };
        values.push(decoded);
    }
    Ok(values)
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
        let mut bytes = [1i8; 5];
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
}
