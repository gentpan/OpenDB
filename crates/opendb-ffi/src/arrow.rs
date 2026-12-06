//! Apache Arrow C Data Interface and C Stream Interface export for OdbResult.
use crate::{OdbResult, ResultStorage, boundary};
use opendb::{DataType, Error, IntegerSlice, OutputColumn, Result, Value};
use std::{
    ffi::{CString, c_char, c_int, c_void},
    ptr,
};

const ARROW_FLAG_NULLABLE: i64 = 2;

#[repr(C)]
pub struct ArrowSchema {
    pub format: *const c_char,
    pub name: *const c_char,
    pub metadata: *const c_char,
    pub flags: i64,
    pub n_children: i64,
    pub children: *mut *mut ArrowSchema,
    pub dictionary: *mut ArrowSchema,
    pub release: Option<unsafe extern "C" fn(*mut ArrowSchema)>,
    pub private_data: *mut c_void,
}

#[repr(C)]
pub struct ArrowArray {
    pub length: i64,
    pub null_count: i64,
    pub offset: i64,
    pub n_buffers: i64,
    pub n_children: i64,
    pub buffers: *mut *const c_void,
    pub children: *mut *mut ArrowArray,
    pub dictionary: *mut ArrowArray,
    pub release: Option<unsafe extern "C" fn(*mut ArrowArray)>,
    pub private_data: *mut c_void,
}

#[repr(C)]
pub struct ArrowArrayStream {
    pub get_schema: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowSchema) -> c_int>,
    pub get_next: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowArray) -> c_int>,
    pub get_last_error: Option<unsafe extern "C" fn(*mut ArrowArrayStream) -> *const c_char>,
    pub release: Option<unsafe extern "C" fn(*mut ArrowArrayStream)>,
    pub private_data: *mut c_void,
}

enum OwnedBuffer {
    U8(Vec<u8>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    F64(Vec<f64>),
}

impl OwnedBuffer {
    fn as_ptr(&self) -> *const c_void {
        match self {
            Self::U8(v) => v.as_ptr().cast(),
            Self::I32(v) => v.as_ptr().cast(),
            Self::I64(v) => v.as_ptr().cast(),
            Self::F64(v) => v.as_ptr().cast(),
        }
    }
}

struct SchemaPrivate {
    _name: Option<CString>,
    children_ptrs: Vec<*mut ArrowSchema>,
}

struct ArrayPrivate {
    _buffers: Vec<OwnedBuffer>,
    _buffer_ptrs: Vec<*const c_void>,
    children_ptrs: Vec<*mut ArrowArray>,
}

#[derive(Clone)]
struct SchemaColumnMeta {
    name: String,
    nullable: bool,
    format: &'static std::ffi::CStr,
}

struct StreamPrivate {
    schema_cols: Vec<SchemaColumnMeta>,
    batch: Option<ArrowArray>,
}

impl Drop for StreamPrivate {
    fn drop(&mut self) {
        if let Some(mut arr) = self.batch.take()
            && let Some(rel) = arr.release
        {
            // SAFETY: arr was constructed with our release callback and never yielded.
            unsafe { rel(&mut arr) };
        }
    }
}

fn empty_schema() -> ArrowSchema {
    ArrowSchema {
        format: ptr::null(),
        name: ptr::null(),
        metadata: ptr::null(),
        flags: 0,
        n_children: 0,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: None,
        private_data: ptr::null_mut(),
    }
}

fn empty_array() -> ArrowArray {
    ArrowArray {
        length: 0,
        null_count: 0,
        offset: 0,
        n_buffers: 0,
        n_children: 0,
        buffers: ptr::null_mut(),
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: None,
        private_data: ptr::null_mut(),
    }
}

fn empty_stream() -> ArrowArrayStream {
    ArrowArrayStream {
        get_schema: None,
        get_next: None,
        get_last_error: None,
        release: None,
        private_data: ptr::null_mut(),
    }
}

unsafe extern "C" fn release_schema(schema: *mut ArrowSchema) {
    if schema.is_null() {
        return;
    }
    // SAFETY: Caller passes a live ArrowSchema initialized by build_schema.
    let s = unsafe { &mut *schema };
    if s.release.take().is_none() {
        return;
    }
    let priv_ptr = s.private_data.cast::<SchemaPrivate>();
    s.private_data = ptr::null_mut();
    s.children = ptr::null_mut();
    s.n_children = 0;
    if !priv_ptr.is_null() {
        // SAFETY: priv_ptr came from Box::into_raw in build_schema and is released once.
        let priv_box = unsafe { Box::from_raw(priv_ptr) };
        for child_ptr in priv_box.children_ptrs {
            if !child_ptr.is_null() {
                // SAFETY: child_ptr came from Box::into_raw; consumer may have released it already.
                unsafe {
                    if let Some(rel) = (*child_ptr).release {
                        rel(child_ptr);
                    }
                    drop(Box::from_raw(child_ptr));
                }
            }
        }
    }
}

unsafe extern "C" fn release_array(array: *mut ArrowArray) {
    if array.is_null() {
        return;
    }
    // SAFETY: Caller passes a live ArrowArray initialized by export_arrow_parts.
    let a = unsafe { &mut *array };
    if a.release.take().is_none() {
        return;
    }
    let priv_ptr = a.private_data.cast::<ArrayPrivate>();
    a.private_data = ptr::null_mut();
    a.buffers = ptr::null_mut();
    a.n_buffers = 0;
    a.children = ptr::null_mut();
    a.n_children = 0;
    if !priv_ptr.is_null() {
        // SAFETY: priv_ptr came from Box::into_raw in export_arrow_parts and is released once.
        let priv_box = unsafe { Box::from_raw(priv_ptr) };
        for child_ptr in priv_box.children_ptrs {
            if !child_ptr.is_null() {
                // SAFETY: child_ptr came from Box::into_raw; consumer may have released it already.
                unsafe {
                    if let Some(rel) = (*child_ptr).release {
                        rel(child_ptr);
                    }
                    drop(Box::from_raw(child_ptr));
                }
            }
        }
    }
}

unsafe extern "C" fn stream_get_schema(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowSchema,
) -> c_int {
    if stream.is_null() || out.is_null() {
        return 22; // EINVAL
    }
    // SAFETY: Caller passes live stream pointer and writable out schema.
    unsafe { out.write(empty_schema()) };
    // SAFETY: stream is valid and private_data was initialized before release is cleared.
    let s = unsafe { &mut *stream };
    if s.release.is_none() || s.private_data.is_null() {
        return 22;
    }
    // SAFETY: private_data is Box<StreamPrivate> live until stream_release.
    let state = unsafe { &*(s.private_data.cast::<StreamPrivate>()) };
    let schema = build_struct_schema(&state.schema_cols);
    // SAFETY: out is writable per Arrow C Stream Interface contract.
    unsafe { out.write(schema) };
    0
}

unsafe extern "C" fn stream_get_next(stream: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int {
    if stream.is_null() || out.is_null() {
        return 22;
    }
    // SAFETY: out is writable; zero it first to represent EOF if stream is done.
    unsafe { out.write(empty_array()) };
    // SAFETY: stream is live and initialized by odb_result_export_arrow_stream.
    let s = unsafe { &mut *stream };
    if s.release.is_none() || s.private_data.is_null() {
        return 22;
    }
    // SAFETY: exclusive call per Arrow C Stream Interface contract.
    let state = unsafe { &mut *(s.private_data.cast::<StreamPrivate>()) };
    if let Some(batch) = state.batch.take() {
        // SAFETY: out is writable; caller assumes ownership of batch via batch.release.
        unsafe { out.write(batch) };
    }
    0
}

unsafe extern "C" fn stream_get_last_error(_stream: *mut ArrowArrayStream) -> *const c_char {
    ptr::null()
}

unsafe extern "C" fn stream_release(stream: *mut ArrowArrayStream) {
    if stream.is_null() {
        return;
    }
    // SAFETY: caller owns live ArrowArrayStream.
    let s = unsafe { &mut *stream };
    if s.release.take().is_none() {
        return;
    }
    s.get_schema = None;
    s.get_next = None;
    s.get_last_error = None;
    let priv_ptr = s.private_data.cast::<StreamPrivate>();
    s.private_data = ptr::null_mut();
    if !priv_ptr.is_null() {
        // SAFETY: priv_ptr came from Box::into_raw and is freed once.
        drop(unsafe { Box::from_raw(priv_ptr) });
    }
}

fn cstring_sanitized(s: &str) -> CString {
    CString::new(s.as_bytes()).unwrap_or_else(|_| CString::new(s.replace('\0', "_")).unwrap())
}

fn build_struct_schema(cols: &[SchemaColumnMeta]) -> ArrowSchema {
    let mut children_ptrs = Vec::with_capacity(cols.len());
    for col in cols {
        let name_cstr = cstring_sanitized(&col.name);
        let name_ptr = name_cstr.as_ptr();
        let priv_data = Box::into_raw(Box::new(SchemaPrivate {
            _name: Some(name_cstr),
            children_ptrs: Vec::new(),
        }));
        let child = ArrowSchema {
            format: col.format.as_ptr(),
            name: name_ptr,
            metadata: ptr::null(),
            flags: if col.nullable { ARROW_FLAG_NULLABLE } else { 0 },
            n_children: 0,
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: Some(release_schema),
            private_data: priv_data.cast(),
        };
        children_ptrs.push(Box::into_raw(Box::new(child)));
    }
    let n_children = children_ptrs.len() as i64;
    let children = if children_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        children_ptrs.as_mut_ptr()
    };
    let priv_data = Box::into_raw(Box::new(SchemaPrivate {
        _name: None,
        children_ptrs,
    }));
    ArrowSchema {
        format: c"+s".as_ptr(),
        name: c"".as_ptr(),
        metadata: ptr::null(),
        flags: 0,
        n_children,
        children,
        dictionary: ptr::null_mut(),
        release: Some(release_schema),
        private_data: priv_data.cast(),
    }
}

struct BuiltColumn {
    meta: SchemaColumnMeta,
    array: *mut ArrowArray,
}

fn finish_primitive_column(
    name: &str,
    nullable: bool,
    format: &'static std::ffi::CStr,
    length: usize,
    null_count: usize,
    validity: Option<Vec<u8>>,
    data: OwnedBuffer,
) -> BuiltColumn {
    let mut owned = Vec::with_capacity(2);
    let mut ptrs = Vec::with_capacity(2);
    if let Some(bits) = validity
        && null_count > 0
    {
        ptrs.push(bits.as_ptr().cast());
        owned.push(OwnedBuffer::U8(bits));
    } else {
        ptrs.push(ptr::null());
    }
    ptrs.push(data.as_ptr());
    owned.push(data);
    let buffers_ptr = ptrs.as_mut_ptr();
    let priv_box = Box::new(ArrayPrivate {
        _buffers: owned,
        _buffer_ptrs: ptrs,
        children_ptrs: Vec::new(),
    });
    let array = Box::into_raw(Box::new(ArrowArray {
        length: length as i64,
        null_count: null_count as i64,
        offset: 0,
        n_buffers: 2,
        n_children: 0,
        buffers: buffers_ptr,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: Some(release_array),
        private_data: Box::into_raw(priv_box).cast(),
    }));
    BuiltColumn {
        meta: SchemaColumnMeta {
            name: name.to_string(),
            nullable: nullable || null_count > 0,
            format,
        },
        array,
    }
}

fn finish_binary_column(
    col: &OutputColumn,
    is_text: bool,
    length: usize,
    null_count: usize,
    validity: Option<Vec<u8>>,
    byte_offsets: Vec<usize>,
    data: Vec<u8>,
) -> BuiltColumn {
    let large = data.len() > i32::MAX as usize;
    let format = match (is_text, large) {
        (true, false) => c"u",
        (true, true) => c"U",
        (false, false) => c"z",
        (false, true) => c"Z",
    };
    let offsets_buf = if large {
        let vals: Vec<i64> = byte_offsets.into_iter().map(|o| o as i64).collect();
        OwnedBuffer::I64(vals)
    } else {
        let vals: Vec<i32> = byte_offsets.into_iter().map(|o| o as i32).collect();
        OwnedBuffer::I32(vals)
    };
    let data_buf = OwnedBuffer::U8(data);
    let mut owned = Vec::with_capacity(3);
    let mut ptrs = Vec::with_capacity(3);
    if let Some(bits) = validity
        && null_count > 0
    {
        ptrs.push(bits.as_ptr().cast());
        owned.push(OwnedBuffer::U8(bits));
    } else {
        ptrs.push(ptr::null());
    }
    ptrs.push(offsets_buf.as_ptr());
    ptrs.push(data_buf.as_ptr());
    owned.push(offsets_buf);
    owned.push(data_buf);
    let buffers_ptr = ptrs.as_mut_ptr();
    let priv_box = Box::new(ArrayPrivate {
        _buffers: owned,
        _buffer_ptrs: ptrs,
        children_ptrs: Vec::new(),
    });
    let array = Box::into_raw(Box::new(ArrowArray {
        length: length as i64,
        null_count: null_count as i64,
        offset: 0,
        n_buffers: 3,
        n_children: 0,
        buffers: buffers_ptr,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: Some(release_array),
        private_data: Box::into_raw(priv_box).cast(),
    }));
    BuiltColumn {
        meta: SchemaColumnMeta {
            name: col.name.clone(),
            nullable: col.nullable || null_count > 0,
            format,
        },
        array,
    }
}

#[inline]
fn mark_valid(bitmap: &mut [u8], row: usize) {
    bitmap[row >> 3] |= 1u8 << (row & 7);
}

#[inline]
fn clear_valid(bitmap: &mut Option<Vec<u8>>, len: usize, row: usize) -> usize {
    let bits = bitmap.get_or_insert_with(|| {
        let bytes = len.div_ceil(8);
        let mut b = vec![0xffu8; bytes];
        if !len.is_multiple_of(8)
            && let Some(last) = b.last_mut()
        {
            *last = (1u8 << (len & 7)) - 1;
        }
        b
    });
    bits[row >> 3] &= !(1u8 << (row & 7));
    1
}

fn build_from_rows<'a>(
    columns: &[OutputColumn],
    rows: impl Iterator<Item = &'a [Value]> + Clone,
    len: usize,
) -> Result<(Vec<SchemaColumnMeta>, ArrowArray)> {
    let ncols = columns.len();
    for row in rows.clone() {
        if row.len() != ncols {
            return Err(Error::Corrupt("SQL result row width mismatch".into()));
        }
    }
    let mut built_cols: Vec<BuiltColumn> = Vec::with_capacity(ncols);
    let res: Result<()> = (|| {
        for (col_idx, col) in columns.iter().enumerate() {
            let built = match col.data_type {
                DataType::Integer => {
                    let mut vals = vec![0i64; len];
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, row) in rows.clone().enumerate() {
                        match &row[col_idx] {
                            Value::Null => nulls += clear_valid(&mut validity, len, r),
                            Value::Integer(n) => vals[r] = *n,
                            Value::Boolean(b) => vals[r] = i64::from(*b),
                            other => {
                                return Err(Error::Corrupt(format!(
                                    "unexpected value {other:?} in Integer column {}",
                                    col.name
                                )));
                            }
                        }
                    }
                    finish_primitive_column(
                        &col.name,
                        col.nullable,
                        c"l",
                        len,
                        nulls,
                        validity,
                        OwnedBuffer::I64(vals),
                    )
                }
                DataType::Float => {
                    let mut vals = vec![0.0f64; len];
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, row) in rows.clone().enumerate() {
                        match &row[col_idx] {
                            Value::Null => nulls += clear_valid(&mut validity, len, r),
                            Value::Float(f) => vals[r] = *f,
                            Value::Integer(n) => vals[r] = *n as f64,
                            other => {
                                return Err(Error::Corrupt(format!(
                                    "unexpected value {other:?} in Float column {}",
                                    col.name
                                )));
                            }
                        }
                    }
                    finish_primitive_column(
                        &col.name,
                        col.nullable,
                        c"g",
                        len,
                        nulls,
                        validity,
                        OwnedBuffer::F64(vals),
                    )
                }
                DataType::Boolean => {
                    let mut vals = vec![0u8; len.div_ceil(8)];
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, row) in rows.clone().enumerate() {
                        match &row[col_idx] {
                            Value::Null => nulls += clear_valid(&mut validity, len, r),
                            Value::Boolean(b) => {
                                if *b {
                                    mark_valid(&mut vals, r);
                                }
                            }
                            other => {
                                return Err(Error::Corrupt(format!(
                                    "unexpected value {other:?} in Boolean column {}",
                                    col.name
                                )));
                            }
                        }
                    }
                    finish_primitive_column(
                        &col.name,
                        col.nullable,
                        c"b",
                        len,
                        nulls,
                        validity,
                        OwnedBuffer::U8(vals),
                    )
                }
                DataType::Text => {
                    let mut offsets = Vec::with_capacity(len + 1);
                    offsets.push(0usize);
                    let mut data = Vec::new();
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, row) in rows.clone().enumerate() {
                        match &row[col_idx] {
                            Value::Null => {
                                nulls += clear_valid(&mut validity, len, r);
                            }
                            Value::Text(s) => {
                                data.extend_from_slice(s.as_bytes());
                            }
                            other => {
                                return Err(Error::Corrupt(format!(
                                    "unexpected value {other:?} in Text column {}",
                                    col.name
                                )));
                            }
                        }
                        offsets.push(data.len());
                    }
                    finish_binary_column(col, true, len, nulls, validity, offsets, data)
                }
                DataType::Blob => {
                    let mut offsets = Vec::with_capacity(len + 1);
                    offsets.push(0usize);
                    let mut data = Vec::new();
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, row) in rows.clone().enumerate() {
                        match &row[col_idx] {
                            Value::Null => {
                                nulls += clear_valid(&mut validity, len, r);
                            }
                            Value::Blob(b) => {
                                data.extend_from_slice(b);
                            }
                            other => {
                                return Err(Error::Corrupt(format!(
                                    "unexpected value {other:?} in Blob column {}",
                                    col.name
                                )));
                            }
                        }
                        offsets.push(data.len());
                    }
                    finish_binary_column(col, false, len, nulls, validity, offsets, data)
                }
            };
            built_cols.push(built);
        }
        Ok(())
    })();

    if let Err(err) = res {
        for col in built_cols {
            // SAFETY: built before error, owned exclusively here.
            unsafe {
                if let Some(rel) = (*col.array).release {
                    rel(col.array);
                }
                drop(Box::from_raw(col.array));
            }
        }
        return Err(err);
    }

    Ok(assemble_struct(built_cols, len))
}

#[inline]
fn col_is_null(validity: Option<&[u8]>, physical_row: usize) -> bool {
    let Some(bytes) = validity else {
        return false;
    };
    let byte = bytes.get(physical_row >> 3).copied().unwrap_or(0);
    (byte & (1u8 << (physical_row & 7))) == 0
}

fn build_from_columnar(
    columns: &[OutputColumn],
    batch: &opendb::ColumnBatch,
    projection: &[usize],
    rows: Option<&[usize]>,
    offset: usize,
    len: usize,
) -> Result<(Vec<SchemaColumnMeta>, ArrowArray)> {
    let ncols = columns.len();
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
    let end_pos = offset
        .checked_add(len)
        .ok_or_else(|| Error::Invalid("SQL row offset overflow".into()))?;
    let selected_slice: Option<&[usize]> = match rows {
        Some(selected) => {
            let sub = selected
                .get(offset..end_pos)
                .ok_or_else(|| Error::Corrupt("SQL selection slice out of bounds".into()))?;
            for &sr in sub {
                if sr >= batch.row_count() {
                    return Err(Error::Corrupt("SQL selection row out of bounds".into()));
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

    let row_phys = |out_idx: usize| -> usize {
        match selected_slice {
            Some(sel) => sel[out_idx],
            None => offset + out_idx,
        }
    };

    let mut built_cols: Vec<BuiltColumn> = Vec::with_capacity(ncols);
    let res: Result<()> = (|| {
        for (col_meta, &batch_col_idx) in columns.iter().zip(projection.iter()) {
            let col = &batch_cols[batch_col_idx];
            let validity_words = col.validity_bitmap();
            let built = match col.data_type() {
                DataType::Integer => {
                    let islice = col.integer_slice()?;
                    let mut vals = vec![0i64; len];
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, slot) in vals.iter_mut().enumerate() {
                        let pr = row_phys(r);
                        if col_is_null(validity_words, pr) {
                            nulls += clear_valid(&mut validity, len, r);
                        } else {
                            *slot = match &islice {
                                IntegerSlice::I64(s) => s[pr],
                                IntegerSlice::U8 { base, offsets } => {
                                    *base + i64::from(offsets[pr])
                                }
                                IntegerSlice::U16 { base, offsets } => {
                                    *base + i64::from(offsets[pr])
                                }
                                IntegerSlice::U32 { base, offsets } => {
                                    *base + i64::from(offsets[pr])
                                }
                                IntegerSlice::Sequence { start, step, .. } => {
                                    start.wrapping_add((pr as i64).wrapping_mul(*step))
                                }
                            };
                        }
                    }
                    finish_primitive_column(
                        &col_meta.name,
                        col_meta.nullable,
                        c"l",
                        len,
                        nulls,
                        validity,
                        OwnedBuffer::I64(vals),
                    )
                }
                DataType::Float => {
                    let floats = col.float_values()?;
                    let mut vals = vec![0.0f64; len];
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for (r, slot) in vals.iter_mut().enumerate() {
                        let pr = row_phys(r);
                        if col_is_null(validity_words, pr) {
                            nulls += clear_valid(&mut validity, len, r);
                        } else {
                            *slot = floats[pr];
                        }
                    }
                    finish_primitive_column(
                        &col_meta.name,
                        col_meta.nullable,
                        c"g",
                        len,
                        nulls,
                        validity,
                        OwnedBuffer::F64(vals),
                    )
                }
                DataType::Boolean => {
                    let bools = col.boolean_values()?;
                    let mut vals = vec![0u8; len.div_ceil(8)];
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for r in 0..len {
                        let pr = row_phys(r);
                        if col_is_null(validity_words, pr) {
                            nulls += clear_valid(&mut validity, len, r);
                        } else if bools[pr] {
                            mark_valid(&mut vals, r);
                        }
                    }
                    finish_primitive_column(
                        &col_meta.name,
                        col_meta.nullable,
                        c"b",
                        len,
                        nulls,
                        validity,
                        OwnedBuffer::U8(vals),
                    )
                }
                DataType::Text => {
                    if col.is_placeholder() {
                        return Err(Error::Corrupt("SQL result references placeholder".into()));
                    }
                    let mut offsets = Vec::with_capacity(len + 1);
                    offsets.push(0usize);
                    let mut data = Vec::new();
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for r in 0..len {
                        let pr = row_phys(r);
                        if col_is_null(validity_words, pr) {
                            nulls += clear_valid(&mut validity, len, r);
                        } else if let Some(s) = col.text_str(pr)? {
                            data.extend_from_slice(s.as_bytes());
                        } else {
                            nulls += clear_valid(&mut validity, len, r);
                        }
                        offsets.push(data.len());
                    }
                    finish_binary_column(col_meta, true, len, nulls, validity, offsets, data)
                }
                DataType::Blob => {
                    let mut offsets = Vec::with_capacity(len + 1);
                    offsets.push(0usize);
                    let mut data = Vec::new();
                    let mut validity = None;
                    let mut nulls = 0usize;
                    for r in 0..len {
                        let pr = row_phys(r);
                        if col_is_null(validity_words, pr) {
                            nulls += clear_valid(&mut validity, len, r);
                        } else if let Some(b) = col.blob_value(pr)? {
                            data.extend_from_slice(b);
                        } else {
                            nulls += clear_valid(&mut validity, len, r);
                        }
                        offsets.push(data.len());
                    }
                    finish_binary_column(col_meta, false, len, nulls, validity, offsets, data)
                }
            };
            built_cols.push(built);
        }
        Ok(())
    })();

    if let Err(err) = res {
        for col in built_cols {
            // SAFETY: built before error, owned exclusively here.
            unsafe {
                if let Some(rel) = (*col.array).release {
                    rel(col.array);
                }
                drop(Box::from_raw(col.array));
            }
        }
        return Err(err);
    }

    Ok(assemble_struct(built_cols, len))
}

fn assemble_struct(
    built_cols: Vec<BuiltColumn>,
    len: usize,
) -> (Vec<SchemaColumnMeta>, ArrowArray) {
    let mut schema_metas = Vec::with_capacity(built_cols.len());
    let mut children_ptrs = Vec::with_capacity(built_cols.len());
    for c in built_cols {
        schema_metas.push(c.meta);
        children_ptrs.push(c.array);
    }
    let n_children = children_ptrs.len() as i64;
    let children = if children_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        children_ptrs.as_mut_ptr()
    };
    let mut top_buf_ptrs = vec![ptr::null()];
    let top_buffers = top_buf_ptrs.as_mut_ptr();
    let priv_box = Box::new(ArrayPrivate {
        _buffers: Vec::new(),
        _buffer_ptrs: top_buf_ptrs,
        children_ptrs,
    });
    let top_array = ArrowArray {
        length: len as i64,
        null_count: 0,
        offset: 0,
        n_buffers: 1,
        n_children,
        buffers: top_buffers,
        children,
        dictionary: ptr::null_mut(),
        release: Some(release_array),
        private_data: Box::into_raw(priv_box).cast(),
    };
    (schema_metas, top_array)
}

fn export_result_parts(storage: &ResultStorage) -> Result<(Vec<SchemaColumnMeta>, ArrowArray)> {
    match storage {
        ResultStorage::Materialized(res) => build_from_rows(
            &res.columns,
            res.rows.iter().map(Vec::as_slice),
            res.rows.len(),
        ),
        ResultStorage::SingleRow(single) => {
            let rows: Vec<&[Value]> = single
                .row
                .as_ref()
                .map(|r| vec![r.as_slice()])
                .unwrap_or_default();
            let len = rows.len();
            build_from_rows(&single.columns, rows.into_iter(), len)
        }
        ResultStorage::Columnar {
            columns,
            batch,
            projection,
            rows,
            offset,
            len,
        } => build_from_columnar(
            columns,
            batch.as_ref(),
            projection,
            rows.as_deref(),
            *offset,
            *len,
        ),
    }
}

/// # Safety
/// `result` must be live; `out_schema` and `out_array` must point to writable structs.
/// On success the caller owns both and must invoke their `release` callbacks.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_export_arrow(
    result: *const OdbResult,
    out_schema: *mut ArrowSchema,
    out_array: *mut ArrowArray,
) -> i32 {
    if !out_schema.is_null() {
        // SAFETY: caller contract says out_schema is writable.
        unsafe { out_schema.write(empty_schema()) };
    }
    if !out_array.is_null() {
        // SAFETY: caller contract says out_array is writable.
        unsafe { out_array.write(empty_array()) };
    }
    boundary(|| {
        if result.is_null() || out_schema.is_null() || out_array.is_null() {
            return Err(Error::Invalid("NULL Arrow export argument".into()));
        }
        // SAFETY: caller guarantees result points to an immutable live OdbResult.
        let r = unsafe { &*result };
        let (cols, array) = export_result_parts(&r.storage)?;
        let schema = build_struct_schema(&cols);
        // SAFETY: out_schema and out_array are writable and unowned until returned.
        unsafe {
            out_schema.write(schema);
            out_array.write(array);
        }
        Ok(())
    })
}

/// # Safety
/// `result` must be live and outlive nothing once returned; `out_stream` must point
/// to a writable `ArrowArrayStream`. Caller owns stream and must invoke `release`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_result_export_arrow_stream(
    result: *const OdbResult,
    out_stream: *mut ArrowArrayStream,
) -> i32 {
    if !out_stream.is_null() {
        // SAFETY: caller contract says out_stream is writable.
        unsafe { out_stream.write(empty_stream()) };
    }
    boundary(|| {
        if result.is_null() || out_stream.is_null() {
            return Err(Error::Invalid("NULL Arrow stream argument".into()));
        }
        // SAFETY: caller guarantees result points to a live OdbResult.
        let r = unsafe { &*result };
        let (schema_cols, batch) = export_result_parts(&r.storage)?;
        let priv_ptr = Box::into_raw(Box::new(StreamPrivate {
            schema_cols,
            batch: Some(batch),
        }));
        let stream = ArrowArrayStream {
            get_schema: Some(stream_get_schema),
            get_next: Some(stream_get_next),
            get_last_error: Some(stream_get_last_error),
            release: Some(stream_release),
            private_data: priv_ptr.cast(),
        };
        // SAFETY: out_stream is writable per caller contract.
        unsafe { out_stream.write(stream) };
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn odb_arrow_schema_new() -> *mut ArrowSchema {
    Box::into_raw(Box::new(empty_schema()))
}

/// # Safety
/// `schema` must be NULL or allocated by `odb_arrow_schema_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_arrow_schema_free(schema: *mut ArrowSchema) {
    if schema.is_null() {
        return;
    }
    // SAFETY: allocated with Box::into_raw in odb_arrow_schema_new.
    let mut boxed = unsafe { Box::from_raw(schema) };
    if let Some(rel) = boxed.release {
        // SAFETY: valid initialized ArrowSchema.
        unsafe { rel(&mut *boxed) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn odb_arrow_array_new() -> *mut ArrowArray {
    Box::into_raw(Box::new(empty_array()))
}

/// # Safety
/// `array` must be NULL or allocated by `odb_arrow_array_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_arrow_array_free(array: *mut ArrowArray) {
    if array.is_null() {
        return;
    }
    // SAFETY: allocated with Box::into_raw in odb_arrow_array_new.
    let mut boxed = unsafe { Box::from_raw(array) };
    if let Some(rel) = boxed.release {
        // SAFETY: valid initialized ArrowArray.
        unsafe { rel(&mut *boxed) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn odb_arrow_stream_new() -> *mut ArrowArrayStream {
    Box::into_raw(Box::new(empty_stream()))
}

/// # Safety
/// `stream` must be NULL or allocated by `odb_arrow_stream_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn odb_arrow_stream_free(stream: *mut ArrowArrayStream) {
    if stream.is_null() {
        return;
    }
    // SAFETY: allocated with Box::into_raw in odb_arrow_stream_new.
    let mut boxed = unsafe { Box::from_raw(stream) };
    if let Some(rel) = boxed.release {
        // SAFETY: valid initialized ArrowArrayStream.
        unsafe { rel(&mut *boxed) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ODB_OK, odb_close, odb_create, odb_execute, odb_release_savepoint, odb_result_free,
        odb_rollback_to_savepoint, odb_savepoint,
    };
    use std::{ffi::CStr, slice};

    #[test]
    fn arrow_c_data_and_stream_all_types_nulls_and_savepoints() {
        let mut db = ptr::null_mut();
        assert_eq!(unsafe { odb_create(c":memory:".as_ptr(), &mut db) }, ODB_OK);

        for sql in [
            c"CREATE TABLE t(id INTEGER, flag BOOLEAN, ratio FLOAT, name TEXT, payload BLOB)",
            c"BEGIN",
            c"INSERT INTO t VALUES (10, TRUE, 1.5, 'alpha', X'00FF')",
            c"INSERT INTO t VALUES (NULL, FALSE, NULL, NULL, NULL)",
        ] {
            let mut res = ptr::null_mut();
            assert_eq!(
                unsafe { odb_execute(db, sql.as_ptr(), ptr::null(), 0, &mut res) },
                ODB_OK
            );
            assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);
        }

        // Savepoint round-trip over C ABI
        assert_eq!(unsafe { odb_savepoint(db, c"sp1".as_ptr()) }, ODB_OK);
        let mut r = ptr::null_mut();
        assert_eq!(
            unsafe {
                odb_execute(
                    db,
                    c"INSERT INTO t VALUES (99, TRUE, 9.5, 'drop', X'AA')".as_ptr(),
                    ptr::null(),
                    0,
                    &mut r,
                )
            },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(r) }, ODB_OK);
        assert_eq!(
            unsafe { odb_rollback_to_savepoint(db, c"sp1".as_ptr()) },
            ODB_OK
        );
        assert_eq!(
            unsafe { odb_release_savepoint(db, c"sp1".as_ptr()) },
            ODB_OK
        );
        assert_eq!(unsafe { crate::odb_commit(db) }, ODB_OK);

        let mut res = ptr::null_mut();
        assert_eq!(
            unsafe {
                odb_execute(
                    db,
                    c"SELECT id, flag, ratio, name, payload FROM t ORDER BY id NULLS LAST".as_ptr(),
                    ptr::null(),
                    0,
                    &mut res,
                )
            },
            ODB_OK
        );

        let schema = odb_arrow_schema_new();
        let array = odb_arrow_array_new();
        assert_eq!(
            unsafe { odb_result_export_arrow(res, schema, array) },
            ODB_OK
        );
        unsafe {
            let s = &*schema;
            let a = &*array;
            assert_eq!(CStr::from_ptr(s.format).to_str().unwrap(), "+s");
            assert_eq!(s.n_children, 5);
            assert_eq!(a.length, 2);
            assert_eq!(a.n_children, 5);

            // Child 0: Int64 ("l")
            let c0 = &**a.children;
            assert_eq!(c0.null_count, 1);
            let valid0 = slice::from_raw_parts((*c0.buffers).cast::<u8>(), 1);
            assert_eq!(valid0[0] & 0b11, 0b01);
            let ints = slice::from_raw_parts((*c0.buffers.add(1)).cast::<i64>(), 2);
            assert_eq!(ints[0], 10);

            // Child 1: Bool ("b")
            let c1 = &**a.children.add(1);
            assert_eq!(c1.null_count, 0);
            assert!((*c1.buffers).is_null());
            let bool_bits = slice::from_raw_parts((*c1.buffers.add(1)).cast::<u8>(), 1);
            assert_eq!(bool_bits[0] & 0b11, 0b01);

            // Child 2: Float ("g")
            let c2 = &**a.children.add(2);
            assert_eq!(c2.null_count, 1);
            let floats = slice::from_raw_parts((*c2.buffers.add(1)).cast::<f64>(), 2);
            assert_eq!(floats[0], 1.5);

            // Child 3: Utf8 ("u")
            let c3 = &**a.children.add(3);
            let offsets3 = slice::from_raw_parts((*c3.buffers.add(1)).cast::<i32>(), 3);
            assert_eq!(offsets3, &[0, 5, 5]);
            let bytes3 = slice::from_raw_parts((*c3.buffers.add(2)).cast::<u8>(), 5);
            assert_eq!(bytes3, b"alpha");

            // Child 4: Binary ("z")
            let c4 = &**a.children.add(4);
            let offsets4 = slice::from_raw_parts((*c4.buffers.add(1)).cast::<i32>(), 3);
            assert_eq!(offsets4, &[0, 2, 2]);
            let bytes4 = slice::from_raw_parts((*c4.buffers.add(2)).cast::<u8>(), 2);
            assert_eq!(bytes4, &[0x00, 0xff]);

            // Safe independent freeing order: close DB & result before releasing Arrow!
            assert_eq!(odb_result_free(res), ODB_OK);
            assert_eq!(odb_close(db), ODB_OK);
            odb_arrow_array_free(array);
            odb_arrow_schema_free(schema);
        }
    }

    #[test]
    fn arrow_stream_lifecycle_and_empty_result() {
        let mut db = ptr::null_mut();
        assert_eq!(unsafe { odb_create(c":memory:".as_ptr(), &mut db) }, ODB_OK);
        let mut res = ptr::null_mut();
        assert_eq!(
            unsafe {
                odb_execute(
                    db,
                    c"SELECT 1 AS a, 'ok' AS b WHERE FALSE".as_ptr(),
                    ptr::null(),
                    0,
                    &mut res,
                )
            },
            ODB_OK
        );
        let stream = odb_arrow_stream_new();
        assert_eq!(
            unsafe { odb_result_export_arrow_stream(res, stream) },
            ODB_OK
        );
        assert_eq!(unsafe { odb_result_free(res) }, ODB_OK);

        unsafe {
            let schema = odb_arrow_schema_new();
            assert_eq!(((*stream).get_schema.unwrap())(stream, schema), 0);
            assert_eq!((*schema).n_children, 2);
            odb_arrow_schema_free(schema);

            let batch1 = odb_arrow_array_new();
            assert_eq!(((*stream).get_next.unwrap())(stream, batch1), 0);
            assert!((*batch1).release.is_some());
            assert_eq!((*batch1).length, 0);
            odb_arrow_array_free(batch1);

            let batch2 = odb_arrow_array_new();
            assert_eq!(((*stream).get_next.unwrap())(stream, batch2), 0);
            assert!((*batch2).release.is_none());
            odb_arrow_array_free(batch2);

            assert!(((*stream).get_last_error.unwrap())(stream).is_null());
            odb_arrow_stream_free(stream);
            assert_eq!(odb_close(db), ODB_OK);
        }
    }
}
