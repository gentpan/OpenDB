"""PEP 249 DB-API 2.0 implementation and DuckDB-style ergonomics for OpenDB."""

import ctypes
import datetime
import math
import os
from pathlib import Path
import threading

from ._arrow import (
    export_arrow_array_capsules,
    export_arrow_schema_capsule,
    export_arrow_stream_capsule,
)
from ._ffi import (
    ODB_BLOB,
    ODB_BOOLEAN,
    ODB_FLOAT,
    ODB_INTEGER,
    ODB_NULL,
    ODB_TEXT,
    OdbInfo,
    OdbOpenOptions,
    OdbResultColumn,
    OdbValue,
    check_status,
    load_library,
)
from .exceptions import DataError, InterfaceError, NotSupportedError, ProgrammingError

apilevel = "2.0"
threadsafety = 1
paramstyle = "qmark"

STRING = "TEXT"
BINARY = "BLOB"
NUMBER = "NUMBER"
DATETIME = "DATETIME"
ROWID = "INTEGER"

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1

_TYPE_MAP = {
    ODB_INTEGER: NUMBER,
    ODB_BOOLEAN: NUMBER,
    ODB_FLOAT: NUMBER,
    ODB_TEXT: STRING,
    ODB_BLOB: BINARY,
}


class Float:
    """Explicit 64-bit IEEE float parameter wrapper matching OpenDB's strict FLOAT type."""

    __slots__ = ("value",)

    def __init__(self, value):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise DataError("Float() expects a finite int or float")
        f = float(value)
        if not math.isfinite(f):
            raise NotSupportedError("non-finite float values are unsupported")
        self.value = f


def Date(year, month, day):
    return datetime.date(year, month, day)


def Time(hour, minute, second):
    return datetime.time(hour, minute, second)


def Timestamp(year, month, day, hour, minute, second):
    return datetime.datetime(year, month, day, hour, minute, second)


def DateFromTicks(ticks):
    return datetime.datetime.fromtimestamp(ticks, datetime.timezone.utc).date()


def TimeFromTicks(ticks):
    return datetime.datetime.fromtimestamp(ticks, datetime.timezone.utc).time()


def TimestampFromTicks(ticks):
    return datetime.datetime.fromtimestamp(ticks, datetime.timezone.utc).replace(tzinfo=None)


def Binary(string):
    if isinstance(string, (bytes, bytearray, memoryview)):
        return bytes(string)
    if isinstance(string, str):
        return string.encode("utf-8")
    raise DataError("Binary() expects bytes or str")


def _encode_parameters(parameters):
    if not parameters:
        return None, 0, []
    seq = list(parameters)
    n = len(seq)
    arr = (OdbValue * n)()
    keep_alive = []
    for i, val in enumerate(seq):
        slot = arr[i]
        if val is None:
            slot.tag = ODB_NULL
        elif isinstance(val, bool):
            slot.tag = ODB_BOOLEAN
            slot.integer = 1 if val else 0
        elif isinstance(val, int):
            if val < _INT64_MIN or val > _INT64_MAX:
                raise DataError("integer parameter outside signed 64-bit range")
            slot.tag = ODB_INTEGER
            slot.integer = val
        elif isinstance(val, Float):
            slot.tag = ODB_FLOAT
            slot.floating = val.value
        elif isinstance(val, float):
            if not math.isfinite(val):
                raise NotSupportedError("non-finite float values are unsupported")
            slot.tag = ODB_FLOAT
            slot.floating = val
        elif isinstance(val, str):
            raw = val.encode("utf-8")
            slot.tag = ODB_TEXT
            if raw:
                buf = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
                keep_alive.append(buf)
                slot.data = buf
                slot.len = len(raw)
            else:
                slot.data = None
                slot.len = 0
        elif isinstance(val, (bytes, bytearray, memoryview)):
            raw = bytes(val)
            slot.tag = ODB_BLOB
            if raw:
                buf = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
                keep_alive.append(buf)
                slot.data = buf
                slot.len = len(raw)
            else:
                slot.data = None
                slot.len = 0
        elif isinstance(val, datetime.datetime):
            raw = val.strftime("%Y-%m-%d %H:%M:%S").encode("utf-8")
            buf = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
            keep_alive.append(buf)
            slot.tag = ODB_TEXT
            slot.data = buf
            slot.len = len(raw)
        elif isinstance(val, datetime.date):
            raw = val.isoformat().encode("utf-8")
            buf = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
            keep_alive.append(buf)
            slot.tag = ODB_TEXT
            slot.data = buf
            slot.len = len(raw)
        else:
            raise InterfaceError(f"unsupported SQL parameter type: {type(val).__name__}")
    return arr, n, keep_alive


def _decode_cell(cell):
    tag = cell.tag
    if tag == ODB_NULL:
        return None
    if tag == ODB_INTEGER:
        return int(cell.integer)
    if tag == ODB_BOOLEAN:
        return bool(cell.integer)
    if tag == ODB_FLOAT:
        return float(cell.floating)
    if tag == ODB_TEXT:
        if cell.len == 0 or not cell.data:
            return ""
        return ctypes.string_at(cell.data, cell.len).decode("utf-8")
    if tag == ODB_BLOB:
        if cell.len == 0 or not cell.data:
            return b""
        return ctypes.string_at(cell.data, cell.len)
    raise InterfaceError(f"unknown native value tag {tag}")


def _split_sql_statements(script):
    statements = []
    start = 0
    n = len(script)
    i = 0
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    while i < n:
        ch = script[i]
        nxt = script[i + 1] if i + 1 < n else ""
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue
        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                i += 2
                continue
            i += 1
            continue
        if in_single:
            if ch == "'":
                if nxt == "'":
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if in_double:
            if ch == '"':
                if nxt == '"':
                    i += 2
                    continue
                in_double = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line_comment = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            i += 2
            continue
        if ch == "'":
            in_single = True
            i += 1
            continue
        if ch == '"':
            in_double = True
            i += 1
            continue
        if ch == ";":
            stmt = script[start:i].strip()
            if stmt:
                statements.append(stmt)
            start = i + 1
        i += 1
    tail = script[start:].strip()
    if tail:
        statements.append(tail)
    return statements


class Cursor:
    """PEP 249 DB-API 2.0 Cursor with Arrow C Data Interface support."""

    def __init__(self, conn, *, owns_connection=False):
        self._conn = conn
        self._lib = conn._lib
        self._owns_connection = owns_connection
        self._closed = False
        self._result = None
        self._rows = []
        self._pos = 0
        self.description = None
        self.rowcount = -1
        self.arraysize = 1

    def _ensure_open(self):
        if self._closed:
            raise ProgrammingError("cursor is closed")
        self._conn._ensure_open()

    def _clear_result(self):
        if self._result:
            self._lib.odb_result_free(self._result)
            self._result = None
        self._rows = []
        self._pos = 0
        self.description = None
        self.rowcount = -1

    def _populate_from_result(self, result_ptr):
        self._result = result_ptr
        nrows = ctypes.c_size_t(0)
        ncols = ctypes.c_size_t(0)
        affected = ctypes.c_uint64(0)
        status = self._lib.odb_result_shape(
            result_ptr, ctypes.byref(nrows), ctypes.byref(ncols), ctypes.byref(affected)
        )
        check_status(self._lib, status)
        n_rows = int(nrows.value)
        n_cols = int(ncols.value)

        if n_cols > 0:
            desc = []
            col_meta = OdbResultColumn()
            for idx in range(n_cols):
                st = self._lib.odb_result_column(result_ptr, idx, ctypes.byref(col_meta))
                check_status(self._lib, st)
                cname = (
                    ctypes.string_at(col_meta.name, col_meta.name_len).decode("utf-8")
                    if col_meta.name_len > 0 and col_meta.name
                    else ""
                )
                desc.append(
                    (
                        cname,
                        _TYPE_MAP.get(int(col_meta.data_type), STRING),
                        None,
                        None,
                        None,
                        None,
                        bool(col_meta.nullable),
                    )
                )
            self.description = tuple(desc)
            self.rowcount = n_rows
        else:
            self.description = None
            self.rowcount = int(affected.value)

        if n_rows > 0 and n_cols > 0:
            max_chunk_rows = max(1, 65536 // n_cols)
            rows_out = []
            offset = 0
            while offset < n_rows:
                batch_rows = min(max_chunk_rows, n_rows - offset)
                cell_cap = batch_rows * n_cols
                buf = (OdbValue * cell_cap)()
                st = self._lib.odb_result_values(result_ptr, offset, batch_rows, buf, cell_cap)
                check_status(self._lib, st)
                for r in range(batch_rows):
                    base = r * n_cols
                    rows_out.append(tuple(_decode_cell(buf[base + c]) for c in range(n_cols)))
                offset += batch_rows
            self._rows = rows_out
        else:
            self._rows = []
        self._pos = 0

    def execute(self, operation, parameters=()):
        if not isinstance(operation, str):
            raise ProgrammingError("SQL query must be a str")
        params_ptr, param_count, keep_alive = _encode_parameters(parameters)
        sql_bytes = operation.encode("utf-8")
        if b"\x00" in sql_bytes:
            raise DataError("SQL query cannot contain NUL bytes")
        with self._conn._lock:
            self._ensure_open()
            self._clear_result()
            res_ptr = ctypes.c_void_p()
            _keep = (params_ptr, keep_alive)
            st = self._lib.odb_execute(
                self._conn._db,
                sql_bytes,
                params_ptr,
                param_count,
                ctypes.byref(res_ptr),
            )
            check_status(self._lib, st)
            self._populate_from_result(res_ptr)
        return self

    def executemany(self, operation, seq_of_parameters):
        if not isinstance(operation, str):
            raise ProgrammingError("SQL query must be a str")
        sql_bytes = operation.encode("utf-8")
        if b"\x00" in sql_bytes:
            raise DataError("SQL query cannot contain NUL bytes")
        with self._conn._lock:
            self._ensure_open()
            self._clear_result()
            stmt_ptr = ctypes.c_void_p()
            st = self._lib.odb_prepare(self._conn._db, sql_bytes, ctypes.byref(stmt_ptr))
            check_status(self._lib, st)
            total_affected = 0
            last_result = None
            try:
                for params in seq_of_parameters:
                    params_ptr, param_count, keep_alive = _encode_parameters(params)
                    _keep = (params_ptr, keep_alive)
                    res_ptr = ctypes.c_void_p()
                    st = self._lib.odb_statement_execute(
                        self._conn._db,
                        stmt_ptr,
                        params_ptr,
                        param_count,
                        ctypes.byref(res_ptr),
                    )
                    check_status(self._lib, st)
                    nrows = ctypes.c_size_t(0)
                    ncols = ctypes.c_size_t(0)
                    affected = ctypes.c_uint64(0)
                    self._lib.odb_result_shape(
                        res_ptr, ctypes.byref(nrows), ctypes.byref(ncols), ctypes.byref(affected)
                    )
                    total_affected += int(affected.value)
                    if last_result:
                        self._lib.odb_result_free(last_result)
                    last_result = res_ptr
            finally:
                self._lib.odb_statement_free(stmt_ptr)
            if last_result:
                self._populate_from_result(last_result)
                self.rowcount = total_affected
            else:
                self.rowcount = 0
        return self

    def fetchone(self):
        self._ensure_open()
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size=None):
        self._ensure_open()
        if size is None:
            size = self.arraysize
        if size <= 0:
            return []
        end = min(self._pos + size, len(self._rows))
        out = self._rows[self._pos : end]
        self._pos = end
        return list(out)

    def fetchall(self):
        self._ensure_open()
        out = self._rows[self._pos :]
        self._pos = len(self._rows)
        return list(out)

    def to_dicts(self):
        self._ensure_open()
        if not self.description:
            return []
        names = [col[0] for col in self.description]
        rows = self.fetchall()
        return [dict(zip(names, r)) for r in rows]

    def __iter__(self):
        return self

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def setinputsizes(self, sizes):
        self._ensure_open()

    def setoutputsize(self, size, column=None):
        self._ensure_open()

    def __arrow_c_schema__(self):
        with self._conn._lock:
            self._ensure_open()
            return export_arrow_schema_capsule(self._lib, self._result)

    def __arrow_c_array__(self, requested_schema=None):
        with self._conn._lock:
            self._ensure_open()
            return export_arrow_array_capsules(self._lib, self._result)

    def __arrow_c_stream__(self, requested_schema=None):
        with self._conn._lock:
            self._ensure_open()
            return export_arrow_stream_capsule(self._lib, self._result)

    def arrow(self):
        import pyarrow as pa

        return pa.table(self)

    fetch_arrow_table = arrow

    def df(self):
        try:
            import pyarrow as pa

            return pa.table(self).to_pandas()
        except ImportError:
            import pandas as pd

            cols = [col[0] for col in (self.description or ())]
            return pd.DataFrame.from_records(self.fetchall(), columns=cols)

    fetchdf = df

    def pl(self):
        import polars as pl

        return pl.DataFrame(self)

    def close(self):
        if self._closed:
            return
        with self._conn._lock:
            self._clear_result()
            self._closed = True
        if self._owns_connection and not self._conn._closed:
            self._conn.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __del__(self):
        if not getattr(self, "_closed", True) and getattr(self, "_result", None):
            try:
                self._lib.odb_result_free(self._result)
            except Exception:
                pass
            self._result = None


class Connection:
    """PEP 249 DB-API 2.0 Connection wrapping an OpenDB handle."""

    def __init__(self, db_ptr, lib):
        self._db = db_ptr
        self._lib = lib
        self._lock = threading.RLock()
        self._closed = False

    def _ensure_open(self):
        if self._closed or not self._db:
            raise ProgrammingError("database connection is closed")

    def cursor(self):
        with self._lock:
            self._ensure_open()
            return Cursor(self)

    def execute(self, sql, parameters=()):
        cur = self.cursor()
        return cur.execute(sql, parameters)

    sql = execute

    def executemany(self, sql, seq_of_parameters):
        cur = self.cursor()
        return cur.executemany(sql, seq_of_parameters)

    def executescript(self, sql_script):
        if not isinstance(sql_script, str):
            raise ProgrammingError("SQL script must be a str")
        cur = self.cursor()
        for stmt in _split_sql_statements(sql_script):
            cur.execute(stmt)
        return cur

    def begin(self):
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_begin(self._db))

    def commit(self):
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_commit(self._db))

    def rollback(self):
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_rollback(self._db))

    def savepoint(self, name):
        b = name.encode("utf-8")
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_savepoint(self._db, b))

    def release_savepoint(self, name):
        b = name.encode("utf-8")
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_release_savepoint(self._db, b))

    def rollback_to_savepoint(self, name):
        b = name.encode("utf-8")
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_rollback_to_savepoint(self._db, b))

    def checkpoint(self):
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_checkpoint(self._db))

    def refresh_column_snapshot(self, table):
        b = table.encode("utf-8")
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_refresh_column_snapshot(self._db, b))

    def backup(self, destination):
        b = os.fspath(destination).encode("utf-8") if hasattr(destination, "__fspath__") else destination.encode("utf-8")
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_backup(self._db, b))

    def check(self):
        pages = ctypes.c_uint64(0)
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_check(self._db, ctypes.byref(pages)))
        return int(pages.value)

    def info(self):
        inf = OdbInfo()
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_info(self._db, ctypes.byref(inf)))
        return {
            "abi_version": int(inf.abi_version),
            "format_version": int(inf.format_version),
            "page_size": int(inf.page_size),
            "page_count": int(inf.page_count),
            "catalog_root": int(inf.catalog_root),
            "generation": int(inf.generation),
            "uuid": bytes(inf.uuid).hex(),
        }

    def read_snapshot(self):
        snap_ptr = ctypes.c_void_p()
        with self._lock:
            self._ensure_open()
            check_status(self._lib, self._lib.odb_read_snapshot(self._db, ctypes.byref(snap_ptr)))
        return Connection(snap_ptr, self._lib)

    def close(self):
        with self._lock:
            if self._closed or not self._db:
                self._closed = True
                self._db = None
                return
            ptr = self._db
            self._db = None
            self._closed = True
            check_status(self._lib, self._lib.odb_close(ptr))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __del__(self):
        if not getattr(self, "_closed", True) and getattr(self, "_db", None):
            try:
                self._lib.odb_close(self._db)
            except Exception:
                pass
            self._db = None
            self._closed = True


def _build_open_options(*, passphrase, raw_key, busy_timeout_ms, cache_pages, column_cache_bytes):
    if passphrase is not None and raw_key is not None:
        raise ProgrammingError("specify at most one of passphrase or raw_key")
    for label, val in (
        ("busy_timeout_ms", busy_timeout_ms),
        ("cache_pages", cache_pages),
        ("column_cache_bytes", column_cache_bytes),
    ):
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            raise DataError(f"{label} must be a non-negative int")
    has_opts = (
        passphrase is not None
        or raw_key is not None
        or busy_timeout_ms > 0
        or cache_pages > 0
        or column_cache_bytes > 0
    )
    if not has_opts:
        return None, ()
    opts = OdbOpenOptions()
    opts.struct_size = ctypes.sizeof(OdbOpenOptions)
    opts.cache_pages = cache_pages
    opts.column_cache_bytes = column_cache_bytes
    opts.busy_timeout_ms = busy_timeout_ms
    keep_alive = []
    if passphrase is not None:
        if not isinstance(passphrase, str) or "\x00" in passphrase:
            raise DataError("passphrase must be a str without NUL bytes")
        raw_pass = passphrase.encode("utf-8")
        keep_alive.append(raw_pass)
        opts.passphrase = raw_pass
    if raw_key is not None:
        if not isinstance(raw_key, (bytes, bytearray, memoryview)):
            raise DataError("raw_key must be bytes-like")
        key_bytes = bytes(raw_key)
        if len(key_bytes) != 32:
            raise DataError("raw_key must be exactly 32 bytes")
        key_buf = (ctypes.c_uint8 * 32).from_buffer_copy(key_bytes)
        keep_alive.append(key_buf)
        opts.raw_key = key_buf
        opts.raw_key_len = 32
    return opts, keep_alive


def connect(
    database=":memory:",
    *,
    create=None,
    library_path=None,
    passphrase=None,
    raw_key=None,
    busy_timeout_ms=0,
    cache_pages=0,
    column_cache_bytes=0,
):
    """Open or create an OpenDB database (:memory: or filesystem path)."""
    path_str = os.fspath(database)
    if not isinstance(path_str, str) or "\x00" in path_str:
        raise DataError("database path must be a str without NUL bytes")
    opts, _keep_alive = _build_open_options(
        passphrase=passphrase,
        raw_key=raw_key,
        busy_timeout_ms=busy_timeout_ms,
        cache_pages=cache_pages,
        column_cache_bytes=column_cache_bytes,
    )
    lib = load_library(library_path)
    db_ptr = ctypes.c_void_p()
    raw_path = path_str.encode("utf-8")
    if path_str == ":memory:":
        should_create = False
    elif create is True:
        should_create = True
    elif create is False:
        should_create = False
    else:
        should_create = not Path(path_str).exists()
    if opts is not None:
        fn = lib.odb_create_with_options if should_create else lib.odb_open_with_options
        status = fn(raw_path, ctypes.byref(opts), ctypes.byref(db_ptr))
    else:
        fn = lib.odb_create if should_create else lib.odb_open
        status = fn(raw_path, ctypes.byref(db_ptr))
    check_status(lib, status)
    return Connection(db_ptr, lib)


def sql(query, parameters=(), *, library_path=None):
    """Execute an ad-hoc query (e.g. SELECT * FROM 'file.parquet') in a temporary :memory: DB."""
    conn = connect(":memory:", library_path=library_path)
    cur = Cursor(conn, owns_connection=True)
    try:
        return cur.execute(query, parameters)
    except Exception:
        conn.close()
        raise


def read_parquet(path, *, library_path=None):
    return sql("SELECT * FROM read_parquet(?)", (os.fspath(path),), library_path=library_path)


def read_csv(path, *, library_path=None):
    return sql("SELECT * FROM read_csv(?)", (os.fspath(path),), library_path=library_path)


def read_json(path, *, library_path=None):
    return sql("SELECT * FROM read_json(?)", (os.fspath(path),), library_path=library_path)


def read_sqlite(path, table, *, library_path=None):
    return sql(
        "SELECT * FROM read_sqlite(?, ?)",
        (os.fspath(path), table),
        library_path=library_path,
    )
