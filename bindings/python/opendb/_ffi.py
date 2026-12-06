"""ctypes bindings to OpenDB's native C ABI shared library."""

import ctypes
import ctypes.util
import os
from pathlib import Path
import platform

from .exceptions import InterfaceError, classify_error

ODB_OK = 0
ODB_INVALID = 1
ODB_IO = 2
ODB_LOCKED = 3
ODB_CORRUPT = 4
ODB_UNSUPPORTED = 5
ODB_PANIC = 6
ODB_CANCELLED = 7

ODB_NULL = 0
ODB_INTEGER = 1
ODB_BOOLEAN = 2
ODB_FLOAT = 3
ODB_TEXT = 4
ODB_BLOB = 5

STATUS_CODES = {
    ODB_OK: "ODB_OK",
    ODB_INVALID: "ODB_INVALID",
    ODB_IO: "ODB_IO",
    ODB_LOCKED: "ODB_LOCKED",
    ODB_CORRUPT: "ODB_CORRUPT",
    ODB_UNSUPPORTED: "ODB_UNSUPPORTED",
    ODB_PANIC: "ODB_PANIC",
    ODB_CANCELLED: "ODB_CANCELLED",
}


class OdbValue(ctypes.Structure):
    _fields_ = [
        ("tag", ctypes.c_uint32),
        ("integer", ctypes.c_int64),
        ("floating", ctypes.c_double),
        ("data", ctypes.POINTER(ctypes.c_uint8)),
        ("len", ctypes.c_size_t),
    ]


class OdbResultColumn(ctypes.Structure):
    _fields_ = [
        ("name", ctypes.POINTER(ctypes.c_uint8)),
        ("name_len", ctypes.c_size_t),
        ("data_type", ctypes.c_uint32),
        ("nullable", ctypes.c_uint32),
    ]


class OdbInfo(ctypes.Structure):
    _fields_ = [
        ("abi_version", ctypes.c_uint32),
        ("format_version", ctypes.c_uint32),
        ("page_size", ctypes.c_uint32),
        ("reserved", ctypes.c_uint32),
        ("page_count", ctypes.c_uint64),
        ("catalog_root", ctypes.c_uint64),
        ("generation", ctypes.c_uint64),
        ("uuid", ctypes.c_uint8 * 16),
    ]


class OdbOpenOptions(ctypes.Structure):
    _fields_ = [
        ("struct_size", ctypes.c_uint32),
        ("cache_pages", ctypes.c_uint32),
        ("column_cache_bytes", ctypes.c_uint64),
        ("busy_timeout_ms", ctypes.c_uint64),
        ("passphrase", ctypes.c_char_p),
        ("raw_key", ctypes.POINTER(ctypes.c_uint8)),
        ("raw_key_len", ctypes.c_size_t),
    ]


class ArrowSchema(ctypes.Structure):
    pass


ArrowSchema._fields_ = [
    ("format", ctypes.c_char_p),
    ("name", ctypes.c_char_p),
    ("metadata", ctypes.c_char_p),
    ("flags", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("children", ctypes.POINTER(ctypes.POINTER(ArrowSchema))),
    ("dictionary", ctypes.POINTER(ArrowSchema)),
    ("release", ctypes.CFUNCTYPE(None, ctypes.POINTER(ArrowSchema))),
    ("private_data", ctypes.c_void_p),
]


class ArrowArray(ctypes.Structure):
    pass


ArrowArray._fields_ = [
    ("length", ctypes.c_int64),
    ("null_count", ctypes.c_int64),
    ("offset", ctypes.c_int64),
    ("n_buffers", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("buffers", ctypes.POINTER(ctypes.c_void_p)),
    ("children", ctypes.POINTER(ctypes.POINTER(ArrowArray))),
    ("dictionary", ctypes.POINTER(ArrowArray)),
    ("release", ctypes.CFUNCTYPE(None, ctypes.POINTER(ArrowArray))),
    ("private_data", ctypes.c_void_p),
]


class ArrowArrayStream(ctypes.Structure):
    pass


ArrowArrayStream._fields_ = [
    (
        "get_schema",
        ctypes.CFUNCTYPE(
            ctypes.c_int, ctypes.POINTER(ArrowArrayStream), ctypes.POINTER(ArrowSchema)
        ),
    ),
    (
        "get_next",
        ctypes.CFUNCTYPE(
            ctypes.c_int, ctypes.POINTER(ArrowArrayStream), ctypes.POINTER(ArrowArray)
        ),
    ),
    ("get_last_error", ctypes.CFUNCTYPE(ctypes.c_char_p, ctypes.POINTER(ArrowArrayStream))),
    ("release", ctypes.CFUNCTYPE(None, ctypes.POINTER(ArrowArrayStream))),
    ("private_data", ctypes.c_void_p),
]


def _native_lib_filename():
    system = platform.system()
    if system == "Darwin":
        return "libopendb_ffi.dylib"
    if system == "Windows":
        return "opendb_ffi.dll"
    return "libopendb_ffi.so"


def _candidate_paths(explicit_path=None):
    if explicit_path:
        yield Path(explicit_path)
        return
    env_path = os.environ.get("OPENDB_LIB")
    if env_path:
        yield Path(env_path)
    lib_name = _native_lib_filename()
    pkg_dir = Path(__file__).resolve().parent
    yield pkg_dir / "_native" / lib_name
    if platform.system() == "Windows":
        yield pkg_dir / "_native" / "libopendb_ffi.dll"
    for parent in list(pkg_dir.parents)[:5]:
        yield parent / "target" / "release" / lib_name
        yield parent / "target" / "debug" / lib_name


def load_library(explicit_path=None):
    lib_name = _native_lib_filename()
    errors = []
    for candidate in _candidate_paths(explicit_path):
        if candidate.is_file():
            try:
                lib = ctypes.CDLL(str(candidate))
                _configure_signatures(lib)
                return lib
            except OSError as exc:
                errors.append(f"{candidate}: {exc}")
    if explicit_path:
        raise InterfaceError(f"failed to load OpenDB library at {explicit_path}: {errors}")
    names = [ctypes.util.find_library("opendb_ffi"), lib_name]
    for name in names:
        if name:
            try:
                lib = ctypes.CDLL(name)
                _configure_signatures(lib)
                return lib
            except OSError as exc:
                errors.append(f"{name}: {exc}")
    raise InterfaceError(
        f"cannot locate OpenDB native library ({lib_name}); set OPENDB_LIB or build opendb-ffi ({errors})"
    )


def _configure_signatures(lib):
    c_void_p = ctypes.c_void_p
    c_int32 = ctypes.c_int32
    c_int64 = ctypes.c_int64
    c_uint64 = ctypes.c_uint64
    c_size_t = ctypes.c_size_t
    c_char_p = ctypes.c_char_p

    lib.odb_create.argtypes = [c_char_p, ctypes.POINTER(c_void_p)]
    lib.odb_create.restype = c_int32
    lib.odb_open.argtypes = [c_char_p, ctypes.POINTER(c_void_p)]
    lib.odb_open.restype = c_int32
    lib.odb_create_with_options.argtypes = [
        c_char_p,
        ctypes.POINTER(OdbOpenOptions),
        ctypes.POINTER(c_void_p),
    ]
    lib.odb_create_with_options.restype = c_int32
    lib.odb_open_with_options.argtypes = [
        c_char_p,
        ctypes.POINTER(OdbOpenOptions),
        ctypes.POINTER(c_void_p),
    ]
    lib.odb_open_with_options.restype = c_int32
    lib.odb_close.argtypes = [c_void_p]
    lib.odb_close.restype = c_int32
    lib.odb_read_snapshot.argtypes = [c_void_p, ctypes.POINTER(c_void_p)]
    lib.odb_read_snapshot.restype = c_int32

    for fn in (lib.odb_begin, lib.odb_commit, lib.odb_rollback, lib.odb_checkpoint):
        fn.argtypes = [c_void_p]
        fn.restype = c_int32

    for fn in (lib.odb_savepoint, lib.odb_release_savepoint, lib.odb_rollback_to_savepoint):
        fn.argtypes = [c_void_p, c_char_p]
        fn.restype = c_int32

    lib.odb_refresh_column_snapshot.argtypes = [c_void_p, c_char_p]
    lib.odb_refresh_column_snapshot.restype = c_int32
    lib.odb_backup.argtypes = [c_void_p, c_char_p]
    lib.odb_backup.restype = c_int32
    lib.odb_set_sql_sequence.argtypes = [c_void_p, c_char_p, c_int64]
    lib.odb_set_sql_sequence.restype = c_int32
    lib.odb_check.argtypes = [c_void_p, ctypes.POINTER(c_uint64)]
    lib.odb_check.restype = c_int32
    lib.odb_info.argtypes = [c_void_p, ctypes.POINTER(OdbInfo)]
    lib.odb_info.restype = c_int32

    lib.odb_execute.argtypes = [
        c_void_p,
        c_char_p,
        ctypes.POINTER(OdbValue),
        c_size_t,
        ctypes.POINTER(c_void_p),
    ]
    lib.odb_execute.restype = c_int32
    lib.odb_describe.argtypes = [
        c_void_p,
        c_char_p,
        ctypes.POINTER(OdbValue),
        c_size_t,
        ctypes.POINTER(c_void_p),
    ]
    lib.odb_describe.restype = c_int32

    lib.odb_prepare.argtypes = [c_void_p, c_char_p, ctypes.POINTER(c_void_p)]
    lib.odb_prepare.restype = c_int32
    lib.odb_statement_parameter_count.argtypes = [c_void_p, ctypes.POINTER(c_size_t)]
    lib.odb_statement_parameter_count.restype = c_int32
    lib.odb_statement_execute.argtypes = [
        c_void_p,
        c_void_p,
        ctypes.POINTER(OdbValue),
        c_size_t,
        ctypes.POINTER(c_void_p),
    ]
    lib.odb_statement_execute.restype = c_int32
    lib.odb_statement_free.argtypes = [c_void_p]
    lib.odb_statement_free.restype = c_int32

    lib.odb_result_shape.argtypes = [
        c_void_p,
        ctypes.POINTER(c_size_t),
        ctypes.POINTER(c_size_t),
        ctypes.POINTER(c_uint64),
    ]
    lib.odb_result_shape.restype = c_int32
    lib.odb_result_column.argtypes = [c_void_p, c_size_t, ctypes.POINTER(OdbResultColumn)]
    lib.odb_result_column.restype = c_int32
    lib.odb_result_values.argtypes = [
        c_void_p,
        c_size_t,
        c_size_t,
        ctypes.POINTER(OdbValue),
        c_size_t,
    ]
    lib.odb_result_values.restype = c_int32
    lib.odb_result_free.argtypes = [c_void_p]
    lib.odb_result_free.restype = c_int32

    lib.odb_error_message.argtypes = [ctypes.c_char_p, c_size_t]
    lib.odb_error_message.restype = c_size_t

    lib.odb_result_export_arrow.argtypes = [
        c_void_p,
        ctypes.POINTER(ArrowSchema),
        ctypes.POINTER(ArrowArray),
    ]
    lib.odb_result_export_arrow.restype = c_int32
    lib.odb_result_export_arrow_stream.argtypes = [
        c_void_p,
        ctypes.POINTER(ArrowArrayStream),
    ]
    lib.odb_result_export_arrow_stream.restype = c_int32

    lib.odb_arrow_schema_new.argtypes = []
    lib.odb_arrow_schema_new.restype = ctypes.POINTER(ArrowSchema)
    lib.odb_arrow_schema_free.argtypes = [ctypes.POINTER(ArrowSchema)]
    lib.odb_arrow_schema_free.restype = None

    lib.odb_arrow_array_new.argtypes = []
    lib.odb_arrow_array_new.restype = ctypes.POINTER(ArrowArray)
    lib.odb_arrow_array_free.argtypes = [ctypes.POINTER(ArrowArray)]
    lib.odb_arrow_array_free.restype = None

    lib.odb_arrow_stream_new.argtypes = []
    lib.odb_arrow_stream_new.restype = ctypes.POINTER(ArrowArrayStream)
    lib.odb_arrow_stream_free.argtypes = [ctypes.POINTER(ArrowArrayStream)]
    lib.odb_arrow_stream_free.restype = None


def last_error_message(lib):
    needed = lib.odb_error_message(None, 0)
    if needed <= 1:
        return "native operation failed"
    cap = min(int(needed), 65536)
    buf = ctypes.create_string_buffer(cap)
    lib.odb_error_message(buf, cap)
    return buf.value.decode("utf-8", errors="replace")


def check_status(lib, status):
    if status == ODB_OK:
        return
    msg = last_error_message(lib)
    raise classify_error(status, STATUS_CODES.get(status, "ODB_ERROR"), msg)
