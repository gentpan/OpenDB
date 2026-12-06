"""Apache Arrow C Data Interface / C Stream Interface PyCapsule helpers."""

import ctypes

from ._ffi import check_status
from .exceptions import InterfaceError

# NOTE: PyCapsule_Destructor takes `c_void_p` (NOT `py_object`) so ctypes does NOT
# Py_INCREF/Py_DECREF a capsule whose refcount is already 0 inside capsule_dealloc.
_PyCapsule_Destructor = ctypes.CFUNCTYPE(None, ctypes.c_void_p)

_PyCapsule_New = ctypes.pythonapi.PyCapsule_New
_PyCapsule_New.argtypes = [ctypes.c_void_p, ctypes.c_char_p, _PyCapsule_Destructor]
_PyCapsule_New.restype = ctypes.py_object

_PyCapsule_GetPointer = ctypes.pythonapi.PyCapsule_GetPointer
_PyCapsule_GetPointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
_PyCapsule_GetPointer.restype = ctypes.c_void_p

_PyCapsule_GetPointerRaw = ctypes.CFUNCTYPE(
    ctypes.c_void_p, ctypes.c_void_p, ctypes.c_char_p
)(ctypes.cast(ctypes.pythonapi.PyCapsule_GetPointer, ctypes.c_void_p).value)

# Module-level byte buffers: CPython PyCapsule_New retains the `name` pointer by address.
_SCHEMA_CAP_NAME = ctypes.create_string_buffer(b"arrow_schema")
_ARRAY_CAP_NAME = ctypes.create_string_buffer(b"arrow_array")
_STREAM_CAP_NAME = ctypes.create_string_buffer(b"arrow_array_stream")
_SCHEMA_NAME_PTR = ctypes.cast(_SCHEMA_CAP_NAME, ctypes.c_char_p)
_ARRAY_NAME_PTR = ctypes.cast(_ARRAY_CAP_NAME, ctypes.c_char_p)
_STREAM_NAME_PTR = ctypes.cast(_STREAM_CAP_NAME, ctypes.c_char_p)

# Keep bound ctypes destructor callbacks alive for process lifetime per loaded library.
_DESTRUCTORS = {}


def _get_destructors(lib):
    key = id(lib)
    pair = _DESTRUCTORS.get(key)
    if pair is not None:
        return pair
    get_ptr_raw = _PyCapsule_GetPointerRaw
    schema_name = _SCHEMA_NAME_PTR
    array_name = _ARRAY_NAME_PTR
    stream_name = _STREAM_NAME_PTR
    schema_free = lib.odb_arrow_schema_free
    array_free = lib.odb_arrow_array_free
    stream_free = lib.odb_arrow_stream_free
    schema_arg_ty = schema_free.argtypes[0]
    array_arg_ty = array_free.argtypes[0]
    stream_arg_ty = stream_free.argtypes[0]

    @_PyCapsule_Destructor
    def destroy_schema(capsule_addr):
        try:
            ptr = get_ptr_raw(capsule_addr, schema_name)
            if ptr:
                schema_free(ctypes.cast(ptr, schema_arg_ty))
        except Exception:
            pass

    @_PyCapsule_Destructor
    def destroy_array(capsule_addr):
        try:
            ptr = get_ptr_raw(capsule_addr, array_name)
            if ptr:
                array_free(ctypes.cast(ptr, array_arg_ty))
        except Exception:
            pass

    @_PyCapsule_Destructor
    def destroy_stream(capsule_addr):
        try:
            ptr = get_ptr_raw(capsule_addr, stream_name)
            if ptr:
                stream_free(ctypes.cast(ptr, stream_arg_ty))
        except Exception:
            pass

    pair = (destroy_schema, destroy_array, destroy_stream)
    _DESTRUCTORS[key] = pair
    return pair


def export_arrow_schema_capsule(lib, result_ptr):
    if not result_ptr:
        raise InterfaceError("no query result available for Arrow export")
    destroy_schema, _, _ = _get_destructors(lib)
    schema_ptr = lib.odb_arrow_schema_new()
    array_ptr = lib.odb_arrow_array_new()
    try:
        status = lib.odb_result_export_arrow(result_ptr, schema_ptr, array_ptr)
        check_status(lib, status)
    finally:
        lib.odb_arrow_array_free(array_ptr)
    try:
        cap = _PyCapsule_New(
            ctypes.cast(schema_ptr, ctypes.c_void_p), _SCHEMA_NAME_PTR, destroy_schema
        )
    except Exception:
        lib.odb_arrow_schema_free(schema_ptr)
        raise
    return cap


def export_arrow_array_capsules(lib, result_ptr):
    if not result_ptr:
        raise InterfaceError("no query result available for Arrow export")
    destroy_schema, destroy_array, _ = _get_destructors(lib)
    schema_ptr = lib.odb_arrow_schema_new()
    array_ptr = lib.odb_arrow_array_new()
    try:
        status = lib.odb_result_export_arrow(result_ptr, schema_ptr, array_ptr)
        check_status(lib, status)
    except Exception:
        lib.odb_arrow_schema_free(schema_ptr)
        lib.odb_arrow_array_free(array_ptr)
        raise
    try:
        schema_cap = _PyCapsule_New(
            ctypes.cast(schema_ptr, ctypes.c_void_p), _SCHEMA_NAME_PTR, destroy_schema
        )
    except Exception:
        lib.odb_arrow_schema_free(schema_ptr)
        lib.odb_arrow_array_free(array_ptr)
        raise
    try:
        array_cap = _PyCapsule_New(
            ctypes.cast(array_ptr, ctypes.c_void_p), _ARRAY_NAME_PTR, destroy_array
        )
    except Exception:
        lib.odb_arrow_array_free(array_ptr)
        raise
    return schema_cap, array_cap


def export_arrow_stream_capsule(lib, result_ptr):
    if not result_ptr:
        raise InterfaceError("no query result available for Arrow export")
    _, _, destroy_stream = _get_destructors(lib)
    stream_ptr = lib.odb_arrow_stream_new()
    try:
        status = lib.odb_result_export_arrow_stream(result_ptr, stream_ptr)
        check_status(lib, status)
    except Exception:
        lib.odb_arrow_stream_free(stream_ptr)
        raise
    try:
        return _PyCapsule_New(
            ctypes.cast(stream_ptr, ctypes.c_void_p), _STREAM_NAME_PTR, destroy_stream
        )
    except Exception:
        lib.odb_arrow_stream_free(stream_ptr)
        raise
