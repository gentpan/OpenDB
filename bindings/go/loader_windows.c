//go:build windows

#include "loader.h"
#include <stdio.h>
#include <string.h>
#include <windows.h>

static int load_sym(HMODULE handle, const char *name, void **out, char *err_buf, size_t err_cap) {
    FARPROC sym = GetProcAddress(handle, name);
    if (!sym) {
        if (err_buf != NULL && err_cap > 0) {
            snprintf(err_buf, err_cap, "missing symbol %s (win32 error %lu)", name, GetLastError());
        }
        return -1;
    }
    *out = (void *)sym;
    return 0;
}

int odb_load_library(const char *path, odb_api_t *api, char *err_buf, size_t err_cap) {
    memset(api, 0, sizeof(*api));
    if (!path || path[0] == '\0') {
        if (err_buf && err_cap > 0) snprintf(err_buf, err_cap, "empty library path");
        return -1;
    }
    int wlen = MultiByteToWideChar(CP_UTF8, 0, path, -1, NULL, 0);
    if (wlen <= 0 || wlen > 32768) {
        if (err_buf && err_cap > 0) snprintf(err_buf, err_cap, "invalid UTF-8 library path");
        return -1;
    }
    wchar_t wbuf[32768];
    if (MultiByteToWideChar(CP_UTF8, 0, path, -1, wbuf, wlen) <= 0) {
        if (err_buf && err_cap > 0) snprintf(err_buf, err_cap, "path conversion failed");
        return -1;
    }
    HMODULE h = LoadLibraryW(wbuf);
    if (!h) {
        if (err_buf && err_cap > 0) {
            snprintf(err_buf, err_cap, "LoadLibraryW(%s) failed (win32 error %lu)", path, GetLastError());
        }
        return -1;
    }
    api->handle = (void *)h;
#define LOAD(field, symname) \
    if (load_sym(h, symname, (void **)&api->field, err_buf, err_cap) != 0) { \
        FreeLibrary(h); \
        memset(api, 0, sizeof(*api)); \
        return -1; \
    }

    LOAD(create, "odb_create")
    LOAD(open, "odb_open")
    LOAD(create_with_options, "odb_create_with_options")
    LOAD(open_with_options, "odb_open_with_options")
    LOAD(close, "odb_close")
    LOAD(read_snapshot, "odb_read_snapshot")
    LOAD(begin, "odb_begin")
    LOAD(commit, "odb_commit")
    LOAD(rollback, "odb_rollback")
    LOAD(checkpoint, "odb_checkpoint")
    LOAD(savepoint, "odb_savepoint")
    LOAD(release_savepoint, "odb_release_savepoint")
    LOAD(rollback_to_savepoint, "odb_rollback_to_savepoint")
    LOAD(refresh_column_snapshot, "odb_refresh_column_snapshot")
    LOAD(backup, "odb_backup")
    LOAD(backup_with_cancellation, "odb_backup_with_cancellation")
    LOAD(set_sql_sequence, "odb_set_sql_sequence")
    LOAD(execute, "odb_execute")
    LOAD(describe, "odb_describe")
    LOAD(execute_stream, "odb_execute_stream")
    LOAD(execute_stream_spill, "odb_execute_stream_spill")
    LOAD(prepare, "odb_prepare")
    LOAD(statement_parameter_count, "odb_statement_parameter_count")
    LOAD(statement_execute, "odb_statement_execute")
    LOAD(statement_stream, "odb_statement_stream")
    LOAD(statement_stream_spill, "odb_statement_stream_spill")
    LOAD(statement_free, "odb_statement_free")
    LOAD(result_shape, "odb_result_shape")
    LOAD(result_column, "odb_result_column")
    LOAD(result_values, "odb_result_values")
    LOAD(result_free, "odb_result_free")
    LOAD(check, "odb_check")
    LOAD(info, "odb_info")
    LOAD(cancellation_create, "odb_cancellation_create")
    LOAD(cancellation_cancel, "odb_cancellation_cancel")
    LOAD(cancellation_free, "odb_cancellation_free")
    LOAD(error_message, "odb_error_message")
#undef LOAD
    return 0;
}

void odb_unload_library(odb_api_t *api) {
    if (api && api->handle) {
        FreeLibrary((HMODULE)api->handle);
        memset(api, 0, sizeof(*api));
    }
}
