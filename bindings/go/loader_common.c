#include "loader.h"
#include <string.h>

extern int32_t odbGoStreamBatchCallback(uintptr_t ctx, const void *batch);

static int32_t odb_c_stream_callback(void *ctx, const void *batch) {
    return odbGoStreamBatchCallback((uintptr_t)ctx, batch);
}

static int32_t finish_call(const odb_api_t *api, int32_t rc, char *err, size_t cap) {
    if (err && cap > 0) {
        err[0] = '\0';
        if (rc != 0 && api && api->error_message) {
            api->error_message(err, cap);
            err[cap - 1] = '\0';
        }
    }
    return rc;
}

int32_t odb_shim_create(const odb_api_t *api, const char *path, void **out, char *err, size_t cap) {
    return finish_call(api, api->create(path, out), err, cap);
}

int32_t odb_shim_open(const odb_api_t *api, const char *path, void **out, char *err, size_t cap) {
    return finish_call(api, api->open(path, out), err, cap);
}

static void fill_open_options(odb_go_open_options_t *dst, uint32_t cache_pages, uint64_t column_cache_bytes, uint64_t busy_timeout_ms, const char *passphrase, const uint8_t *raw_key, size_t raw_key_len) {
    memset(dst, 0, sizeof(*dst));
    dst->struct_size = (uint32_t)sizeof(*dst);
    dst->cache_pages = cache_pages;
    dst->column_cache_bytes = column_cache_bytes;
    dst->busy_timeout_ms = busy_timeout_ms;
    dst->passphrase = passphrase;
    dst->raw_key = raw_key;
    dst->raw_key_len = raw_key_len;
}

int32_t odb_shim_create_with_options(const odb_api_t *api, const char *path, uint32_t cache_pages, uint64_t column_cache_bytes, uint64_t busy_timeout_ms, const char *passphrase, const uint8_t *raw_key, size_t raw_key_len, void **out, char *err, size_t cap) {
    odb_go_open_options_t opts;
    fill_open_options(&opts, cache_pages, column_cache_bytes, busy_timeout_ms, passphrase, raw_key, raw_key_len);
    return finish_call(api, api->create_with_options(path, &opts, out), err, cap);
}

int32_t odb_shim_open_with_options(const odb_api_t *api, const char *path, uint32_t cache_pages, uint64_t column_cache_bytes, uint64_t busy_timeout_ms, const char *passphrase, const uint8_t *raw_key, size_t raw_key_len, void **out, char *err, size_t cap) {
    odb_go_open_options_t opts;
    fill_open_options(&opts, cache_pages, column_cache_bytes, busy_timeout_ms, passphrase, raw_key, raw_key_len);
    return finish_call(api, api->open_with_options(path, &opts, out), err, cap);
}

int32_t odb_shim_close(const odb_api_t *api, void *db, char *err, size_t cap) {
    return finish_call(api, api->close(db), err, cap);
}

int32_t odb_shim_read_snapshot(const odb_api_t *api, void *db, void **out, char *err, size_t cap) {
    return finish_call(api, api->read_snapshot(db, out), err, cap);
}

int32_t odb_shim_db_op(const odb_api_t *api, void *db, int op, char *err, size_t cap) {
    int32_t rc = ODB_GO_INVALID;
    switch (op) {
    case 0: rc = api->begin(db); break;
    case 1: rc = api->commit(db); break;
    case 2: rc = api->rollback(db); break;
    case 3: rc = api->checkpoint(db); break;
    default: break;
    }
    return finish_call(api, rc, err, cap);
}

int32_t odb_shim_db_str_op(const odb_api_t *api, void *db, int op, const char *s, char *err, size_t cap) {
    int32_t rc = ODB_GO_INVALID;
    switch (op) {
    case 0: rc = api->savepoint(db, s); break;
    case 1: rc = api->release_savepoint(db, s); break;
    case 2: rc = api->rollback_to_savepoint(db, s); break;
    case 3: rc = api->refresh_column_snapshot(db, s); break;
    case 4: rc = api->backup(db, s); break;
    default: break;
    }
    return finish_call(api, rc, err, cap);
}

int32_t odb_shim_execute(const odb_api_t *api, void *db, const char *sql, const odb_go_value_t *params, size_t nparams, void **out, char *err, size_t cap) {
    return finish_call(api, api->execute(db, sql, params, nparams, out), err, cap);
}

int32_t odb_shim_describe(const odb_api_t *api, void *db, const char *sql, const odb_go_value_t *params, size_t nparams, void **out, char *err, size_t cap) {
    return finish_call(api, api->describe(db, sql, params, nparams, out), err, cap);
}

int32_t odb_shim_stream(const odb_api_t *api, void *db, const char *sql, const odb_go_value_t *params, size_t nparams, size_t batch_rows, size_t mem_budget, size_t max_rows, const void *cancel_tok, uintptr_t go_ctx, const char *spill_dir, uint64_t spill_max, size_t spill_fan, uint64_t *delivered, char *err, size_t cap) {
    odb_go_stream_options_t opts;
    memset(&opts, 0, sizeof(opts));
    opts.batch_rows = batch_rows;
    opts.memory_budget = mem_budget;
    opts.max_buffered_rows = max_rows;
    opts.cancellation = cancel_tok;
    opts.callback = odb_c_stream_callback;
    opts.context = (void *)go_ctx;
    if (spill_dir != NULL || spill_max != 0 || spill_fan != 0) {
        odb_go_spill_options_t spill;
        spill.directory = spill_dir;
        spill.max_bytes = spill_max;
        spill.merge_fan_in = spill_fan;
        return finish_call(api, api->execute_stream_spill(db, sql, params, nparams, &opts, &spill, delivered), err, cap);
    }
    return finish_call(api, api->execute_stream(db, sql, params, nparams, &opts, delivered), err, cap);
}

int32_t odb_shim_prepare(const odb_api_t *api, void *db, const char *sql, void **out, char *err, size_t cap) {
    return finish_call(api, api->prepare(db, sql, out), err, cap);
}

int32_t odb_shim_stmt_param_count(const odb_api_t *api, const void *stmt, size_t *out, char *err, size_t cap) {
    return finish_call(api, api->statement_parameter_count(stmt, out), err, cap);
}

int32_t odb_shim_stmt_execute(const odb_api_t *api, void *db, const void *stmt, const odb_go_value_t *params, size_t nparams, void **out, char *err, size_t cap) {
    return finish_call(api, api->statement_execute(db, stmt, params, nparams, out), err, cap);
}

int32_t odb_shim_stmt_free(const odb_api_t *api, void *stmt, char *err, size_t cap) {
    return finish_call(api, api->statement_free(stmt), err, cap);
}

int32_t odb_shim_result_shape(const odb_api_t *api, const void *res, size_t *rows, size_t *cols, uint64_t *affected, char *err, size_t cap) {
    return finish_call(api, api->result_shape(res, rows, cols, affected), err, cap);
}

int32_t odb_shim_result_column(const odb_api_t *api, const void *res, size_t idx, odb_go_result_column_t *out, char *err, size_t cap) {
    return finish_call(api, api->result_column(res, idx, out), err, cap);
}

int32_t odb_shim_result_values(const odb_api_t *api, const void *res, size_t first_row, size_t row_count, odb_go_value_t *out, size_t capacity, char *err, size_t cap) {
    return finish_call(api, api->result_values(res, first_row, row_count, out, capacity), err, cap);
}

int32_t odb_shim_result_free(const odb_api_t *api, void *res, char *err, size_t cap) {
    return finish_call(api, api->result_free(res), err, cap);
}

int32_t odb_shim_check(const odb_api_t *api, void *db, uint64_t *pages, char *err, size_t cap) {
    return finish_call(api, api->check(db, pages), err, cap);
}

int32_t odb_shim_info(const odb_api_t *api, void *db, odb_go_info_t *out, char *err, size_t cap) {
    return finish_call(api, api->info(db, out), err, cap);
}

int32_t odb_shim_cancel_create(const odb_api_t *api, void **out, char *err, size_t cap) {
    return finish_call(api, api->cancellation_create(out), err, cap);
}

int32_t odb_shim_cancel_trigger(const odb_api_t *api, const void *tok, char *err, size_t cap) {
    return finish_call(api, api->cancellation_cancel(tok), err, cap);
}

int32_t odb_shim_cancel_free(const odb_api_t *api, void *tok, char *err, size_t cap) {
    return finish_call(api, api->cancellation_free(tok), err, cap);
}
