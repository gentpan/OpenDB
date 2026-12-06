#ifndef OPENDB_GO_LOADER_H
#define OPENDB_GO_LOADER_H

#include <stddef.h>
#include <stdint.h>

enum {
    ODB_GO_OK = 0,
    ODB_GO_INVALID = 1,
    ODB_GO_IO = 2,
    ODB_GO_LOCKED = 3,
    ODB_GO_CORRUPT = 4,
    ODB_GO_UNSUPPORTED = 5,
    ODB_GO_PANIC = 6,
    ODB_GO_CANCELLED = 7
};

enum {
    ODB_GO_NULL = 0,
    ODB_GO_INTEGER = 1,
    ODB_GO_BOOLEAN = 2,
    ODB_GO_FLOAT = 3,
    ODB_GO_TEXT = 4,
    ODB_GO_BLOB = 5
};

typedef struct {
    const uint8_t *name;
    size_t name_len;
    uint32_t data_type;
    uint32_t nullable;
} odb_go_result_column_t;

typedef struct {
    uint32_t tag;
    uint32_t _pad;
    int64_t integer;
    double floating;
    const uint8_t *data;
    size_t len;
} odb_go_value_t;

typedef struct {
    uint32_t abi_version;
    uint32_t format_version;
    uint32_t page_size;
    uint32_t reserved;
    uint64_t page_count;
    uint64_t catalog_root;
    uint64_t generation;
    uint8_t uuid[16];
} odb_go_info_t;

typedef int32_t (*odb_go_batch_callback)(void *context, const void *batch);

typedef struct {
    size_t batch_rows;
    size_t memory_budget;
    size_t max_buffered_rows;
    const void *cancellation;
    odb_go_batch_callback callback;
    void *context;
} odb_go_stream_options_t;

typedef struct {
    const char *directory;
    uint64_t max_bytes;
    size_t merge_fan_in;
} odb_go_spill_options_t;

typedef struct {
    uint32_t struct_size;
    uint32_t cache_pages;
    uint64_t column_cache_bytes;
    uint64_t busy_timeout_ms;
    const char *passphrase;
    const uint8_t *raw_key;
    size_t raw_key_len;
} odb_go_open_options_t;

typedef struct {
    void *handle;
    int32_t (*create)(const char *, void **);
    int32_t (*open)(const char *, void **);
    int32_t (*create_with_options)(const char *, const odb_go_open_options_t *, void **);
    int32_t (*open_with_options)(const char *, const odb_go_open_options_t *, void **);
    int32_t (*close)(void *);
    int32_t (*read_snapshot)(void *, void **);
    int32_t (*begin)(void *);
    int32_t (*commit)(void *);
    int32_t (*rollback)(void *);
    int32_t (*checkpoint)(void *);
    int32_t (*savepoint)(void *, const char *);
    int32_t (*release_savepoint)(void *, const char *);
    int32_t (*rollback_to_savepoint)(void *, const char *);
    int32_t (*refresh_column_snapshot)(void *, const char *);
    int32_t (*backup)(void *, const char *);
    int32_t (*backup_with_cancellation)(void *, const char *, const void *);
    int32_t (*set_sql_sequence)(void *, const char *, int64_t);
    int32_t (*execute)(void *, const char *, const odb_go_value_t *, size_t, void **);
    int32_t (*describe)(void *, const char *, const odb_go_value_t *, size_t, void **);
    int32_t (*execute_stream)(void *, const char *, const odb_go_value_t *, size_t, const odb_go_stream_options_t *, uint64_t *);
    int32_t (*execute_stream_spill)(void *, const char *, const odb_go_value_t *, size_t, const odb_go_stream_options_t *, const odb_go_spill_options_t *, uint64_t *);
    int32_t (*prepare)(void *, const char *, void **);
    int32_t (*statement_parameter_count)(const void *, size_t *);
    int32_t (*statement_execute)(void *, const void *, const odb_go_value_t *, size_t, void **);
    int32_t (*statement_stream)(void *, const void *, const odb_go_value_t *, size_t, const odb_go_stream_options_t *, uint64_t *);
    int32_t (*statement_stream_spill)(void *, const void *, const odb_go_value_t *, size_t, const odb_go_stream_options_t *, const odb_go_spill_options_t *, uint64_t *);
    int32_t (*statement_free)(void *);
    int32_t (*result_shape)(const void *, size_t *, size_t *, uint64_t *);
    int32_t (*result_column)(const void *, size_t, odb_go_result_column_t *);
    int32_t (*result_values)(const void *, size_t, size_t, odb_go_value_t *, size_t);
    int32_t (*result_free)(void *);
    int32_t (*check)(void *, uint64_t *);
    int32_t (*info)(void *, odb_go_info_t *);
    int32_t (*cancellation_create)(void **);
    int32_t (*cancellation_cancel)(const void *);
    int32_t (*cancellation_free)(void *);
    size_t (*error_message)(char *, size_t);
} odb_api_t;

int odb_load_library(const char *path, odb_api_t *api, char *err_buf, size_t err_cap);
void odb_unload_library(odb_api_t *api);

int32_t odb_shim_create(const odb_api_t *api, const char *path, void **out, char *err, size_t cap);
int32_t odb_shim_open(const odb_api_t *api, const char *path, void **out, char *err, size_t cap);
int32_t odb_shim_create_with_options(const odb_api_t *api, const char *path, uint32_t cache_pages, uint64_t column_cache_bytes, uint64_t busy_timeout_ms, const char *passphrase, const uint8_t *raw_key, size_t raw_key_len, void **out, char *err, size_t cap);
int32_t odb_shim_open_with_options(const odb_api_t *api, const char *path, uint32_t cache_pages, uint64_t column_cache_bytes, uint64_t busy_timeout_ms, const char *passphrase, const uint8_t *raw_key, size_t raw_key_len, void **out, char *err, size_t cap);
int32_t odb_shim_close(const odb_api_t *api, void *db, char *err, size_t cap);
int32_t odb_shim_read_snapshot(const odb_api_t *api, void *db, void **out, char *err, size_t cap);
int32_t odb_shim_db_op(const odb_api_t *api, void *db, int op, char *err, size_t cap);
int32_t odb_shim_db_str_op(const odb_api_t *api, void *db, int op, const char *s, char *err, size_t cap);
int32_t odb_shim_execute(const odb_api_t *api, void *db, const char *sql, const odb_go_value_t *params, size_t nparams, void **out, char *err, size_t cap);
int32_t odb_shim_describe(const odb_api_t *api, void *db, const char *sql, const odb_go_value_t *params, size_t nparams, void **out, char *err, size_t cap);
int32_t odb_shim_stream(const odb_api_t *api, void *db, const char *sql, const odb_go_value_t *params, size_t nparams, size_t batch_rows, size_t mem_budget, size_t max_rows, const void *cancel_tok, uintptr_t go_ctx, const char *spill_dir, uint64_t spill_max, size_t spill_fan, uint64_t *delivered, char *err, size_t cap);
int32_t odb_shim_prepare(const odb_api_t *api, void *db, const char *sql, void **out, char *err, size_t cap);
int32_t odb_shim_stmt_param_count(const odb_api_t *api, const void *stmt, size_t *out, char *err, size_t cap);
int32_t odb_shim_stmt_execute(const odb_api_t *api, void *db, const void *stmt, const odb_go_value_t *params, size_t nparams, void **out, char *err, size_t cap);
int32_t odb_shim_stmt_free(const odb_api_t *api, void *stmt, char *err, size_t cap);
int32_t odb_shim_result_shape(const odb_api_t *api, const void *res, size_t *rows, size_t *cols, uint64_t *affected, char *err, size_t cap);
int32_t odb_shim_result_column(const odb_api_t *api, const void *res, size_t idx, odb_go_result_column_t *out, char *err, size_t cap);
int32_t odb_shim_result_values(const odb_api_t *api, const void *res, size_t first_row, size_t row_count, odb_go_value_t *out, size_t capacity, char *err, size_t cap);
int32_t odb_shim_result_free(const odb_api_t *api, void *res, char *err, size_t cap);
int32_t odb_shim_check(const odb_api_t *api, void *db, uint64_t *pages, char *err, size_t cap);
int32_t odb_shim_info(const odb_api_t *api, void *db, odb_go_info_t *out, char *err, size_t cap);
int32_t odb_shim_cancel_create(const odb_api_t *api, void **out, char *err, size_t cap);
int32_t odb_shim_cancel_trigger(const odb_api_t *api, const void *tok, char *err, size_t cap);
int32_t odb_shim_cancel_free(const odb_api_t *api, void *tok, char *err, size_t cap);

#endif
