#ifndef OPENDB_H
#define OPENDB_H
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Experimental ABI v0. Handles must not be accessed concurrently or after close/free.
 * Inputs are borrowed for each call. Names/paths are NUL-terminated UTF-8.
 * Buffers returned in row values are borrowed until row_free and are not NUL-terminated.
 * Release rows independently, even after closing their database.
 * All input/output pointers must be valid, properly aligned and sized by the caller.
 * Status != 0: copy thread-local error immediately with odb_error_message.
 * Commit I/O errors have uncertain commit status: close and reopen to recover.
 */
typedef struct OdbDatabase odb_database;
typedef struct OdbRow odb_row;
typedef struct OdbResult odb_result;
typedef struct OdbStatement odb_statement;
typedef struct OdbCancellation odb_cancellation;
enum { ODB_OK=0, ODB_INVALID=1, ODB_IO=2, ODB_LOCKED=3,
       ODB_CORRUPT=4, ODB_UNSUPPORTED=5, ODB_PANIC=6, ODB_CANCELLED=7 };
enum { ODB_NULL=0, ODB_INTEGER=1, ODB_BOOLEAN=2, ODB_FLOAT=3, ODB_TEXT=4, ODB_BLOB=5 };

typedef struct { const char *name; uint32_t data_type; uint32_t nullable; } odb_column;
/* Name bytes borrowed until result_free, UTF-8 and NOT NUL-terminated. */
typedef struct { const uint8_t *name; size_t name_len; uint32_t data_type, nullable; } odb_result_column_t;
typedef struct { uint32_t tag; int64_t integer; double floating; const uint8_t *data; size_t len; } odb_value;
typedef struct { uint64_t page; uint32_t generation; uint16_t slot; uint16_t reserved; } odb_record_id;
typedef struct {
    uint32_t abi_version, format_version, page_size, reserved;
    uint64_t page_count, catalog_root, generation;
    uint8_t uuid[16];
} odb_info_t;

/* Batch is borrowed ONLY for this callback. Do not free it. Column-name bytes
 * expire on return; odb_result_row clones owned rows that may outlive the call.
 * Return 0 to continue, nonzero for successful early stop. Never re-enter or close
 * the database handle, free the statement/token, unwind or longjmp in a callback.
 * Independent result/row accessors and cancellation_cancel are allowed.
 */
typedef int32_t (*odb_batch_callback)(void *context, const odb_result *batch);
typedef struct {
    /* Zero numeric fields select defaults: 1024 rows, 16 MiB, 100000 rows. */
    size_t batch_rows, memory_budget, max_buffered_rows;
    const odb_cancellation *cancellation; /* NULL means a fresh token. */
    odb_batch_callback callback; /* Required. */
    void *context;
} odb_stream_options;
/* Optional external ORDER BY and sort-based aggregation. NULL directory = OS temp parent; zero numbers
 * = defaults (1 GiB query-wide live run bytes, fan-in 8).
 * Existing stream functions/layouts are unchanged and do not create spill files.
 */
typedef struct { const char *directory; uint64_t max_bytes; size_t merge_fan_in; } odb_spill_options;
int32_t odb_execute_stream_spill(odb_database *db,const char *sql,const odb_value *parameters,
                                 size_t count,const odb_stream_options *options,
                                 const odb_spill_options *spill,uint64_t *delivered_rows);
int32_t odb_statement_stream_spill(odb_database *db,const odb_statement *statement,
                                   const odb_value *parameters,size_t count,
                                   const odb_stream_options *options,const odb_spill_options *spill,
                                   uint64_t *delivered_rows);

int32_t odb_cancellation_create(odb_cancellation **out);
/* Thread-safe sticky cancellation. Keep token alive until all calls complete. */
int32_t odb_cancellation_cancel(const odb_cancellation *token);
int32_t odb_cancellation_free(odb_cancellation *token);
/* SELECT only, exclusive connection throughout callbacks. Unordered projections
 * stream; sort/aggregation block within budgets, without disk spill. A later
 * cancellation/error cannot retract earlier batches. delivered_rows is initialized
 * to zero, then counts rows delivered in completed callbacks, including early stop.
 * Cancellation does not change or roll back an active transaction.
 */
int32_t odb_execute_stream(odb_database *db, const char *sql, const odb_value *parameters,
                           size_t count, const odb_stream_options *options, uint64_t *delivered_rows);
int32_t odb_statement_stream(odb_database *db, const odb_statement *statement,
                             const odb_value *parameters, size_t count,
                             const odb_stream_options *options, uint64_t *delivered_rows);

int32_t odb_create(const char *path, odb_database **out);
int32_t odb_open(const char *path, odb_database **out);
/* Consumes a non-NULL handle even if close returns an error; NULL is allowed. */
int32_t odb_close(odb_database *db);
/* Stable committed in-process reader; separate handle may run with the writer. */
int32_t odb_read_snapshot(odb_database *db,odb_database **out);
int32_t odb_begin(odb_database *db);
int32_t odb_commit(odb_database *db);
int32_t odb_rollback(odb_database *db);
int32_t odb_checkpoint(odb_database *db);
/* Explicit synchronous snapshot construction. Appends preserve the covered
 * prefix; UPDATE/DELETE/raw writes invalidate it. Does not reclaim old pages. */
int32_t odb_refresh_column_snapshot(odb_database *db, const char *table);
/* Consistent standalone committed copy. Parent directory must exist; target and
 * target-wal must not exist. Rejects active transactions; source remains usable.
 * Copies retain UUID/generation. Do not move WALs between independently used copies.
 * Cancellation is checked during integrity scans and between copied pages;
 * individual I/O, decoding and fsync calls are not preemptible.
 * Once publication starts, late cancellation is ignored. An I/O error after
 * publication may leave a complete target; never assume all errors mean no file.
 * Same exclusive database/no-callback-reentrancy contract as other database calls.
 */
int32_t odb_backup(odb_database *db, const char *path);
/* Transactional AUTOINCREMENT watermark restore; cannot go below live IDs. */
int32_t odb_set_sql_sequence(odb_database *db,const char *table,int64_t sequence);
/* Describe SELECT columns without running row mutations or scanning base data. */
int32_t odb_describe(odb_database *db,const char *sql,const odb_value *parameters,size_t count,odb_result **out);
/* token is required and must remain alive until backup and all cancel calls finish.
 * Cancellation does not undo committed source data; ODB_CANCELLED publishes no target.
 */
int32_t odb_backup_with_cancellation(odb_database *db, const char *path,
                                     const odb_cancellation *token);
int32_t odb_info(odb_database *db, odb_info_t *out);
/* Exactly one SQL statement. NULL parameters allowed for count 0.
 * Owns result independently of db; query limits use Rust QueryOptions defaults.
 * SQL-level errors roll back the statement and retain prior explicit transaction work.
 */
int32_t odb_execute(odb_database *db, const char *sql, const odb_value *parameters,
                    size_t count, odb_result **out);
/* Retains syntax, not a database borrow or plan. Tables/types are rebound on execution.
 * Statement can outlive db and be executed against another compatible connection.
 * No concurrent access or free while a call is using the statement.
 */
int32_t odb_prepare(odb_database *db, const char *sql, odb_statement **out);
int32_t odb_statement_parameter_count(const odb_statement *statement, size_t *out);
int32_t odb_statement_execute(odb_database *db, const odb_statement *statement,
                              const odb_value *parameters, size_t count, odb_result **out);
int32_t odb_statement_free(odb_statement *statement);
int32_t odb_result_shape(const odb_result *result, size_t *rows, size_t *columns, uint64_t *affected_rows);
int32_t odb_result_column(const odb_result *result, size_t index, odb_result_column_t *out);
/* Clones an independent owned row; free it even if result has already been freed. */
/* Row-major descriptors; at most 65536 cells per call. Text/blob buffers are
 * borrowed until result_free or stream callback return. No output on error. */
int32_t odb_result_values(const odb_result *result, size_t first_row,
                          size_t row_count, odb_value *out, size_t capacity);
int32_t odb_result_row(const odb_result *result, size_t index, odb_row **out);
int32_t odb_result_free(odb_result *result);
/* Files with SQL-schema feature 0x20 require SQL for row mutations. Typed
 * insert/update/delete APIs return ODB_UNSUPPORTED to prevent constraint bypass.
 * SQL execute/statement APIs continue to enforce the persisted rules. */
int32_t odb_create_table(odb_database *db, const char *name, const odb_column *columns,
                         size_t count, const char *primary_key_or_null);
int32_t odb_insert(odb_database *db, const char *table, const odb_value *values,
                    size_t count, odb_record_id *out);
/* Success with *out == NULL means no match. */
int32_t odb_get_by_key(odb_database *db, const char *table, int64_t key, odb_row **out);
int32_t odb_row_len(const odb_row *row, size_t *out);
int32_t odb_row_value(const odb_row *row, size_t index, odb_value *out);
int32_t odb_row_free(odb_row *row);
int32_t odb_check(odb_database *db, uint64_t *pages_checked);
size_t odb_error_message(char *buffer_or_null, size_t capacity);

/* Additive savepoint and Apache Arrow C Data Interface extensions. */
int32_t odb_savepoint(odb_database *db, const char *name);
int32_t odb_release_savepoint(odb_database *db, const char *name);
int32_t odb_rollback_to_savepoint(odb_database *db, const char *name);

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE
#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4
struct ArrowSchema {
    const char *format;
    const char *name;
    const char *metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema **children;
    struct ArrowSchema *dictionary;
    void (*release)(struct ArrowSchema *);
    void *private_data;
};
struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void **buffers;
    struct ArrowArray **children;
    struct ArrowArray *dictionary;
    void (*release)(struct ArrowArray *);
    void *private_data;
};
#endif

#ifndef ARROW_C_STREAM_INTERFACE
#define ARROW_C_STREAM_INTERFACE
struct ArrowArrayStream {
    int (*get_schema)(struct ArrowArrayStream *, struct ArrowSchema *out);
    int (*get_next)(struct ArrowArrayStream *, struct ArrowArray *out);
    const char *(*get_last_error)(struct ArrowArrayStream *);
    void (*release)(struct ArrowArrayStream *);
    void *private_data;
};
#endif

int32_t odb_result_export_arrow(const odb_result *result,
                                struct ArrowSchema *out_schema,
                                struct ArrowArray *out_array);
int32_t odb_result_export_arrow_stream(const odb_result *result,
                                       struct ArrowArrayStream *out_stream);
struct ArrowSchema *odb_arrow_schema_new(void);
void odb_arrow_schema_free(struct ArrowSchema *schema);
struct ArrowArray *odb_arrow_array_new(void);
void odb_arrow_array_free(struct ArrowArray *array);
struct ArrowArrayStream *odb_arrow_stream_new(void);
void odb_arrow_stream_free(struct ArrowArrayStream *stream);

typedef struct odb_open_options_t {
    uint32_t struct_size;
    uint32_t cache_pages;
    uint64_t column_cache_bytes;
    uint64_t busy_timeout_ms;
    const char *passphrase;
    const uint8_t *raw_key;
    size_t raw_key_len;
} odb_open_options_t;

int odb_create_with_options(const char *path,
                            const odb_open_options_t *options,
                            odb_database **out);
int odb_open_with_options(const char *path,
                          const odb_open_options_t *options,
                          odb_database **out);

#ifdef __cplusplus
}
#endif
#endif
