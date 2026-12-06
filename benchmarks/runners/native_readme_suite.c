/* Unified standalone native-C benchmark suite for OpenDB, SQLite, and DuckDB.
 * Uses identical deterministic web analytics schema, identical SQL, identical
 * transaction batching, and explicit durability controls.
 * Never fabricates results for unavailable engines.
 */
#define _POSIX_C_SOURCE 200809L
#define _DARWIN_C_SOURCE 1
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>

#ifndef DB_SYNC_MODE
#define DB_SYNC_MODE 0
#endif

#if defined(DB_OPENDB)
#include "opendb.h"
typedef struct { odb_database *db; } Db;
typedef struct { odb_statement *stmt; } Stmt;
#ifndef OPENDB_VERSION_STR
#define OPENDB_VERSION_STR "0.1.0-alpha.1"
#endif
#if DB_SYNC_MODE == 2
#define ENGINE "OpenDB-Normal"
#elif DB_SYNC_MODE == 1
#define ENGINE "OpenDB-Fsync"
#else
#define ENGINE "OpenDB-Full"
#endif
#elif defined(DB_SQLITE)
#include "sqlite3.h"
typedef struct { sqlite3 *db; } Db;
typedef struct { sqlite3_stmt *stmt; } Stmt;
#if DB_SYNC_MODE == 2
#define ENGINE "SQLite-Normal"
#elif DB_SYNC_MODE == 1
#define ENGINE "SQLite-Default"
#else
#define ENGINE "SQLite-FullFsync"
#endif
#elif defined(DB_DUCKDB)
#include "duckdb.h"
int32_t duckdb_register_static_extensions(void);
typedef struct { duckdb_database db; duckdb_connection conn; } Db;
typedef struct { duckdb_prepared_statement stmt; } Stmt;
#define ENGINE "DuckDB"
#else
#error Select DB_OPENDB, DB_SQLITE, or DB_DUCKDB
#endif

enum {
    MAX_ROWS = 128,
    MAX_COLS = 12,
    MAX_PARAMS = 256,
    INSERT_BATCH_ROWS = 20,
    TX_ROWS = 1000,
    BASE_TS_MS = 1761955200000LL,
    DAY_MS = 86400000LL
};

/* Cell tags: 0 NULL, 1 signed int64, 2 UTF-8 text. */
typedef struct {
    int tag;
    int64_t integer;
    char text[96];
} Cell;

typedef struct {
    size_t rows;
    size_t columns;
    Cell cells[MAX_ROWS][MAX_COLS];
} Rows;

static const char *COUNTRIES[] = {"US", "CN", "DE", "UZ", "GB", "FR", "IN", "JP"};
static const char *REFERRERS[] = {
    "https://search.example/",
    "https://social.example/",
    "https://news.example/",
    "https://partner.example/"
};

static void fail(const char *message) {
    fprintf(stderr, "%s failure: %s\n", ENGINE, message ? message : "(unknown)");
    exit(1);
}

static void require(int cond, const char *message) {
    if (!cond) fail(message);
}

static double now_sec(void) {
    struct timespec t;
    require(clock_gettime(CLOCK_MONOTONIC, &t) == 0, "clock_gettime");
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

static uint64_t peak_rss_bytes(void) {
    struct rusage r;
    require(getrusage(RUSAGE_SELF, &r) == 0, "getrusage");
#ifdef __APPLE__
    return (uint64_t)r.ru_maxrss;
#else
    return (uint64_t)r.ru_maxrss * 1024ULL;
#endif
}

static uint64_t file_size_or_zero(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

static uint64_t wal_size_bytes(const char *db_path) {
    char wal[4096];
#if defined(DB_OPENDB)
    snprintf(wal, sizeof(wal), "%s-wal", db_path);
#elif defined(DB_SQLITE)
    snprintf(wal, sizeof(wal), "%s-wal", db_path);
#elif defined(DB_DUCKDB)
    snprintf(wal, sizeof(wal), "%s.wal", db_path);
#endif
    return file_size_or_zero(wal);
}

static Cell cell_null(void) {
    Cell c = {.tag = 0, .integer = 0};
    return c;
}

static Cell cell_int(int64_t v) {
    Cell c = {.tag = 1, .integer = v};
    return c;
}

static Cell cell_text(const char *s) {
    Cell c = {.tag = 2, .integer = 0};
    size_t len = strlen(s);
    require(len < sizeof(c.text), "cell text exceeds 95 bytes");
    memcpy(c.text, s, len + 1);
    return c;
}

static void fnv1a_bytes(uint64_t *h, const void *data, size_t len) {
    const uint8_t *p = (const uint8_t *)data;
    for (size_t i = 0; i < len; i++) {
        *h ^= (uint64_t)p[i];
        *h *= 1099511628211ULL;
    }
}

static uint64_t hash_rows(const Rows *r) {
    uint64_t h = 14695981039346656037ULL;
    uint64_t rc = (uint64_t)r->rows;
    uint64_t cc = (uint64_t)r->columns;
    fnv1a_bytes(&h, &rc, sizeof(rc));
    fnv1a_bytes(&h, &cc, sizeof(cc));
    for (size_t i = 0; i < r->rows; i++) {
        for (size_t j = 0; j < r->columns; j++) {
            uint8_t tag = (uint8_t)r->cells[i][j].tag;
            fnv1a_bytes(&h, &tag, 1);
            if (tag == 1) {
                uint64_t u = (uint64_t)r->cells[i][j].integer;
                fnv1a_bytes(&h, &u, sizeof(u));
            } else if (tag == 2) {
                size_t slen = strlen(r->cells[i][j].text);
                uint64_t ul = (uint64_t)slen;
                fnv1a_bytes(&h, &ul, sizeof(ul));
                fnv1a_bytes(&h, r->cells[i][j].text, slen);
            }
        }
    }
    return h;
}

static void print_json_str(const char *s) {
    putchar('"');
    for (const char *p = s; *p; p++) {
        if (*p == '"' || *p == '\\') {
            putchar('\\');
            putchar(*p);
        } else if (*p == '\n') {
            fputs("\\n", stdout);
        } else {
            putchar(*p);
        }
    }
    putchar('"');
}

static void print_rows_json(const Rows *r) {
    putchar('[');
    for (size_t i = 0; i < r->rows; i++) {
        if (i) putchar(',');
        putchar('[');
        for (size_t j = 0; j < r->columns; j++) {
            if (j) putchar(',');
            const Cell *c = &r->cells[i][j];
            if (c->tag == 0) {
                fputs("null", stdout);
            } else if (c->tag == 1) {
                printf("%lld", (long long)c->integer);
            } else {
                print_json_str(c->text);
            }
        }
        putchar(']');
    }
    putchar(']');
}

static void print_samples_json(const char *name, const double *arr, size_t n) {
    printf("\"%s\":[", name);
    for (size_t i = 0; i < n; i++) {
        printf("%s%.9g", i ? "," : "", arr[i]);
    }
    putchar(']');
}

#if defined(DB_OPENDB)
static void odb_check_ok(int32_t status) {
    if (status != ODB_OK) {
        char msg[2048] = {0};
        odb_error_message(msg, sizeof(msg));
        fail(msg[0] ? msg : "OpenDB error");
    }
}

static void fill_odb(odb_result *result, Rows *out) {
    if (!out) return;
    uint64_t changed = 0;
    odb_check_ok(odb_result_shape(result, &out->rows, &out->columns, &changed));
    require(out->rows <= MAX_ROWS && out->columns <= MAX_COLS, "OpenDB result exceeds row bounds");
    size_t ncells = out->rows * out->columns;
    if (ncells == 0) return;
    odb_value vals[MAX_ROWS * MAX_COLS];
    odb_check_ok(odb_result_values(result, 0, out->rows, vals, ncells));
    for (size_t r = 0; r < out->rows; r++) {
        for (size_t c = 0; c < out->columns; c++) {
            const odb_value *v = &vals[r * out->columns + c];
            Cell x = cell_null();
            if (v->tag == ODB_INTEGER) {
                x = cell_int(v->integer);
            } else if (v->tag == ODB_FLOAT) {
                x = cell_int((int64_t)v->floating);
            } else if (v->tag == ODB_TEXT) {
                require(v->len < sizeof(x.text), "OpenDB text exceeds 95 bytes");
                x.tag = 2;
                memcpy(x.text, v->data, v->len);
                x.text[v->len] = '\0';
            } else if (v->tag != ODB_NULL) {
                fail("unsupported OpenDB column tag");
            }
            out->cells[r][c] = x;
        }
    }
}

static int32_t collect_odb_stream(void *context, const odb_result *batch) {
    Rows *out = (Rows *)context;
    uint64_t changed = 0;
    size_t brows = 0, bcols = 0;
    odb_check_ok(odb_result_shape(batch, &brows, &bcols, &changed));
    if (out->rows == 0) {
        require(bcols <= MAX_COLS, "OpenDB stream columns exceed bounds");
        out->columns = bcols;
    } else if (brows > 0) {
        require(out->columns == bcols, "OpenDB stream column count mismatch");
    }
    require(out->rows + brows <= MAX_ROWS, "OpenDB stream rows exceed bounds");
    for (size_t r = 0; r < brows; r++) {
        odb_row *row = NULL;
        odb_check_ok(odb_result_row(batch, r, &row));
        for (size_t c = 0; c < bcols; c++) {
            odb_value v = {0};
            odb_check_ok(odb_row_value(row, c, &v));
            Cell x = cell_null();
            if (v.tag == ODB_INTEGER) {
                x = cell_int(v.integer);
            } else if (v.tag == ODB_FLOAT) {
                x = cell_int((int64_t)v.floating);
            } else if (v.tag == ODB_TEXT) {
                require(v.len < sizeof(x.text), "OpenDB text exceeds 95 bytes");
                x.tag = 2;
                memcpy(x.text, v.data, v.len);
                x.text[v.len] = '\0';
            } else if (v.tag != ODB_NULL) {
                fail("unsupported OpenDB stream column tag");
            }
            out->cells[out->rows][c] = x;
        }
        out->rows++;
        odb_check_ok(odb_row_free(row));
    }
    return 0;
}
#elif defined(DB_DUCKDB)
static void fill_duck(duckdb_result *result, Rows *out) {
    if (!out) return;
    out->rows = (size_t)duckdb_row_count(result);
    out->columns = (size_t)duckdb_column_count(result);
    require(out->rows <= MAX_ROWS && out->columns <= MAX_COLS, "DuckDB result exceeds row bounds");
    for (size_t r = 0; r < out->rows; r++) {
        for (size_t c = 0; c < out->columns; c++) {
            Cell x = cell_null();
            if (!duckdb_value_is_null(result, c, r)) {
                duckdb_type t = duckdb_column_type(result, c);
                if (t == DUCKDB_TYPE_VARCHAR) {
                    char *s = duckdb_value_varchar(result, c, r);
                    x = cell_text(s);
                    duckdb_free(s);
                } else {
                    x = cell_int(duckdb_value_int64(result, c, r));
                }
            }
            out->cells[r][c] = x;
        }
    }
}
#endif

static void exec_sql(Db *db, const char *sql, Rows *out) {
#if defined(DB_OPENDB)
    odb_result *res = NULL;
    odb_check_ok(odb_execute(db->db, sql, NULL, 0, &res));
    fill_odb(res, out);
    odb_check_ok(odb_result_free(res));
#elif defined(DB_SQLITE)
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db->db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        fail(sqlite3_errmsg(db->db));
    }
    if (out) {
        out->rows = 0;
        out->columns = (size_t)sqlite3_column_count(stmt);
        require(out->columns <= MAX_COLS, "SQLite columns exceed bounds");
    }
    int st;
    while ((st = sqlite3_step(stmt)) == SQLITE_ROW) {
        if (out) {
            require(out->rows < MAX_ROWS, "SQLite rows exceed bounds");
            for (size_t c = 0; c < out->columns; c++) {
                int tag = sqlite3_column_type(stmt, (int)c);
                out->cells[out->rows][c] =
                    (tag == SQLITE_NULL) ? cell_null() :
                    (tag == SQLITE_TEXT) ? cell_text((const char *)sqlite3_column_text(stmt, (int)c)) :
                                           cell_int(sqlite3_column_int64(stmt, (int)c));
            }
            out->rows++;
        }
    }
    if (st != SQLITE_DONE) fail(sqlite3_errmsg(db->db));
    require(sqlite3_finalize(stmt) == SQLITE_OK, "sqlite3_finalize");
#elif defined(DB_DUCKDB)
    duckdb_result res;
    if (duckdb_query(db->conn, sql, &res) != DuckDBSuccess) {
        const char *err = duckdb_result_error(&res);
        fprintf(stderr, "DuckDB failure: %s\n", err ? err : "(unknown)");
        duckdb_destroy_result(&res);
        exit(1);
    }
    fill_duck(&res, out);
    duckdb_destroy_result(&res);
#endif
}

static void open_db(Db *db, const char *path, int create) {
#if defined(DB_OPENDB)
    if (create) {
        odb_check_ok(odb_create(path, &db->db));
    } else {
        odb_check_ok(odb_open(path, &db->db));
    }
    exec_sql(db, "PRAGMA journal_mode=WAL", NULL);
#if DB_SYNC_MODE == 2
    exec_sql(db, "PRAGMA synchronous=NORMAL", NULL);
    exec_sql(db, "PRAGMA fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=OFF", NULL);
#elif DB_SYNC_MODE == 1
    exec_sql(db, "PRAGMA synchronous=FULL", NULL);
    exec_sql(db, "PRAGMA fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=OFF", NULL);
#else
    exec_sql(db, "PRAGMA synchronous=FULL", NULL);
    exec_sql(db, "PRAGMA fullfsync=ON", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=ON", NULL);
#endif
    exec_sql(db, "PRAGMA wal_autocheckpoint=0", NULL);
    exec_sql(db, "PRAGMA cache_size=-65536", NULL);
#elif defined(DB_SQLITE)
    int flags = SQLITE_OPEN_READWRITE | (create ? SQLITE_OPEN_CREATE : 0);
    if (sqlite3_open_v2(path, &db->db, flags, NULL) != SQLITE_OK) {
        fail(sqlite3_errmsg(db->db));
    }
    exec_sql(db, "PRAGMA journal_mode=WAL", NULL);
#if DB_SYNC_MODE == 2
    exec_sql(db, "PRAGMA synchronous=NORMAL", NULL);
    exec_sql(db, "PRAGMA fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=OFF", NULL);
#elif DB_SYNC_MODE == 1
    exec_sql(db, "PRAGMA synchronous=FULL", NULL);
    exec_sql(db, "PRAGMA fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=OFF", NULL);
#else
    exec_sql(db, "PRAGMA synchronous=FULL", NULL);
    exec_sql(db, "PRAGMA fullfsync=ON", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=ON", NULL);
#endif
    exec_sql(db, "PRAGMA wal_autocheckpoint=0", NULL);
    exec_sql(db, "PRAGMA cache_size=-65536", NULL);
#elif defined(DB_DUCKDB)
    (void)create;
    require(duckdb_register_static_extensions() == 0, "duckdb static extensions");
    duckdb_config cfg = NULL;
    require(duckdb_create_config(&cfg) == DuckDBSuccess, "duckdb_create_config");
    require(duckdb_set_config(cfg, "threads", "1") == DuckDBSuccess, "duckdb threads=1");
    require(duckdb_set_config(cfg, "memory_limit", "1GB") == DuckDBSuccess, "duckdb memory_limit=1GB");
    char *err = NULL;
    if (duckdb_open_ext(path, &db->db, cfg, &err) != DuckDBSuccess) {
        fprintf(stderr, "DuckDB open failure: %s\n", err ? err : "(unknown)");
        if (err) duckdb_free(err);
        duckdb_destroy_config(&cfg);
        exit(1);
    }
    duckdb_destroy_config(&cfg);
    require(duckdb_connect(db->db, &db->conn) == DuckDBSuccess, "duckdb_connect");
#endif
}

static void close_db(Db *db) {
#if defined(DB_OPENDB)
    odb_check_ok(odb_close(db->db));
    db->db = NULL;
#elif defined(DB_SQLITE)
    require(sqlite3_close(db->db) == SQLITE_OK, "sqlite3_close");
    db->db = NULL;
#elif defined(DB_DUCKDB)
    duckdb_disconnect(&db->conn);
    duckdb_close(&db->db);
#endif
}

static void checkpoint_db(Db *db) {
#if defined(DB_OPENDB)
    odb_check_ok(odb_checkpoint(db->db));
#elif defined(DB_SQLITE)
    exec_sql(db, "PRAGMA wal_checkpoint(TRUNCATE)", NULL);
#elif defined(DB_DUCKDB)
    exec_sql(db, "CHECKPOINT", NULL);
#endif
}

static void prep_stmt(Db *db, const char *sql, Stmt *stmt) {
#if defined(DB_OPENDB)
    odb_check_ok(odb_prepare(db->db, sql, &stmt->stmt));
#elif defined(DB_SQLITE)
    if (sqlite3_prepare_v2(db->db, sql, -1, &stmt->stmt, NULL) != SQLITE_OK) {
        fail(sqlite3_errmsg(db->db));
    }
#elif defined(DB_DUCKDB)
    if (duckdb_prepare(db->conn, sql, &stmt->stmt) != DuckDBSuccess) {
        fail(duckdb_prepare_error(stmt->stmt));
    }
#endif
}

static void free_stmt(Stmt *stmt) {
#if defined(DB_OPENDB)
    odb_check_ok(odb_statement_free(stmt->stmt));
#elif defined(DB_SQLITE)
    require(sqlite3_finalize(stmt->stmt) == SQLITE_OK, "sqlite3_finalize");
#elif defined(DB_DUCKDB)
    duckdb_destroy_prepare(&stmt->stmt);
#endif
}

static void exec_stmt(Db *db, Stmt *stmt, const Cell *params, size_t count, Rows *out) {
#if defined(DB_OPENDB)
    odb_value values[MAX_PARAMS];
    require(count <= MAX_PARAMS, "parameter count exceeds MAX_PARAMS");
    for (size_t i = 0; i < count; i++) {
        values[i] = (odb_value){
            .tag = params[i].tag == 2 ? ODB_TEXT : params[i].tag == 1 ? ODB_INTEGER : ODB_NULL,
            .integer = params[i].integer,
            .floating = 0.0,
            .data = (const uint8_t *)params[i].text,
            .len = params[i].tag == 2 ? strlen(params[i].text) : 0
        };
    }
    odb_result *res = NULL;
    odb_check_ok(odb_statement_execute(db->db, stmt->stmt, values, count, &res));
    fill_odb(res, out);
    odb_check_ok(odb_result_free(res));
#elif defined(DB_SQLITE)
    if (sqlite3_reset(stmt->stmt) != SQLITE_OK) fail(sqlite3_errmsg(db->db));
    require(sqlite3_clear_bindings(stmt->stmt) == SQLITE_OK, "sqlite3_clear_bindings");
    for (size_t i = 0; i < count; i++) {
        int rc = params[i].tag == 0 ? sqlite3_bind_null(stmt->stmt, (int)i + 1) :
                 params[i].tag == 1 ? sqlite3_bind_int64(stmt->stmt, (int)i + 1, params[i].integer) :
                                      sqlite3_bind_text(stmt->stmt, (int)i + 1, params[i].text, -1, SQLITE_TRANSIENT);
        require(rc == SQLITE_OK, "sqlite bind");
    }
    if (out) {
        out->rows = 0;
        out->columns = (size_t)sqlite3_column_count(stmt->stmt);
        require(out->columns <= MAX_COLS, "SQLite columns exceed bounds");
    }
    int st;
    while ((st = sqlite3_step(stmt->stmt)) == SQLITE_ROW) {
        if (out) {
            require(out->rows < MAX_ROWS, "SQLite rows exceed bounds");
            for (size_t c = 0; c < out->columns; c++) {
                int tag = sqlite3_column_type(stmt->stmt, (int)c);
                out->cells[out->rows][c] =
                    (tag == SQLITE_NULL) ? cell_null() :
                    (tag == SQLITE_TEXT) ? cell_text((const char *)sqlite3_column_text(stmt->stmt, (int)c)) :
                                           cell_int(sqlite3_column_int64(stmt->stmt, (int)c));
            }
            out->rows++;
        }
    }
    if (st != SQLITE_DONE) fail(sqlite3_errmsg(db->db));
#elif defined(DB_DUCKDB)
    (void)db;
    require(duckdb_clear_bindings(stmt->stmt) == DuckDBSuccess, "duckdb_clear_bindings");
    for (size_t i = 0; i < count; i++) {
        duckdb_state rc = params[i].tag == 0 ? duckdb_bind_null(stmt->stmt, i + 1) :
                          params[i].tag == 1 ? duckdb_bind_int64(stmt->stmt, i + 1, params[i].integer) :
                                               duckdb_bind_varchar(stmt->stmt, i + 1, params[i].text);
        require(rc == DuckDBSuccess, "duckdb bind");
    }
    duckdb_result res;
    if (duckdb_execute_prepared(stmt->stmt, &res) != DuckDBSuccess) {
        const char *err = duckdb_result_error(&res);
        fprintf(stderr, "DuckDB stmt failure: %s\n", err ? err : "(unknown)");
        duckdb_destroy_result(&res);
        exit(1);
    }
    fill_duck(&res, out);
    duckdb_destroy_result(&res);
#endif
}

static void exec_stmt_stream(Db *db, Stmt *stmt, const Cell *params, size_t count, Rows *out) {
#if defined(DB_OPENDB)
    odb_value values[MAX_PARAMS];
    require(count <= MAX_PARAMS, "parameter count exceeds MAX_PARAMS");
    for (size_t i = 0; i < count; i++) {
        values[i] = (odb_value){
            .tag = params[i].tag == 2 ? ODB_TEXT : params[i].tag == 1 ? ODB_INTEGER : ODB_NULL,
            .integer = params[i].integer,
            .floating = 0.0,
            .data = (const uint8_t *)params[i].text,
            .len = params[i].tag == 2 ? strlen(params[i].text) : 0
        };
    }
    out->rows = 0;
    out->columns = 0;
    odb_stream_options opts = {
        .batch_rows = 128,
        .memory_budget = 256 * 1024 * 1024,
        .max_buffered_rows = 100000,
        .cancellation = NULL,
        .callback = collect_odb_stream,
        .context = out
    };
    uint64_t delivered = 0;
    odb_check_ok(odb_statement_stream(db->db, stmt->stmt, values, count, &opts, &delivered));
    require(delivered == out->rows, "stream delivered count mismatch");
#else
    exec_stmt(db, stmt, params, count, out);
#endif
}

static const char *engine_version(void) {
#if defined(DB_OPENDB)
    return OPENDB_VERSION_STR;
#elif defined(DB_SQLITE)
    return sqlite3_libversion();
#elif defined(DB_DUCKDB)
    return duckdb_library_version();
#endif
}

static void make_event(int64_t i, Cell out[11]) {
    int64_t s = i / 2;
    int64_t v = (s % 5 == 0) ? (s % 50003LL) : (s % 600011LL);
    int64_t b = v % 10;
    int64_t site = (b < 3) ? 0 : (1 + (b - 3) % 4);
    int64_t u = (i % 10 < 8) ? ((i * 17) % 32) : (32 + (i * 97) % 20011);
    int64_t ts = BASE_TS_MS + ((s * 37) % (7 * 86400 - 60)) * 1000LL + (i % 2) * 7000LL;
    int64_t day = ts / DAY_MS;
    char url[96];
    snprintf(url, sizeof(url), "/products/%lld/detail?source=web", (long long)u);

    out[0] = cell_int(i);
    out[1] = cell_int(site);
    out[2] = cell_int(10000000000LL + v * 104729LL);
    out[3] = cell_int(20000000000LL + s * 7919LL);
    out[4] = cell_text(url);
    out[5] = cell_int(ts);
    out[6] = cell_int(day);
    out[7] = (v % 29 == 0) ? cell_null() : cell_text(COUNTRIES[v % 8]);
    out[8] = (s % 3 == 0) ? cell_null() : cell_text(REFERRERS[s % 4]);
    out[9] = cell_int((i * 17) % 60000);
    out[10] = cell_int(v % 3);
}

static void build_insert_sql(char *buf, size_t cap) {
    strcpy(buf, "INSERT INTO events VALUES ");
    for (int r = 0; r < INSERT_BATCH_ROWS; r++) {
        size_t cur = strlen(buf);
        snprintf(buf + cur, cap - cur, "%s(?,?,?,?,?,?,?,?,?,?,?)", r ? "," : "");
    }
}

static const char *ANALYTICAL_NAMES[] = {
    "global_uv",
    "window_stats",
    "daily_uv",
    "url_top",
    "referrer_uv",
    "country_uv"
};

static const char *ANALYTICAL_SQLS[] = {
    "SELECT COUNT(*),COUNT(DISTINCT visitor_id),COUNT(DISTINCT session_id),SUM(duration_ms) FROM events",
    "SELECT COUNT(*),COUNT(DISTINCT visitor_id),SUM(duration_ms) FROM events WHERE website=? AND event_ts>=? AND event_ts<?",
    "SELECT event_day,COUNT(*),COUNT(DISTINCT visitor_id),SUM(duration_ms) FROM events WHERE website=? GROUP BY event_day ORDER BY event_day ASC",
    "SELECT url,COUNT(*) AS pv,COUNT(DISTINCT visitor_id) AS uv FROM events WHERE website=? GROUP BY url ORDER BY pv DESC,uv DESC,url ASC LIMIT 20",
    "SELECT referrer,COUNT(*) AS pv,COUNT(DISTINCT visitor_id) AS uv,SUM(duration_ms) FROM events WHERE website=? GROUP BY referrer ORDER BY pv DESC,referrer ASC NULLS FIRST",
    "SELECT country,COUNT(*) AS pv,COUNT(DISTINCT visitor_id) AS uv,SUM(duration_ms) FROM events WHERE website=? GROUP BY country ORDER BY pv DESC,country ASC NULLS FIRST"
};

static const char *POINT_SQL =
    "SELECT id,website,visitor_id,session_id,url,event_ts,country,duration_ms FROM events WHERE id=?";

static void query_params(size_t qi, Cell args[3], size_t *argc_out) {
    if (qi == 0) {
        *argc_out = 0;
    } else if (qi == 1) {
        args[0] = cell_int(0);
        args[1] = cell_int(BASE_TS_MS + 5 * DAY_MS);
        args[2] = cell_int(BASE_TS_MS + 7 * DAY_MS);
        *argc_out = 3;
    } else {
        args[0] = cell_int(0);
        *argc_out = 1;
    }
}

static void mode_fixture(int64_t rows, int64_t offset) {
    Rows *one = calloc(1, sizeof(Rows));
    require(one != NULL, "alloc");
    one->rows = 1;
    one->columns = 11;
    for (int64_t i = offset; i < offset + rows; i++) {
        make_event(i, one->cells[0]);
        putchar('[');
        for (size_t c = 0; c < 11; c++) {
            if (c) putchar(',');
            const Cell *cell = &one->cells[0][c];
            if (cell->tag == 0) fputs("null", stdout);
            else if (cell->tag == 1) printf("%lld", (long long)cell->integer);
            else print_json_str(cell->text);
        }
        puts("]");
    }
    free(one);
}

static void mode_write(const char *path, int64_t rows) {
    require(rows >= 1000 && rows % INSERT_BATCH_ROWS == 0 && rows % TX_ROWS == 0, "rows must align with batch sizes");
    Db db = {0};
    open_db(&db, path, 1);
    exec_sql(&db,
        "CREATE TABLE events("
        "id BIGINT PRIMARY KEY NOT NULL,"
        "website INTEGER NOT NULL,"
        "visitor_id BIGINT NOT NULL,"
        "session_id BIGINT NOT NULL,"
        "url TEXT NOT NULL,"
        "event_ts BIGINT NOT NULL,"
        "event_day BIGINT NOT NULL,"
        "country TEXT,"
        "referrer TEXT,"
        "duration_ms BIGINT NOT NULL,"
        "device INTEGER NOT NULL)", NULL);
    char ins_sql[1024];
    build_insert_sql(ins_sql, sizeof(ins_sql));
    Stmt ins = {0};
    prep_stmt(&db, ins_sql, &ins);

    Cell params[INSERT_BATCH_ROWS * 11];
    double t0 = now_sec();
    for (int64_t tx = 0; tx < rows; tx += TX_ROWS) {
        exec_sql(&db, "BEGIN", NULL);
        for (int64_t b = 0; b < TX_ROWS; b += INSERT_BATCH_ROWS) {
            for (int r = 0; r < INSERT_BATCH_ROWS; r++) {
                make_event(tx + b + r, &params[r * 11]);
            }
            exec_stmt(&db, &ins, params, INSERT_BATCH_ROWS * 11, NULL);
        }
        exec_sql(&db, "COMMIT", NULL);
    }
    double insert_commit_s = now_sec() - t0;
    free_stmt(&ins);

    double t1 = now_sec();
    checkpoint_db(&db);
    double checkpoint_s = now_sec() - t1;

    double t2 = now_sec();
    close_db(&db);
    double close_s = now_sec() - t2;

    printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"write\",\"rows\":%lld,"
           "\"insert_commit_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,"
           "\"total_seconds\":%.9g,\"file_bytes\":%llu,\"wal_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",
           ENGINE, engine_version(), (long long)rows,
           insert_commit_s, checkpoint_s, close_s, insert_commit_s + checkpoint_s + close_s,
           (unsigned long long)file_size_or_zero(path),
           (unsigned long long)wal_size_bytes(path),
           (unsigned long long)peak_rss_bytes());
}

static void mode_compact(const char *path) {
#if !defined(DB_OPENDB)
    (void)path;
    fail("compact mode is OpenDB-only");
#else
    Db db = {0};
    open_db(&db, path, 0);
    double t0 = now_sec();
    exec_sql(&db, "CALL opendb_compact_analytics('events')", NULL);
    double compact_s = now_sec() - t0;

    double t1 = now_sec();
    checkpoint_db(&db);
    double checkpoint_s = now_sec() - t1;

    double t2 = now_sec();
    close_db(&db);
    double close_s = now_sec() - t2;

    printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"compact\","
           "\"compact_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,"
           "\"total_seconds\":%.9g,\"file_bytes\":%llu,\"wal_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",
           ENGINE, engine_version(),
           compact_s, checkpoint_s, close_s, compact_s + checkpoint_s + close_s,
           (unsigned long long)file_size_or_zero(path),
           (unsigned long long)wal_size_bytes(path),
           (unsigned long long)peak_rss_bytes());
#endif
}

static void mode_verify(const char *path, int64_t expected_rows, int dump_rows) {
    Db db = {0};
    open_db(&db, path, 0);
    Rows *actual = calloc(1, sizeof(Rows));
    require(actual != NULL, "alloc");
    exec_sql(&db, "SELECT COUNT(*) FROM events", actual);
    require(actual->rows == 1 && actual->columns == 1 && actual->cells[0][0].integer == expected_rows,
            "verify row count mismatch");

    printf("{\"engine\":\"%s\",\"mode\":\"verify\",\"rows\":%lld,\"queries\":[", ENGINE, (long long)expected_rows);
    /* First point_lookup at id=42 (if available) */
    {
        Stmt ps = {0};
        prep_stmt(&db, POINT_SQL, &ps);
        Cell pk = cell_int(expected_rows > 42 ? 42 : 0);
        exec_stmt(&db, &ps, &pk, 1, actual);
        free_stmt(&ps);
        uint64_t h = hash_rows(actual);
        printf("{\"name\":\"point_lookup\",\"fnv1a\":\"%016llx\",\"row_count\":%zu",
               (unsigned long long)h, actual->rows);
        if (dump_rows) {
            fputs(",\"rows\":", stdout);
            print_rows_json(actual);
        }
        putchar('}');
    }

    for (size_t q = 0; q < 6; q++) {
        Stmt st = {0};
        prep_stmt(&db, ANALYTICAL_SQLS[q], &st);
        Cell args[3];
        size_t argc = 0;
        query_params(q, args, &argc);
        exec_stmt_stream(&db, &st, args, argc, actual);
        free_stmt(&st);
        uint64_t h = hash_rows(actual);
        printf(",{\"name\":\"%s\",\"fnv1a\":\"%016llx\",\"row_count\":%zu",
               ANALYTICAL_NAMES[q], (unsigned long long)h, actual->rows);
        if (dump_rows) {
            fputs(",\"rows\":", stdout);
            print_rows_json(actual);
        }
        putchar('}');
    }
    puts("]}");
    free(actual);
    close_db(&db);
}

static void mode_read(const char *path, int64_t expected_rows, size_t repeats, size_t probes) {
    Db db = {0};
    open_db(&db, path, 0);
    Rows *actual = calloc(1, sizeof(Rows));
    require(actual != NULL, "alloc");

    Stmt stmts[6];
    for (size_t q = 0; q < 6; q++) {
        prep_stmt(&db, ANALYTICAL_SQLS[q], &stmts[q]);
    }
    Stmt pt_stmt = {0};
    prep_stmt(&db, POINT_SQL, &pt_stmt);

    double *cold_analytical = calloc(6, sizeof(double));
    double *warm_analytical[6];
    for (size_t q = 0; q < 6; q++) {
        warm_analytical[q] = calloc(repeats, sizeof(double));
        require(warm_analytical[q] != NULL, "alloc warm");
    }
    double *point_samples = calloc(probes, sizeof(double));
    require(cold_analytical && point_samples, "alloc samples");

    uint64_t analytical_hashes[6] = {0};

    /* Iteration 0: Cold analytical run immediately on fresh handle BEFORE COUNT(*) */
    for (size_t q = 0; q < 6; q++) {
        Cell args[3];
        size_t argc = 0;
        query_params(q, args, &argc);
        double t0 = now_sec();
        exec_stmt_stream(&db, &stmts[q], args, argc, actual);
        cold_analytical[q] = now_sec() - t0;
        analytical_hashes[q] = hash_rows(actual);
    }

    /* Warm analytical iterations */
    for (size_t r = 0; r < repeats; r++) {
        for (size_t q = 0; q < 6; q++) {
            Cell args[3];
            size_t argc = 0;
            query_params(q, args, &argc);
            double t0 = now_sec();
            exec_stmt_stream(&db, &stmts[q], args, argc, actual);
            warm_analytical[q][r] = now_sec() - t0;
            uint64_t h = hash_rows(actual);
            require(h == analytical_hashes[q], "analytical hash changed across repeat");
        }
    }

    /* Point lookups (PK index verification inside result check after timer) */
    for (size_t p = 0; p < probes; p++) {
        int64_t id = ((int64_t)p * 7919LL) % expected_rows;
        Cell key = cell_int(id);
        double t0 = now_sec();
        exec_stmt(&db, &pt_stmt, &key, 1, actual);
        point_samples[p] = now_sec() - t0;
        require(actual->rows == 1 && actual->columns == 8 && actual->cells[0][0].integer == id,
                "point lookup row verification failed");
        Cell expected_row[11];
        make_event(id, expected_row);
        require(actual->cells[0][2].integer == expected_row[2].integer &&
                actual->cells[0][7].integer == expected_row[9].integer,
                "point lookup payload verification failed");
    }

    exec_sql(&db, "SELECT COUNT(*) FROM events", actual);
    require(actual->rows == 1 && actual->cells[0][0].integer == expected_rows, "final COUNT(*) mismatch");

    for (size_t q = 0; q < 6; q++) free_stmt(&stmts[q]);
    free_stmt(&pt_stmt);
    close_db(&db);

    printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"read\",\"rows\":%lld,"
           "\"file_bytes\":%llu,\"wal_bytes\":%llu,\"peak_rss_bytes\":%llu,"
           "\"hashes\":{",
           ENGINE, engine_version(), (long long)expected_rows,
           (unsigned long long)file_size_or_zero(path),
           (unsigned long long)wal_size_bytes(path),
           (unsigned long long)peak_rss_bytes());
    for (size_t q = 0; q < 6; q++) {
        printf("%s\"%s\":\"%016llx\"", q ? "," : "", ANALYTICAL_NAMES[q], (unsigned long long)analytical_hashes[q]);
    }
    putchar('}');
    for (size_t q = 0; q < 6; q++) {
        printf(",\"cold_%s_seconds\":%.9g", ANALYTICAL_NAMES[q], cold_analytical[q]);
    }
    for (size_t q = 0; q < 6; q++) {
        char keybuf[64];
        snprintf(keybuf, sizeof(keybuf), "%s_seconds", ANALYTICAL_NAMES[q]);
        putchar(',');
        print_samples_json(keybuf, warm_analytical[q], repeats);
    }
    putchar(',');
    print_samples_json("point_seconds", point_samples, probes);
    puts("}");

    free(cold_analytical);
    for (size_t q = 0; q < 6; q++) free(warm_analytical[q]);
    free(point_samples);
    free(actual);
}

static void mode_point_cold(const char *path, int64_t expected_rows, size_t probes) {
    Db db = {0};
    open_db(&db, path, 0);
    Rows *actual = calloc(1, sizeof(Rows));
    double *samples = calloc(probes, sizeof(double));
    require(actual && samples, "alloc point_cold");

    Stmt pt_stmt = {0};
    prep_stmt(&db, POINT_SQL, &pt_stmt);

    for (size_t p = 0; p < probes; p++) {
        int64_t id = ((int64_t)p * 7919LL) % expected_rows;
        Cell key = cell_int(id);
        double t0 = now_sec();
        exec_stmt(&db, &pt_stmt, &key, 1, actual);
        samples[p] = now_sec() - t0;
        require(actual->rows == 1 && actual->columns == 8 && actual->cells[0][0].integer == id,
                "point_cold row verification failed");
        Cell expected_row[11];
        make_event(id, expected_row);
        require(actual->cells[0][2].integer == expected_row[2].integer &&
                actual->cells[0][7].integer == expected_row[9].integer,
                "point_cold payload verification failed");
    }

    exec_sql(&db, "SELECT COUNT(*) FROM events", actual);
    require(actual->rows == 1 && actual->cells[0][0].integer == expected_rows, "point_cold COUNT(*) mismatch");

    free_stmt(&pt_stmt);
    close_db(&db);

    printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"point_cold\",\"rows\":%lld,"
           "\"file_bytes\":%llu,\"peak_rss_bytes\":%llu,",
           ENGINE, engine_version(), (long long)expected_rows,
           (unsigned long long)file_size_or_zero(path),
           (unsigned long long)peak_rss_bytes());
    print_samples_json("point_cold_seconds", samples, probes);
    puts("}");

    free(samples);
    free(actual);
}

static void mode_mutate(const char *path, int64_t rows, size_t ops) {
    require(ops > 0 && ops <= 200, "ops in 1..200");
    Db db = {0};
    open_db(&db, path, 0);
    Rows *actual = calloc(1, sizeof(Rows));
    double *upd_s = calloc(ops, sizeof(double));
    double *del_s = calloc(ops, sizeof(double));
    require(actual && upd_s && del_s, "alloc mutate");

    Stmt upd = {0}, del = {0};
    prep_stmt(&db, "UPDATE events SET duration_ms=? WHERE id=?", &upd);
    prep_stmt(&db, "DELETE FROM events WHERE id=?", &del);

    for (size_t i = 0; i < ops; i++) {
        int64_t id = ((int64_t)i * 19937LL) % rows;
        Cell args[2] = {cell_int(50000 + (int64_t)i), cell_int(id)};
        double t0 = now_sec();
        exec_stmt(&db, &upd, args, 2, NULL);
        upd_s[i] = now_sec() - t0;
    }

    for (size_t i = 0; i < ops; i++) {
        int64_t id = ((int64_t)i * 29989LL + 7LL) % rows;
        Cell args[1] = {cell_int(id)};
        double t0 = now_sec();
        exec_stmt(&db, &del, args, 1, NULL);
        del_s[i] = now_sec() - t0;
    }

    free_stmt(&upd);
    free_stmt(&del);

    exec_sql(&db, "SELECT COUNT(*) FROM events", actual);
    require(actual->rows == 1 && actual->cells[0][0].integer == rows - (int64_t)ops, "mutate final COUNT(*) mismatch");

    double t1 = now_sec();
    checkpoint_db(&db);
    double checkpoint_s = now_sec() - t1;

    double t2 = now_sec();
    close_db(&db);
    double close_s = now_sec() - t2;

    printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"mutate\",\"initial_rows\":%lld,\"ops\":%zu,"
           "\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,"
           "\"file_bytes\":%llu,\"wal_bytes\":%llu,\"peak_rss_bytes\":%llu,",
           ENGINE, engine_version(), (long long)rows, ops,
           checkpoint_s, close_s,
           (unsigned long long)file_size_or_zero(path),
           (unsigned long long)wal_size_bytes(path),
           (unsigned long long)peak_rss_bytes());
    print_samples_json("update_seconds", upd_s, ops);
    putchar(',');
    print_samples_json("delete_seconds", del_s, ops);
    puts("}");

    free(actual);
    free(upd_s);
    free(del_s);
}

static void mode_mixed(const char *path, int64_t rows, size_t steps, int compact_every_5) {
    require(steps > 0 && steps <= 50, "steps in 1..50");
    Db db = {0};
    open_db(&db, path, 0);
    Rows *actual = calloc(1, sizeof(Rows));
    double *tx_s = calloc(steps, sizeof(double));
    double *q_win = calloc(steps, sizeof(double));
    double *q_url = calloc(steps, sizeof(double));
    double *q_country = calloc(steps, sizeof(double));
    double *compact_s = calloc(steps, sizeof(double));
    require(actual && tx_s && q_win && q_url && q_country && compact_s, "alloc mixed");

    char ins_sql[1024];
    build_insert_sql(ins_sql, sizeof(ins_sql));
    Stmt ins = {0}, upd = {0}, s_win = {0}, s_url = {0}, s_country = {0};
    prep_stmt(&db, ins_sql, &ins);
    prep_stmt(&db, "UPDATE events SET duration_ms=? WHERE id=?", &upd);
    prep_stmt(&db, ANALYTICAL_SQLS[1], &s_win);
    prep_stmt(&db, ANALYTICAL_SQLS[3], &s_url);
    prep_stmt(&db, ANALYTICAL_SQLS[5], &s_country);

    Cell params[INSERT_BATCH_ROWS * 11];
    uint64_t h_url = 0, h_country = 0;

    for (size_t step = 0; step < steps; step++) {
        int64_t base_id = rows + (int64_t)step * TX_ROWS;
        int64_t hot_id = (int64_t)(((step * 131ULL) % (size_t)(rows / 40)) * 40ULL + 2ULL);
        Cell upd_args[2] = {cell_int((int64_t)((step * 997 + 1234) % 60000)), cell_int(hot_id)};

        double t_tx = now_sec();
        exec_sql(&db, "BEGIN", NULL);
        for (int64_t b = 0; b < TX_ROWS; b += INSERT_BATCH_ROWS) {
            for (int r = 0; r < INSERT_BATCH_ROWS; r++) {
                make_event(base_id + b + r, &params[r * 11]);
            }
            exec_stmt(&db, &ins, params, INSERT_BATCH_ROWS * 11, NULL);
        }
        exec_stmt(&db, &upd, upd_args, 2, NULL);
        exec_sql(&db, "COMMIT", NULL);
        tx_s[step] = now_sec() - t_tx;

#if defined(DB_OPENDB)
        if (compact_every_5 && ((step + 1) % 5 == 0)) {
            double tc = now_sec();
            exec_sql(&db, "CALL opendb_compact_analytics('events')", NULL);
            compact_s[step] = now_sec() - tc;
        }
#else
        (void)compact_every_5;
#endif

        {
            Cell args[3];
            size_t argc = 0;
            query_params(1, args, &argc);
            double tq = now_sec();
            exec_stmt_stream(&db, &s_win, args, argc, actual);
            q_win[step] = now_sec() - tq;
        }
        {
            Cell args[3];
            size_t argc = 0;
            query_params(3, args, &argc);
            double tq = now_sec();
            exec_stmt_stream(&db, &s_url, args, argc, actual);
            q_url[step] = now_sec() - tq;
            h_url = hash_rows(actual);
        }
        {
            Cell args[3];
            size_t argc = 0;
            query_params(5, args, &argc);
            double tq = now_sec();
            exec_stmt_stream(&db, &s_country, args, argc, actual);
            q_country[step] = now_sec() - tq;
            h_country = hash_rows(actual);
        }
    }

    free_stmt(&ins);
    free_stmt(&upd);
    free_stmt(&s_win);
    free_stmt(&s_url);
    free_stmt(&s_country);

    exec_sql(&db, "SELECT COUNT(*) FROM events", actual);
    require(actual->rows == 1 && actual->cells[0][0].integer == rows + (int64_t)steps * TX_ROWS,
            "mixed final COUNT(*) mismatch");

    double t1 = now_sec();
    checkpoint_db(&db);
    double checkpoint_s = now_sec() - t1;

    double t2 = now_sec();
    close_db(&db);
    double close_s = now_sec() - t2;

    printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"mixed\",\"initial_rows\":%lld,\"steps\":%zu,"
           "\"final_rows\":%lld,\"url_top_fnv1a\":\"%016llx\",\"country_uv_fnv1a\":\"%016llx\","
           "\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,"
           "\"file_bytes\":%llu,\"wal_bytes\":%llu,\"peak_rss_bytes\":%llu,",
           ENGINE, engine_version(), (long long)rows, steps,
           (long long)(rows + (int64_t)steps * TX_ROWS),
           (unsigned long long)h_url, (unsigned long long)h_country,
           checkpoint_s, close_s,
           (unsigned long long)file_size_or_zero(path),
           (unsigned long long)wal_size_bytes(path),
           (unsigned long long)peak_rss_bytes());
    print_samples_json("tx_commit_seconds", tx_s, steps);
    putchar(',');
    print_samples_json("compact_seconds", compact_s, steps);
    putchar(',');
    print_samples_json("window_stats_seconds", q_win, steps);
    putchar(',');
    print_samples_json("url_top_seconds", q_url, steps);
    putchar(',');
    print_samples_json("country_uv_seconds", q_country, steps);
    puts("}");

    free(actual);
    free(tx_s);
    free(q_win);
    free(q_url);
    free(q_country);
    free(compact_s);
}

int main(int argc, char **argv) {
    require(argc == 7,
            "usage: native_readme_suite <fixture|write|compact|verify|read|mutate|mixed> <path> <rows> <repeats> <probes> <extra>");
    const char *mode = argv[1];
    const char *path = argv[2];
    int64_t rows = strtoll(argv[3], NULL, 10);
    size_t repeats = (size_t)strtoull(argv[4], NULL, 10);
    size_t probes = (size_t)strtoull(argv[5], NULL, 10);
    int64_t extra = strtoll(argv[6], NULL, 10);

    if (strcmp(mode, "fixture") == 0) {
        mode_fixture(rows, extra);
    } else if (strcmp(mode, "write") == 0) {
        mode_write(path, rows);
    } else if (strcmp(mode, "compact") == 0) {
        mode_compact(path);
    } else if (strcmp(mode, "verify") == 0) {
        mode_verify(path, rows, (int)extra);
    } else if (strcmp(mode, "read") == 0) {
        mode_read(path, rows, repeats, probes);
    } else if (strcmp(mode, "point_cold") == 0) {
        mode_point_cold(path, rows, probes);
    } else if (strcmp(mode, "mutate") == 0) {
        mode_mutate(path, rows, (size_t)extra);
    } else if (strcmp(mode, "mixed") == 0) {
        mode_mixed(path, rows, (size_t)repeats, (int)extra);
    } else {
        fail("unknown mode");
    }
    return 0;
}
