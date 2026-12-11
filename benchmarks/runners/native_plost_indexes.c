/* Native C11 Plost-shaped 5-index 100k-row benchmark suite for OpenDB, SQLite, and DuckDB.
 * Measures Row+ByteBTree (all 5 secondary indexes active), HTAP Auto-Analytics, SQLite WAL, and DuckDB.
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

#if defined(DB_OPENDB)
#include "opendb.h"
typedef struct { odb_database *db; } Db;
typedef struct { odb_statement *stmt; } Stmt;
#if defined(OPENDB_TEXT_PK)
#define ENGINE "OpenDB-Row-ByteBTree"
#else
#define ENGINE "OpenDB-HTAP-ByteBTree"
#endif
#elif defined(DB_SQLITE)
#include "sqlite3.h"
typedef struct { sqlite3 *db; } Db;
typedef struct { sqlite3_stmt *stmt; } Stmt;
#define ENGINE "SQLite-Normal"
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
    MAX_ROWS = 64,
    MAX_COLS = 8,
    MAX_PARAMS = 32,
    TX_ROWS = 1000,
    BASE_TS = 1794000000LL,
    WINDOW_SECS = 2592000LL
};

typedef struct {
    int tag; /* 0 null, 1 int64, 2 text */
    int64_t integer;
    char text[96];
} Cell;

typedef struct {
    size_t rows;
    size_t columns;
    Cell cells[MAX_ROWS][MAX_COLS];
} Rows;

static const char *COUNTRIES[] = {"US", "CN", "DE", "GB", "JP", "SG", "FR", "CA"};
static const char *REFS[] = {"", "google", "github", "chatgpt", "direct"};
static const char *BROWSERS[] = {"Chrome", "Firefox", "Arc", "Edge"};
static const char *OSES[] = {"macOS", "Windows", "Linux", "iOS"};

static void fail(const char *msg) {
    fprintf(stderr, "%s failure: %s\n", ENGINE, msg ? msg : "(unknown)");
    exit(1);
}

static void require(int cond, const char *msg) {
    if (!cond) fail(msg);
}

static double now_sec(void) {
    struct timespec t;
    require(clock_gettime(CLOCK_MONOTONIC, &t) == 0, "clock_gettime");
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

static uint64_t peak_rss_bytes(void) {
    struct rusage r;
    require(getrusage(RUSAGE_SELF, &r) == 0, "getrusage");
    return (uint64_t)r.ru_maxrss;
}

static uint64_t file_size_or_zero(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

static uint64_t wal_size_bytes(const char *db_path) {
    char wal[4096];
#if defined(DB_DUCKDB)
    snprintf(wal, sizeof(wal), "%s.wal", db_path);
#else
    snprintf(wal, sizeof(wal), "%s-wal", db_path);
#endif
    return file_size_or_zero(wal);
}

static Cell cell_null(void) { Cell c = {.tag = 0, .integer = 0}; return c; }
static Cell cell_int(int64_t v) { Cell c = {.tag = 1, .integer = v}; return c; }
static Cell cell_text(const char *s) {
    Cell c = {.tag = 2, .integer = 0};
    size_t len = strlen(s);
    require(len < sizeof(c.text), "text exceeds 95 bytes");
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
    uint64_t rc = (uint64_t)r->rows, cc = (uint64_t)r->columns;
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

#if defined(DB_OPENDB)
static void odb_ok(int32_t st) {
    if (st != ODB_OK) {
        char msg[2048] = {0};
        odb_error_message(msg, sizeof(msg));
        fail(msg[0] ? msg : "OpenDB error");
    }
}
static void fill_odb(odb_result *res, Rows *out) {
    if (!out) return;
    uint64_t ch = 0;
    odb_ok(odb_result_shape(res, &out->rows, &out->columns, &ch));
    require(out->rows <= MAX_ROWS && out->columns <= MAX_COLS, "OpenDB bounds");
    if (out->rows == 0 || out->columns == 0) return;
    odb_value vals[MAX_ROWS * MAX_COLS];
    odb_ok(odb_result_values(res, 0, out->rows, vals, out->rows * out->columns));
    for (size_t r = 0; r < out->rows; r++) {
        for (size_t c = 0; c < out->columns; c++) {
            const odb_value *v = &vals[r * out->columns + c];
            if (v->tag == ODB_NULL) out->cells[r][c] = cell_null();
            else if (v->tag == ODB_INTEGER) out->cells[r][c] = cell_int(v->integer);
            else if (v->tag == ODB_TEXT) {
                Cell x = {.tag = 2, .integer = 0};
                require(v->len < sizeof(x.text), "OpenDB text bounds");
                memcpy(x.text, v->data, v->len);
                x.text[v->len] = '\0';
                out->cells[r][c] = x;
            } else fail("unsupported OpenDB tag");
        }
    }
}
#elif defined(DB_DUCKDB)
static void fill_duck(duckdb_result *res, Rows *out) {
    if (!out) return;
    out->rows = (size_t)duckdb_row_count(res);
    out->columns = (size_t)duckdb_column_count(res);
    require(out->rows <= MAX_ROWS && out->columns <= MAX_COLS, "DuckDB bounds");
    for (size_t r = 0; r < out->rows; r++) {
        for (size_t c = 0; c < out->columns; c++) {
            if (duckdb_value_is_null(res, c, r)) {
                out->cells[r][c] = cell_null();
            } else if (duckdb_column_type(res, c) == DUCKDB_TYPE_VARCHAR) {
                char *s = duckdb_value_varchar(res, c, r);
                out->cells[r][c] = cell_text(s);
                duckdb_free(s);
            } else {
                out->cells[r][c] = cell_int(duckdb_value_int64(res, c, r));
            }
        }
    }
}
#endif

static void exec_sql(Db *db, const char *sql, Rows *out) {
#if defined(DB_OPENDB)
    odb_result *res = NULL;
    odb_ok(odb_execute(db->db, sql, NULL, 0, &res));
    fill_odb(res, out);
    odb_ok(odb_result_free(res));
#elif defined(DB_SQLITE)
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db->db, sql, -1, &stmt, NULL) != SQLITE_OK) fail(sqlite3_errmsg(db->db));
    if (out) {
        out->rows = 0;
        out->columns = (size_t)sqlite3_column_count(stmt);
        require(out->columns <= MAX_COLS, "SQLite cols");
    }
    int st;
    while ((st = sqlite3_step(stmt)) == SQLITE_ROW) {
        if (out) {
            require(out->rows < MAX_ROWS, "SQLite rows");
            for (size_t c = 0; c < out->columns; c++) {
                int t = sqlite3_column_type(stmt, (int)c);
                out->cells[out->rows][c] =
                    t == SQLITE_NULL ? cell_null() :
                    t == SQLITE_TEXT ? cell_text((const char *)sqlite3_column_text(stmt, (int)c)) :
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
        fprintf(stderr, "DuckDB error: %s\n", err ? err : "(unknown)");
        duckdb_destroy_result(&res);
        exit(1);
    }
    fill_duck(&res, out);
    duckdb_destroy_result(&res);
#endif
}

static void open_db(Db *db, const char *path, int create) {
#if defined(DB_OPENDB)
    if (create) odb_ok(odb_create(path, &db->db));
    else odb_ok(odb_open(path, &db->db));
    exec_sql(db, "PRAGMA journal_mode=WAL", NULL);
    exec_sql(db, "PRAGMA synchronous=NORMAL", NULL);
    exec_sql(db, "PRAGMA fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA wal_autocheckpoint=0", NULL);
    exec_sql(db, "PRAGMA cache_size=-65536", NULL);
#elif defined(DB_SQLITE)
    int flags = SQLITE_OPEN_READWRITE | (create ? SQLITE_OPEN_CREATE : 0);
    if (sqlite3_open_v2(path, &db->db, flags, NULL) != SQLITE_OK) fail(sqlite3_errmsg(db->db));
    exec_sql(db, "PRAGMA journal_mode=WAL", NULL);
    exec_sql(db, "PRAGMA synchronous=NORMAL", NULL);
    exec_sql(db, "PRAGMA fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA checkpoint_fullfsync=OFF", NULL);
    exec_sql(db, "PRAGMA wal_autocheckpoint=0", NULL);
    exec_sql(db, "PRAGMA cache_size=-65536", NULL);
#elif defined(DB_DUCKDB)
    (void)create;
    require(duckdb_register_static_extensions() == 0, "duckdb static extensions");
    duckdb_config cfg = NULL;
    require(duckdb_create_config(&cfg) == DuckDBSuccess, "duckdb_create_config");
    require(duckdb_set_config(cfg, "threads", "1") == DuckDBSuccess, "threads=1");
    require(duckdb_set_config(cfg, "memory_limit", "1GB") == DuckDBSuccess, "memory_limit=1GB");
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
    odb_ok(odb_close(db->db));
#elif defined(DB_SQLITE)
    require(sqlite3_close(db->db) == SQLITE_OK, "sqlite3_close");
#elif defined(DB_DUCKDB)
    duckdb_disconnect(&db->conn);
    duckdb_close(&db->db);
#endif
}

static void checkpoint_db(Db *db) {
#if defined(DB_OPENDB)
    odb_ok(odb_checkpoint(db->db));
#elif defined(DB_SQLITE)
    exec_sql(db, "PRAGMA wal_checkpoint(TRUNCATE)", NULL);
#elif defined(DB_DUCKDB)
    exec_sql(db, "CHECKPOINT", NULL);
#endif
}

static void prep_stmt(Db *db, const char *sql, Stmt *stmt) {
#if defined(DB_OPENDB)
    odb_ok(odb_prepare(db->db, sql, &stmt->stmt));
#elif defined(DB_SQLITE)
    if (sqlite3_prepare_v2(db->db, sql, -1, &stmt->stmt, NULL) != SQLITE_OK) fail(sqlite3_errmsg(db->db));
#elif defined(DB_DUCKDB)
    if (duckdb_prepare(db->conn, sql, &stmt->stmt) != DuckDBSuccess) fail(duckdb_prepare_error(stmt->stmt));
#endif
}

static void free_stmt(Stmt *stmt) {
#if defined(DB_OPENDB)
    odb_ok(odb_statement_free(stmt->stmt));
#elif defined(DB_SQLITE)
    require(sqlite3_finalize(stmt->stmt) == SQLITE_OK, "sqlite3_finalize");
#elif defined(DB_DUCKDB)
    duckdb_destroy_prepare(&stmt->stmt);
#endif
}

static void exec_stmt(Db *db, Stmt *stmt, const Cell *params, size_t count, Rows *out) {
#if defined(DB_OPENDB)
    odb_value values[MAX_PARAMS];
    require(count <= MAX_PARAMS, "MAX_PARAMS");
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
    odb_ok(odb_statement_execute(db->db, stmt->stmt, values, count, &res));
    fill_odb(res, out);
    odb_ok(odb_result_free(res));
#elif defined(DB_SQLITE)
    if (sqlite3_reset(stmt->stmt) != SQLITE_OK) fail(sqlite3_errmsg(db->db));
    require(sqlite3_clear_bindings(stmt->stmt) == SQLITE_OK, "clear_bindings");
    for (size_t i = 0; i < count; i++) {
        int rc = params[i].tag == 0 ? sqlite3_bind_null(stmt->stmt, (int)i + 1) :
                 params[i].tag == 1 ? sqlite3_bind_int64(stmt->stmt, (int)i + 1, params[i].integer) :
                                      sqlite3_bind_text(stmt->stmt, (int)i + 1, params[i].text, -1, SQLITE_TRANSIENT);
        require(rc == SQLITE_OK, "sqlite bind");
    }
    if (out) {
        out->rows = 0;
        out->columns = (size_t)sqlite3_column_count(stmt->stmt);
        require(out->columns <= MAX_COLS, "SQLite cols");
    }
    int st;
    while ((st = sqlite3_step(stmt->stmt)) == SQLITE_ROW) {
        if (out) {
            require(out->rows < MAX_ROWS, "SQLite rows");
            for (size_t c = 0; c < out->columns; c++) {
                int t = sqlite3_column_type(stmt->stmt, (int)c);
                out->cells[out->rows][c] =
                    t == SQLITE_NULL ? cell_null() :
                    t == SQLITE_TEXT ? cell_text((const char *)sqlite3_column_text(stmt->stmt, (int)c)) :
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
        duckdb_state s = params[i].tag == 0 ? duckdb_bind_null(stmt->stmt, (idx_t)i + 1) :
                         params[i].tag == 1 ? duckdb_bind_int64(stmt->stmt, (idx_t)i + 1, params[i].integer) :
                                              duckdb_bind_varchar(stmt->stmt, (idx_t)i + 1, params[i].text);
        require(s == DuckDBSuccess, "duckdb bind");
    }
    duckdb_result res;
    if (duckdb_execute_prepared(stmt->stmt, &res) != DuckDBSuccess) {
        const char *err = duckdb_result_error(&res);
        fprintf(stderr, "DuckDB exec error: %s\n", err ? err : "(unknown)");
        duckdb_destroy_result(&res);
        exit(1);
    }
    fill_duck(&res, out);
    duckdb_destroy_result(&res);
#endif
}

static void create_plost_schema(Db *db, int indexes_after) {
#if defined(OPENDB_TEXT_PK)
    const char *pk_def = "id TEXT PRIMARY KEY";
#else
    const char *pk_def = "id BIGINT PRIMARY KEY";
#endif
    char ddl[4096];
    snprintf(ddl, sizeof(ddl),
        "CREATE TABLE events_v2 ("
        "%s, site_id INTEGER NOT NULL, timestamp BIGINT NOT NULL, name TEXT NOT NULL,"
        "hostname TEXT NOT NULL, pathname TEXT NOT NULL, referrer_source TEXT NOT NULL,"
        "referrer TEXT NOT NULL, user_id TEXT NOT NULL, session_id TEXT NOT NULL,"
        "country_code TEXT NOT NULL, browser TEXT NOT NULL, os TEXT NOT NULL,"
        "device TEXT NOT NULL, language TEXT NOT NULL, screen TEXT NOT NULL,"
        "title TEXT NOT NULL, utm_source TEXT NOT NULL, utm_medium TEXT NOT NULL,"
        "utm_campaign TEXT NOT NULL, props TEXT NOT NULL, source_id TEXT NOT NULL,"
        "session_visitor_id TEXT NOT NULL, via TEXT NOT NULL, region TEXT NOT NULL,"
        "city TEXT NOT NULL, city_zh TEXT NOT NULL)", pk_def);
    exec_sql(db, ddl, NULL);

    if (indexes_after) return;
    exec_sql(db, "CREATE INDEX events_site_time ON events_v2(site_id, timestamp)", NULL);
#if defined(DB_DUCKDB)
    exec_sql(db, "CREATE INDEX events_visitor_time ON events_v2(site_id, user_id, timestamp)", NULL);
    exec_sql(db, "CREATE INDEX events_session ON events_v2(site_id, session_id, timestamp)", NULL);
    exec_sql(db, "CREATE INDEX events_hash_time ON events_v2(site_id, session_visitor_id, timestamp)", NULL);
    exec_sql(db, "CREATE INDEX events_source ON events_v2(site_id, source_id)", NULL);
#else
    exec_sql(db, "CREATE INDEX events_visitor_time ON events_v2(site_id, user_id, timestamp DESC)", NULL);
    exec_sql(db, "CREATE INDEX events_session ON events_v2(site_id, session_id, timestamp)", NULL);
    exec_sql(db, "CREATE INDEX events_hash_time ON events_v2(site_id, session_visitor_id, timestamp DESC) WHERE session_visitor_id <> ''", NULL);
    exec_sql(db, "CREATE UNIQUE INDEX events_source ON events_v2(site_id, source_id) WHERE source_id <> ''", NULL);
#endif
}

static void gen_visitor(int64_t v, char *buf, size_t n) {
    snprintf(buf, n, "v%012llx%012llx%013lld",
             (unsigned long long)(v * 2654435761ULL),
             (unsigned long long)(v * 104729ULL + 17ULL),
             (long long)v);
}

static void gen_session(int64_t s, char *buf, size_t n) {
    snprintf(buf, n, "s%012llx%019lld",
             (unsigned long long)(s * 2246822519ULL + 3ULL),
             (long long)s);
}

static void gen_svid(int64_t s, int64_t site, char *buf, size_t n) {
    if (s % 2 == 0) {
        snprintf(buf, n, "sv%lld_%012llx%020lld",
                 (long long)site,
                 (unsigned long long)(s * 3266489917ULL),
                 (long long)s);
    } else {
        buf[0] = '\0';
    }
}

static void gen_source(int64_t i, char *buf, size_t n) {
    if (i % 5 == 0) {
        snprintf(buf, n, "src_%028lld", (long long)i);
    } else {
        buf[0] = '\0';
    }
}

static int run_write(const char *path, int64_t nrows) {
    Db db;
    double t0 = now_sec();
    open_db(&db, path, 1);
    create_plost_schema(&db, 0);

    Stmt ins;
    prep_stmt(&db,
        "INSERT INTO events_v2 VALUES("
        "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", &ins);

    for (int64_t start = 0; start < nrows; start += TX_ROWS) {
        exec_sql(&db, "BEGIN", NULL);
        int64_t end = start + TX_ROWS < nrows ? start + TX_ROWS : nrows;
        for (int64_t i = start; i < end; i++) {
            int64_t site = (i % 5) + 1;
            int64_t ts = BASE_TS + ((i * 29LL) % WINDOW_SECS);
            int64_t v = (i * 7919LL) % 30000LL;
            int64_t s = (i * 104729LL) % 40000LL;
            char id_s[32], host[32], ppath[32], ref_u[48], uid[64], sid[64], svid[64], src[64];
#if defined(OPENDB_TEXT_PK)
            snprintf(id_s, sizeof(id_s), "%08lld", (long long)(i + 1));
            Cell c_id = cell_text(id_s);
#else
            (void)id_s;
            Cell c_id = cell_int(i + 1);
#endif
            snprintf(host, sizeof(host), "site-%lld.example", (long long)site);
            snprintf(ppath, sizeof(ppath), "/docs/page-%lld", (long long)(i % 64));
            const char *rsrc = REFS[i % 5];
            if (rsrc[0]) snprintf(ref_u, sizeof(ref_u), "https://%s.example/q", rsrc);
            else ref_u[0] = '\0';
            gen_visitor(v, uid, sizeof(uid));
            gen_session(s, sid, sizeof(sid));
            gen_svid(s, site, svid, sizeof(svid));
            gen_source(i, src, sizeof(src));

            Cell p[27] = {
                c_id,
                cell_int(site),
                cell_int(ts),
                cell_text(i % 10 == 0 ? "signup" : "pageview"),
                cell_text(host),
                cell_text(ppath),
                cell_text(rsrc),
                cell_text(ref_u),
                cell_text(uid),
                cell_text(sid),
                cell_text(COUNTRIES[v % 8]),
                cell_text(BROWSERS[i % 4]),
                cell_text(OSES[v % 4]),
                cell_text(i % 3 == 0 ? "mobile" : "desktop"),
                cell_text("en-US"),
                cell_text("1440x900"),
                cell_text("Plost Docs"),
                cell_text(i % 4 == 0 ? "spring" : ""),
                cell_text(i % 4 == 0 ? "cpc" : ""),
                cell_text(i % 4 == 0 ? "launch" : ""),
                cell_text("{}"),
                cell_text(src),
                cell_text(svid),
                cell_text(""),
                cell_text("CA"),
                cell_text("San Jose"),
                cell_text("San Jose")
            };
            exec_stmt(&db, &ins, p, 27, NULL);
        }
        exec_sql(&db, "COMMIT", NULL);
    }
    free_stmt(&ins);
    checkpoint_db(&db);
    close_db(&db);
    double dt = now_sec() - t0;

    uint64_t db_bytes = file_size_or_zero(path);
    uint64_t wal_bytes = wal_size_bytes(path);
    printf("{\"engine\":\"%s\",\"mode\":\"write\",\"rows\":%lld,\"seconds\":%.9g,"
           "\"rows_per_sec\":%.3f,\"db_bytes\":%llu,\"wal_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",
           ENGINE, (long long)nrows, dt, (double)nrows / dt,
           (unsigned long long)db_bytes, (unsigned long long)wal_bytes,
           (unsigned long long)peak_rss_bytes());
    return 0;
}

static int run_read(const char *path, int64_t nrows, int probes) {
    (void)nrows;
    Db db;
    open_db(&db, path, 0);

    Stmt st_vis, st_ses, st_hash, st_src, st_win, st_top;
    prep_stmt(&db, "SELECT COUNT(*), MIN(timestamp), MAX(timestamp) FROM events_v2 WHERE site_id = ? AND user_id = ?", &st_vis);
    prep_stmt(&db, "SELECT COUNT(*), MIN(timestamp), MAX(timestamp) FROM events_v2 WHERE site_id = ? AND session_id = ?", &st_ses);
    prep_stmt(&db, "SELECT COUNT(*), MIN(timestamp), MAX(timestamp) FROM events_v2 WHERE site_id = ? AND session_visitor_id = ?", &st_hash);
    prep_stmt(&db, "SELECT timestamp, pathname FROM events_v2 WHERE site_id = ? AND source_id = ?", &st_src);
    prep_stmt(&db, "SELECT COUNT(*), COUNT(DISTINCT user_id), COUNT(DISTINCT session_id) FROM events_v2 WHERE site_id = ? AND timestamp >= ? AND timestamp < ?", &st_win);
    prep_stmt(&db, "SELECT pathname, COUNT(*) AS pv, COUNT(DISTINCT user_id) AS uv FROM events_v2 WHERE site_id = 1 GROUP BY pathname ORDER BY pv DESC, pathname ASC LIMIT 15", &st_top);

    uint64_t h_vis = 14695981039346656037ULL, h_ses = 14695981039346656037ULL;
    uint64_t h_hash = 14695981039346656037ULL, h_src = 14695981039346656037ULL;
    Rows r;

    double t_vis0 = now_sec();
    for (int k = 0; k < probes; k++) {
        int64_t idx = (int64_t)k * 997LL;
        int64_t site = (idx % 5) + 1;
        int64_t v = (idx * 7919LL) % 30000LL;
        char uid[64];
        gen_visitor(v, uid, sizeof(uid));
        Cell p[2] = {cell_int(site), cell_text(uid)};
        exec_stmt(&db, &st_vis, p, 2, &r);
        uint64_t hr = hash_rows(&r);
        fnv1a_bytes(&h_vis, &hr, sizeof(hr));
    }
    double t_vis = now_sec() - t_vis0;

    double t_ses0 = now_sec();
    for (int k = 0; k < probes; k++) {
        int64_t idx = (int64_t)k * 991LL;
        int64_t site = (idx % 5) + 1;
        int64_t s = (idx * 104729LL) % 40000LL;
        char sid[64];
        gen_session(s, sid, sizeof(sid));
        Cell p[2] = {cell_int(site), cell_text(sid)};
        exec_stmt(&db, &st_ses, p, 2, &r);
        uint64_t hr = hash_rows(&r);
        fnv1a_bytes(&h_ses, &hr, sizeof(hr));
    }
    double t_ses = now_sec() - t_ses0;

    double t_hash0 = now_sec();
    for (int k = 0; k < probes; k++) {
        int64_t idx = (int64_t)k * 1000LL; /* even so s%2==0 -> non-empty session_visitor_id */
        int64_t site = (idx % 5) + 1;
        int64_t s = (idx * 104729LL) % 40000LL;
        char svid[64];
        gen_svid(s, site, svid, sizeof(svid));
        Cell p[2] = {cell_int(site), cell_text(svid)};
        exec_stmt(&db, &st_hash, p, 2, &r);
        uint64_t hr = hash_rows(&r);
        fnv1a_bytes(&h_hash, &hr, sizeof(hr));
    }
    double t_hash = now_sec() - t_hash0;

    double t_src0 = now_sec();
    for (int k = 0; k < probes; k++) {
        int64_t idx = (int64_t)k * 500LL; /* multiple of 5 -> non-empty unique source_id */
        int64_t site = (idx % 5) + 1;
        char src[64];
        gen_source(idx, src, sizeof(src));
        Cell p[2] = {cell_int(site), cell_text(src)};
        exec_stmt(&db, &st_src, p, 2, &r);
        uint64_t hr = hash_rows(&r);
        fnv1a_bytes(&h_src, &hr, sizeof(hr));
    }
    double t_src = now_sec() - t_src0;

    double t_win0 = now_sec();
    Cell wp[3] = {cell_int(1), cell_int(BASE_TS + 200000LL), cell_int(BASE_TS + 900000LL)};
    exec_stmt(&db, &st_win, wp, 3, &r);
    double t_win = now_sec() - t_win0;
    uint64_t h_win = hash_rows(&r);

    double t_top0 = now_sec();
    exec_stmt(&db, &st_top, NULL, 0, &r);
    double t_top = now_sec() - t_top0;
    uint64_t h_top = hash_rows(&r);

    free_stmt(&st_vis);
    free_stmt(&st_ses);
    free_stmt(&st_hash);
    free_stmt(&st_src);
    free_stmt(&st_win);
    free_stmt(&st_top);
    close_db(&db);

    printf("{\"engine\":\"%s\",\"mode\":\"read\",\"probes\":%d,"
           "\"visitor_sec\":%.9g,\"session_sec\":%.9g,\"hash_sec\":%.9g,\"source_sec\":%.9g,"
           "\"window_sec\":%.9g,\"top_sec\":%.9g,"
           "\"hashes\":{\"visitor\":\"%016llx\",\"session\":\"%016llx\",\"hash\":\"%016llx\","
           "\"source\":\"%016llx\",\"window\":\"%016llx\",\"top\":\"%016llx\"},"
           "\"peak_rss_bytes\":%llu}\n",
           ENGINE, probes, t_vis, t_ses, t_hash, t_src, t_win, t_top,
           (unsigned long long)h_vis, (unsigned long long)h_ses, (unsigned long long)h_hash,
           (unsigned long long)h_src, (unsigned long long)h_win, (unsigned long long)h_top,
           (unsigned long long)peak_rss_bytes());
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s <write|read> <db_path> <rows> [probes]\n", argv[0]);
        return 2;
    }
    const char *mode = argv[1];
    const char *path = argv[2];
    int64_t nrows = strtoll(argv[3], NULL, 10);
    int probes = argc > 4 ? atoi(argv[4]) : 100;
    if (strcmp(mode, "write") == 0) return run_write(path, nrows);
    if (strcmp(mode, "read") == 0) return run_read(path, nrows, probes);
    fprintf(stderr, "unknown mode: %s\n", mode);
    return 2;
}
