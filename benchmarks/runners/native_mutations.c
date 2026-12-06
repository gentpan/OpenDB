// Reuse the benchmark suite's native C API adapters and durability settings.
#define main web_analytics_entrypoint
#include "native_web_analytics.c"
#undef main

enum { INSERT_ROWS = 32, COMMIT_ROWS = 256, ID_COUNT = 64 };
static int fixture_rows;

static void seed(Db *db) {
    query(db, "CREATE TABLE events(id INTEGER PRIMARY KEY,site_id INTEGER NOT NULL,ts INTEGER NOT NULL,score INTEGER NOT NULL,body TEXT NOT NULL)", NULL);
    query(db, "CREATE INDEX site_time ON events(site_id,ts)", NULL);
    char sql[1024] = "INSERT INTO events VALUES ";
    Cell args[5 * INSERT_ROWS];
    char body[161];
    memset(body, 'x', sizeof(body) - 1);
    body[sizeof(body) - 1] = 0;
    for (int r = 0; r < INSERT_ROWS; r++) strcat(sql, r ? ",(?,?,?,?,?)" : "(?,?,?,?,?)");
    Stmt stmt;
    prepare(db, sql, &stmt);
    for (int base = 0; base < fixture_rows; base += INSERT_ROWS) {
        if (base % COMMIT_ROWS == 0) query(db, "BEGIN", NULL);
        for (int r = 0; r < INSERT_ROWS; r++) {
            int id = base + r;
            Cell *row = &args[5 * r];
            row[0] = integer(id);
            row[1] = integer(1 + id % 2);
            row[2] = integer(id / 2);
            row[3] = integer(0);
            row[4] = text_value(body);
        }
        execute(db, &stmt, args, 5 * INSERT_ROWS, NULL);
        if ((base + INSERT_ROWS) % COMMIT_ROWS == 0) query(db, "COMMIT", NULL);
    }
    destroy(&stmt);
    checkpoint(db);
}

static int64_t scalar(Db *db, const char *sql, Cell *args, size_t count) {
    Stmt stmt;
    Rows result = {0};
    prepare(db, sql, &stmt);
    execute(db, &stmt, args, count, &result);
    destroy(&stmt);
    require(result.rows == 1 && result.columns == 1 && result.cells[0][0].tag == 1, "scalar result");
    return result.cells[0][0].integer;
}

static void measure(Db *db, const char *scenario) {
    const int update = strcmp(scenario, "update_one") == 0;
    char predicate[512];
    Cell args[ID_COUNT];
    size_t count = 0;
    int expected;
    if (update || strcmp(scenario, "delete_one") == 0) {
        strcpy(predicate, "id=?");
        args[count++] = integer(fixture_rows - 991);
        expected = 1;
    } else if (strcmp(scenario, "delete_in64") == 0) {
        strcpy(predicate, "id IN (");
        for (int i = 0; i < ID_COUNT; i++) {
            strcat(predicate, i ? ",?" : "?");
            args[count++] = integer(1 + (fixture_rows / ID_COUNT - 3) * i);
        }
        strcat(predicate, ")");
        expected = ID_COUNT;
    } else {
        require(strcmp(scenario, "range37") == 0 || strcmp(scenario, "range800") == 0, "scenario");
        expected = strcmp(scenario, "range37") == 0 ? 37 : 800;
        strcpy(predicate, "site_id=? AND ts>=? AND ts<?");
        args[count++] = integer(1);
        args[count++] = integer(fixture_rows / 2 - 3384);
        args[count++] = integer(fixture_rows / 2 - 3384 + expected);
    }
    char sql[640];
    snprintf(sql, sizeof(sql), "%s WHERE %s", update ? "UPDATE events SET score=1" : "DELETE FROM events", predicate);
    Stmt stmt;
    prepare(db, sql, &stmt);
    double start = now();
    execute(db, &stmt, args, count, NULL);  // One autocommitted statement.
    double ms = (now() - start) * 1000;
    destroy(&stmt);

    snprintf(sql, sizeof(sql), "SELECT count(*) FROM events WHERE %s%s", predicate, update ? " AND score=1" : "");
    require(scalar(db, sql, args, count) == (update ? 1 : 0), "wrong targets after commit");
    require(scalar(db, "SELECT count(*) FROM events", NULL, 0) == fixture_rows - (update ? 0 : expected), "wrong final count");
    if (update) require(scalar(db, "SELECT sum(score) FROM events", NULL, 0) == 1, "unexpected updated row");
    printf("{\"scenario\":\"%s\",\"ms\":%.6f,\"matched\":%d}\n", scenario, ms, expected);
}

int main(int argc, char **argv) {
    require(argc == 4, "usage: engine seed|settings|snapshot|scenario path rows");
    long rows = strtol(argv[3], NULL, 10);
    require(rows >= 32768 && rows <= 1048576 && rows % COMMIT_ROWS == 0, "fixture size");
    fixture_rows = (int)rows;
    Db db = {0};
    const char *mode = argv[1], *path = argv[2];
    open_db(&db, path, strcmp(mode, "seed") == 0);
    if (strcmp(mode, "settings") == 0) {
#if defined(DB_SQLITE)
        Rows journal = {0};
        query(&db, "PRAGMA journal_mode", &journal);
        printf("{\"version\":\"%s\",\"journal\":\"%s\",\"synchronous\":%lld,\"fullfsync\":%lld,\"checkpoint_fullfsync\":%lld,\"autocheckpoint\":%lld,\"cache_size\":%lld}\n",
               version(), journal.cells[0][0].text, (long long)scalar(&db, "PRAGMA synchronous", NULL, 0),
               (long long)scalar(&db, "PRAGMA fullfsync", NULL, 0), (long long)scalar(&db, "PRAGMA checkpoint_fullfsync", NULL, 0),
               (long long)scalar(&db, "PRAGMA wal_autocheckpoint", NULL, 0), (long long)scalar(&db, "PRAGMA cache_size", NULL, 0));
#elif defined(DB_DUCKDB)
        Rows settings = {0};
        query(&db, "SELECT current_setting('fsync_mode'),current_setting('memory_limit'),current_setting('threads')", &settings);
        printf("{\"version\":\"%s\",\"fsync_mode\":\"%s\",\"memory_limit\":\"%s\",\"threads\":%lld}\n", version(),
               settings.cells[0][0].text, settings.cells[0][1].text, (long long)settings.cells[0][2].integer);
#else
        puts("{\"commit\":\"WAL sync_all\"}");
#endif
        close_db(&db);
        return 0;
    }
    if (strcmp(mode, "seed") == 0) {
        seed(&db);
        close_db(&db);
        printf("{\"file_bytes\":%llu}\n", (unsigned long long)file_size(path));
        return 0;
    }
#if defined(DB_OPENDB)
    if (strcmp(mode, "snapshot") == 0) {
        double start = now();
        odb_ok(odb_refresh_column_snapshot(db.db, "events"));
        checkpoint(&db);
        close_db(&db);
        printf("{\"build_checkpoint_close_ms\":%.6f,\"file_bytes\":%llu}\n", (now()-start)*1000, (unsigned long long)file_size(path));
        return 0;
    }
#endif
    measure(&db, mode);
    close_db(&db);
    return 0;
}
