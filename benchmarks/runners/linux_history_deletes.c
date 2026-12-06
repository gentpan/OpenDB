// Committed history deletion benchmark. Uses the suite's native SQL adapters.
#define main web_benchmark_main
#include "native_web_analytics.c"
#undef main
#include <errno.h>
#include <unistd.h>

enum { WIDTH = 9, PER_STMT = 16, TX_ROWS = 256, CHECK_EVERY = 16384, TRIALS = 4 };
static const int64_t epoch_ms = INT64_C(1700000000000);
static char documents[64][3200];
typedef struct { const char *text; int64_t n; } Arg;

static void make_documents(void) {
    for (int i = 0; i < 64; i++) {
        char *p = documents[i];
        p += sprintf(p, "{\"campaign\":\"campaign-%d\",\"resources\":[", i);
        for (int j = 0; j < 32; j++)
            p += sprintf(p, "%s{\"path\":\"/assets/%02d-%02d.js\",\"transfer_bytes\":%d,\"duration_ms\":%d}",
                         j ? "," : "", i, j, 16000 + i * 331 + j * 97, 11 + (i + j) % 80);
        strcpy(p, "]}");
    }
}

static uint64_t run_prepared(Db *db, Stmt *stmt, Arg *args, int count) {
#if defined(DB_OPENDB)
    odb_value values[WIDTH * PER_STMT];
    require(count <= WIDTH * PER_STMT, "binding count");
    for (int i = 0; i < count; i++) {
        const char *text = args[i].text;
        values[i] = (odb_value){.tag=text ? ODB_TEXT : ODB_INTEGER, .data=(const uint8_t *)text,
                                .len=text ? strlen(text) : 0, .integer=args[i].n};
    }
    odb_result *result = NULL;
    size_t rows, columns;
    uint64_t changed;
    odb_ok(odb_statement_execute(db->db, stmt->stmt, values, count, &result));
    odb_ok(odb_result_shape(result, &rows, &columns, &changed));
    odb_ok(odb_result_free(result));
    return changed;
#elif defined(DB_SQLITE)
    if (sqlite3_reset(stmt->stmt) != SQLITE_OK) fail(sqlite3_errmsg(db->db));
    for (int i = 0; i < count; i++) {
        int status = args[i].text ? sqlite3_bind_text(stmt->stmt, i+1, args[i].text, -1, SQLITE_TRANSIENT)
                                  : sqlite3_bind_int64(stmt->stmt, i+1, args[i].n);
        if (status != SQLITE_OK) fail(sqlite3_errmsg(db->db));
    }
    if (sqlite3_step(stmt->stmt) != SQLITE_DONE) fail(sqlite3_errmsg(db->db));
    return (uint64_t)sqlite3_changes64(db->db);
#else
    require(duckdb_clear_bindings(stmt->stmt) == DuckDBSuccess, "clear bindings");
    for (int i = 0; i < count; i++) {
        duckdb_state status = args[i].text ? duckdb_bind_varchar(stmt->stmt, i+1, args[i].text)
                                          : duckdb_bind_int64(stmt->stmt, i+1, args[i].n);
        require(status == DuckDBSuccess, "bind argument");
    }
    duckdb_result result;
    if (duckdb_execute_prepared(stmt->stmt, &result) != DuckDBSuccess) fail(duckdb_result_error(&result));
    uint64_t changed = duckdb_rows_changed(&result);
    duckdb_destroy_result(&result);
    return changed;
#endif
}

static void create_events(Db *db) {
    query(db, "CREATE TABLE events_v2(id BIGINT PRIMARY KEY,site_id BIGINT NOT NULL,timestamp BIGINT NOT NULL,name TEXT NOT NULL,hostname TEXT NOT NULL,pathname TEXT NOT NULL,user_id TEXT NOT NULL,session_id TEXT NOT NULL,props TEXT NOT NULL)", NULL);
    query(db, "CREATE INDEX events_site_time ON events_v2(site_id,timestamp)", NULL);
    query(db, "CREATE INDEX events_visitor_time ON events_v2(site_id,user_id,timestamp DESC)", NULL);
    query(db, "CREATE INDEX events_session ON events_v2(site_id,session_id,timestamp)", NULL);
}

static int64_t scalar(Db *db, const char *sql) {
    Rows rows = {0};
    query(db, sql, &rows);
    require(rows.rows == 1 && rows.columns == 1 && rows.cells[0][0].tag == 1, "scalar result");
    return rows.cells[0][0].integer;
}

static void seed(const char *path, int64_t limit, int by_size, int columns, int resume) {
    Db db = {0};
    open_db(&db, path, !resume);
    if (!resume) create_events(&db);
    int64_t n = resume ? scalar(&db, "SELECT count(*) FROM events_v2") : 0;
    char sql[1024] = "INSERT INTO events_v2 VALUES ";
    for (int r=0; r<PER_STMT; r++) strcat(sql, r ? ",(?,?,?,?,?,?,?,?,?)" : "(?,?,?,?,?,?,?,?,?)");
    Stmt stmt;
    prepare(&db, sql, &stmt);
    make_documents();
    Arg args[WIDTH * PER_STMT];
    char visitors[PER_STMT][32], sessions[PER_STMT][32], paths[PER_STMT][64];
    double start = now(), refresh_s = 0;
    int refreshes = 0;
    for (;;) {
        if (n % TX_ROWS == 0) query(&db, "BEGIN", NULL);
        for (int r=0; r<PER_STMT; r++) {
            int64_t id = n+r;
            int site = id%20 == 0 ? 2 : 1;
            snprintf(visitors[r], sizeof(visitors[r]), "visitor-%08lld", (long long)((id/32)%4096));
            snprintf(sessions[r], sizeof(sessions[r]), "session-%08lld", (long long)((id/8)%16384));
            snprintf(paths[r], sizeof(paths[r]), "/site/%d/article/%lld", site, (long long)(id%2048));
            Arg row[WIDTH] = {{NULL,id},{NULL,site},{NULL,epoch_ms+id*1000},
                              {"pageview",0},{site==1?"major.example":"cleanup.example",0},
                              {paths[r],0},{visitors[r],0},{sessions[r],0},{documents[id%64],0}};
            memcpy(args+r*WIDTH, row, sizeof(row));
        }
        require(run_prepared(&db, &stmt, args, WIDTH*PER_STMT) == PER_STMT, "insert count");
        n += PER_STMT;
        if (n%TX_ROWS != 0) continue;
        query(&db, "COMMIT", NULL);
        if (n%CHECK_EVERY && (by_size || n<limit)) continue;
        checkpoint(&db);
#if defined(DB_OPENDB)
        if (columns && (n % 98304 == 0 || (!by_size && n >= limit))) {
            double t = now();
            odb_ok(odb_refresh_column_snapshot(db.db, "events_v2"));
            checkpoint(&db);
            refresh_s += now()-t;
            refreshes++;
        }
#else
        require(!columns, "column fixture only for OpenDB");
#endif
        uint64_t bytes = file_size(path);
        if (n%131072 == 0 || n==CHECK_EVERY) {
            printf("{\"phase\":\"populate\",\"rows\":%lld,\"bytes\":%llu,\"elapsed_s\":%.3f}\n",
                   (long long)n, (unsigned long long)bytes, now()-start);
            fflush(stdout);
        }
        if (by_size ? bytes >= (uint64_t)limit : n >= limit) break;
    }
    destroy(&stmt);
    close_db(&db);
    struct stat st;
    require(stat(path,&st)==0, "stat fixture");
    printf("{\"phase\":\"ready\",\"rows\":%lld,\"bytes\":%llu,\"allocated_bytes\":%llu,\"props_bytes\":%zu,\"elapsed_s\":%.3f,\"refresh_count\":%d,\"refresh_checkpoint_s\":%.3f}\n",
           (long long)n,(unsigned long long)st.st_size,(unsigned long long)st.st_blocks*512,
           strlen(documents[0]),now()-start,refreshes,refresh_s);
}

// Four rounds remove 3,608 rows, within the 4,096-row column overlay.
static const char *cases[] = {"pk1","in64","site37","site800"};
static const int affected[] = {1,64,37,800};

static int target_ids(int which, int trial, int64_t rows, int64_t *ids) {
    int count=affected[which];
    if (which==0) ids[0]=(rows-4000)/20*20+10+trial;
    else if (which==1) {
        for (int i=0; i<count; i++) ids[i]=((rows/64*i+rows/128)/20)*20+2+trial;
    } else {
        int64_t first=rows*(trial+1)/(TRIALS+1)/20*20-(which==2 ? 1000 : 0);
        for (int i=0;i<count;i++) ids[i]=first+20*i;
    }
    return count;
}

static void measure(const char *path, int64_t n) {
    Db db={0};
    open_db(&db,path,0);
    char in_sql[256]="DELETE FROM events_v2 WHERE id IN (";
    for(int j=0;j<64;j++) strcat(in_sql,j?",?":"?");
    strcat(in_sql,")");
    const char *sqls[]={"DELETE FROM events_v2 WHERE id=?", in_sql,
        "DELETE FROM events_v2 WHERE site_id=? AND timestamp>=? AND timestamp<?"};
    Stmt stmts[3];
    for(int k=0;k<3;k++) prepare(&db,sqls[k],&stmts[k]);
    int64_t expected_sum=n*(n-1)/2;
    int64_t deleted=0;
    for(int trial=0;trial<TRIALS;trial++) {
        for(int pos=0;pos<4;pos++) {
            int k=(trial+pos)%4;
            int64_t ids[800];
            int count=target_ids(k,trial,n,ids);
            Arg args[64]={0};
            int argc=count;
            if(k<2) {
                for(int j=0;j<count;j++) args[j].n=ids[j];
            } else {
                argc=3;
                args[0].n=2;
                args[1].n=epoch_ms+ids[0]*1000;
                args[2].n=epoch_ms+(ids[count-1]+20)*1000;
            }
            double start=now();
            uint64_t changed=run_prepared(&db,&stmts[k<2?k:2],args,argc);
            double ms=(now()-start)*1000;
            require(changed==(uint64_t)count,"unexpected affected row count");
            deleted+=count;
            for(int j=0;j<count;j++) expected_sum-=ids[j];
            printf("{\"phase\":\"delete\",\"scenario\":\"%s\",\"trial\":%d,\"affected\":%llu,\"ms\":%.6f}\n",
                   cases[k],trial+1,(unsigned long long)changed,ms);
            fflush(stdout);
        }
    }
    for(int k=0;k<3;k++) destroy(&stmts[k]);
    close_db(&db);
    open_db(&db,path,0);
    Rows agg={0};
    query(&db,"SELECT count(*),sum(id) FROM events_v2",&agg);
    require(agg.rows==1 && agg.columns==2 && agg.cells[0][0].integer==n-deleted && agg.cells[0][1].integer==expected_sum,"post-reopen count/sum");
    Stmt lookup;
    prepare(&db,"SELECT id FROM events_v2 WHERE id=?",&lookup);
    for(int trial=0; trial<TRIALS; trial++) {
        for(int k=0; k<4; k++) {
            int64_t ids[800];
            int count=target_ids(k,trial,n,ids);
            for(int j=0; j<count; j++) {
                Cell param=integer(ids[j]);
                Rows rows;
                execute(&db,&lookup,&param,1,&rows);
                require(rows.rows==0,"deleted key survived reopen");
            }
        }
    }
    destroy(&lookup);
    close_db(&db);
    printf("{\"phase\":\"verified\",\"remaining\":%lld,\"deleted\":%lld,\"sum_id\":%lld}\n",(long long)(n-deleted),(long long)deleted,(long long)expected_sum);
}

int main(int argc,char **argv) {
    require(argc==4,"usage: work seed-bytes|seed-rows|seed-column|resume-bytes|resume-rows|resume-column|measure DB number");
    char *end;
    errno=0;
    int64_t n=strtoll(argv[3],&end,10);
    require(!errno && !*end && n>0,"positive integer argument");
    if(!strcmp(argv[1],"measure")) {
        require(n>=131072 && n<INT64_C(1000000000),"row count for disjoint target windows");
        measure(argv[2],n);
    } else {
        int bytes=!strcmp(argv[1],"seed-bytes") || !strcmp(argv[1],"resume-bytes");
        int columns=!strcmp(argv[1],"seed-column") || !strcmp(argv[1],"resume-column");
        int resume=!strncmp(argv[1],"resume-",7);
        require(bytes || columns || !strcmp(argv[1],"seed-rows") || !strcmp(argv[1],"resume-rows"),"seed mode");
        require(bytes || n%TX_ROWS==0,"row goal must be a multiple of transaction rows");
        seed(argv[2],n,bytes,columns,resume);
    }
    return 0;
}
