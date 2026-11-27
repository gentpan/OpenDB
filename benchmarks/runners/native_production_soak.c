/* One C client, compiled against each real native database API.
 * Correctness assertions are deliberately inside the measured API calls.
 * All data is synthetic and deterministic. No SQLite/DuckDB code is used by OpenDB.
 */
#define _POSIX_C_SOURCE 200809L
#define _DARWIN_C_SOURCE 1
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/resource.h>
#include <sys/stat.h>
#if defined(DB_OPENDB)
#include "opendb.h"
typedef struct { odb_database *db; } Db;
typedef struct { odb_statement *stmt; } Stmt;
#define ENGINE "OpenDB"
#elif defined(DB_SQLITE)
#include "sqlite3.h"
typedef struct { sqlite3 *db; } Db;
typedef struct { sqlite3_stmt *stmt; } Stmt;
#define ENGINE "SQLite"
#elif defined(DB_DUCKDB)
#include "duckdb.h"
int32_t duckdb_register_static_extensions(void);
typedef struct { duckdb_database db; duckdb_connection conn; } Db;
typedef struct { duckdb_prepared_statement stmt; } Stmt;
#define ENGINE "DuckDB"
#else
#error Select DB_OPENDB, DB_SQLITE or DB_DUCKDB
#endif

/* Cell tags: 0 NULL, 1 signed integer, 2 short UTF-8 string. */
typedef struct { int tag; int64_t integer; char text[192]; } Cell;
typedef struct { size_t rows, columns; Cell cells[128][6]; } Rows;
static const char *countries[] = {"US", "CN", "DE", "UZ"};
static void fail(const char *message) { fprintf(stderr, "%s: %s\n", ENGINE, message); exit(1); }
static void require(int value, const char *message) { if (!value) fail(message); }
static Cell integer(int64_t value) { Cell c = {.tag=1,.integer=value}; return c; }
static Cell null_value(void) { Cell c = {.tag=0}; return c; }
static Cell text_value(const char *value) { Cell c={.tag=2}; require(strlen(value)<sizeof c.text,"text too long"); strcpy(c.text,value); return c; }
static void equal_cell(Cell a, Cell b) { require(a.tag==b.tag,"result value type mismatch"); if(a.tag==1) require(a.integer==b.integer,"integer result mismatch"); if(a.tag==2) require(strcmp(a.text,b.text)==0,"text result mismatch"); }
static void equal_rows(const Rows *a, const Rows *b) { require(a->rows==b->rows && a->columns==b->columns,"result shape mismatch"); for(size_t r=0;r<a->rows;r++) for(size_t c=0;c<a->columns;c++) equal_cell(a->cells[r][c],b->cells[r][c]); }
static double now(void) { struct timespec t; require(clock_gettime(CLOCK_MONOTONIC,&t)==0,"clock_gettime"); return (double)t.tv_sec+(double)t.tv_nsec/1e9; }
static uint64_t rss(void) { struct rusage r; require(getrusage(RUSAGE_SELF,&r)==0,"getrusage");
#ifdef __APPLE__
 return (uint64_t)r.ru_maxrss;
#else
 return (uint64_t)r.ru_maxrss*1024;
#endif
}
#if defined(DB_OPENDB)
static void odb_ok(int32_t status) { if(status!=ODB_OK) { char message[2048]; odb_error_message(message,sizeof message); fail(message); } }
static void fill_odb(odb_result *result, Rows *out) { if(!out) return; uint64_t changed; odb_ok(odb_result_shape(result,&out->rows,&out->columns,&changed)); require(out->rows<=128 && out->columns<=6,"result exceeds fixture bounds"); for(size_t r=0;r<out->rows;r++) { odb_row *row=NULL; odb_ok(odb_result_row(result,r,&row)); for(size_t c=0;c<out->columns;c++) { odb_value v={0}; odb_ok(odb_row_value(row,c,&v)); Cell x=null_value(); if(v.tag==ODB_INTEGER) x=integer(v.integer); else if(v.tag==ODB_TEXT) { require(v.len<sizeof x.text,"text exceeds fixture bounds");x.tag=2;memcpy(x.text,v.data,v.len);x.text[v.len]=0; } else require(v.tag==ODB_NULL,"unsupported result type"); out->cells[r][c]=x; } odb_ok(odb_row_free(row)); } }
#elif defined(DB_DUCKDB)
static void fill_duck(duckdb_result *result, Rows *out) { if(!out) return; out->rows=(size_t)duckdb_row_count(result);out->columns=(size_t)duckdb_column_count(result);require(out->rows<=128 && out->columns<=6,"result exceeds fixture bounds");for(size_t r=0;r<out->rows;r++)for(size_t c=0;c<out->columns;c++){Cell x=null_value();if(!duckdb_value_is_null(result,c,r)){if(duckdb_column_type(result,c)==DUCKDB_TYPE_VARCHAR){char *s=duckdb_value_varchar(result,c,r);x=text_value(s);duckdb_free(s);}else{x=integer(duckdb_value_int64(result,c,r));}}out->cells[r][c]=x;} }
#endif
static void query(Db *db,const char *sql,Rows *out) {
#if defined(DB_OPENDB)
 odb_result *result=NULL;odb_ok(odb_execute(db->db,sql,NULL,0,&result));fill_odb(result,out);odb_ok(odb_result_free(result));
#elif defined(DB_SQLITE)
 sqlite3_stmt *stmt=NULL;if(sqlite3_prepare_v2(db->db,sql,-1,&stmt,NULL)!=SQLITE_OK)fail(sqlite3_errmsg(db->db));if(out){out->rows=0;out->columns=(size_t)sqlite3_column_count(stmt);}int state;while((state=sqlite3_step(stmt))==SQLITE_ROW){if(out){require(out->rows<128 && out->columns<=6,"result exceeds fixture bounds");for(size_t c=0;c<out->columns;c++){int tag=sqlite3_column_type(stmt,(int)c);out->cells[out->rows][c]=tag==SQLITE_NULL?null_value():tag==SQLITE_TEXT?text_value((const char *)sqlite3_column_text(stmt,(int)c)):integer(sqlite3_column_int64(stmt,(int)c));}out->rows++;}}if(state!=SQLITE_DONE)fail(sqlite3_errmsg(db->db));require(sqlite3_finalize(stmt)==SQLITE_OK,"sqlite finalize");
#elif defined(DB_DUCKDB)
 duckdb_result result;if(duckdb_query(db->conn,sql,&result)!=DuckDBSuccess)fail(duckdb_result_error(&result));fill_duck(&result,out);duckdb_destroy_result(&result);
#endif
}
static void open_db(Db *db,const char *path,int create) {
#if defined(DB_OPENDB)
 if(create)odb_ok(odb_create(path,&db->db));else odb_ok(odb_open(path,&db->db));
#elif defined(DB_SQLITE)
 int flags=SQLITE_OPEN_READWRITE|(create?SQLITE_OPEN_CREATE:0);if(sqlite3_open_v2(path,&db->db,flags,NULL)!=SQLITE_OK)fail(sqlite3_errmsg(db->db));
 query(db,"PRAGMA journal_mode=WAL",NULL);query(db,"PRAGMA synchronous=FULL",NULL);query(db,"PRAGMA fullfsync=ON",NULL);query(db,"PRAGMA checkpoint_fullfsync=ON",NULL);query(db,"PRAGMA wal_autocheckpoint=0",NULL);query(db,"PRAGMA cache_size=-65536",NULL);
 Rows fsync_setting={0};query(db,"PRAGMA fullfsync",&fsync_setting);require(fsync_setting.rows==1&&fsync_setting.columns==1&&fsync_setting.cells[0][0].integer==1,"SQLite fullfsync setting not accepted");query(db,"PRAGMA checkpoint_fullfsync",&fsync_setting);require(fsync_setting.rows==1&&fsync_setting.columns==1&&fsync_setting.cells[0][0].integer==1,"SQLite checkpoint_fullfsync setting not accepted");
#elif defined(DB_DUCKDB)
 (void)create;require(duckdb_register_static_extensions()==0,"duckdb extension registration");duckdb_config config=NULL;require(duckdb_create_config(&config)==DuckDBSuccess,"duckdb create config");require(duckdb_set_config(config,"threads","1")==DuckDBSuccess,"duckdb threads");require(duckdb_set_config(config,"memory_limit","1GB")==DuckDBSuccess,"duckdb memory limit");char *error=NULL;if(duckdb_open_ext(path,&db->db,config,&error)!=DuckDBSuccess)fail(error?error:"duckdb open");duckdb_destroy_config(&config);require(duckdb_connect(db->db,&db->conn)==DuckDBSuccess,"duckdb connect");
#endif
}
static void close_db(Db *db) {
#if defined(DB_OPENDB)
 odb_ok(odb_close(db->db));db->db=NULL;
#elif defined(DB_SQLITE)
 require(sqlite3_close(db->db)==SQLITE_OK,"sqlite close");db->db=NULL;
#elif defined(DB_DUCKDB)
 duckdb_disconnect(&db->conn);duckdb_close(&db->db);
#endif
}
static void checkpoint(Db *db) {
#if defined(DB_OPENDB)
 odb_ok(odb_checkpoint(db->db));
#elif defined(DB_SQLITE)
 query(db,"PRAGMA wal_checkpoint(TRUNCATE)",NULL);
#elif defined(DB_DUCKDB)
 query(db,"CHECKPOINT",NULL);
#endif
}
static void prepare(Db *db,const char *sql,Stmt *stmt) {
#if defined(DB_OPENDB)
 odb_ok(odb_prepare(db->db,sql,&stmt->stmt));
#elif defined(DB_SQLITE)
 if(sqlite3_prepare_v2(db->db,sql,-1,&stmt->stmt,NULL)!=SQLITE_OK)fail(sqlite3_errmsg(db->db));
#elif defined(DB_DUCKDB)
 if(duckdb_prepare(db->conn,sql,&stmt->stmt)!=DuckDBSuccess)fail(duckdb_prepare_error(stmt->stmt));
#endif
}
static void destroy(Stmt *stmt) {
#if defined(DB_OPENDB)
 odb_ok(odb_statement_free(stmt->stmt));
#elif defined(DB_SQLITE)
 require(sqlite3_finalize(stmt->stmt)==SQLITE_OK,"sqlite finalize");
#elif defined(DB_DUCKDB)
 duckdb_destroy_prepare(&stmt->stmt);
#endif
}
static void execute(Db *db,Stmt *stmt,const Cell *parameters,size_t count,Rows *out) {
#if defined(DB_OPENDB)
 odb_value values[250];require(count<=250,"parameter count");for(size_t i=0;i<count;i++){values[i]=(odb_value){.tag=parameters[i].tag==2?ODB_TEXT:parameters[i].tag==1?ODB_INTEGER:ODB_NULL,.integer=parameters[i].integer,.data=(const uint8_t*)parameters[i].text,.len=parameters[i].tag==2?strlen(parameters[i].text):0};}odb_result *result=NULL;odb_ok(odb_statement_execute(db->db,stmt->stmt,values,count,&result));fill_odb(result,out);odb_ok(odb_result_free(result));
#elif defined(DB_SQLITE)
 if(sqlite3_reset(stmt->stmt)!=SQLITE_OK)fail(sqlite3_errmsg(db->db));require(sqlite3_clear_bindings(stmt->stmt)==SQLITE_OK,"sqlite clear bindings");for(size_t i=0;i<count;i++){int status=parameters[i].tag==0?sqlite3_bind_null(stmt->stmt,(int)i+1):parameters[i].tag==1?sqlite3_bind_int64(stmt->stmt,(int)i+1,parameters[i].integer):sqlite3_bind_text(stmt->stmt,(int)i+1,parameters[i].text,-1,SQLITE_TRANSIENT);require(status==SQLITE_OK,"sqlite bind");}if(out){out->rows=0;out->columns=(size_t)sqlite3_column_count(stmt->stmt);}int state;while((state=sqlite3_step(stmt->stmt))==SQLITE_ROW){if(out){require(out->rows<128&&out->columns<=6,"result exceeds fixture bounds");for(size_t c=0;c<out->columns;c++){int tag=sqlite3_column_type(stmt->stmt,(int)c);out->cells[out->rows][c]=tag==SQLITE_NULL?null_value():tag==SQLITE_TEXT?text_value((const char*)sqlite3_column_text(stmt->stmt,(int)c)):integer(sqlite3_column_int64(stmt->stmt,(int)c));}out->rows++;}}if(state!=SQLITE_DONE)fail(sqlite3_errmsg(db->db));
#elif defined(DB_DUCKDB)
 (void)db;require(duckdb_clear_bindings(stmt->stmt)==DuckDBSuccess,"duckdb clear bindings");for(size_t i=0;i<count;i++){duckdb_state status=parameters[i].tag==0?duckdb_bind_null(stmt->stmt,i+1):parameters[i].tag==1?duckdb_bind_int64(stmt->stmt,i+1,parameters[i].integer):duckdb_bind_varchar(stmt->stmt,i+1,parameters[i].text);require(status==DuckDBSuccess,"duckdb bind");}duckdb_result result;if(duckdb_execute_prepared(stmt->stmt,&result)!=DuckDBSuccess)fail(duckdb_result_error(&result));fill_duck(&result,out);duckdb_destroy_result(&result);
#endif
}
static const char *version(void) {
#if defined(DB_OPENDB)
 return "0.0.1-experimental";
#elif defined(DB_SQLITE)
 return sqlite3_libversion();
#elif defined(DB_DUCKDB)
 return duckdb_library_version();
#endif
}
static void samples(const char *name,const double *data,size_t count) {printf("\"%s\":[",name);for(size_t i=0;i<count;i++)printf("%s%.9g",i?",":"",data[i]);printf("]");}
static uint64_t file_size(const char *path) {struct stat s;require(stat(path,&s)==0,"stat database");return(uint64_t)s.st_size;}
static uint64_t web_disk(const char *path){uint64_t bytes=file_size(path);char name[4096];struct stat st;snprintf(name,sizeof name,"%s-wal",path);if(stat(name,&st)==0)bytes+=(uint64_t)st.st_size;snprintf(name,sizeof name,"%s.wal",path);if(stat(name,&st)==0)bytes+=(uint64_t)st.st_size;return bytes;}
#define FIELDS 11
#define STMT_ROWS 20
#define VISITORS 600011
#define URLS 20043
#define DAYS 8
#define BASE_MS INT64_C(1761955200000)
static const char *web_countries[]={"US","CN","DE","UZ","GB","FR","IN","JP"};
static const char *refs[]={"https://search.example/","https://social.example/","https://news.example/","https://partner.example/"};
static char url_text[URLS][192];
static int64_t duration_override[30],override_id[30];
static size_t applied_updates;
static int dump_results;
static void dump_rows(int q,const Rows *r){printf("{\"query\":%d,\"rows\":[",q);for(size_t i=0;i<r->rows;i++){if(i)printf(",");printf("[");for(size_t j=0;j<r->columns;j++){if(j)printf(",");Cell c=r->cells[i][j];if(!c.tag)printf("null");else if(c.tag==1)printf("%lld",(long long)c.integer);else printf("\"%s\"",c.text);}printf("]");}printf("]}\n");}
static const char *sqls[]={
 "SELECT visitor_id,session_id,url,event_ts,duration_ms FROM events WHERE id=?",
 "SELECT COUNT(*),COUNT(DISTINCT visitor_id) FROM events",
 "SELECT COUNT(*),COUNT(DISTINCT visitor_id),COUNT(DISTINCT session_id),SUM(duration_ms) FROM events WHERE website=? AND event_ts>=? AND event_ts<?",
 "SELECT event_day,COUNT(*),COUNT(DISTINCT visitor_id) FROM events WHERE website=? GROUP BY event_day ORDER BY event_day",
 "SELECT url,COUNT(*) AS pv FROM events WHERE website=? GROUP BY url ORDER BY pv DESC,url ASC LIMIT 20",
 "SELECT referrer,COUNT(*),COUNT(DISTINCT visitor_id) FROM events WHERE website=? GROUP BY referrer ORDER BY referrer NULLS FIRST",
 "SELECT country,COUNT(*),COUNT(DISTINCT visitor_id) FROM events WHERE website=? GROUP BY country ORDER BY country NULLS FIRST",
 "SELECT id,url,event_ts,duration_ms FROM events WHERE session_id=? ORDER BY id"};
static const char *names[]={"point","global_uv","window_stats","daily_uv","url_top","referrer_uv","country_uv","session_detail"};
static void init_urls(void){for(int i=0;i<URLS;i++)snprintf(url_text[i],192,"/products/%d/detail?source=web",i);}
/* Production-soak configuration; immutable during concurrent execution. */
static int64_t prod_initial=1000000;
static int bootstrap_column;
static size_t prod_seconds=1800,prod_batch=100;
static uint64_t prod_seed=20261115;
static int64_t *model_metrics;
static int64_t report_high(void){return BASE_MS+7*INT64_C(86400000)+(int64_t)prod_seconds*1000;}
static int64_t report_low(void){return report_high()-2*INT64_C(86400000);}
static int64_t random_id(uint64_t x,uint64_t salt){
 const uint64_t mask=UINT64_C(0x7fffffffffffffff);
 x=(x^prod_seed^salt)&mask;x^=x>>30;x=x*UINT64_C(0x3d20adea2d7a4d6d)&mask;
 x^=x>>27;x=x*UINT64_C(0x05526c56a6fcd6c3)&mask;x^=x>>31;return(int64_t)(x&mask);
}
static int64_t visitor_index(int64_t id){int64_t s=id/2;return s%5==0?s%50003:s%VISITORS;}
static int site_of(int64_t v){int b=(int)(v%10);return b<3?0:1+(b-3)%4;}
static int url_of(int64_t id){return id%10<8?(int)((id*17)%32):32+(int)((id*97)%20011);}
static int country_of(int64_t v){return v%29==0?0:1+(int)(v%8);}
static int ref_of(int64_t s){return s%3==0?0:1+(int)(s%4);}
static int64_t timestamp_of(int64_t id){if(id>=prod_initial)return BASE_MS+7*INT64_C(86400000)+(id-prod_initial)*10;return BASE_MS+((id/2*37)%(7*86400-60))*1000+(id%2)*7000;}
static int64_t metric_of(int64_t id){if(model_metrics&&id<prod_initial)return model_metrics[id];for(size_t j=applied_updates;j>0;j--)if(override_id[j-1]==id)return duration_override[j-1];return(id*17)%60000;}
static void web_event(int64_t id,Cell out[FIELDS]){
 int64_t s=id/2,v=visitor_index(id),ts=timestamp_of(id);int c=country_of(v),r=ref_of(s);
 out[0]=integer(id);out[1]=integer(site_of(v));out[2]=integer(random_id((uint64_t)v,UINT64_C(0x123456789)));out[3]=integer(random_id((uint64_t)s,UINT64_C(0x987654321)));out[4]=text_value(url_text[url_of(id)]);out[5]=integer(ts);out[6]=integer(ts/86400000);out[7]=c?text_value(web_countries[c-1]):null_value();out[8]=r?text_value(refs[r-1]):null_value();out[9]=integer(metric_of(id));out[10]=integer(v%3);
}
#if defined(DB_OPENDB)
struct Collected {Rows *rows;};
static int32_t collect_result(void *context,const odb_result *result){struct Collected *c=context;Rows part={0};fill_odb((odb_result*)result,&part);require(c->rows->rows+part.rows<=128,"stream result too large");c->rows->columns=part.columns;for(size_t r=0;r<part.rows;r++)memcpy(c->rows->cells[c->rows->rows++],part.cells[r],sizeof part.cells[r]);return 0;}
#endif
static void read_query(Db *db,Stmt *stmt,Cell *args,size_t n,Rows *out,int query_id){
#if defined(DB_OPENDB)
 if(query_id>0&&query_id<7){odb_value values[3];require(n<=3,"read parameters");for(size_t i=0;i<n;i++)values[i]=(odb_value){.tag=ODB_INTEGER,.integer=args[i].integer};out->rows=out->columns=0;struct Collected context={out};odb_stream_options options={.batch_rows=128,.memory_budget=64*1024*1024,.max_buffered_rows=100000,.callback=collect_result,.context=&context};uint64_t delivered=0;odb_ok(odb_statement_stream(db->db,stmt->stmt,values,n,&options,&delivered));require(delivered==out->rows,"stream count");return;}
#else
 (void)query_id;
#endif
 execute(db,stmt,args,n,out);
}
struct Oracle {Rows rows[8];};
static int row_order(const void *a,const void *b){const Cell *x=a,*y=b;if(x[0].tag!=y[0].tag)return x[0].tag?1:-1;if(!x[0].tag)return 0;if(x[0].tag==2)return strcmp(x[0].text,y[0].text);return(x[0].integer>y[0].integer)-(x[0].integer<y[0].integer);}
struct UrlCount {int code;int64_t count;};
static int url_order(const void *a,const void *b){const struct UrlCount *x=a,*y=b;if(x->count!=y->count)return x->count>y->count?-1:1;return strcmp(url_text[x->code],url_text[y->code]);}
static unsigned char *seen_global,*seen_window,*seen_sessions,*seen_days,*seen_refs,*seen_countries;
static size_t session_capacity;static uint64_t oracle_bytes;
static void init_oracle(int64_t max_rows){session_capacity=(size_t)(max_rows/2+2);seen_global=calloc(VISITORS,1);seen_window=calloc(VISITORS,1);seen_sessions=calloc(session_capacity,1);seen_days=calloc(DAYS*VISITORS,1);seen_refs=calloc(5*VISITORS,1);seen_countries=calloc(9*VISITORS,1);require(seen_global&&seen_window&&seen_sessions&&seen_days&&seen_refs&&seen_countries,"oracle allocation");oracle_bytes=(2+DAYS+5+9)*(uint64_t)VISITORS+session_capacity+sizeof url_text;}
static void oracle(int64_t total,int64_t point_id,struct Oracle *o){
 memset(o,0,sizeof *o);memset(seen_global,0,VISITORS);memset(seen_window,0,VISITORS);memset(seen_sessions,0,session_capacity);memset(seen_days,0,DAYS*VISITORS);memset(seen_refs,0,5*VISITORS);memset(seen_countries,0,9*VISITORS);
 int64_t guv=0,wpv=0,wuv=0,ws=0,sum=0,daypv[DAYS]={0},dayuv[DAYS]={0},rpv[5]={0},ruv[5]={0},cpv[9]={0},cuv[9]={0},urls[URLS]={0};
 for(int64_t id=0;id<total;id++){int64_t v=visitor_index(id),sid=id/2,ts=timestamp_of(id);if(!seen_global[v]){seen_global[v]=1;guv++;}if(sid==point_id/2){Cell row[FIELDS];web_event(id,row);Rows *r=&o->rows[7];r->columns=4;size_t k=r->rows++;r->cells[k][0]=row[0];r->cells[k][1]=row[4];r->cells[k][2]=row[5];r->cells[k][3]=row[9];}if(site_of(v)!=0)continue;
 if(ts>=report_low()&&ts<report_high()){wpv++;sum+=metric_of(id);if(!seen_window[v]){seen_window[v]=1;wuv++;}if(!seen_sessions[sid]){seen_sessions[sid]=1;ws++;}}
 int d=(int)((ts/86400000)-(BASE_MS/86400000)),r=ref_of(sid),c=country_of(v);require(d>=0&&d<DAYS,"UTC day range");daypv[d]++;if(!seen_days[d*VISITORS+v]){seen_days[d*VISITORS+v]=1;dayuv[d]++;}rpv[r]++;if(!seen_refs[r*VISITORS+v]){seen_refs[r*VISITORS+v]=1;ruv[r]++;}cpv[c]++;if(!seen_countries[c*VISITORS+v]){seen_countries[c*VISITORS+v]=1;cuv[c]++;}urls[url_of(id)]++;
 }
 Cell row[FIELDS];web_event(point_id,row);Rows *p=&o->rows[0];p->rows=1;p->columns=5;p->cells[0][0]=row[2];p->cells[0][1]=row[3];p->cells[0][2]=row[4];p->cells[0][3]=row[5];p->cells[0][4]=row[9];
 Rows *g=&o->rows[1];g->rows=1;g->columns=2;g->cells[0][0]=integer(total);g->cells[0][1]=integer(guv);
 Rows *w=&o->rows[2];w->rows=1;w->columns=4;w->cells[0][0]=integer(wpv);w->cells[0][1]=integer(wuv);w->cells[0][2]=integer(ws);w->cells[0][3]=wpv?integer(sum):null_value();
 Rows *d=&o->rows[3];d->columns=3;for(int i=0;i<DAYS;i++)if(daypv[i]){size_t k=d->rows++;d->cells[k][0]=integer(BASE_MS/86400000+i);d->cells[k][1]=integer(daypv[i]);d->cells[k][2]=integer(dayuv[i]);}
 struct UrlCount ranked[URLS];size_t used=0;for(int i=0;i<URLS;i++)if(urls[i])ranked[used++]=(struct UrlCount){i,urls[i]};qsort(ranked,used,sizeof ranked[0],url_order);Rows *u=&o->rows[4];u->columns=2;u->rows=used<20?used:20;for(size_t i=0;i<u->rows;i++){u->cells[i][0]=text_value(url_text[ranked[i].code]);u->cells[i][1]=integer(ranked[i].count);}
 Rows *r=&o->rows[5];r->columns=3;for(int i=0;i<5;i++)if(rpv[i]){size_t k=r->rows++;r->cells[k][0]=i?text_value(refs[i-1]):null_value();r->cells[k][1]=integer(rpv[i]);r->cells[k][2]=integer(ruv[i]);}qsort(r->cells,r->rows,sizeof r->cells[0],row_order);
 Rows *c=&o->rows[6];c->columns=3;for(int i=0;i<9;i++)if(cpv[i]){size_t k=c->rows++;c->cells[k][0]=i?text_value(web_countries[i-1]):null_value();c->cells[k][1]=integer(cpv[i]);c->cells[k][2]=integer(cuv[i]);}qsort(c->cells,c->rows,sizeof c->cells[0],row_order);
}
static void insert_sql(char sql[2048]){strcpy(sql,"INSERT INTO events VALUES");for(int r=0;r<STMT_ROWS;r++){strcat(sql,r?",(":"(");for(int c=0;c<FIELDS;c++)strcat(sql,c?",?":"?");strcat(sql,")");}}
static void append(Db *db,Stmt *stmt,int64_t first,int64_t rows){for(int64_t id=first;id<first+rows;id+=STMT_ROWS){Cell values[FIELDS*STMT_ROWS];for(int r=0;r<STMT_ROWS;r++)web_event(id+r,values+r*FIELDS);execute(db,stmt,values,FIELDS*STMT_ROWS,NULL);}}
static void write_web(const char *path,int64_t rows){
 Db db={0};open_db(&db,path,1);
 query(&db,"CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,visitor_id BIGINT NOT NULL,session_id BIGINT NOT NULL,url TEXT NOT NULL,event_ts BIGINT NOT NULL,event_day BIGINT NOT NULL,country TEXT,referrer TEXT,duration_ms BIGINT NOT NULL,device INTEGER NOT NULL)",NULL);
 query(&db,"CREATE TABLE ingestion_batches(batch_id BIGINT PRIMARY KEY NOT NULL,last_id BIGINT NOT NULL)",NULL);
 char sql[2048];insert_sql(sql);Stmt stmt={0};prepare(&db,sql,&stmt);uint64_t peak=web_disk(path);double start=now(),snapshot_seconds=0;size_t snapshots=0;
#if defined(DB_OPENDB)
 if(bootstrap_column){double t=now();odb_ok(odb_refresh_column_snapshot(db.db,"events"));snapshot_seconds+=now()-t;snapshots++;}
#endif
 for(int64_t id=0;id<rows;id+=1000){query(&db,"BEGIN",NULL);append(&db,&stmt,id,rows-id<1000?rows-id:1000);query(&db,"COMMIT",NULL);
#if defined(DB_OPENDB)
  if(bootstrap_column&&((id+1000)%50000==0||id+1000==rows)){double t=now();odb_ok(odb_refresh_column_snapshot(db.db,"events"));snapshot_seconds+=now()-t;snapshots++;}
#endif
  uint64_t disk=web_disk(path);if(disk>peak)peak=disk;
 }
 double work=now()-start;destroy(&stmt);start=now();checkpoint(&db);double cp=now()-start;start=now();close_db(&db);double closed=now()-start;
 printf("{\"engine\":\"%s\",\"mode\":\"%s\",\"rows\":%lld,\"statement_rows\":20,\"batch_rows\":1000,\"insert_commit_seconds\":%.9g,\"snapshot_seconds\":%.9g,\"snapshot_builds\":%zu,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"startup_total_seconds\":%.9g,\"file_bytes\":%llu,\"peak_db_wal_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",ENGINE,bootstrap_column?"incremental_column_bootstrap":"write",(long long)rows,work-snapshot_seconds,snapshot_seconds,snapshots,cp,closed,work+cp+closed,(unsigned long long)file_size(path),(unsigned long long)peak,(unsigned long long)rss());
}
static void read_web(const char *path,int64_t rows,size_t repeats,size_t steps,int column){
 init_oracle(rows+(int64_t)steps*1000);Db db={0};double start=now();open_db(&db,path,0);double opened=now()-start;Rows actual={0};query(&db,"SELECT COUNT(*) FROM events",&actual);require(actual.cells[0][0].integer==rows,"fixture row count");Stmt statements[8],insert={0},update={0};for(int q=0;q<8;q++)prepare(&db,sqls[q],&statements[q]);char sql[2048];insert_sql(sql);prepare(&db,sql,&insert);prepare(&db,"UPDATE events SET duration_ms=? WHERE id=?",&update);
 size_t count=steps?steps:repeats;double *timings[8],*writes=calloc(count,sizeof(double)),*commits=calloc(count,sizeof(double)),*maintenance=calloc(count,sizeof(double));for(int q=0;q<8;q++){timings[q]=calloc(count,sizeof(double));require(timings[q]!=NULL,"samples");}require(writes&&commits&&maintenance,"samples");
 uint64_t peak=web_disk(path);int64_t total=rows;double oracle_seconds=0;int64_t uv=0;double cycle_start=now();
 for(size_t step=0;step<count;step++){
  int64_t point_id=2;
  if(steps){start=now();query(&db,"BEGIN",NULL);append(&db,&insert,total,1000);point_id=40*(int64_t)((step*131)%(size_t)(rows/40))+2;override_id[applied_updates]=point_id;duration_override[applied_updates]=(int64_t)((step*997+1234)%60000);applied_updates++;Cell params[2]={integer(metric_of(point_id)),integer(point_id)};execute(&db,&update,params,2,NULL);double commit_start=now();query(&db,"COMMIT",NULL);commits[step]=now()-commit_start;writes[step]=now()-start;total+=1000;
#if defined(DB_OPENDB)
   if(column&&(step+1)%3==0){start=now();odb_ok(odb_refresh_column_snapshot(db.db,"events"));maintenance[step]=now()-start;}
#else
   (void)column;
#endif
  }
  start=now();struct Oracle expected;oracle(total,point_id,&expected);oracle_seconds+=now()-start;uv=expected.rows[1].cells[0][1].integer;
  for(int q=0;q<8;q++){Cell args[3]={integer(0),integer(BASE_MS+5*INT64_C(86400000)),integer(BASE_MS+7*INT64_C(86400000))};size_t n=q==0||q==3||q==4||q==5||q==6||q==7?1:q==2?3:0;if(q==0)args[0]=integer(point_id);if(q==7)args[0]=integer(INT64_C(20000000000)+(point_id/2)*7919);start=now();read_query(&db,&statements[q],args,n,&actual,q);equal_rows(&actual,&expected.rows[q]);if(dump_results)dump_rows(q,&actual);timings[q][step]=now()-start;}uint64_t disk=web_disk(path);if(disk>peak)peak=disk;
 }
 double cycle=now()-cycle_start;for(int q=0;q<8;q++)destroy(&statements[q]);destroy(&insert);destroy(&update);start=now();checkpoint(&db);double cp=now()-start;start=now();close_db(&db);double closed=now()-start;
 printf("{\"engine\":\"%s\",\"mode\":\"%s\",\"initial_rows\":%lld,\"final_rows\":%lld,\"global_uv\":%lld,\"steps\":%zu,\"column_maintenance\":%s,\"open_seconds\":%.9g,\"cycle_seconds_including_oracle\":%.9g,\"oracle_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"file_bytes\":%llu,\"peak_db_wal_bytes\":%llu,\"peak_rss_bytes\":%llu,\"oracle_allocated_bytes\":%llu,",ENGINE,steps?"mixed":"read",(long long)rows,(long long)total,(long long)uv,steps,column?"true":"false",opened,cycle,oracle_seconds,cp,closed,(unsigned long long)file_size(path),(unsigned long long)peak,(unsigned long long)rss(),(unsigned long long)oracle_bytes);
 for(int q=0;q<8;q++){char key[64];snprintf(key,sizeof key,"%s_seconds",names[q]);samples(key,timings[q],count);printf(",");}samples("write_seconds",writes,count);printf(",");samples("commit_seconds",commits,count);printf(",");samples("maintenance_seconds",maintenance,count);printf("}\n");
}
static void fixture(int64_t rows,int64_t first){for(int64_t id=first;id<first+rows;id++){Cell v[FIELDS];web_event(id,v);printf("[");for(int i=0;i<FIELDS;i++){if(i)printf(",");if(v[i].tag==0)printf("null");else if(v[i].tag==1)printf("%lld",(long long)v[i].integer);else printf("\"%s\"",v[i].text);}printf("]\n");}}
int legacy_web_main(int argc,char **argv){require(argc==7,"web <write|read|mixed-heap|mixed-column|fixture> file rows repeats steps unused");init_urls();int64_t rows=strtoll(argv[3],NULL,10);size_t repeats=strtoull(argv[4],NULL,10),steps=strtoull(argv[5],NULL,10);require(rows>=1000&&rows%20==0&&repeats>0&&steps<=30,"dimensions");if(strcmp(argv[1],"write")==0)write_web(argv[2],rows);else if(strcmp(argv[1],"fixture")==0)fixture(rows,strtoll(argv[6],NULL,10));else if(strcmp(argv[1],"verify-history")==0){for(size_t j=0;j<steps;j++){override_id[j]=40*(int64_t)((j*131)%(size_t)(rows/40))+2;duration_override[j]=(int64_t)((j*997+1234)%60000);}applied_updates=steps;dump_results=1;read_web(argv[2],rows+(int64_t)steps*1000,1,0,0);}else if(strcmp(argv[1],"verify")==0){dump_results=1;read_web(argv[2],rows,1,0,0);}else if(strcmp(argv[1],"read")==0)read_web(argv[2],rows,repeats,0,0);else read_web(argv[2],rows,repeats,steps,strcmp(argv[1],"mixed-column")==0);return 0;}

/* Concurrent request producers. All APIs are served under one FIFO ticket lock.
 * This is request concurrency, not native overlapping read/write execution. */
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>
#include <mach/mach.h>
#define PACKED_CELLS 125
static const size_t pack_offset[8]={0,5,7,11,35,75,90,117};
static const size_t max_rows[8]={1,1,1,8,20,5,9,2};
static const size_t max_cols[8]={5,2,4,3,2,3,3,4};
typedef struct {int64_t integer;int32_t text,tag;} PackedCell;
typedef struct {uint32_t rows[8],cols[8];PackedCell cells[PACKED_CELLS];} PackedOracle;
_Static_assert(sizeof(PackedCell)==16,"stable local oracle cell layout");
static PackedOracle *answers;
typedef struct {int64_t id,value;uint32_t seq,prev;} Update;
static Update *updates;
static uint32_t *heads;
static void history(void){
 heads=malloc((size_t)prod_initial*sizeof *heads);updates=calloc(2*prod_seconds,sizeof *updates);require(heads&&updates,"history allocation");
 for(int64_t i=0;i<prod_initial;i++)heads[i]=UINT32_MAX;
 for(size_t seq=1;seq<=prod_seconds;seq++)for(size_t j=0;j<2;j++){
  size_t k=(seq-1)*2+j;int64_t span=j?(prod_initial<10000?prod_initial:10000):prod_initial;
  int64_t id=random_id(seq*2+j,UINT64_C(0x7777777))%span;
  updates[k]=(Update){id,(int64_t)((seq*997+j*313+1234)%60000),(uint32_t)seq,heads[id]};heads[id]=(uint32_t)k;
 }
}
static int64_t metric_at(int64_t id,size_t seq){
 if(id>=prod_initial)return(id*17)%60000;
 for(uint32_t k=heads[id];k!=UINT32_MAX;k=updates[k].prev)if(updates[k].seq<=seq)return updates[k].value;
 return(id*17)%60000;
}
static int text_code(const char *s){
 if(strncmp(s,"/products/",10)==0){int code=-1;require(sscanf(s,"/products/%d/",&code)==1&&code>=0&&code<URLS,"URL oracle code");return code;}
 for(int i=0;i<4;i++)if(strcmp(s,refs[i])==0)return 30000+i;
 for(int i=0;i<8;i++)if(strcmp(s,web_countries[i])==0)return 40000+i;
 fail("oracle string missing from domain");return -1;
}
static const char *code_text(int code){if(code>=0&&code<URLS)return url_text[code];if(code>=30000&&code<30004)return refs[code-30000];if(code>=40000&&code<40008)return web_countries[code-40000];fail("invalid packed text code");return "";}
static void pack_oracle(PackedOracle *out,const struct Oracle *in){
 memset(out,0,sizeof *out);
 for(int q=0;q<8;q++){const Rows *r=&in->rows[q];require(r->rows<=max_rows[q]&&r->columns<=max_cols[q],"packed oracle shape");out->rows[q]=(uint32_t)r->rows;out->cols[q]=(uint32_t)r->columns;
  for(size_t row=0;row<r->rows;row++)for(size_t col=0;col<r->columns;col++){Cell v=r->cells[row][col];out->cells[pack_offset[q]+row*max_cols[q]+col]=(PackedCell){v.integer,v.tag==2?text_code(v.text):0,v.tag};}}
}
static void unpack_oracle(Rows *out,size_t seq,int q){
 require(seq<=prod_seconds,"oracle generation");const PackedOracle *o=&answers[seq];out->rows=o->rows[q];out->columns=o->cols[q];
 for(size_t r=0;r<out->rows;r++)for(size_t c=0;c<out->columns;c++){PackedCell p=o->cells[pack_offset[q]+r*max_cols[q]+c];out->cells[r][c]=p.tag==2?text_value(code_text(p.text)):p.tag==1?integer(p.integer):null_value();}
}
static void oracle_file(const char *path){
 history();int64_t max=prod_initial+(int64_t)prod_seconds*(int64_t)prod_batch;init_oracle(max);
 model_metrics=malloc((size_t)prod_initial*sizeof *model_metrics);require(model_metrics!=NULL,"metric model");for(int64_t i=0;i<prod_initial;i++)model_metrics[i]=(i*17)%60000;
 FILE *f=fopen(path,"wb");require(f!=NULL,"new oracle file");uint64_t header[8]={UINT64_C(0x314b535742444f),1,(uint64_t)prod_initial,prod_seconds,prod_batch,prod_seed,sizeof(PackedOracle),0};require(fwrite(header,sizeof header,1,f)==1,"oracle header");
 struct Oracle *expected=malloc(sizeof *expected);require(expected!=NULL,"oracle rows");PackedOracle packed;double start=now();
 for(size_t seq=0;seq<=prod_seconds;seq++){
  if(seq)for(size_t j=0;j<2;j++){Update u=updates[(seq-1)*2+j];model_metrics[u.id]=u.value;}
  oracle(prod_initial+(int64_t)seq*(int64_t)prod_batch,2,expected);pack_oracle(&packed,expected);require(fwrite(&packed,sizeof packed,1,f)==1,"oracle write");
 }
 require(fclose(f)==0,"oracle close");printf("{\"kind\":\"precomputed deterministic oracle, excluded from performance processes\",\"generations\":%zu,\"seconds\":%.9g,\"packed_bytes\":%zu}\n",prod_seconds+1,now()-start,(prod_seconds+1)*sizeof(PackedOracle));
}
static void load_answers(const char *path){FILE *f=fopen(path,"rb");require(f!=NULL,"oracle open");uint64_t h[8];require(fread(h,sizeof h,1,f)==1&&h[0]==UINT64_C(0x314b535742444f)&&h[1]==1&&h[2]==(uint64_t)prod_initial&&h[3]==prod_seconds&&h[4]==prod_batch&&h[5]==prod_seed&&h[6]==sizeof(PackedOracle),"oracle contract");answers=malloc((prod_seconds+1)*sizeof *answers);require(answers!=NULL&&fread(answers,sizeof *answers,prod_seconds+1,f)==prod_seconds+1&&fgetc(f)==EOF,"oracle payload");require(fclose(f)==0,"oracle close");history();}
static void expected_detail(Rows *r,int q,int64_t id,size_t seq){
 if(q==0){Cell row[FIELDS];web_event(id,row);r->rows=1;r->columns=5;r->cells[0][0]=row[2];r->cells[0][1]=row[3];r->cells[0][2]=row[4];r->cells[0][3]=row[5];r->cells[0][4]=integer(metric_at(id,seq));}
 else {r->rows=2;r->columns=4;for(int j=0;j<2;j++){Cell row[FIELDS];int64_t key=(id/2)*2+j;web_event(key,row);r->cells[j][0]=row[0];r->cells[j][1]=row[4];r->cells[j][2]=row[5];r->cells[j][3]=integer(metric_at(key,seq));}}
}
static pthread_mutex_t gate=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed=PTHREAD_COND_INITIALIZER;
static uint64_t next_ticket,serving;
static size_t published;
static _Atomic int finished;
static Db shared_db;
static double epoch;
static const char *database_path;
static int use_column;
static void sleep_until(double due){for(;;){double remaining=due-now();if(remaining<=0)return;struct timespec t={(time_t)remaining,(long)((remaining-(time_t)remaining)*1e9)};nanosleep(&t,NULL);}}
static void enter_queue(void){pthread_mutex_lock(&gate);uint64_t mine=next_ticket++;while(serving!=mine)pthread_cond_wait(&changed,&gate);}
static void leave_queue(void){serving++;pthread_cond_broadcast(&changed);pthread_mutex_unlock(&gate);}
static size_t journal_generation(Db *db){
 Rows *r=calloc(1,sizeof *r);require(r!=NULL,"journal check");query(db,"SELECT COUNT(*),SUM(batch_id),SUM(last_id) FROM ingestion_batches",r);size_t n=(size_t)r->cells[0][0].integer;require(n<=prod_seconds,"journal generation range");
 if(n){require(r->cells[0][1].tag==1&&r->cells[0][1].integer==(int64_t)(n*(n+1)/2),"journal sequence sum");require(r->cells[0][2].tag==1&&r->cells[0][2].integer==(int64_t)n*(prod_initial-1)+(int64_t)prod_batch*(int64_t)(n*(n+1)/2),"journal row-boundary sum");}
 query(db,"SELECT COUNT(*) FROM events",r);require(r->cells[0][0].integer==prod_initial+(int64_t)n*(int64_t)prod_batch,"event/journal atomicity");free(r);return n;
}
/* Fault-injection hold is validation-only; the formal runner clears it. */
static void injection_hold(size_t seq,const char *phase){
 const char *us=getenv("SOAK_TEST_PHASE_PAUSE_US"),*name=getenv("SOAK_TEST_PAUSE_PHASE");
 if(us&&name&&seq==prod_seconds/2+1&&strcmp(name,phase)==0){long n=strtol(us,NULL,10);require(n>=0&&n<=1000000,"injection pause bounds");struct timespec t={0,n*1000};nanosleep(&t,NULL);}
}
static void *writer(void *unused){
 (void)unused;Stmt ins={0},upd={0},marker={0};char sql[2048];insert_sql(sql);enter_queue();prepare(&shared_db,sql,&ins);prepare(&shared_db,"UPDATE events SET duration_ms=? WHERE id=?",&upd);prepare(&shared_db,"INSERT INTO ingestion_batches VALUES(?,?)",&marker);leave_queue();
 for(size_t seq=published+1;seq<=prod_seconds;seq++){
  double due=epoch+(double)(seq-1);sleep_until(due);double arrived=now();enter_queue();double started=now();
  query(&shared_db,"BEGIN",NULL);append(&shared_db,&ins,prod_initial+(int64_t)(seq-1)*(int64_t)prod_batch,(int64_t)prod_batch);
  for(size_t j=0;j<2;j++){Update u=updates[(seq-1)*2+j];Cell args[2]={integer(u.value),integer(u.id)};execute(&shared_db,&upd,args,2,NULL);}
  Cell mark[2]={integer((int64_t)seq),integer(prod_initial+(int64_t)seq*(int64_t)prod_batch-1)};execute(&shared_db,&marker,mark,2,NULL);
  printf("{\"type\":\"phase\",\"seq\":%zu,\"phase\":\"before_commit\",\"service_started\":%.17g}\n",seq,started-epoch);injection_hold(seq,"before_commit");
  double cs=now();query(&shared_db,"COMMIT",NULL);double commit=now()-cs;published=seq;printf("{\"type\":\"phase\",\"seq\":%zu,\"phase\":\"after_commit\",\"service_started\":%.17g}\n",seq,started-epoch);injection_hold(seq,"after_commit");double maintenance=0;
#if defined(DB_OPENDB)
  if(use_column&&seq%10==0){double m=now();odb_ok(odb_refresh_column_snapshot(shared_db.db,"events"));maintenance=now()-m;}
#endif
  double end=now();leave_queue();
  printf("{\"type\":\"ack\",\"seq\":%zu,\"scheduled\":%.9g,\"arrival_late\":%.9g,\"queue_seconds\":%.9g,\"service_seconds\":%.9g,\"commit_seconds\":%.9g,\"maintenance_seconds\":%.9g,\"latency_seconds\":%.9g}\n",seq,due-epoch,arrived-due,started-arrived,end-started,commit,maintenance,end-due);
 }
 enter_queue();destroy(&ins);destroy(&upd);destroy(&marker);leave_queue();return NULL;
}
typedef struct {int worker;double offset,period;size_t count,start;} Reader;
static void *reader(void *pointer){
 Reader *a=pointer;Stmt stmts[8];Rows *actual=calloc(1,sizeof *actual),*expected=calloc(1,sizeof *expected);require(actual&&expected,"reader output allocation");
 enter_queue();for(int q=0;q<8;q++)prepare(&shared_db,sqls[q],&stmts[q]);leave_queue();
 for(size_t i=a->start;i<a->count;i++){
  int q=a->worker==0?0:1+(int)((i+(a->worker-1)*3)%7);double due=epoch+a->offset+(double)i*a->period;sleep_until(due);double arrived=now();
  int64_t point=i%10==0?updates[((i/10)%prod_seconds)*2].id:random_id(i,UINT64_C(0x222222))%prod_initial;
  Cell args[3]={integer(0),integer(report_low()),integer(report_high())};size_t n=q==0||q>=3?1:q==2?3:0;
  if(q==0)args[0]=integer(point);if(q==7)args[0]=integer(random_id((uint64_t)(point/2),UINT64_C(0x987654321)));
  enter_queue();double started=now();size_t generation=published;
  read_query(&shared_db,&stmts[q],args,n,actual,q);
  if(q==0||q==7)expected_detail(expected,q,point,generation);else unpack_oracle(expected,generation,q);
  equal_rows(actual,expected);double end=now();leave_queue();
  printf("{\"type\":\"query\",\"worker\":%d,\"index\":%zu,\"query\":%d,\"generation\":%zu,\"scheduled\":%.9g,\"arrival_late\":%.9g,\"queue_seconds\":%.9g,\"service_seconds\":%.9g,\"latency_seconds\":%.9g}\n",a->worker,i,q,generation,due-epoch,arrived-due,started-arrived,end-started,end-due);
 }
 enter_queue();for(int q=0;q<8;q++)destroy(&stmts[q]);leave_queue();free(actual);free(expected);return NULL;
}
static void *sampler(void *unused){(void)unused;sleep_until(epoch);double elapsed=now()-epoch;size_t i=elapsed>0?(size_t)elapsed/5:0;while(!atomic_load(&finished)){
 struct mach_task_basic_info info;mach_msg_type_number_t n=MACH_TASK_BASIC_INFO_COUNT;require(task_info(mach_task_self(),MACH_TASK_BASIC_INFO,(task_info_t)&info,&n)==KERN_SUCCESS,"RSS task info");
 printf("{\"type\":\"memory\",\"elapsed\":%.9g,\"rss_bytes\":%llu,\"peak_rss_bytes\":%llu,\"db_wal_bytes\":%llu}\n",now()-epoch,(unsigned long long)info.resident_size,(unsigned long long)rss(),(unsigned long long)web_disk(database_path));i++;sleep_until(epoch+(double)i*5);}
 return NULL;}
static void verify_state(Db *db,size_t generation,int dump){
 Stmt statements[8];Rows *actual=calloc(1,sizeof *actual),*expected=calloc(1,sizeof *expected);require(actual&&expected,"verification outputs");
 for(int q=0;q<8;q++)prepare(db,sqls[q],&statements[q]);
 for(int q=0;q<8;q++){Cell args[3]={integer(0),integer(report_low()),integer(report_high())};size_t n=q==0||q>=3?1:q==2?3:0;if(q==0)args[0]=integer(2);if(q==7)args[0]=integer(random_id(1,UINT64_C(0x987654321)));
  read_query(db,&statements[q],args,n,actual,q);if(q==0||q==7)expected_detail(expected,q,2,generation);else unpack_oracle(expected,generation,q);equal_rows(actual,expected);if(dump)dump_rows(q,actual);destroy(&statements[q]);}
 Stmt point={0};prepare(db,sqls[0],&point);for(size_t j=0;j<generation*2;j++){int64_t id=updates[j].id;Cell arg=integer(id);execute(db,&point,&arg,1,actual);expected_detail(expected,0,id,generation);equal_rows(actual,expected);}destroy(&point);free(actual);free(expected);
}
static void soak(const char *path,const char *oracle_path){
 database_path=path;load_answers(oracle_path);double os=now();open_db(&shared_db,path,0);double open_seconds=now()-os;published=journal_generation(&shared_db);
 const char *min_ack=getenv("SOAK_MIN_ACK"),*max_ack=getenv("SOAK_MAX_GENERATION");
 if(min_ack)require(published>=strtoull(min_ack,NULL,10),"lost acknowledged commit");if(max_ack)require(published<=strtoull(max_ack,NULL,10),"more than one unacknowledged commit");
 Reader args[3]={{0,0.05,0.1,prod_seconds*10},{1,0.25,4,(prod_seconds+3)/4},{2,2.25,4,prod_seconds>2?(prod_seconds+1)/4:0}};
 for(int i=0;i<3;i++){char key[40];snprintf(key,sizeof key,"SOAK_READER_START_%d",i);const char *v=getenv(key);if(v)args[i].start=strtoull(v,NULL,10);require(args[i].start<=args[i].count,"reader resume index");}
 const char *configured_epoch=getenv("SOAK_EPOCH");epoch=configured_epoch?strtod(configured_epoch,NULL):now()+1;
 printf("{\"type\":\"ready\",\"epoch\":%.17g,\"elapsed\":%.9g,\"recovered_generation\":%zu,\"open_seconds\":%.9g}\n",epoch,now()-epoch,published,open_seconds);
 pthread_t w,r[3],m;pthread_attr_t attr;pthread_attr_init(&attr);pthread_attr_setstacksize(&attr,8*1024*1024);
 require(pthread_create(&w,&attr,writer,NULL)==0,"writer thread");for(int i=0;i<3;i++)require(pthread_create(&r[i],&attr,reader,&args[i])==0,"reader thread");require(pthread_create(&m,&attr,sampler,NULL)==0,"sampler thread");pthread_attr_destroy(&attr);
 pthread_join(w,NULL);for(int i=0;i<3;i++)pthread_join(r[i],NULL);double jobs_end=now();atomic_store(&finished,1);pthread_join(m,NULL);
 double cp=now();checkpoint(&shared_db);cp=now()-cp;double close=now();close_db(&shared_db);close=now()-close;
 uint64_t measured_peak=rss();double reopen=now();open_db(&shared_db,path,0);reopen=now()-reopen;verify_state(&shared_db,prod_seconds,0);close_db(&shared_db);
 printf("{\"type\":\"summary\",\"engine\":\"%s\",\"mode\":\"concurrent_requests_fifo_serial_service\",\"native_overlap\":false,\"column\":%s,\"duration_seconds\":%zu,\"jobs_wall_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"reopen_seconds\":%.9g,\"final_rows\":%lld,\"commits\":%zu,\"peak_rss_bytes\":%llu,\"file_bytes\":%llu,\"verified\":true}\n",ENGINE,use_column?"true":"false",prod_seconds,jobs_end-epoch,cp,close,reopen,(long long)(prod_initial+(int64_t)prod_seconds*(int64_t)prod_batch),published,(unsigned long long)measured_peak,(unsigned long long)file_size(path));
}
static void convert(const char *path){
#if defined(DB_OPENDB)
 uint64_t before=file_size(path);Db db={0};double start=now();open_db(&db,path,0);double opened=now()-start;start=now();odb_ok(odb_refresh_column_snapshot(db.db,"events"));double build=now()-start;start=now();checkpoint(&db);close_db(&db);double closed=now()-start;printf("{\"type\":\"conversion\",\"open_seconds\":%.9g,\"snapshot_seconds\":%.9g,\"checkpoint_close_seconds\":%.9g,\"total_seconds\":%.9g,\"before_bytes\":%llu,\"after_bytes\":%llu}\n",opened,build,closed,opened+build+closed,(unsigned long long)before,(unsigned long long)file_size(path));
#else
 (void)path;fail("column conversion is OpenDB-only");
#endif
}
static void recover_verify(const char *path,const char *oracle_path){load_answers(oracle_path);Db db={0};double start=now();open_db(&db,path,0);double reopened=now()-start;Rows *r=calloc(1,sizeof *r);query(&db,"SELECT COUNT(*) FROM events",r);int64_t count=r->cells[0][0].integer;free(r);require(count>=prod_initial&&(count-prod_initial)%(int64_t)prod_batch==0,"atomic batch count after recovery");size_t seq=(size_t)((count-prod_initial)/(int64_t)prod_batch);require(seq<=prod_seconds,"recovered generation outside contract");require(journal_generation(&db)==seq,"recovery journal");verify_state(&db,seq,1);close_db(&db);printf("{\"type\":\"recovery\",\"engine\":\"%s\",\"generation\":%zu,\"reopen_seconds\":%.9g,\"verified\":true}\n",ENGINE,seq,reopened);}
static void native_probe(const char *path,const char *oracle_path);
static void verify_full(const char *path,const char *oracle_path);

int main(int argc,char **argv){
 require(argc==7,"production <oracle|write|fixture|convert|soak|verify|native-probe> path initial_rows seconds column oracle_file");setvbuf(stdout,NULL,_IOLBF,0);prod_initial=strtoll(argv[3],NULL,10);prod_seconds=strtoull(argv[4],NULL,10);use_column=atoi(argv[5]);require(prod_initial>=1000&&prod_initial%1000==0&&prod_seconds>=1&&prod_seconds<=7200,"production dimensions");init_urls();
 if(strcmp(argv[1],"oracle")==0)oracle_file(argv[2]);else if(strcmp(argv[1],"write")==0)write_web(argv[2],prod_initial);else if(strcmp(argv[1],"write-column")==0){
#if defined(DB_OPENDB)
 bootstrap_column=1;write_web(argv[2],prod_initial);
#else
 fail("incremental column bootstrap is OpenDB-only");
#endif
 }else if(strcmp(argv[1],"fixture")==0)fixture(1000,strtoll(argv[6],NULL,10));else if(strcmp(argv[1],"convert")==0)convert(argv[2]);else if(strcmp(argv[1],"soak")==0)soak(argv[2],argv[6]);else if(strcmp(argv[1],"verify")==0)recover_verify(argv[2],argv[6]);else if(strcmp(argv[1],"native-probe")==0)native_probe(argv[2],argv[6]);else if(strcmp(argv[1],"verify-full")==0)verify_full(argv[2],argv[6]);else fail("unknown production mode");return 0;
}

#if !defined(DB_OPENDB)
#include <sched.h>
typedef struct {Db *db;_Atomic int *started;size_t batches;double begin[5],end[5];} ProbeWriter;
static void *probe_writer(void *pointer){ProbeWriter *p=pointer;Stmt ins={0},upd={0},marker={0};char sql[2048];insert_sql(sql);prepare(p->db,sql,&ins);prepare(p->db,"UPDATE events SET duration_ms=? WHERE id=?",&upd);prepare(p->db,"INSERT INTO ingestion_batches VALUES(?,?)",&marker);while(!atomic_load(p->started))sched_yield();
 for(size_t seq=1;seq<=p->batches;seq++){p->begin[seq-1]=now();query(p->db,"BEGIN",NULL);append(p->db,&ins,prod_initial+(int64_t)(seq-1)*(int64_t)prod_batch,(int64_t)prod_batch);for(size_t j=0;j<2;j++){Update u=updates[(seq-1)*2+j];Cell args[2]={integer(u.value),integer(u.id)};execute(p->db,&upd,args,2,NULL);}Cell mark[2]={integer((int64_t)seq),integer(prod_initial+(int64_t)seq*(int64_t)prod_batch-1)};execute(p->db,&marker,mark,2,NULL);query(p->db,"COMMIT",NULL);p->end[seq-1]=now();}
 destroy(&ins);destroy(&upd);destroy(&marker);return NULL;}
#endif
static void native_probe(const char *path,const char *oracle_path){
 Db writer_db={0};open_db(&writer_db,path,0);
#if defined(DB_OPENDB)
 (void)oracle_path;odb_database *other=NULL;int32_t status=odb_open(path,&other);require(status==ODB_LOCKED&&other==NULL,"OpenDB native concurrency probe expected exclusive lock rejection");close_db(&writer_db);
 printf("{\"type\":\"native_probe\",\"engine\":\"OpenDB\",\"supported\":false,\"status\":%d,\"reason\":\"exclusive file lock; same-handle calls require synchronization\"}\n",status);
#else
 load_answers(oracle_path);Db read_db={0};
#if defined(DB_DUCKDB)
 read_db.db=writer_db.db;require(duckdb_connect(writer_db.db,&read_db.conn)==DuckDBSuccess,"independent reader connection");
#else
 open_db(&read_db,path,0);
#endif
 Rows *actual=calloc(1,sizeof *actual),*expected=calloc(1,sizeof *expected);require(actual&&expected,"native probe outputs");query(&read_db,"BEGIN",NULL);query(&read_db,"SELECT COUNT(*) FROM events",actual);require(actual->cells[0][0].integer==prod_initial,"snapshot initial count");Stmt uv={0};prepare(&read_db,sqls[1],&uv);_Atomic int started=0;ProbeWriter w={.db=&writer_db,.started=&started,.batches=prod_seconds<3?prod_seconds:3};pthread_t thread;require(pthread_create(&thread,NULL,probe_writer,&w)==0,"native writer thread");double begin[16],end[16];unpack_oracle(expected,0,1);
 atomic_store(&started,1);for(int i=0;i<16;i++){begin[i]=now();read_query(&read_db,&uv,NULL,0,actual,1);equal_rows(actual,expected);end[i]=now();}pthread_join(thread,NULL);int overlap=0;for(size_t j=0;j<w.batches;j++)for(int i=0;i<16;i++)if(begin[i]<w.end[j]&&w.begin[j]<end[i])overlap=1;
 query(&read_db,"SELECT COUNT(*) FROM events",actual);require(actual->cells[0][0].integer==prod_initial,"reader snapshot changed across concurrent commits");query(&read_db,"ROLLBACK",NULL);query(&read_db,"SELECT COUNT(*) FROM events",actual);require(actual->cells[0][0].integer==prod_initial+(int64_t)w.batches*(int64_t)prod_batch,"reader did not observe committed rows after snapshot ended");destroy(&uv);
#if defined(DB_DUCKDB)
 duckdb_disconnect(&read_db.conn);
#else
 close_db(&read_db);
#endif
 verify_state(&writer_db,w.batches,0);checkpoint(&writer_db);close_db(&writer_db);require(overlap,"native calls did not overlap: retry probe rather than claim concurrency");
 printf("{\"type\":\"native_probe\",\"engine\":\"%s\",\"supported\":true,\"actual_call_overlap\":true,\"snapshot_stable\":true,\"ack_visible_after_reader_transaction\":true,\"commits\":%zu,",ENGINE,w.batches);samples("read_start",begin,16);printf(",");samples("read_end",end,16);printf(",");samples("write_start",w.begin,w.batches);printf(",");samples("write_end",w.end,w.batches);printf("}\n");free(actual);free(expected);
#endif
}

typedef struct {size_t generation;int64_t total,count;unsigned char *seen;} FullCheck;
static void check_row(FullCheck *state,Cell actual[FIELDS]){
 require(actual[0].tag==1&&actual[0].integer>=0&&actual[0].integer<state->total,"full verification row ID");int64_t id=actual[0].integer;size_t byte=(size_t)id/8;unsigned char mask=(unsigned char)(1u<<(id%8));require(!(state->seen[byte]&mask),"duplicate heap row ID");state->seen[byte]|=mask;
 Cell expected[FIELDS];web_event(id,expected);expected[9]=integer(metric_at(id,state->generation));for(int c=0;c<FIELDS;c++)equal_cell(actual[c],expected[c]);state->count++;
}
#if defined(DB_OPENDB)
static int32_t full_callback(void *context,const odb_result *result){FullCheck *state=context;size_t rows,cols;uint64_t affected;odb_ok(odb_result_shape(result,&rows,&cols,&affected));require(cols==FIELDS,"full row width");for(size_t i=0;i<rows;i++){odb_row *row=NULL;odb_ok(odb_result_row(result,i,&row));Cell actual[FIELDS];for(size_t c=0;c<FIELDS;c++){odb_value v={0};odb_ok(odb_row_value(row,c,&v));actual[c]=null_value();if(v.tag==ODB_INTEGER)actual[c]=integer(v.integer);else if(v.tag==ODB_TEXT){require(v.len<sizeof actual[c].text,"full row string");actual[c].tag=2;memcpy(actual[c].text,v.data,v.len);actual[c].text[v.len]=0;}else require(v.tag==ODB_NULL,"full row type");}check_row(state,actual);odb_ok(odb_row_free(row));}return 0;}
#endif
static void verify_full(const char *path,const char *oracle_path){
 load_answers(oracle_path);Db db={0};double start=now();open_db(&db,path,0);double reopened=now()-start;Rows *count=calloc(1,sizeof *count);query(&db,"SELECT COUNT(*) FROM events",count);int64_t total=count->cells[0][0].integer;free(count);require(total>=prod_initial&&(total-prod_initial)%(int64_t)prod_batch==0,"full verification atomic count");size_t generation=(size_t)((total-prod_initial)/(int64_t)prod_batch);require(generation<=prod_seconds,"full generation");require(journal_generation(&db)==generation,"full recovery journal");FullCheck state={.generation=generation,.total=total,.count=0,.seen=calloc(((size_t)total+7)/8,1)};require(state.seen!=NULL,"full verification bitmap");const char *sql="SELECT id,website,visitor_id,session_id,url,event_ts,event_day,country,referrer,duration_ms,device FROM events";start=now();
#if defined(DB_OPENDB)
 odb_statement *stmt=NULL;odb_ok(odb_prepare(db.db,sql,&stmt));odb_stream_options opts={.batch_rows=128,.memory_budget=64*1024*1024,.max_buffered_rows=100000,.callback=full_callback,.context=&state};uint64_t delivered;odb_ok(odb_statement_stream(db.db,stmt,NULL,0,&opts,&delivered));require(delivered==(uint64_t)total,"full stream row count");odb_ok(odb_statement_free(stmt));
#elif defined(DB_SQLITE)
 sqlite3_stmt *stmt=NULL;require(sqlite3_prepare_v2(db.db,sql,-1,&stmt,NULL)==SQLITE_OK,"full SQLite prepare");int status;while((status=sqlite3_step(stmt))==SQLITE_ROW){Cell actual[FIELDS];for(int c=0;c<FIELDS;c++){int tag=sqlite3_column_type(stmt,c);actual[c]=tag==SQLITE_NULL?null_value():tag==SQLITE_INTEGER?integer(sqlite3_column_int64(stmt,c)):text_value((const char*)sqlite3_column_text(stmt,c));}check_row(&state,actual);}require(status==SQLITE_DONE,"full SQLite scan");require(sqlite3_finalize(stmt)==SQLITE_OK,"full SQLite close");
#elif defined(DB_DUCKDB)
 duckdb_result result;require(duckdb_query(db.conn,sql,&result)==DuckDBSuccess,"full DuckDB query");require(duckdb_row_count(&result)==(idx_t)total,"full DuckDB row count");for(idx_t r=0;r<(idx_t)total;r++){Cell actual[FIELDS];for(idx_t c=0;c<FIELDS;c++){actual[c]=null_value();if(!duckdb_value_is_null(&result,c,r)){if(duckdb_column_type(&result,c)==DUCKDB_TYPE_VARCHAR){char *text=duckdb_value_varchar(&result,c,r);actual[c]=text_value(text);duckdb_free(text);}else actual[c]=integer(duckdb_value_int64(&result,c,r));}}check_row(&state,actual);}duckdb_destroy_result(&result);
#endif
 double elapsed=now()-start;require(state.count==total,"missing full row");verify_state(&db,generation,0);close_db(&db);free(state.seen);printf("{\"type\":\"full_verification\",\"engine\":\"%s\",\"rows_compared\":%lld,\"generation\":%zu,\"reopen_seconds\":%.9g,\"scan_seconds\":%.9g,\"verified\":true}\n",ENGINE,(long long)total,generation,reopened,elapsed);
}
