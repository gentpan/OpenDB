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
static int64_t visitor_index(int64_t id){int64_t s=id/2;return s%5==0?s%50003:s%VISITORS;}
static int site_of(int64_t v){int b=(int)(v%10);return b<3?0:1+(b-3)%4;}
static int url_of(int64_t id){return id%10<8?(int)((id*17)%32):32+(int)((id*97)%20011);}
static int country_of(int64_t v){return v%29==0?0:1+(int)(v%8);}
static int ref_of(int64_t s){return s%3==0?0:1+(int)(s%4);}
static int64_t timestamp_of(int64_t id){return BASE_MS+((id/2*37)%(7*86400-60))*1000+(id%2)*7000;}
static int64_t metric_of(int64_t id){for(size_t j=applied_updates;j>0;j--)if(override_id[j-1]==id)return duration_override[j-1];return(id*17)%60000;}
static void web_event(int64_t id,Cell out[FIELDS]){
 int64_t s=id/2,v=visitor_index(id),ts=timestamp_of(id);int c=country_of(v),r=ref_of(s);
 out[0]=integer(id);out[1]=integer(site_of(v));out[2]=integer(INT64_C(10000000000)+v*104729);out[3]=integer(INT64_C(20000000000)+s*7919);out[4]=text_value(url_text[url_of(id)]);out[5]=integer(ts);out[6]=integer(ts/86400000);out[7]=c?text_value(web_countries[c-1]):null_value();out[8]=r?text_value(refs[r-1]):null_value();out[9]=integer(metric_of(id));out[10]=integer(v%3);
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
 if(ts>=BASE_MS+5*INT64_C(86400000)&&ts<BASE_MS+7*INT64_C(86400000)){wpv++;sum+=metric_of(id);if(!seen_window[v]){seen_window[v]=1;wuv++;}if(!seen_sessions[sid]){seen_sessions[sid]=1;ws++;}}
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
static void write_web(const char *path,int64_t rows){Db db={0};open_db(&db,path,1);query(&db,"CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,visitor_id BIGINT NOT NULL,session_id BIGINT NOT NULL,url TEXT NOT NULL,event_ts BIGINT NOT NULL,event_day BIGINT NOT NULL,country TEXT,referrer TEXT,duration_ms BIGINT NOT NULL,device INTEGER NOT NULL)",NULL);char sql[2048];insert_sql(sql);Stmt stmt={0};prepare(&db,sql,&stmt);uint64_t peak=web_disk(path);double start=now();for(int64_t id=0;id<rows;id+=1000){query(&db,"BEGIN",NULL);append(&db,&stmt,id,rows-id<1000?rows-id:1000);query(&db,"COMMIT",NULL);uint64_t disk=web_disk(path);if(disk>peak)peak=disk;}double elapsed=now()-start;destroy(&stmt);start=now();checkpoint(&db);double cp=now()-start;start=now();close_db(&db);double closed=now()-start;printf("{\"engine\":\"%s\",\"mode\":\"write\",\"rows\":%lld,\"statement_rows\":20,\"batch_rows\":1000,\"insert_commit_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"file_bytes\":%llu,\"peak_db_wal_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",ENGINE,(long long)rows,elapsed,cp,closed,(unsigned long long)file_size(path),(unsigned long long)peak,(unsigned long long)rss());}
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
int main(int argc,char **argv){require(argc==7,"web <write|read|mixed-heap|mixed-column|fixture> file rows repeats steps unused");init_urls();int64_t rows=strtoll(argv[3],NULL,10);size_t repeats=strtoull(argv[4],NULL,10),steps=strtoull(argv[5],NULL,10);require(rows>=1000&&rows%20==0&&repeats>0&&steps<=30,"dimensions");if(strcmp(argv[1],"write")==0)write_web(argv[2],rows);else if(strcmp(argv[1],"fixture")==0)fixture(rows,strtoll(argv[6],NULL,10));else if(strcmp(argv[1],"verify-history")==0){for(size_t j=0;j<steps;j++){override_id[j]=40*(int64_t)((j*131)%(size_t)(rows/40))+2;duration_override[j]=(int64_t)((j*997+1234)%60000);}applied_updates=steps;dump_results=1;read_web(argv[2],rows+(int64_t)steps*1000,1,0,0);}else if(strcmp(argv[1],"verify")==0){dump_results=1;read_web(argv[2],rows,1,0,0);}else if(strcmp(argv[1],"read")==0)read_web(argv[2],rows,repeats,0,0);else read_web(argv[2],rows,repeats,steps,strcmp(argv[1],"mixed-column")==0);return 0;}
