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
typedef struct { int tag; int64_t integer; char text[24]; } Cell;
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
static void event(int64_t id,Cell values[5]) {values[0]=integer(id);values[1]=integer(id%5);values[2]=id%11==0?null_value():text_value(countries[id%4]);values[3]=id%7==0?null_value():integer(id%97);values[4]=integer(id%12);}
static void samples(const char *name,const double *data,size_t count) {printf("\"%s\":[",name);for(size_t i=0;i<count;i++)printf("%s%.9g",i?",":"",data[i]);printf("]");}
static uint64_t file_size(const char *path) {struct stat s;require(stat(path,&s)==0,"stat database");return(uint64_t)s.st_size;}
static void write_single_workload(const char *path,int64_t rows,int64_t batch) {
 Db db={0};open_db(&db,path,1);query(&db,"CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,country TEXT,metric BIGINT,month INTEGER NOT NULL)",NULL);Stmt insert={0};prepare(&db,"INSERT INTO events VALUES(?,?,?,?,?)",&insert);
 double start=now();for(int64_t base=0;base<rows;base+=batch){query(&db,"BEGIN",NULL);int64_t end=base+batch<rows?base+batch:rows;for(int64_t id=base;id<end;id++){Cell values[5];event(id,values);execute(&db,&insert,values,5,NULL);}query(&db,"COMMIT",NULL);}double inserts=now()-start;destroy(&insert);
 start=now();checkpoint(&db);double checkpoint_seconds=now()-start;start=now();close_db(&db);double close_seconds=now()-start;
 printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"write\",\"rows\":%lld,\"batch_rows\":%lld,\"insert_commit_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"file_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",ENGINE,version(),(long long)rows,(long long)batch,inserts,checkpoint_seconds,close_seconds,(unsigned long long)file_size(path),(unsigned long long)rss());
}
/* Same SQL and transaction boundaries for all engines; no native appender. */
static int statement_rows(void) {
 const char *v=getenv("BENCH_STATEMENT_ROWS");int n=v?atoi(v):50;
 require(n==1||n==50,"statement rows must be 1 or 50");return n;
}
static void write_workload(const char *path,int64_t rows,int64_t batch) {
 if(statement_rows()==1){write_single_workload(path,rows,batch);return;}
 Db db={0};open_db(&db,path,1);query(&db,"CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,country TEXT,metric BIGINT,month INTEGER NOT NULL)",NULL);
 char sql[1024]="INSERT INTO events VALUES";
 for(int i=0;i<50;i++)strcat(sql,i?",(?,?,?,?,?)":"(?,?,?,?,?)");
 Stmt many={0},one={0};prepare(&db,sql,&many);prepare(&db,"INSERT INTO events VALUES(?,?,?,?,?)",&one);
 double start=now();
 for(int64_t base=0;base<rows;base+=batch){query(&db,"BEGIN",NULL);int64_t end=base+batch<rows?base+batch:rows;
  for(int64_t id=base;id<end;){size_t n=(end-id>=50)?50:1;Cell values[250];for(size_t r=0;r<n;r++)event(id+(int64_t)r,values+r*5);execute(&db,n==50?&many:&one,values,n*5,NULL);id+=(int64_t)n;}
  query(&db,"COMMIT",NULL);
 }
 double inserts=now()-start;destroy(&many);destroy(&one);
 start=now();checkpoint(&db);double cp=now()-start;start=now();close_db(&db);double close=now()-start;
 printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"write\",\"rows\":%lld,\"batch_rows\":%lld,\"statement_rows\":50,\"insert_commit_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"file_bytes\":%llu,\"peak_rss_bytes\":%llu}\n",ENGINE,version(),(long long)rows,(long long)batch,inserts,cp,close,(unsigned long long)file_size(path),(unsigned long long)rss());
}
static int better(Cell metric,int64_t id,Cell other,int64_t other_id) {if(metric.tag!=other.tag)return metric.tag!=0;if(metric.tag&&metric.integer!=other.integer)return metric.integer>other.integer;return id<other_id;}
static void expected_analytics(int64_t total,Rows *grouped,Rows *distinct,Rows *trend,Rows *top) {
 int64_t counts[5][4]={{0}},month[12]={0};unsigned char seen[5][97]={{0}},all[97]={0};int64_t all_n=0,all_sum=0,all_distinct=0,all_nonnull=0;
 top->rows=0;top->columns=2;
 for(int64_t id=0;id<total;id++){if(id%5!=2)continue;Cell row[5];event(id,row);int c=row[2].tag?(int)(id%4)+1:0;counts[c][0]++;all_n++;month[id%12]++;if(row[3].tag){int m=(int)row[3].integer;counts[c][1]++;counts[c][3]+=m;all_nonnull++;all_sum+=m;if(!seen[c][m]){seen[c][m]=1;counts[c][2]++;}if(!all[m]){all[m]=1;all_distinct++;}}
  size_t pos=0;while(pos<top->rows&&!better(row[3],id,top->cells[pos][1],top->cells[pos][0].integer))pos++;if(pos<10){if(top->rows<10)top->rows++;for(size_t j=top->rows-1;j>pos;j--){top->cells[j][0]=top->cells[j-1][0];top->cells[j][1]=top->cells[j-1][1];}top->cells[pos][0]=integer(id);top->cells[pos][1]=row[3];}}
 int order[]={0,2,3,1,4};grouped->rows=0;grouped->columns=5;for(size_t i=0;i<5;i++){int c=order[i];if(!counts[c][0])continue;size_t r=grouped->rows++;grouped->cells[r][0]=c?text_value(countries[c-1]):null_value();for(size_t j=0;j<3;j++)grouped->cells[r][j+1]=integer(counts[c][j]);grouped->cells[r][4]=counts[c][1]?integer(counts[c][3]):null_value();}
 distinct->rows=1;distinct->columns=3;distinct->cells[0][0]=integer(all_n);distinct->cells[0][1]=integer(all_distinct);distinct->cells[0][2]=all_nonnull?integer(all_sum):null_value();trend->rows=0;trend->columns=2;for(size_t m=0;m<12;m++)if(month[m]){size_t r=trend->rows++;trend->cells[r][0]=integer((int64_t)m);trend->cells[r][1]=integer(month[m]);}
}
static void read_workload(const char *path,int64_t rows,size_t repeats,size_t probes) {
 Db db={0};double opened=now();open_db(&db,path,0);double open_seconds=now()-opened;Rows actual,total={0};total.rows=total.columns=1;total.cells[0][0]=integer(rows);query(&db,"SELECT COUNT(*) FROM events",&actual);equal_rows(&actual,&total);
 Stmt point={0},range={0},group={0},distinct={0},trend={0},top={0};prepare(&db,"SELECT country,metric,website,month FROM events WHERE id=?",&point);prepare(&db,"SELECT id,metric FROM events WHERE id>=? AND id<? ORDER BY id",&range);
 prepare(&db,"SELECT country,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE website=? GROUP BY country ORDER BY country NULLS FIRST",&group);prepare(&db,"SELECT COUNT(*),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE website=?",&distinct);prepare(&db,"SELECT month,COUNT(*) AS visits FROM events WHERE website=? GROUP BY month ORDER BY month LIMIT 12",&trend);prepare(&db,"SELECT id,metric FROM events WHERE website=? ORDER BY metric DESC NULLS LAST,id ASC LIMIT 10",&top);
 double *point_samples=calloc(probes,sizeof(double)),*range_samples=calloc(repeats,sizeof(double)),*group_samples=calloc(repeats,sizeof(double)),*distinct_samples=calloc(repeats,sizeof(double)),*trend_samples=calloc(repeats,sizeof(double)),*top_samples=calloc(repeats,sizeof(double));require(point_samples&&range_samples&&group_samples&&distinct_samples&&trend_samples&&top_samples,"sample allocation");
 for(size_t p=0;p<probes;p++){int64_t id=((int64_t)p*7919)%rows;Cell key=integer(id),data[5];event(id,data);Rows expected={.rows=1,.columns=4};expected.cells[0][0]=data[2];expected.cells[0][1]=data[3];expected.cells[0][2]=data[1];expected.cells[0][3]=data[4];double start=now();execute(&db,&point,&key,1,&actual);equal_rows(&actual,&expected);point_samples[p]=now()-start;}
 Rows expected_group,expected_distinct,expected_trend,expected_top;expected_analytics(rows,&expected_group,&expected_distinct,&expected_trend,&expected_top);Cell site=integer(2);
 int64_t low=rows/2,high=low+100<rows?low+100:rows;Rows expected_range={.rows=(size_t)(high-low),.columns=2};for(int64_t id=low;id<high;id++){Cell values[5];event(id,values);expected_range.cells[id-low][0]=values[0];expected_range.cells[id-low][1]=values[3];}Cell bounds[2]={integer(low),integer(high)};
 for(size_t n=0;n<repeats;n++){double start=now();execute(&db,&range,bounds,2,&actual);equal_rows(&actual,&expected_range);range_samples[n]=now()-start;start=now();execute(&db,&group,&site,1,&actual);equal_rows(&actual,&expected_group);group_samples[n]=now()-start;start=now();execute(&db,&distinct,&site,1,&actual);equal_rows(&actual,&expected_distinct);distinct_samples[n]=now()-start;start=now();execute(&db,&trend,&site,1,&actual);equal_rows(&actual,&expected_trend);trend_samples[n]=now()-start;start=now();execute(&db,&top,&site,1,&actual);equal_rows(&actual,&expected_top);top_samples[n]=now()-start;}
 destroy(&point);destroy(&range);destroy(&group);destroy(&distinct);destroy(&trend);destroy(&top);close_db(&db);
 printf("{\"engine\":\"%s\",\"version\":\"%s\",\"mode\":\"read\",\"rows\":%lld,\"open_seconds\":%.9g,\"peak_rss_bytes\":%llu,\"file_bytes\":%llu,",ENGINE,version(),(long long)rows,open_seconds,(unsigned long long)rss(),(unsigned long long)file_size(path));samples("point_seconds",point_samples,probes);printf(",");samples("range_seconds",range_samples,repeats);printf(",");samples("group_seconds",group_samples,repeats);printf(",");samples("distinct_seconds",distinct_samples,repeats);printf(",");samples("trend_seconds",trend_samples,repeats);printf(",");samples("topk_seconds",top_samples,repeats);printf("}\n");free(point_samples);free(range_samples);free(group_samples);free(distinct_samples);free(trend_samples);free(top_samples);
}
int main(int argc,char **argv) {if(argc!=7){fprintf(stderr,"usage: native_compare <write|read> <file> <rows> <batch> <repeats> <probes>\n");return 2;}int64_t rows=strtoll(argv[3],NULL,10),batch=strtoll(argv[4],NULL,10);size_t repeats=(size_t)strtoull(argv[5],NULL,10),probes=(size_t)strtoull(argv[6],NULL,10);require(rows>0&&batch>0&&repeats>0&&probes>0,"positive workload dimensions required");if(strcmp(argv[1],"write")==0)write_workload(argv[2],rows,batch);else if(strcmp(argv[1],"read")==0)read_workload(argv[2],rows,repeats,probes);else fail("invalid mode");return 0;}
