#include "opendb.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>

#define CHECK(call) do { int32_t status=(call); if(status!=ODB_OK) { \
    char error[512]; odb_error_message(error,sizeof error); \
    fprintf(stderr,"%s: %s (%d)\n",#call,error,status); return 1; } } while(0)

static int32_t receive(void *opaque,const odb_result *result) {
    size_t *received=opaque,rows=0,columns=0;uint64_t affected=0;
    assert(odb_result_shape(result,&rows,&columns,&affected)==ODB_OK);
    assert(rows==1&&columns==3&&affected==0);
    odb_row *row=NULL;odb_value value={0};
    assert(odb_result_row(result,0,&row)==ODB_OK);
    assert(odb_row_value(row,0,&value)==ODB_OK&&value.tag==ODB_INTEGER&&value.integer==2);
    assert(odb_row_value(row,1,&value)==ODB_OK&&value.tag==ODB_FLOAT&&value.floating==50.0);
    assert(odb_row_value(row,2,&value)==ODB_OK&&value.tag==ODB_FLOAT&&value.floating==25.0);
    assert(odb_row_free(row)==ODB_OK);(*received)++;return 0;
}
int main(int argc,char **argv) {
    if(argc!=2)return 2;
    odb_database *db=NULL;odb_result *result=NULL;odb_statement *statement=NULL;
    CHECK(odb_create(argv[1],&db));
    CHECK(odb_execute(db,"CREATE TABLE events(id INTEGER PRIMARY KEY,session_id TEXT,timestamp INTEGER)",NULL,0,&result));
    CHECK(odb_result_free(result));result=NULL;
    CHECK(odb_execute(db,"INSERT INTO events VALUES(1,'a',100),(2,'a',150),(3,'b',200)",NULL,0,&result));
    CHECK(odb_result_free(result));result=NULL;
    const char *sql="WITH visits AS(SELECT session_id,count(*) AS pv,max(timestamp)-min(timestamp) AS dur FROM events WHERE timestamp>=? GROUP BY session_id) SELECT count(*),100.0*sum(CASE WHEN pv=1 THEN 1 ELSE 0 END)/count(*),avg(dur) FROM visits";
    CHECK(odb_prepare(db,sql,&statement));
    size_t count=0;CHECK(odb_statement_parameter_count(statement,&count));assert(count==1);
    odb_value parameter={.tag=ODB_INTEGER,.integer=0};
    CHECK(odb_statement_execute(db,statement,&parameter,1,&result));
    size_t received=0;assert(receive(&received,result)==0&&received==1);
    CHECK(odb_result_free(result));result=NULL;
    odb_stream_options options={.memory_budget=1024*1024,.max_buffered_rows=100,.batch_rows=1,.callback=receive,.context=&received};
    uint64_t delivered=0;CHECK(odb_statement_stream(db,statement,&parameter,1,&options,&delivered));assert(received==2&&delivered==1);
    CHECK(odb_statement_free(statement));statement=NULL;
    CHECK(odb_begin(db));
    assert(odb_execute(db,"INSERT INTO events VALUES(4,'bad',300),(1,'duplicate',400) RETURNING id",NULL,0,&result)==ODB_INVALID&&result==NULL);
    CHECK(odb_execute(db,"INSERT INTO events VALUES(3,'changed',25) ON CONFLICT(id) DO UPDATE SET timestamp=events.timestamp+excluded.timestamp RETURNING id,timestamp",NULL,0,&result));
    size_t rows=0,columns=0;uint64_t affected=0;CHECK(odb_result_shape(result,&rows,&columns,&affected));assert(rows==1&&columns==2&&affected==1);
    odb_row *owned=NULL;CHECK(odb_result_row(result,0,&owned));
    CHECK(odb_result_free(result));result=NULL;
    CHECK(odb_commit(db));CHECK(odb_close(db));db=NULL;
    odb_value value={0};CHECK(odb_row_value(owned,1,&value));assert(value.tag==ODB_INTEGER&&value.integer==225);CHECK(odb_row_free(owned));
    CHECK(odb_open(argv[1],&db));
    CHECK(odb_execute(db,"SELECT count(*) FROM events",NULL,0,&result));
    CHECK(odb_result_row(result,0,&owned));CHECK(odb_row_value(owned,0,&value));assert(value.tag==ODB_INTEGER&&value.integer==3);
    CHECK(odb_row_free(owned));CHECK(odb_result_free(result));CHECK(odb_close(db));
    puts("PASS: C ABI relational CTE/aggregate/prepared/stream, UPSERT/RETURNING, statement savepoint, owned rows and reopen");return 0;
}
