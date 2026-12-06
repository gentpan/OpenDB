#include "opendb.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define CHECK(call) do { int32_t status=(call); if(status!=ODB_OK) { \
    char error[512]; odb_error_message(error,sizeof error); \
    fprintf(stderr,"%s: %s (%d)\n",#call,error,status); return 1; } } while(0)

struct context {
    size_t batches, rows;
    unsigned char seen[250];
    int stop_after, cancel_after;
    odb_cancellation *token;
    odb_row *kept;
};
static int32_t receive(void *opaque, const odb_result *batch) {
    struct context *ctx=opaque;
    size_t rows=0,columns=0; uint64_t affected=99;
    assert(odb_result_shape(batch,&rows,&columns,&affected)==ODB_OK);
    assert(rows>0 && rows<=17 && columns==2 && affected==0);
    odb_result_column_t column={0};
    assert(odb_result_column(batch,0,&column)==ODB_OK);
    assert(column.data_type==ODB_INTEGER && column.name_len==2 && memcmp(column.name,"id",2)==0);
    for(size_t index=0;index<rows;index++) {
        odb_row *row=NULL; odb_value id={0},name={0};
        assert(odb_result_row(batch,index,&row)==ODB_OK);
        assert(odb_row_value(row,0,&id)==ODB_OK);
        assert(id.tag==ODB_INTEGER && id.integer>=0 && id.integer<250);
        assert(ctx->seen[id.integer]==0); ctx->seen[id.integer]=1;
        char expected[40]; int length=snprintf(expected,sizeof expected,"event-%lld",(long long)id.integer);
        assert(odb_row_value(row,1,&name)==ODB_OK);
        assert(name.tag==ODB_TEXT && name.len==(size_t)length && memcmp(name.data,expected,name.len)==0);
        if(ctx->kept==NULL) ctx->kept=row; else assert(odb_row_free(row)==ODB_OK);
    }
    ctx->batches++; ctx->rows+=rows;
    if(ctx->cancel_after && ctx->batches==(size_t)ctx->cancel_after) assert(odb_cancellation_cancel(ctx->token)==ODB_OK);
    return ctx->stop_after && ctx->batches>=(size_t)ctx->stop_after;
}
int main(int argc,char **argv) {
    if(argc!=2) return 2;
    odb_database *db=NULL; odb_statement *insert=NULL; odb_result *result=NULL;
    CHECK(odb_create(argv[1],&db)); CHECK(odb_begin(db));
    CHECK(odb_execute(db,"CREATE TABLE events(id BIGINT PRIMARY KEY,name TEXT NOT NULL)",NULL,0,&result));
    CHECK(odb_result_free(result));result=NULL;
    CHECK(odb_prepare(db,"INSERT INTO events VALUES(?,?)",&insert));
    for(int i=0;i<250;i++) {
        char name[40]; int length=snprintf(name,sizeof name,"event-%d",i);
        odb_value parameters[2]={{.tag=ODB_INTEGER,.integer=i},{.tag=ODB_TEXT,.data=(const uint8_t *)name,.len=(size_t)length}};
        CHECK(odb_statement_execute(db,insert,parameters,2,&result));
        CHECK(odb_result_free(result));result=NULL;
    }
    CHECK(odb_commit(db)); CHECK(odb_statement_free(insert));insert=NULL;
    struct context ctx={0}; uint64_t delivered=999;
    odb_stream_options options={.batch_rows=17,.memory_budget=65536,.max_buffered_rows=17,.callback=receive,.context=&ctx};
    CHECK(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered));
    assert(delivered==250 && ctx.rows==250 && ctx.batches==15);
    for(size_t i=0;i<250;i++) assert(ctx.seen[i]);
    CHECK(odb_row_free(ctx.kept)); ctx=(struct context){.stop_after=1};
    CHECK(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered));
    assert(delivered==17 && ctx.rows==17 && ctx.batches==1);
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){.cancel_after=1};
    CHECK(odb_cancellation_create(&ctx.token));options.cancellation=ctx.token;
    assert(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered)==ODB_CANCELLED);
    assert(delivered==17 && ctx.rows==17 && ctx.batches==1);
    char error[128];odb_error_message(error,sizeof error);assert(strstr(error,"cancelled")!=NULL);
    assert(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered)==ODB_CANCELLED && delivered==0);
    CHECK(odb_cancellation_free(ctx.token)); options.cancellation=NULL;
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){0};
    CHECK(odb_prepare(db,"SELECT id,name FROM events WHERE id>=?",&insert));
    const odb_value lower={.tag=ODB_INTEGER,.integer=200};
    CHECK(odb_statement_stream(db,insert,&lower,1,&options,&delivered));
    assert(delivered==50 && ctx.rows==50);for(int i=200;i<250;i++) assert(ctx.seen[i]);
    CHECK(odb_statement_free(insert)); insert=NULL;
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){0};
    CHECK(odb_execute_stream(db,"SELECT id,name FROM events ORDER BY id DESC LIMIT 5",NULL,0,&options,&delivered));
    assert(delivered==5);for(int i=245;i<250;i++) assert(ctx.seen[i]);
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){0};
    options.batch_rows=2049;
    assert(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered)==ODB_INVALID && delivered==0);
    options.batch_rows=17;
    assert(odb_execute_stream(db,"DELETE FROM events",NULL,0,&options,&delivered)==ODB_UNSUPPORTED && delivered==0);
    CHECK(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered));assert(delivered==250);
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){0};
    options.callback=NULL;
    assert(odb_execute_stream(db,"SELECT id,name FROM events",NULL,0,&options,&delivered)==ODB_INVALID && delivered==0);
    odb_stream_options defaults={.callback=receive,.context=&ctx};
    CHECK(odb_execute_stream(db,"SELECT id,name FROM events LIMIT 1",NULL,0,&defaults,&delivered));assert(delivered==1);
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){0};
    char scratch[4096];int path_len=snprintf(scratch,sizeof scratch,"%s-sort",argv[1]);assert(path_len>0 && (size_t)path_len<sizeof scratch);assert(mkdir(scratch,0700)==0);
    odb_spill_options spill={.directory=scratch,.max_bytes=1024*1024,.merge_fan_in=3};options.callback=receive;
    CHECK(odb_execute_stream_spill(db,"SELECT id,name FROM events ORDER BY id DESC",NULL,0,&options,&spill,&delivered));assert(delivered==250);assert(rmdir(scratch)==0);assert(mkdir(scratch,0700)==0);
    CHECK(odb_row_free(ctx.kept));ctx=(struct context){.cancel_after=1};CHECK(odb_cancellation_create(&ctx.token));options.cancellation=ctx.token;
    assert(odb_execute_stream_spill(db,"SELECT id,name FROM events ORDER BY id DESC",NULL,0,&options,&spill,&delivered)==ODB_CANCELLED && delivered==17);
    CHECK(odb_cancellation_free(ctx.token));options.cancellation=NULL;CHECK(odb_row_free(ctx.kept));ctx=(struct context){0};assert(rmdir(scratch)==0);assert(mkdir(scratch,0700)==0);
    CHECK(odb_prepare(db,"SELECT id,name FROM events WHERE id>=? ORDER BY id DESC",&insert));
    CHECK(odb_statement_stream_spill(db,insert,&lower,1,&options,&spill,&delivered));assert(delivered==50);CHECK(odb_statement_free(insert));insert=NULL;
    spill.max_bytes=48;assert(odb_execute_stream_spill(db,"SELECT id,name FROM events ORDER BY id DESC",NULL,0,&options,&spill,&delivered)==ODB_INVALID && delivered==0);assert(rmdir(scratch)==0);
    CHECK(odb_close(db));db=NULL;
    odb_value saved={0};CHECK(odb_row_value(ctx.kept,1,&saved));assert(saved.tag==ODB_TEXT && saved.len>=7);
    CHECK(odb_row_free(ctx.kept));
    CHECK(odb_cancellation_free(NULL));assert(odb_cancellation_cancel(NULL)==ODB_INVALID);
    puts("PASS: C ABI streaming/prepare/external-sort, early stop, cancellation, quotas, temp cleanup and owned rows");
    return 0;
}
