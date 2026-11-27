#include "opendb.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>

#define CHECK(call) do { \
    int32_t status = (call); \
    if (status != ODB_OK) { \
        char message[1024]; odb_error_message(message, sizeof message); \
        fprintf(stderr, "%s: %s (%d)\n", #call, message, status); return 1; \
    } \
} while (0)

int main(int argc, char **argv) {
    if (argc != 2) { fprintf(stderr, "usage: c_example <new-file.odb>\n"); return 2; }
    odb_database *db = NULL, *other = NULL;
    CHECK(odb_create(argv[1], &db));
    assert(odb_open(argv[1], &other) == ODB_LOCKED && other == NULL);
    char tiny[1] = {1};
    assert(odb_error_message(tiny, sizeof tiny) > 1 && tiny[0] == 0);

    CHECK(odb_begin(db));
    const odb_column columns[] = {
        {"id", ODB_INTEGER, 0}, {"active", ODB_BOOLEAN, 0},
        {"weight", ODB_FLOAT, 1}, {"name", ODB_TEXT, 0}, {"payload", ODB_BLOB, 1}
    };
    CHECK(odb_create_table(db, "users", columns, 5, "id"));
    const uint8_t name[] = {'P','e','t','e','r',0,'x'};
    const uint8_t blob[] = {0,255,1};
    odb_value values[5] = {
        {.tag=ODB_INTEGER, .integer=1}, {.tag=ODB_BOOLEAN, .integer=1},
        {.tag=ODB_FLOAT, .floating=-0.0}, {.tag=ODB_TEXT, .data=name, .len=sizeof name},
        {.tag=ODB_BLOB, .data=blob, .len=sizeof blob}
    };
    odb_record_id id = {0};
    CHECK(odb_insert(db, "users", values, 5, &id));
    assert(id.page >= 2 && id.generation > 0);
    CHECK(odb_commit(db));
    CHECK(odb_begin(db));
    values[0].integer = 2;
    CHECK(odb_insert(db, "users", values, 5, &id));
    CHECK(odb_rollback(db));
    odb_row *row = NULL;
    CHECK(odb_get_by_key(db, "users", 2, &row));
    assert(row == NULL);
    values[0].integer = 1;
    assert(odb_insert(db, "users", values, 5, &id) == ODB_INVALID);

    CHECK(odb_get_by_key(db, "users", 1, &row));
    assert(row != NULL);
    CHECK(odb_close(db)); db = NULL; /* Row buffers remain owned by the row. */
    size_t count = 0;
    CHECK(odb_row_len(row, &count)); assert(count == 5);
    odb_value value = {0};
    CHECK(odb_row_value(row, 3, &value));
    assert(value.tag == ODB_TEXT && value.len == sizeof name && memcmp(value.data, name, sizeof name) == 0);
    CHECK(odb_row_value(row, 4, &value));
    assert(value.tag == ODB_BLOB && value.len == sizeof blob && memcmp(value.data, blob, sizeof blob) == 0);
    CHECK(odb_row_value(row, 2, &value));
    uint64_t float_bits = 0; memcpy(&float_bits, &value.floating, sizeof float_bits);
    assert(value.tag == ODB_FLOAT && float_bits == UINT64_C(0x8000000000000000));
    assert(odb_row_value(row, 5, &value) == ODB_INVALID);
    CHECK(odb_row_free(row)); row = NULL;

    CHECK(odb_open(argv[1], &db));
    odb_info_t info = {0}; CHECK(odb_info(db, &info));
    assert(info.abi_version == 0 && info.page_size == 4096 && info.catalog_root >= 2);
    CHECK(odb_get_by_key(db, "users", 1, &row)); assert(row != NULL);
    CHECK(odb_row_free(row)); row = NULL;
    odb_result *result = NULL;
    CHECK(odb_execute(db, "CREATE TABLE events(id BIGINT PRIMARY KEY, country TEXT)", NULL, 0, &result));
    CHECK(odb_result_free(result)); result = NULL;
    const uint8_t nation[] = {'U','S'};
    const odb_value parameters[] = { {.tag=ODB_INTEGER,.integer=1}, {.tag=ODB_TEXT,.data=nation,.len=2} };
    odb_statement *statement=NULL;
    CHECK(odb_prepare(db,"INSERT INTO events VALUES (?,?)",&statement));
    size_t parameter_count=0;
    CHECK(odb_statement_parameter_count(statement,&parameter_count)); assert(parameter_count==2);
    assert(odb_statement_execute(db,statement,parameters,1,&result)==ODB_INVALID && result==NULL);
    CHECK(odb_statement_execute(db,statement,parameters,2,&result));
    size_t rows=0, cols=0; uint64_t affected=0;
    CHECK(odb_result_shape(result,&rows,&cols,&affected)); assert(rows==0 && cols==0 && affected==1);
    CHECK(odb_result_free(result)); result = NULL;
    assert(odb_execute(db,"INSERT INTO events VALUES (2,'DE'),(1,'CN')",NULL,0,&result)==ODB_INVALID && result==NULL);
    CHECK(odb_execute(db,"SELECT country AS nation,COUNT(*) AS visits FROM events GROUP BY country",NULL,0,&result));
    CHECK(odb_result_shape(result,&rows,&cols,&affected)); assert(rows==1 && cols==2 && affected==0);
    odb_result_column_t output_column={0};
    CHECK(odb_result_column(result,0,&output_column));
    assert(output_column.name_len==6 && memcmp(output_column.name,"nation",6)==0 && output_column.data_type==ODB_TEXT);
    CHECK(odb_result_row(result,0,&row));
    odb_row *bad_row=NULL; assert(odb_result_row(result,1,&bad_row)==ODB_INVALID && bad_row==NULL);
    CHECK(odb_close(db)); db=NULL;
    CHECK(odb_result_column(result,1,&output_column)); assert(output_column.data_type==ODB_INTEGER);
    CHECK(odb_result_free(result)); result=NULL;
    CHECK(odb_row_value(row,0,&value)); assert(value.len==2 && memcmp(value.data,"US",2)==0);
    CHECK(odb_row_value(row,1,&value)); assert(value.integer==1);
    CHECK(odb_row_free(row)); row=NULL;
    CHECK(odb_open(argv[1], &db));
    /* Prepared syntax survives close/reopen and is rebound to this connection. */
    const odb_value second[] = { {.tag=ODB_INTEGER,.integer=2}, {.tag=ODB_TEXT,.data=nation,.len=2} };
    CHECK(odb_begin(db));
    CHECK(odb_statement_execute(db,statement,second,2,&result));
    CHECK(odb_result_free(result)); result=NULL;
    CHECK(odb_rollback(db));
    assert(odb_statement_execute(db,statement,parameters,2,&result)==ODB_INVALID && result==NULL);

    char backup_path[4096], transaction_path[4096], cancelled_path[4096], token_path[4096];
    int length=snprintf(backup_path,sizeof backup_path,"%s-backup",argv[1]);
    assert(length>0 && (size_t)length<sizeof backup_path);
    length=snprintf(transaction_path,sizeof transaction_path,"%s-transaction",argv[1]);
    assert(length>0 && (size_t)length<sizeof transaction_path);
    length=snprintf(cancelled_path,sizeof cancelled_path,"%s-cancelled",argv[1]);
    assert(length>0 && (size_t)length<sizeof cancelled_path);
    length=snprintf(token_path,sizeof token_path,"%s-token-backup",argv[1]);
    assert(length>0 && (size_t)length<sizeof token_path);
    CHECK(odb_backup(db,backup_path));
    assert(odb_backup(db,backup_path)==ODB_INVALID);
    assert(odb_backup(db,argv[1])==ODB_INVALID);
    assert(odb_backup(db,NULL)==ODB_INVALID);
    CHECK(odb_open(backup_path,&other));
    CHECK(odb_get_by_key(other,"users",1,&row));assert(row!=NULL);
    CHECK(odb_row_value(row,3,&value));
    assert(value.tag==ODB_TEXT && value.len==sizeof name && memcmp(value.data,name,sizeof name)==0);
    CHECK(odb_row_free(row));row=NULL;
    CHECK(odb_statement_execute(db,statement,second,2,&result));
    CHECK(odb_result_free(result));result=NULL;
    CHECK(odb_get_by_key(other,"events",2,&row));assert(row==NULL);
    CHECK(odb_execute(other,"INSERT INTO events VALUES(3,'backup only')",NULL,0,&result));
    CHECK(odb_result_free(result));result=NULL;
    CHECK(odb_get_by_key(db,"events",3,&row));assert(row==NULL);
    CHECK(odb_close(other));other=NULL;
    CHECK(odb_open(backup_path,&other));
    CHECK(odb_get_by_key(other,"events",3,&row));assert(row!=NULL);
    CHECK(odb_row_free(row));row=NULL;
    uint64_t backup_checked=0;CHECK(odb_check(other,&backup_checked));assert(backup_checked>0);
    CHECK(odb_close(other));other=NULL;

    CHECK(odb_begin(db));
    CHECK(odb_execute(db,"INSERT INTO events VALUES(4,'uncommitted')",NULL,0,&result));
    CHECK(odb_result_free(result));result=NULL;
    assert(odb_backup(db,transaction_path)==ODB_INVALID);
    CHECK(odb_get_by_key(db,"events",4,&row));assert(row!=NULL);
    CHECK(odb_row_free(row));row=NULL;
    CHECK(odb_rollback(db));
    CHECK(odb_get_by_key(db,"events",4,&row));assert(row==NULL);
    assert(fopen(transaction_path,"rb")==NULL);
    odb_cancellation *token=NULL;CHECK(odb_cancellation_create(&token));
    assert(odb_backup_with_cancellation(db,cancelled_path,NULL)==ODB_INVALID);
    CHECK(odb_cancellation_cancel(token));
    assert(odb_backup_with_cancellation(db,cancelled_path,token)==ODB_CANCELLED);
    char cancelled_message[128];odb_error_message(cancelled_message,sizeof cancelled_message);
    assert(strstr(cancelled_message,"cancelled")!=NULL);
    assert(fopen(cancelled_path,"rb")==NULL);
    CHECK(odb_cancellation_free(token));token=NULL;
    CHECK(odb_cancellation_create(&token));
    CHECK(odb_backup_with_cancellation(db,token_path,token));
    CHECK(odb_cancellation_free(token));token=NULL;
    CHECK(odb_open(token_path,&other));
    CHECK(odb_get_by_key(other,"events",2,&row));assert(row!=NULL);
    CHECK(odb_row_free(row));row=NULL;
    CHECK(odb_get_by_key(other,"events",3,&row));assert(row==NULL);
    CHECK(odb_close(other));other=NULL;

    uint64_t checked = 0; CHECK(odb_check(db, &checked)); assert(checked > 0);
    CHECK(odb_checkpoint(db)); CHECK(odb_close(db)); db = NULL;
    CHECK(odb_row_free(NULL)); CHECK(odb_close(NULL));
    CHECK(odb_result_free(NULL));
    CHECK(odb_statement_free(statement)); statement=NULL;
    CHECK(odb_statement_free(NULL));
    puts("PASS: C ABI SQL/prepare, transactions, binary ownership, backup/reopen/independent writes, no overwrite and cancellation");
    return 0;
}
