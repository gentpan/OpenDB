#include "opendb.h"
#include <assert.h>
#include <math.h>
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
    (void)argc; (void)argv;
    odb_database *db = NULL;
    CHECK(odb_open(":memory:", &db));

    odb_result *res = NULL;
    CHECK(odb_execute(db, "CREATE TABLE metrics(id BIGINT, flag BOOLEAN, ratio DOUBLE, name TEXT, raw BLOB)", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;

    CHECK(odb_begin(db));
    CHECK(odb_execute(db, "INSERT INTO metrics VALUES (1, TRUE, 2.5, 'alpha', X'0102')", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;

    CHECK(odb_savepoint(db, "sp_inner"));
    CHECK(odb_execute(db, "INSERT INTO metrics VALUES (999, FALSE, 9.9, 'rolled_back', X'FF')", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_rollback_to_savepoint(db, "sp_inner"));
    CHECK(odb_release_savepoint(db, "sp_inner"));

    CHECK(odb_execute(db, "INSERT INTO metrics VALUES (2, NULL, NULL, NULL, X'AABBCC')", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_commit(db));

    CHECK(odb_execute(db, "SELECT id, flag, ratio, name, raw FROM metrics ORDER BY id", NULL, 0, &res));

    struct ArrowSchema *schema = odb_arrow_schema_new();
    struct ArrowArray *array = odb_arrow_array_new();
    assert(schema != NULL && array != NULL);
    CHECK(odb_result_export_arrow(res, schema, array));

    assert(strcmp(schema->format, "+s") == 0);
    assert(schema->n_children == 5);
    assert(strcmp(schema->children[0]->format, "l") == 0);
    assert(strcmp(schema->children[1]->format, "b") == 0);
    assert(strcmp(schema->children[2]->format, "g") == 0);
    assert(strcmp(schema->children[3]->format, "u") == 0);
    assert(strcmp(schema->children[4]->format, "z") == 0);

    assert(array->length == 2);
    assert(array->n_children == 5);

    const int64_t *ids = (const int64_t *)array->children[0]->buffers[1];
    assert(ids[0] == 1 && ids[1] == 2);

    assert(array->children[1]->null_count == 1);
    const uint8_t *bvalid = (const uint8_t *)array->children[1]->buffers[0];
    const uint8_t *bdata = (const uint8_t *)array->children[1]->buffers[1];
    assert((bvalid[0] & 0x03) == 0x01);
    assert((bdata[0] & 0x01) == 1);

    assert(array->children[2]->null_count == 1);
    const double *ratios = (const double *)array->children[2]->buffers[1];
    assert(fabs(ratios[0] - 2.5) < 1e-12);

    assert(array->children[3]->null_count == 1);
    const int32_t *soff = (const int32_t *)array->children[3]->buffers[1];
    const char *sdata = (const char *)array->children[3]->buffers[2];
    assert(soff[0] == 0 && soff[1] == 5 && soff[2] == 5);
    assert(memcmp(sdata, "alpha", 5) == 0);

    assert(array->children[4]->null_count == 0);
    const int32_t *boff = (const int32_t *)array->children[4]->buffers[1];
    const uint8_t *bbytes = (const uint8_t *)array->children[4]->buffers[2];
    assert(boff[0] == 0 && boff[1] == 2 && boff[2] == 5);
    assert(bbytes[0] == 0x01 && bbytes[1] == 0x02 && bbytes[2] == 0xAA && bbytes[4] == 0xCC);

    struct ArrowArrayStream *stream = odb_arrow_stream_new();
    CHECK(odb_result_export_arrow_stream(res, stream));
    CHECK(odb_result_free(res)); res = NULL;

    odb_arrow_array_free(array);
    odb_arrow_schema_free(schema);

    struct ArrowSchema *ss = odb_arrow_schema_new();
    struct ArrowArray *sa = odb_arrow_array_new();
    assert(stream->get_schema(stream, ss) == 0);
    assert(ss->n_children == 5);
    odb_arrow_schema_free(ss);

    assert(stream->get_next(stream, sa) == 0);
    assert(sa->release != NULL && sa->length == 2);
    odb_arrow_array_free(sa);

    sa = odb_arrow_array_new();
    assert(stream->get_next(stream, sa) == 0);
    assert(sa->release == NULL);
    odb_arrow_array_free(sa);

    assert(stream->get_last_error(stream) == NULL);
    odb_arrow_stream_free(stream);
    CHECK(odb_close(db));
    printf("PASS: C ABI savepoints and Arrow C Data/Stream interface\n");
    return 0;
}
