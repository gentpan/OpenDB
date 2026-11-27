#include "opendb.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define ROWS 2500
#define GROUPS 42
#define BATCH_ROWS 3
#define CHECK(call) do { \
    int32_t status = (call); \
    if (status != ODB_OK) { \
        char message[512]; odb_error_message(message, sizeof message); \
        fprintf(stderr, "%s: %s (%d)\n", #call, message, status); return 1; \
    } \
} while (0)

struct expected {
    int64_t group, count, metric_count, sum;
    uint32_t distinct;
};
struct context {
    struct expected expected[GROUPS];
    size_t expected_count, next, batches;
    int grouped, stop_after_first;
};

static int64_t group_for(int id) {
    return id % 17 == 0 ? -1 : id % 41;
}
static int metric_is_null(int id) {
    return id % 9 == 0 || group_for(id) == 40;
}
static int64_t metric_for(int id) {
    return id % 31 - 15;
}
static void add(struct expected *expected, int null_metric, int64_t metric) {
    expected->count++;
    if (!null_metric) {
        expected->metric_count++;
        expected->sum += metric;
        assert(metric >= -15 && metric <= 15);
        expected->distinct |= UINT32_C(1) << (unsigned)(metric + 15);
    }
}
static int64_t distinct_count(uint32_t bits) {
    int64_t count = 0;
    for (; bits != 0; bits >>= 1) count += bits & 1;
    return count;
}
/* Compute expected rows directly from the generated input, independently of SQL. */
static void reference(struct context *ctx, int grouped, int lower, int upper,
                      int pending, int only_null) {
    struct expected groups[GROUPS] = {{0}};
    *ctx = (struct context){.grouped = grouped};
    for (int index = 0; index < GROUPS; index++) groups[index].group = index - 1;
    for (int id = 0; id < ROWS; id++) {
        if (id < lower || id >= upper || (only_null && !metric_is_null(id))) continue;
        int64_t group = group_for(id);
        add(&groups[group + 1], metric_is_null(id), metric_for(id));
    }
    /* The explicit transaction adds id=3000, g=NULL, metric=7. */
    if (pending && lower <= 3000 && upper > 3000 && !only_null) add(&groups[0], 0, 7);
    if (grouped) {
        for (int index = 0; index < GROUPS; index++) {
            if (groups[index].count != 0) ctx->expected[ctx->expected_count++] = groups[index];
        }
    } else {
        ctx->expected_count = 1; /* An empty global aggregation still returns one row. */
        for (int index = 0; index < GROUPS; index++) {
            ctx->expected[0].count += groups[index].count;
            ctx->expected[0].metric_count += groups[index].metric_count;
            ctx->expected[0].sum += groups[index].sum;
            ctx->expected[0].distinct |= groups[index].distinct;
        }
    }
}
static void integer_at(const odb_row *row, size_t index, int64_t expected) {
    odb_value value = {0};
    assert(odb_row_value(row, index, &value) == ODB_OK);
    assert(value.tag == ODB_INTEGER && value.integer == expected);
}
static int32_t receive(void *opaque, const odb_result *batch) {
    struct context *ctx = opaque;
    size_t rows = 0, columns = 0;
    uint64_t affected = 99;
    assert(odb_result_shape(batch, &rows, &columns, &affected) == ODB_OK);
    assert(rows > 0 && rows <= BATCH_ROWS && columns == (ctx->grouped ? 5u : 4u) && affected == 0);
    for (size_t index = 0; index < columns; index++) {
        odb_result_column_t column = {0};
        assert(odb_result_column(batch, index, &column) == ODB_OK);
        assert(column.data_type == ODB_INTEGER);
    }
    for (size_t index = 0; index < rows; index++) {
        assert(ctx->next < ctx->expected_count);
        const struct expected *expected = &ctx->expected[ctx->next++];
        odb_row *row = NULL;
        assert(odb_result_row(batch, index, &row) == ODB_OK);
        size_t offset = ctx->grouped ? 1 : 0;
        if (ctx->grouped) {
            if (expected->group == -1) {
                odb_value group = {0};
                assert(odb_row_value(row, 0, &group) == ODB_OK && group.tag == ODB_NULL);
            } else {
                integer_at(row, 0, expected->group);
            }
        }
        integer_at(row, offset, expected->count);
        integer_at(row, offset + 1, expected->metric_count);
        integer_at(row, offset + 2, distinct_count(expected->distinct));
        if (expected->metric_count == 0) {
            odb_value sum = {0};
            assert(odb_row_value(row, offset + 3, &sum) == ODB_OK && sum.tag == ODB_NULL);
        } else {
            integer_at(row, offset + 3, expected->sum);
        }
        assert(odb_row_free(row) == ODB_OK); /* batch itself remains borrowed. */
    }
    ctx->batches++;
    return ctx->stop_after_first;
}
static void completed(const struct context *ctx, uint64_t delivered) {
    assert(ctx->next == ctx->expected_count && delivered == ctx->expected_count);
}
static void clean_scratch(const char *path) {
    /* rmdir succeeds only if every private run directory has been removed. */
    assert(rmdir(path) == 0);
    assert(mkdir(path, 0700) == 0);
}

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    odb_database *db = NULL;
    odb_statement *insert = NULL, *range = NULL;
    odb_result *result = NULL;
    CHECK(odb_create(argv[1], &db));
    CHECK(odb_begin(db));
    CHECK(odb_execute(db, "CREATE TABLE events(id BIGINT PRIMARY KEY,g INTEGER,metric INTEGER)", NULL, 0, &result));
    CHECK(odb_result_free(result)); result = NULL;
    CHECK(odb_prepare(db, "INSERT INTO events VALUES(?,?,?)", &insert));
    for (int id = 0; id < ROWS; id++) {
        odb_value values[] = {
            {.tag = ODB_INTEGER, .integer = id},
            {.tag = group_for(id) == -1 ? ODB_NULL : ODB_INTEGER, .integer = group_for(id)},
            {.tag = metric_is_null(id) ? ODB_NULL : ODB_INTEGER, .integer = metric_for(id)}
        };
        CHECK(odb_statement_execute(db, insert, values, 3, &result));
        CHECK(odb_result_free(result)); result = NULL;
    }
    CHECK(odb_statement_free(insert)); insert = NULL;
    CHECK(odb_commit(db));
    CHECK(odb_begin(db));
    CHECK(odb_execute(db, "INSERT INTO events VALUES(3000,NULL,7)", NULL, 0, &result));
    CHECK(odb_result_free(result)); result = NULL;

    const char *grouped = "SELECT g,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events GROUP BY g ORDER BY g ASC NULLS FIRST";
    struct context ctx = {0};
    reference(&ctx, 1, 0, 4000, 1, 0);
    uint64_t delivered = 999;
    odb_stream_options options = {
        .batch_rows = BATCH_ROWS, .memory_budget = 4096, .max_buffered_rows = 7,
        .callback = receive, .context = &ctx
    };
    assert(odb_execute_stream(db, grouped, NULL, 0, &options, &delivered) == ODB_INVALID);
    assert(delivered == 0 && ctx.batches == 0 && ctx.next == 0);
    char error[256]; odb_error_message(error, sizeof error);
    assert(strstr(error, "budget") != NULL || strstr(error, "limit") != NULL);
    odb_row *staged = NULL;
    CHECK(odb_get_by_key(db, "events", 3000, &staged)); assert(staged != NULL);
    integer_at(staged, 2, 7); CHECK(odb_row_free(staged)); staged = NULL;
    assert(odb_begin(db) == ODB_INVALID); /* Failed read did not end our transaction. */

    char scratch[4096];
    int length = snprintf(scratch, sizeof scratch, "%s-aggregate-runs", argv[1]);
    assert(length > 0 && (size_t)length < sizeof scratch);
    assert(mkdir(scratch, 0700) == 0);
    odb_spill_options spill = {.directory = scratch, .max_bytes = 16 * 1024 * 1024, .merge_fan_in = 3};
    CHECK(odb_execute_stream_spill(db, grouped, NULL, 0, &options, &spill, &delivered));
    completed(&ctx, delivered); assert(ctx.expected_count == GROUPS);
    clean_scratch(scratch);

    CHECK(odb_prepare(db, "SELECT g,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE id>=? AND id<? GROUP BY g ORDER BY g ASC NULLS FIRST", &range));
    size_t parameters = 0;
    CHECK(odb_statement_parameter_count(range, &parameters)); assert(parameters == 2);
    const odb_value bounds[] = {{.tag = ODB_INTEGER, .integer = 333}, {.tag = ODB_INTEGER, .integer = 1777}};
    reference(&ctx, 1, 333, 1777, 1, 0);
    CHECK(odb_statement_stream_spill(db, range, bounds, 2, &options, &spill, &delivered));
    completed(&ctx, delivered); clean_scratch(scratch);
    CHECK(odb_statement_free(range)); range = NULL;

    odb_cancellation *token = NULL;
    CHECK(odb_cancellation_create(&token)); CHECK(odb_cancellation_cancel(token));
    options.cancellation = token;
    reference(&ctx, 1, 0, 4000, 1, 0);
    assert(odb_execute_stream_spill(db, grouped, NULL, 0, &options, &spill, &delivered) == ODB_CANCELLED);
    assert(delivered == 0 && ctx.batches == 0 && ctx.next == 0);
    CHECK(odb_cancellation_free(token)); token = NULL; options.cancellation = NULL;
    CHECK(odb_get_by_key(db, "events", 3000, &staged)); assert(staged != NULL);
    CHECK(odb_row_free(staged)); staged = NULL;
    assert(odb_begin(db) == ODB_INVALID); clean_scratch(scratch);

    reference(&ctx, 1, 0, 4000, 1, 0); ctx.stop_after_first = 1;
    CHECK(odb_execute_stream_spill(db, grouped, NULL, 0, &options, &spill, &delivered));
    assert(delivered == BATCH_ROWS && ctx.next == BATCH_ROWS && ctx.batches == 1);
    clean_scratch(scratch);

    reference(&ctx, 0, 0, 4000, 1, 1);
    CHECK(odb_execute_stream_spill(db, "SELECT COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE metric IS NULL", NULL, 0, &options, &spill, &delivered));
    completed(&ctx, delivered); clean_scratch(scratch);
    reference(&ctx, 0, -100, 0, 1, 0);
    CHECK(odb_execute_stream_spill(db, "SELECT COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE id<0", NULL, 0, &options, &spill, &delivered));
    completed(&ctx, delivered); clean_scratch(scratch);
    reference(&ctx, 1, -100, 0, 1, 0);
    CHECK(odb_execute_stream_spill(db, "SELECT g,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE id<0 GROUP BY g ORDER BY g", NULL, 0, &options, &spill, &delivered));
    completed(&ctx, delivered); assert(ctx.batches == 0); clean_scratch(scratch);
    assert(rmdir(scratch) == 0);

    CHECK(odb_rollback(db));
    CHECK(odb_get_by_key(db, "events", 3000, &staged)); assert(staged == NULL);
    CHECK(odb_execute(db, "SELECT COUNT(*) FROM events", NULL, 0, &result));
    CHECK(odb_result_row(result, 0, &staged)); integer_at(staged, 0, ROWS);
    CHECK(odb_row_free(staged)); CHECK(odb_result_free(result)); result = NULL;
    uint64_t checked = 0; CHECK(odb_check(db, &checked)); assert(checked > 0);
    CHECK(odb_close(db)); db = NULL;
    puts("PASS: C ABI external aggregation, independent COUNT/DISTINCT/SUM reference, NULL/empty semantics, prepared ranges, budget rejection, cancellation, early stop, transaction preservation and scratch cleanup");
    return 0;
}
