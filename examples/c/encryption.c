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
    if (argc != 2) { fprintf(stderr, "usage: c_encryption <new-file.odb>\n"); return 2; }
    const char *path = argv[1];

    odb_open_options_t opts = {
        .struct_size = (uint32_t)sizeof(odb_open_options_t),
        .cache_pages = 256,
        .column_cache_bytes = 4 * 1024 * 1024,
        .busy_timeout_ms = 500,
        .passphrase = "c11-commercial-secret",
        .raw_key = NULL,
        .raw_key_len = 0,
    };

    odb_database *db = NULL;
    odb_result *res = NULL;
    CHECK(odb_create_with_options(path, &opts, &db));
    CHECK(odb_execute(db, "CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT NOT NULL)", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_execute(db, "INSERT INTO docs VALUES (1, 'vectorized columnar kernel'), (2, 'gardening roses')", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_execute(db, "CALL create_fts_index('docs', 'id', 'body')", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_close(db)); db = NULL;

    /* Reopen without passphrase or with wrong passphrase must fail closed. */
    assert(odb_open(path, &db) != ODB_OK && db == NULL);
    odb_open_options_t wrong = opts;
    wrong.passphrase = "wrong-secret";
    assert(odb_open_with_options(path, &wrong, &db) != ODB_OK && db == NULL);

    /* Reject malformed options struct_size and dual key specs. */
    odb_open_options_t bad_size = opts;
    bad_size.struct_size = 4;
    assert(odb_open_with_options(path, &bad_size, &db) == ODB_INVALID && db == NULL);
    uint8_t raw[32];
    for (size_t i = 0; i < sizeof raw; ++i) { raw[i] = (uint8_t)(i * 7u + 3u); }
    odb_open_options_t both = opts;
    both.raw_key = raw;
    both.raw_key_len = sizeof raw;
    assert(odb_open_with_options(path, &both, &db) == ODB_INVALID && db == NULL);

    /* Reopen with matching passphrase and verify BM25 FTS query. */
    CHECK(odb_open_with_options(path, &opts, &db));
    CHECK(odb_execute(db, "SELECT doc_id FROM fts_search('docs', 'vectorized kernel', conjunctive := true) ORDER BY score DESC", NULL, 0, &res));
    size_t rows = 0, cols = 0; uint64_t affected = 0;
    CHECK(odb_result_shape(res, &rows, &cols, &affected));
    assert(rows == 1 && cols == 1);
    odb_value cell = {0};
    CHECK(odb_result_values(res, 0, 1, &cell, 1));
    assert(cell.tag == ODB_INTEGER && cell.integer == 1);
    CHECK(odb_result_free(res)); res = NULL;
    uint64_t checked = 0;
    CHECK(odb_check(db, &checked));
    assert(checked >= 2);
    CHECK(odb_close(db)); db = NULL;

    /* Raw 32-byte key roundtrip on sibling path. */
    char raw_path[4096];
    int n = snprintf(raw_path, sizeof raw_path, "%s-raw", path);
    assert(n > 0 && (size_t)n < sizeof raw_path);
    odb_open_options_t raw_opts = {
        .struct_size = (uint32_t)sizeof(odb_open_options_t),
        .busy_timeout_ms = 250,
        .raw_key = raw,
        .raw_key_len = sizeof raw,
    };
    CHECK(odb_create_with_options(raw_path, &raw_opts, &db));
    CHECK(odb_execute(db, "CREATE TABLE kv(k BIGINT PRIMARY KEY, v TEXT)", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_execute(db, "INSERT INTO kv VALUES (42, 'ok')", NULL, 0, &res));
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_close(db)); db = NULL;

    raw[0] ^= 0xff;
    assert(odb_open_with_options(raw_path, &raw_opts, &db) != ODB_OK && db == NULL);
    raw[0] ^= 0xff;
    CHECK(odb_open_with_options(raw_path, &raw_opts, &db));
    CHECK(odb_execute(db, "SELECT v FROM kv WHERE k = 42", NULL, 0, &res));
    CHECK(odb_result_shape(res, &rows, &cols, &affected));
    assert(rows == 1 && cols == 1);
    CHECK(odb_result_values(res, 0, 1, &cell, 1));
    assert(cell.tag == ODB_TEXT && cell.len == 2 && memcmp(cell.data, "ok", 2) == 0);
    CHECK(odb_result_free(res)); res = NULL;
    CHECK(odb_close(db)); db = NULL;
    remove(raw_path);

    puts("PASS: C ABI encryption (passphrase, raw_key), busy_timeout and BM25 FTS");
    return 0;
}
