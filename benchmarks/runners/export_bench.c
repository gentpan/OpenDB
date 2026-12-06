// Three-engine streaming export benchmark (Scan, CSV, ZIP, Excel .xlsx).
// Reuses the exact native schemas, connections, and adapters from native_web_analytics.c.
#define main web_benchmark_main
#include "native_web_analytics.c"
#undef main

#include <inttypes.h>
#include <zlib.h>

enum {
    MODE_SCAN = 0,
    MODE_CSV = 1,
    MODE_ZIP = 2,
    MODE_XLSX = 3,
    SCOPE_SITE0 = 0,
    SCOPE_ALL1M = 1,
    STAGE_CAP = 65536,
};

static const char *col_names[FIELDS] = {
    "id", "website", "visitor_id", "session_id", "url",
    "event_ts", "event_day", "country", "referrer", "duration_ms", "device",
};

typedef struct {
    int is_null;
    int is_text;
    int64_t integer;
    const char *text;
    size_t len;
} RawCell;

typedef struct {
    char name[128];
    uint16_t name_len;
    uint32_t crc;
    uint32_t comp_size;
    uint32_t uncomp_size;
    uint32_t offset;
} ZipEntry;

typedef struct {
    FILE *fp;
    uint64_t pos;
    z_stream zs;
    uint8_t zbuf[65536];
    ZipEntry entries[8];
    size_t count;
    ZipEntry *cur;
} ZipWriter;

static void write_bytes(FILE *fp, const void *data, size_t len) {
    if (len && fwrite(data, 1, len, fp) != len) fail("fwrite output");
}

static void zw_raw(ZipWriter *zw, const void *data, size_t len) {
    write_bytes(zw->fp, data, len);
    zw->pos += (uint64_t)len;
}

static void zw_u16(ZipWriter *zw, uint16_t v) {
    uint8_t b[2] = {(uint8_t)(v & 0xff), (uint8_t)((v >> 8) & 0xff)};
    zw_raw(zw, b, 2);
}

static void zw_u32(ZipWriter *zw, uint32_t v) {
    uint8_t b[4] = {
        (uint8_t)(v & 0xff),
        (uint8_t)((v >> 8) & 0xff),
        (uint8_t)((v >> 16) & 0xff),
        (uint8_t)((v >> 24) & 0xff),
    };
    zw_raw(zw, b, 4);
}

static void zip_open(ZipWriter *zw, FILE *fp) {
    memset(zw, 0, sizeof *zw);
    zw->fp = fp;
}

static void zip_begin_entry(ZipWriter *zw, const char *name) {
    require(zw->count < 8, "too many zip entries");
    require(strlen(name) < sizeof zw->entries[0].name, "zip name too long");
    ZipEntry *e = &zw->entries[zw->count++];
    memset(e, 0, sizeof *e);
    strcpy(e->name, name);
    e->name_len = (uint16_t)strlen(name);
    e->crc = (uint32_t)crc32(0L, Z_NULL, 0);
    e->offset = (uint32_t)zw->pos;
    zw->cur = e;

    zw_u32(zw, 0x04034b50u);
    zw_u16(zw, 20);
    zw_u16(zw, 0x0008u);
    zw_u16(zw, 8);
    zw_u16(zw, 0);
    zw_u16(zw, 0x0021u);
    zw_u32(zw, 0);
    zw_u32(zw, 0);
    zw_u32(zw, 0);
    zw_u16(zw, e->name_len);
    zw_u16(zw, 0);
    zw_raw(zw, e->name, e->name_len);

    memset(&zw->zs, 0, sizeof zw->zs);
    require(deflateInit2(&zw->zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED, -MAX_WBITS, 8,
                         Z_DEFAULT_STRATEGY) == Z_OK, "deflateInit2");
}

static void zip_feed(ZipWriter *zw, const void *data, size_t len) {
    if (!len) return;
    zw->cur->crc = (uint32_t)crc32(zw->cur->crc, (const Bytef *)data, (uInt)len);
    zw->cur->uncomp_size += (uint32_t)len;
    zw->zs.next_in = (Bytef *)(uintptr_t)data;
    zw->zs.avail_in = (uInt)len;
    while (zw->zs.avail_in > 0) {
        zw->zs.next_out = zw->zbuf;
        zw->zs.avail_out = sizeof zw->zbuf;
        int rc = deflate(&zw->zs, Z_NO_FLUSH);
        require(rc == Z_OK, "deflate flush");
        size_t have = sizeof zw->zbuf - zw->zs.avail_out;
        if (have) {
            zw_raw(zw, zw->zbuf, have);
            zw->cur->comp_size += (uint32_t)have;
        }
    }
}

static void zip_end_entry(ZipWriter *zw) {
    zw->zs.next_in = Z_NULL;
    zw->zs.avail_in = 0;
    for (;;) {
        zw->zs.next_out = zw->zbuf;
        zw->zs.avail_out = sizeof zw->zbuf;
        int rc = deflate(&zw->zs, Z_FINISH);
        require(rc == Z_OK || rc == Z_STREAM_END, "deflate finish");
        size_t have = sizeof zw->zbuf - zw->zs.avail_out;
        if (have) {
            zw_raw(zw, zw->zbuf, have);
            zw->cur->comp_size += (uint32_t)have;
        }
        if (rc == Z_STREAM_END) break;
    }
    deflateEnd(&zw->zs);
    zw_u32(zw, 0x08074b50u);
    zw_u32(zw, zw->cur->crc);
    zw_u32(zw, zw->cur->comp_size);
    zw_u32(zw, zw->cur->uncomp_size);
    zw->cur = NULL;
}

static void zip_write_static_entry(ZipWriter *zw, const char *name, const char *body) {
    zip_begin_entry(zw, name);
    zip_feed(zw, body, strlen(body));
    zip_end_entry(zw);
}

static void zip_finish(ZipWriter *zw) {
    uint32_t cd_offset = (uint32_t)zw->pos;
    for (size_t i = 0; i < zw->count; i++) {
        const ZipEntry *e = &zw->entries[i];
        zw_u32(zw, 0x02014b50u);
        zw_u16(zw, 20);
        zw_u16(zw, 20);
        zw_u16(zw, 0x0008u);
        zw_u16(zw, 8);
        zw_u16(zw, 0);
        zw_u16(zw, 0x0021u);
        zw_u32(zw, e->crc);
        zw_u32(zw, e->comp_size);
        zw_u32(zw, e->uncomp_size);
        zw_u16(zw, e->name_len);
        zw_u16(zw, 0);
        zw_u16(zw, 0);
        zw_u16(zw, 0);
        zw_u16(zw, 0);
        zw_u32(zw, 0);
        zw_u32(zw, e->offset);
        zw_raw(zw, e->name, e->name_len);
    }
    uint32_t cd_size = (uint32_t)(zw->pos - cd_offset);
    zw_u32(zw, 0x06054b50u);
    zw_u16(zw, 0);
    zw_u16(zw, 0);
    zw_u16(zw, (uint16_t)zw->count);
    zw_u16(zw, (uint16_t)zw->count);
    zw_u32(zw, cd_size);
    zw_u32(zw, cd_offset);
    zw_u16(zw, 0);
}

typedef struct {
    int mode;
    FILE *fp;
    ZipWriter zip;
    char *stage;
    size_t stage_len;
    size_t row_num;
    uint64_t rows;
    int64_t sum_id;
    int64_t sum_duration;
    uint64_t text_bytes;
#if defined(DB_OPENDB)
    odb_value *odb_vals;
#endif
} ExportSink;

static void sink_flush(ExportSink *s) {
    if (!s->stage_len) return;
    if (s->mode == MODE_CSV) {
        write_bytes(s->fp, s->stage, s->stage_len);
    } else if (s->mode == MODE_ZIP || s->mode == MODE_XLSX) {
        zip_feed(&s->zip, s->stage, s->stage_len);
    }
    s->stage_len = 0;
}

static inline void sink_ensure(ExportSink *s, size_t need) {
    if (s->stage_len + need > STAGE_CAP) sink_flush(s);
}

static inline void sink_put_char(ExportSink *s, char c) {
    sink_ensure(s, 1);
    s->stage[s->stage_len++] = c;
}

static inline void sink_put_mem(ExportSink *s, const char *p, size_t n) {
    if (n <= STAGE_CAP) {
        sink_ensure(s, n);
        memcpy(s->stage + s->stage_len, p, n);
        s->stage_len += n;
        return;
    }
    sink_flush(s);
    if (s->mode == MODE_CSV) write_bytes(s->fp, p, n);
    else if (s->mode == MODE_ZIP || s->mode == MODE_XLSX) zip_feed(&s->zip, p, n);
}

static inline void sink_put_str(ExportSink *s, const char *str) {
    sink_put_mem(s, str, strlen(str));
}

static inline void sink_put_i64(ExportSink *s, int64_t v) {
    char tmp[32];
    uint64_t u = v < 0 ? (uint64_t)(-(v + 1)) + UINT64_C(1) : (uint64_t)v;
    size_t pos = sizeof tmp;
    do {
        tmp[--pos] = (char)('0' + (u % 10));
        u /= 10;
    } while (u);
    if (v < 0) tmp[--pos] = '-';
    sink_put_mem(s, tmp + pos, sizeof tmp - pos);
}

static inline void sink_csv_text(ExportSink *s, const char *p, size_t len) {
    int quote = 0;
    for (size_t i = 0; i < len; i++) {
        char c = p[i];
        if (c == ',' || c == '"' || c == '\n' || c == '\r') {
            quote = 1;
            break;
        }
    }
    if (!quote) {
        sink_put_mem(s, p, len);
        return;
    }
    sink_put_char(s, '"');
    for (size_t i = 0; i < len; i++) {
        if (p[i] == '"') sink_put_char(s, '"');
        sink_put_char(s, p[i]);
    }
    sink_put_char(s, '"');
}

static inline void sink_xml_text(ExportSink *s, const char *p, size_t len) {
    size_t start = 0;
    for (size_t i = 0; i < len; i++) {
        const char *esc = NULL;
        switch (p[i]) {
            case '&': esc = "&amp;"; break;
            case '<': esc = "&lt;"; break;
            case '>': esc = "&gt;"; break;
            case '"': esc = "&quot;"; break;
            default: break;
        }
        if (esc) {
            if (i > start) sink_put_mem(s, p + start, i - start);
            sink_put_str(s, esc);
            start = i + 1;
        }
    }
    if (len > start) sink_put_mem(s, p + start, len - start);
}

static void sink_init(ExportSink *s, int mode, const char *out_path) {
    memset(s, 0, sizeof *s);
    s->mode = mode;
#if defined(DB_OPENDB)
    s->odb_vals = malloc(2048 * FIELDS * sizeof *s->odb_vals);
    require(s->odb_vals != NULL, "malloc odb_vals");
#endif
    if (mode == MODE_SCAN) return;
    s->fp = fopen(out_path, "wb");
    require(s->fp != NULL, "fopen export output");
    require(setvbuf(s->fp, NULL, _IOFBF, 256 * 1024) == 0, "setvbuf output");
    s->stage = malloc(STAGE_CAP);
    require(s->stage != NULL, "malloc stage");

    if (mode == MODE_ZIP) {
        zip_open(&s->zip, s->fp);
        zip_begin_entry(&s->zip, "events.csv");
    } else if (mode == MODE_XLSX) {
        zip_open(&s->zip, s->fp);
        zip_write_static_entry(&s->zip, "[Content_Types].xml",
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
            "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\">"
            "<Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/>"
            "<Default Extension=\"xml\" ContentType=\"application/xml\"/>"
            "<Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/>"
            "<Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/>"
            "</Types>");
        zip_write_static_entry(&s->zip, "_rels/.rels",
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
            "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
            "<Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument\" Target=\"xl/workbook.xml\"/>"
            "</Relationships>");
        zip_write_static_entry(&s->zip, "xl/workbook.xml",
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
            "<workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
            "<sheets><sheet name=\"events\" sheetId=\"1\" r:id=\"rId1\"/></sheets>"
            "</workbook>");
        zip_write_static_entry(&s->zip, "xl/_rels/workbook.xml.rels",
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
            "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
            "<Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" Target=\"worksheets/sheet1.xml\"/>"
            "</Relationships>");
        zip_begin_entry(&s->zip, "xl/worksheets/sheet1.xml");
    }

    if (mode == MODE_CSV || mode == MODE_ZIP) {
        sink_put_str(s, "id,website,visitor_id,session_id,url,event_ts,event_day,country,referrer,duration_ms,device\n");
    } else if (mode == MODE_XLSX) {
        sink_put_str(s,
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
            "<worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">"
            "<sheetData><row r=\"1\">");
        for (int c = 0; c < FIELDS; c++) {
            sink_put_str(s, "<c t=\"inlineStr\"><is><t>");
            sink_put_str(s, col_names[c]);
            sink_put_str(s, "</t></is></c>");
        }
        sink_put_str(s, "</row>");
        s->row_num = 1;
    }
}

static inline void sink_row(ExportSink *s, const RawCell row[FIELDS]) {
    s->rows++;
    s->sum_id += row[0].integer;
    s->sum_duration += row[9].integer;
    s->text_bytes += (uint64_t)(row[4].is_null ? 0 : row[4].len)
                   + (uint64_t)(row[7].is_null ? 0 : row[7].len)
                   + (uint64_t)(row[8].is_null ? 0 : row[8].len);

    if (s->mode == MODE_SCAN) return;

    if (s->mode == MODE_CSV || s->mode == MODE_ZIP) {
        for (int c = 0; c < FIELDS; c++) {
            if (c) sink_put_char(s, ',');
            if (row[c].is_null) continue;
            if (row[c].is_text) sink_csv_text(s, row[c].text, row[c].len);
            else sink_put_i64(s, row[c].integer);
        }
        sink_put_char(s, '\n');
        return;
    }

    s->row_num++;
    sink_put_str(s, "<row r=\"");
    sink_put_i64(s, (int64_t)s->row_num);
    sink_put_str(s, "\">");
    for (int c = 0; c < FIELDS; c++) {
        if (row[c].is_null) {
            sink_put_str(s, "<c/>");
        } else if (row[c].is_text) {
            sink_put_str(s, "<c t=\"inlineStr\"><is><t>");
            sink_xml_text(s, row[c].text, row[c].len);
            sink_put_str(s, "</t></is></c>");
        } else {
            sink_put_str(s, "<c><v>");
            sink_put_i64(s, row[c].integer);
            sink_put_str(s, "</v></c>");
        }
    }
    sink_put_str(s, "</row>");
}

static uint64_t sink_finish(ExportSink *s, const char *out_path) {
    uint64_t bytes = 0;
    if (s->mode != MODE_SCAN) {
        if (s->mode == MODE_XLSX) {
            sink_put_str(s, "</sheetData></worksheet>");
        }
        sink_flush(s);
        if (s->mode == MODE_ZIP || s->mode == MODE_XLSX) {
            zip_end_entry(&s->zip);
            zip_finish(&s->zip);
        }
        require(fclose(s->fp) == 0, "fclose export output");
        free(s->stage);
        s->fp = NULL;
        s->stage = NULL;
        bytes = file_size(out_path);
    }
#if defined(DB_OPENDB)
    free(s->odb_vals);
    s->odb_vals = NULL;
#endif
    return bytes;
}

#if defined(DB_OPENDB)
static int32_t odb_export_cb(void *context, const odb_result *batch) {
    ExportSink *s = context;
    size_t rows = 0, cols = 0;
    uint64_t changed = 0;
    odb_ok(odb_result_shape(batch, &rows, &cols, &changed));
    require(cols == FIELDS, "column width mismatch");
    require(rows <= 2048, "batch exceeds 2048 rows");
    if (!rows) return 0;
    odb_value *vals = s->odb_vals;
    odb_ok(odb_result_values(batch, 0, rows, vals, rows * FIELDS));
    for (size_t r = 0; r < rows; r++) {
        RawCell row[FIELDS];
        const odb_value *src = vals + r * FIELDS;
        for (size_t c = 0; c < FIELDS; c++) {
            if (src[c].tag == ODB_NULL) {
                row[c] = (RawCell){.is_null = 1};
            } else if (src[c].tag == ODB_INTEGER) {
                row[c] = (RawCell){.integer = src[c].integer};
            } else if (src[c].tag == ODB_TEXT) {
                row[c] = (RawCell){
                    .is_text = 1,
                    .text = (const char *)src[c].data,
                    .len = src[c].len,
                };
            } else {
                fail("unexpected ODB value tag");
            }
        }
        sink_row(s, row);
    }
    return 0;
}
#endif

static void run_export(const char *db_path, int scope, int mode, const char *out_path) {
    const char *sql = scope == SCOPE_SITE0
        ? "SELECT id,website,visitor_id,session_id,url,event_ts,event_day,country,referrer,duration_ms,device FROM events WHERE website=?"
        : "SELECT id,website,visitor_id,session_id,url,event_ts,event_day,country,referrer,duration_ms,device FROM events";

    Db db = {0};
    double start = now();
    open_db(&db, db_path, 0);
    double export_start = now();
    Stmt stmt = {0};
    prepare(&db, sql, &stmt);

    ExportSink sink;
    sink_init(&sink, mode, out_path);

#if defined(DB_OPENDB)
    odb_value params[1] = {{.tag = ODB_INTEGER, .integer = 0}};
    odb_stream_options options = {
        .batch_rows = 2048,
        .memory_budget = 64 * 1024 * 1024,
        .max_buffered_rows = 100000,
        .callback = odb_export_cb,
        .context = &sink,
    };
    uint64_t delivered = 0;
    odb_ok(odb_statement_stream(db.db, stmt.stmt, params, scope == SCOPE_SITE0 ? 1 : 0, &options, &delivered));
    require(delivered == sink.rows, "delivered stream count mismatch");
#elif defined(DB_SQLITE)
    if (sqlite3_reset(stmt.stmt) != SQLITE_OK) fail(sqlite3_errmsg(db.db));
    if (scope == SCOPE_SITE0) {
        if (sqlite3_bind_int64(stmt.stmt, 1, 0) != SQLITE_OK) fail(sqlite3_errmsg(db.db));
    }
    int rc;
    while ((rc = sqlite3_step(stmt.stmt)) == SQLITE_ROW) {
        RawCell row[FIELDS];
        for (int c = 0; c < FIELDS; c++) {
            int tag = sqlite3_column_type(stmt.stmt, c);
            if (tag == SQLITE_NULL) {
                row[c] = (RawCell){.is_null = 1};
            } else if (tag == SQLITE_TEXT) {
                row[c] = (RawCell){
                    .is_text = 1,
                    .text = (const char *)sqlite3_column_text(stmt.stmt, c),
                    .len = (size_t)sqlite3_column_bytes(stmt.stmt, c),
                };
            } else {
                row[c] = (RawCell){.integer = sqlite3_column_int64(stmt.stmt, c)};
            }
        }
        sink_row(&sink, row);
    }
    if (rc != SQLITE_DONE) fail(sqlite3_errmsg(db.db));
#elif defined(DB_DUCKDB)
    require(duckdb_clear_bindings(stmt.stmt) == DuckDBSuccess, "duckdb clear bindings");
    if (scope == SCOPE_SITE0) {
        require(duckdb_bind_int64(stmt.stmt, 1, 0) == DuckDBSuccess, "duckdb bind");
    }
    duckdb_result result;
    if (duckdb_execute_prepared_streaming(stmt.stmt, &result) != DuckDBSuccess) {
        fail(duckdb_result_error(&result));
    }
    duckdb_data_chunk chunk;
    while ((chunk = duckdb_fetch_chunk(result)) != NULL) {
        idx_t n = duckdb_data_chunk_get_size(chunk);
        duckdb_vector vec[FIELDS];
        uint64_t *val[FIELDS];
        void *dat[FIELDS];
        for (int c = 0; c < FIELDS; c++) {
            vec[c] = duckdb_data_chunk_get_vector(chunk, (idx_t)c);
            val[c] = duckdb_vector_get_validity(vec[c]);
            dat[c] = duckdb_vector_get_data(vec[c]);
        }
        const int64_t *c0 = dat[0], *c2 = dat[2], *c3 = dat[3], *c5 = dat[5], *c6 = dat[6], *c9 = dat[9];
        const int32_t *c1 = dat[1], *c10 = dat[10];
        duckdb_string_t *c4 = dat[4], *c7 = dat[7], *c8 = dat[8];
        for (idx_t r = 0; r < n; r++) {
            idx_t word = r / 64;
            uint64_t mask = UINT64_C(1) << (r % 64);
            RawCell row[FIELDS];
            row[0] = (val[0] && !(val[0][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c0[r]};
            row[1] = (val[1] && !(val[1][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c1[r]};
            row[2] = (val[2] && !(val[2][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c2[r]};
            row[3] = (val[3] && !(val[3][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c3[r]};
            if (val[4] && !(val[4][word] & mask)) {
                row[4] = (RawCell){.is_null = 1};
            } else {
                row[4] = (RawCell){.is_text = 1, .text = duckdb_string_t_data(&c4[r]), .len = duckdb_string_t_length(c4[r])};
            }
            row[5] = (val[5] && !(val[5][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c5[r]};
            row[6] = (val[6] && !(val[6][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c6[r]};
            if (val[7] && !(val[7][word] & mask)) {
                row[7] = (RawCell){.is_null = 1};
            } else {
                row[7] = (RawCell){.is_text = 1, .text = duckdb_string_t_data(&c7[r]), .len = duckdb_string_t_length(c7[r])};
            }
            if (val[8] && !(val[8][word] & mask)) {
                row[8] = (RawCell){.is_null = 1};
            } else {
                row[8] = (RawCell){.is_text = 1, .text = duckdb_string_t_data(&c8[r]), .len = duckdb_string_t_length(c8[r])};
            }
            row[9] = (val[9] && !(val[9][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c9[r]};
            row[10] = (val[10] && !(val[10][word] & mask)) ? (RawCell){.is_null = 1} : (RawCell){.integer = c10[r]};
            sink_row(&sink, row);
        }
        duckdb_destroy_data_chunk(&chunk);
    }
    const char *err = duckdb_result_error(&result);
    if (err && *err) fail(err);
    duckdb_destroy_result(&result);
#endif

    uint64_t out_bytes = sink_finish(&sink, out_path);
    destroy(&stmt);
    double export_elapsed = now() - export_start;
    close_db(&db);
    double elapsed = now() - start;

    printf("{\"engine\":\"%s\",\"scope\":\"%s\",\"format\":\"%s\",\"rows\":%" PRIu64
           ",\"export_seconds\":%.9g,\"elapsed_seconds\":%.9g,\"output_bytes\":%" PRIu64 ",\"peak_rss_bytes\":%" PRIu64
           ",\"sum_id\":%" PRId64 ",\"sum_duration\":%" PRId64 ",\"text_bytes\":%" PRIu64 "}\n",
           ENGINE,
           scope == SCOPE_SITE0 ? "site0" : "all1m",
           mode == MODE_SCAN ? "scan" : mode == MODE_CSV ? "csv" : mode == MODE_ZIP ? "zip" : "xlsx",
           sink.rows, export_elapsed, elapsed, out_bytes, rss(), sink.sum_id, sink.sum_duration, sink.text_bytes);
}

int main(int argc, char **argv) {
    init_urls();
    if (argc == 4 && strcmp(argv[1], "seed") == 0) {
        int64_t rows = strtoll(argv[3], NULL, 10);
        require(rows >= 1000 && rows % 20 == 0, "invalid row count");
        write_web(argv[2], rows);
        return 0;
    }
    if (argc == 6 && strcmp(argv[1], "measure") == 0) {
        int scope = strcmp(argv[3], "site0") == 0 ? SCOPE_SITE0 : strcmp(argv[3], "all1m") == 0 ? SCOPE_ALL1M : -1;
        int mode = strcmp(argv[4], "scan") == 0 ? MODE_SCAN
                 : strcmp(argv[4], "csv") == 0 ? MODE_CSV
                 : strcmp(argv[4], "zip") == 0 ? MODE_ZIP
                 : strcmp(argv[4], "xlsx") == 0 ? MODE_XLSX : -1;
        require(scope >= 0 && mode >= 0, "invalid scope/format");
        run_export(argv[2], scope, mode, argv[5]);
        return 0;
    }
    fail("usage: export_bench seed DB ROWS | measure DB <site0|all1m> <scan|csv|zip|xlsx> OUT");
    return 1;
}
