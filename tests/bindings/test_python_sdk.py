import ctypes
import datetime
import gc
import math
from pathlib import Path
import struct
import tempfile
import unittest

import opendb
from opendb._arrow import _PyCapsule_GetPointer
from opendb._ffi import ArrowArray, ArrowArrayStream, ArrowSchema


class PythonSdkTests(unittest.TestCase):
    def test_dbapi_globals_and_types(self):
        self.assertEqual(opendb.apilevel, "2.0")
        self.assertEqual(opendb.threadsafety, 1)
        self.assertEqual(opendb.paramstyle, "qmark")

        with opendb.connect(":memory:") as conn:
            conn.execute(
                "CREATE TABLE items(id BIGINT PRIMARY KEY, ok BOOLEAN, score DOUBLE, name TEXT, raw BLOB)"
            )
            # bool must remain Boolean, NOT Integer!
            blob_val = b"\x00\xff\x10hello\x00"
            conn.executemany(
                "INSERT INTO items VALUES (?, ?, ?, ?, ?)",
                [
                    (1, True, opendb.Float(1.5), "alpha\x00x", blob_val),
                    (2, False, opendb.Float(-2.25), "中文_β", b""),
                    (3, None, None, None, None),
                ],
            )
            cur = conn.execute(
                "SELECT id, ok, score, name, raw FROM items ORDER BY id"
            )
            self.assertEqual(cur.rowcount, 3)
            self.assertEqual([d[0] for d in cur.description], ["id", "ok", "score", "name", "raw"])
            self.assertEqual(cur.fetchone(), (1, True, 1.5, "alpha\x00x", blob_val))
            many = cur.fetchmany(2)
            self.assertEqual(len(many), 2)
            self.assertEqual(many[0], (2, False, -2.25, "中文_β", b""))
            self.assertEqual(many[1], (3, None, None, None, None))
            self.assertIsNone(cur.fetchone())

            # Dict projection + iterator protocol
            cur2 = conn.execute("SELECT id, name FROM items WHERE id <= 2 ORDER BY id")
            self.assertEqual(cur2.to_dicts(), [{"id": 1, "name": "alpha\x00x"}, {"id": 2, "name": "中文_β"}])
            cur3 = conn.execute("SELECT id FROM items ORDER BY id")
            self.assertEqual([r[0] for r in cur3], [1, 2, 3])

            # Integer parameter into DOUBLE column remains strictly typed
            with self.assertRaises((opendb.DataError, opendb.IntegrityError)):
                conn.execute("INSERT INTO items VALUES (?, ?, ?, ?, ?)", (4, True, 1, "x", b""))

            # Non-finite floats rejected
            with self.assertRaises(opendb.NotSupportedError):
                conn.execute("INSERT INTO items VALUES (?, ?, ?, ?, ?)", (4, True, float("nan"), "x", b""))

            # Integers out of signed 64-bit range rejected
            with self.assertRaises(opendb.DataError):
                conn.execute("SELECT ?", (1 << 63,))

            # Integrity constraint classifies as IntegrityError
            with self.assertRaises(opendb.IntegrityError):
                conn.execute("INSERT INTO items VALUES (?, ?, ?, ?, ?)", (1, True, 0.5, "dup", b""))

    def test_transactions_savepoints_backup_snapshot_and_executescript(self):
        with tempfile.TemporaryDirectory(prefix="opendb-py-") as tmpdir:
            db_path = Path(tmpdir) / "app.odb"
            bak_path = Path(tmpdir) / "app-backup.odb"

            with opendb.connect(db_path) as conn:
                conn.executescript(
                    """
                    -- comment with ; semicolon inside
                    CREATE TABLE logs(id BIGINT PRIMARY KEY, note TEXT DEFAULT 'ok;semi');
                    INSERT INTO logs VALUES (1, 'a;b'), (2, '/* not a split */');
                    """
                )
                conn.begin()
                conn.execute("INSERT INTO logs VALUES (3, 'tx_keep')")
                conn.savepoint("inner")
                conn.execute("INSERT INTO logs VALUES (4, 'tx_drop')")
                conn.rollback_to_savepoint("inner")
                conn.release_savepoint("inner")
                conn.commit()

                pages_checked = conn.check()
                self.assertGreaterEqual(pages_checked, 2)
                inf = conn.info()
                self.assertEqual(inf["page_size"], 4096)
                self.assertEqual(len(inf["uuid"]), 32)

                snap = conn.read_snapshot()
                try:
                    conn.execute("INSERT INTO logs VALUES (5, 'after_snap')")
                    self.assertEqual(snap.execute("SELECT COUNT(*) FROM logs").fetchone()[0], 3)
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM logs").fetchone()[0], 4)
                finally:
                    snap.close()

                conn.backup(bak_path)

            # Reopen existing without overwriting
            with opendb.connect(bak_path, create=False) as bak:
                rows = bak.execute("SELECT id, note FROM logs ORDER BY id").fetchall()
                self.assertEqual(
                    rows,
                    [(1, "a;b"), (2, "/* not a split */"), (3, "tx_keep"), (5, "after_snap")],
                )

    def test_zero_etl_parquet_csv_json_and_dates(self):
        with tempfile.TemporaryDirectory(prefix="opendb-py-io-") as tmpdir:
            pq = Path(tmpdir) / "events.parquet"
            csv_p = Path(tmpdir) / "events.csv"
            json_p = Path(tmpdir) / "events.json"

            with opendb.connect(":memory:") as conn:
                conn.execute("CREATE TABLE ev(id BIGINT, dt TEXT, ts TEXT, val DOUBLE)")
                d = datetime.date(2026, 3, 15)
                ts = datetime.datetime(2026, 3, 15, 10, 20, 30)
                conn.execute("INSERT INTO ev VALUES (?, ?, ?, ?)", (1, d, ts, 42.5))
                conn.execute("INSERT INTO ev VALUES (2, '2026-03-16', '2026-03-16 01:02:03', 7.5)")
                conn.execute(f"COPY ev TO '{pq}' (FORMAT parquet, COMPRESSION 'snappy')")
                conn.execute(f"COPY ev TO '{csv_p}' (FORMAT csv, HEADER true)")
                conn.execute(f"COPY ev TO '{json_p}' (FORMAT json)")

            with opendb.read_parquet(pq) as cur:
                rows = cur.fetchall()
                self.assertEqual(len(rows), 2)
                self.assertEqual(rows[0][0], 1)
                self.assertEqual(rows[0][1], "2026-03-15")
            with opendb.read_csv(csv_p) as cur:
                self.assertEqual(len(cur.fetchall()), 2)
            with opendb.read_json(json_p) as cur:
                self.assertEqual(len(cur.fetchall()), 2)
            with opendb.sql(f"SELECT SUM(val) FROM '{pq}'") as cur:
                self.assertAlmostEqual(cur.fetchone()[0], 50.0)

    def test_arrow_c_data_and_stream_capsules(self):
        with opendb.connect(":memory:") as conn:
            conn.execute("CREATE TABLE a(i INTEGER, f DOUBLE, b BOOLEAN, t TEXT, x BLOB)")
            conn.execute("INSERT INTO a VALUES (7, 3.25, TRUE, 'hi', X'DEADBEEF')")
            conn.execute("INSERT INTO a VALUES (NULL, NULL, FALSE, NULL, NULL)")
            cur = conn.execute("SELECT i, f, b, t, x FROM a ORDER BY i NULLS LAST")

            # Test __arrow_c_schema__ capsule independently
            s_only = cur.__arrow_c_schema__()
            s_only_ptr = _PyCapsule_GetPointer(s_only, b"arrow_schema")
            s_struct = ArrowSchema.from_address(s_only_ptr)
            self.assertEqual(s_struct.format, b"+s")
            self.assertEqual(s_struct.n_children, 5)
            del s_only
            gc.collect()

            # Test __arrow_c_array__ (schema + array)
            s_cap, a_cap = cur.__arrow_c_array__()
            s_ptr = ArrowSchema.from_address(_PyCapsule_GetPointer(s_cap, b"arrow_schema"))
            a_ptr = ArrowArray.from_address(_PyCapsule_GetPointer(a_cap, b"arrow_array"))
            self.assertEqual(a_ptr.length, 2)
            self.assertEqual(a_ptr.n_children, 5)
            self.assertEqual(s_ptr.children[0].contents.format, b"l")
            self.assertEqual(s_ptr.children[1].contents.format, b"g")
            self.assertEqual(s_ptr.children[2].contents.format, b"b")
            self.assertEqual(s_ptr.children[3].contents.format, b"u")
            self.assertEqual(s_ptr.children[4].contents.format, b"z")

            # Verify child 0 (i64)
            c0 = a_ptr.children[0].contents
            self.assertEqual(c0.null_count, 1)
            v0 = ctypes.string_at(c0.buffers[0], 1)[0]
            self.assertEqual(v0 & 0b11, 0b01)
            i64_val = struct.unpack("<q", ctypes.string_at(c0.buffers[1], 8))[0]
            self.assertEqual(i64_val, 7)

            # Verify child 1 (f64)
            c1 = a_ptr.children[1].contents
            f64_val = struct.unpack("<d", ctypes.string_at(c1.buffers[1], 8))[0]
            self.assertTrue(math.isclose(f64_val, 3.25))

            # Verify child 2 (bool)
            c2 = a_ptr.children[2].contents
            self.assertEqual(c2.null_count, 0)
            b_bits = ctypes.string_at(c2.buffers[1], 1)[0]
            self.assertEqual(b_bits & 0b11, 0b01)

            # Verify child 3 (utf8)
            c3 = a_ptr.children[3].contents
            off3 = struct.unpack("<3i", ctypes.string_at(c3.buffers[1], 12))
            self.assertEqual(off3, (0, 2, 2))
            self.assertEqual(ctypes.string_at(c3.buffers[2], 2), b"hi")

            # Verify child 4 (binary)
            c4 = a_ptr.children[4].contents
            off4 = struct.unpack("<3i", ctypes.string_at(c4.buffers[1], 12))
            self.assertEqual(off4, (0, 4, 4))
            self.assertEqual(ctypes.string_at(c4.buffers[2], 4), b"\xde\xad\xbe\xef")

            # Release caps after closing cursor & connection (independent lifetime!)
            cur2 = conn.execute("SELECT i FROM a ORDER BY i NULLS LAST")
            st_cap = cur2.__arrow_c_stream__()
            st = ArrowArrayStream.from_address(_PyCapsule_GetPointer(st_cap, b"arrow_array_stream"))

            cur.close()
            cur2.close()
        # connection is now closed too
        del s_cap, a_cap
        gc.collect()

        # Consume ArrowArrayStream AFTER connection closed!
        out_schema = ArrowSchema()
        out_batch = ArrowArray()
        self.assertEqual(st.get_schema(st, ctypes.byref(out_schema)), 0)
        self.assertEqual(out_schema.n_children, 1)
        out_schema.release(ctypes.byref(out_schema))

        self.assertEqual(st.get_next(st, ctypes.byref(out_batch)), 0)
        self.assertEqual(out_batch.length, 2)
        out_batch.release(ctypes.byref(out_batch))

        eof_batch = ArrowArray()
        self.assertEqual(st.get_next(st, ctypes.byref(eof_batch)), 0)
        self.assertFalse(bool(eof_batch.release))
        del st_cap
        gc.collect()

    def test_encryption_busy_timeout_fts_and_read_sqlite(self):
        import sqlite3
        from opendb import DatabaseError, ProgrammingError, read_sqlite

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "enc.odb"
            with opendb.connect(
                db_path, passphrase="py-secret", busy_timeout_ms=500, cache_pages=128
            ) as conn:
                conn.execute("CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
                conn.execute(
                    "INSERT INTO docs VALUES (1, 'vectorized engine'), (2, 'tomato gardening')"
                )
                conn.execute("CALL create_fts_index('docs', 'id', 'body')")

            with self.assertRaises(DatabaseError):
                opendb.connect(db_path, create=False)
            with self.assertRaises(DatabaseError):
                opendb.connect(db_path, create=False, passphrase="wrong")
            with self.assertRaises(ProgrammingError):
                opendb.connect(":memory:", passphrase="a", raw_key=b"\x01" * 32)

            with opendb.connect(
                db_path, create=False, passphrase="py-secret", busy_timeout_ms=500
            ) as conn:
                rows = conn.execute(
                    "SELECT doc_id FROM fts_search('docs', 'vectorized engine', conjunctive := true)"
                ).fetchall()
                self.assertEqual(rows, [(1,)])

            raw_path = tmp_path / "raw.odb"
            raw_key = bytes(range(32))
            with opendb.connect(raw_path, raw_key=raw_key) as conn:
                conn.execute("CREATE TABLE kv(k BIGINT PRIMARY KEY, v TEXT)")
                conn.execute("INSERT INTO kv VALUES (?, ?)", (7, "raw-ok"))
            with opendb.connect(raw_path, create=False, raw_key=raw_key) as conn:
                self.assertEqual(conn.execute("SELECT v FROM kv WHERE k = 7").fetchone(), ("raw-ok",))

            sqlite_path = tmp_path / "legacy.sqlite"
            sq = sqlite3.connect(sqlite_path)
            sq.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, note TEXT)")
            sq.executemany("INSERT INTO notes VALUES (?, ?)", [(1, "hello"), (2, "world")])
            sq.commit()
            sq.close()
            self.assertEqual(
                sorted(read_sqlite(sqlite_path, "notes").fetchall()),
                [(1, "hello"), (2, "world")],
            )


if __name__ == "__main__":
    unittest.main()
