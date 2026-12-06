package opendb

import (
	"bytes"
	"context"
	"database/sql"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDatabaseSQLFullLifecycle(t *testing.T) {
	oldEnv := os.Getenv("OPENDB_LIB")
	_ = os.Unsetenv("OPENDB_LIB")
	defer func() {
		if oldEnv != "" {
			_ = os.Setenv("OPENDB_LIB", oldEnv)
		}
	}()

	db, err := sql.Open("opendb", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open(:memory:) failed: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	if err := db.Ping(); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	_, err = db.Exec(`CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		ok BOOLEAN NOT NULL,
		score DOUBLE,
		name TEXT,
		payload BLOB
	)`)
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	stmt, err := db.Prepare("INSERT INTO items VALUES (?, ?, ?, ?, ?)")
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	defer stmt.Close()

	rawBlob := []byte{0x00, 0xFF, 0x10, 0x00, 0x42}
	if _, err := stmt.Exec(int64(1), true, float64(3.5), "alpha\x00x", rawBlob); err != nil {
		t.Fatalf("stmt.Exec row 1 failed: %v", err)
	}
	if _, err := stmt.Exec(int64(2), false, nil, nil, nil); err != nil {
		t.Fatalf("stmt.Exec row 2 failed: %v", err)
	}

	// Transactions + rollback + savepoint SQL
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if _, err := tx.Exec("INSERT INTO items VALUES (3, TRUE, 9.5, 'rolled', X'AA')"); err != nil {
		t.Fatalf("tx.Exec failed: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	rows, err := db.Query("SELECT id, ok, score, name, payload FROM items ORDER BY id")
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil || len(colTypes) != 5 {
		t.Fatalf("ColumnTypes failed: %v", err)
	}
	if colTypes[0].DatabaseTypeName() != "INTEGER" || colTypes[2].DatabaseTypeName() != "DOUBLE" {
		t.Fatalf("unexpected column type names: %v %v", colTypes[0].DatabaseTypeName(), colTypes[2].DatabaseTypeName())
	}

	if !rows.Next() {
		t.Fatalf("expected row 1")
	}
	var id int64
	var ok bool
	var score sql.NullFloat64
	var name sql.NullString
	var payload []byte
	if err := rows.Scan(&id, &ok, &score, &name, &payload); err != nil {
		t.Fatalf("Scan row 1 failed: %v", err)
	}
	if id != 1 || !ok || !score.Valid || math.Abs(score.Float64-3.5) > 1e-12 || !name.Valid || name.String != "alpha\x00x" || !bytes.Equal(payload, rawBlob) {
		t.Fatalf("unexpected row 1 values: id=%d ok=%v score=%v name=%v payload=%x", id, ok, score, name, payload)
	}

	if !rows.Next() {
		t.Fatalf("expected row 2")
	}
	if err := rows.Scan(&id, &ok, &score, &name, &payload); err != nil {
		t.Fatalf("Scan row 2 failed: %v", err)
	}
	if id != 2 || ok || score.Valid || name.Valid || payload != nil {
		t.Fatalf("unexpected row 2 values: id=%d ok=%v score=%v name=%v payload=%v", id, ok, score, name, payload)
	}
	_ = rows.Close()

	// Joins + Windows + Zero-ETL Parquet roundtrip
	tmpDir := t.TempDir()
	pq := filepath.Join(tmpDir, "out.parquet")
	if _, err := db.Exec("COPY items TO '" + pq + "' (FORMAT parquet, COMPRESSION 'snappy')"); err != nil {
		t.Fatalf("COPY parquet failed: %v", err)
	}
	var sumID int64
	if err := db.QueryRow("WITH cte AS (SELECT id FROM read_parquet('" + pq + "')) SELECT SUM(id) FROM cte").Scan(&sumID); err != nil {
		t.Fatalf("CTE read_parquet failed: %v", err)
	}
	if sumID != 3 {
		t.Fatalf("expected sumID=3, got %d", sumID)
	}

	// Cancelled QueryContext returns context error promptly
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryContext(cctx, "SELECT id FROM items"); err == nil {
		t.Fatalf("expected cancelled context error")
	}
}

func TestDirectAPIAndPersistence(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "direct.odb")
	bakPath := filepath.Join(tmpDir, "direct-bak.odb")

	db, err := Create(dbPath)
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if _, err := db.Execute("CREATE TABLE t(id BIGINT PRIMARY KEY, tag TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if err := db.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if _, err := db.Execute("INSERT INTO t VALUES (1, 'one')"); err != nil {
		t.Fatalf("INSERT 1 failed: %v", err)
	}
	if err := db.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint failed: %v", err)
	}
	if _, err := db.Execute("INSERT INTO t VALUES (2, 'two')"); err != nil {
		t.Fatalf("INSERT 2 failed: %v", err)
	}
	if err := db.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint failed: %v", err)
	}
	if err := db.ReleaseSavepoint("sp1"); err != nil {
		t.Fatalf("ReleaseSavepoint failed: %v", err)
	}
	if err := db.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	snap, err := db.ReadSnapshot()
	if err != nil {
		t.Fatalf("ReadSnapshot failed: %v", err)
	}
	if _, err := db.Execute("INSERT INTO t VALUES (3, 'three')"); err != nil {
		t.Fatalf("INSERT 3 failed: %v", err)
	}
	snapRes, err := snap.Execute("SELECT COUNT(*) FROM t")
	if err != nil || snapRes.Rows[0][0].(int64) != 1 {
		t.Fatalf("snapshot count mismatch: res=%v err=%v", snapRes, err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap Close failed: %v", err)
	}

	if pages, err := db.Check(); err != nil || pages < 2 {
		t.Fatalf("Check failed: pages=%d err=%v", pages, err)
	}
	if inf, err := db.Info(); err != nil || inf.PageSize != 4096 || len(inf.UUID) != 32 {
		t.Fatalf("Info failed: inf=%+v err=%v", inf, err)
	}
	if err := db.Backup(bakPath); err != nil {
		t.Fatalf("Backup failed: %v", err)
	}

	var streamed int64
	if _, err := db.Stream(context.Background(), "SELECT id FROM t ORDER BY id", StreamOptions{}, func(_ []Column, rows [][]any) error {
		for _, r := range rows {
			streamed += r[0].(int64)
		}
		return nil
	}); err != nil {
		t.Fatalf("Stream failed: %v", err)
	}
	if streamed != 4 {
		t.Fatalf("expected streamed=4, got %d", streamed)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen via database/sql file:path?mode=open
	sqlDB, err := sql.Open("opendb", "file:"+bakPath+"?mode=open")
	if err != nil {
		t.Fatalf("sql.Open backup failed: %v", err)
	}
	defer sqlDB.Close()
	var cnt int64
	if err := sqlDB.QueryRow("SELECT COUNT(*) FROM t").Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("reopened backup count=%d err=%v", cnt, err)
	}
}

func TestEncryptionBusyTimeoutAndFTS(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "enc.odb")

	db, err := Create(dbPath, Options{
		Passphrase:  "go-secret",
		BusyTimeout: 500 * time.Millisecond,
		CachePages:  128,
	})
	if err != nil {
		t.Fatalf("encrypted Create failed: %v", err)
	}
	if _, err := db.Execute("CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if _, err := db.Execute("INSERT INTO docs VALUES (1, 'vectorized columnar kernel'), (2, 'gardening roses')"); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	if _, err := db.Execute("CALL create_fts_index('docs', 'id', 'body')"); err != nil {
		t.Fatalf("create_fts_index failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if _, err := Open(dbPath); err == nil {
		t.Fatalf("expected error opening encrypted db without passphrase")
	}
	if _, err := Open(dbPath, Options{Passphrase: "wrong"}); err == nil {
		t.Fatalf("expected error opening encrypted db with wrong passphrase")
	}

	// Open encrypted DB + FTS via database/sql DSN query params
	sqlDB, err := sql.Open("opendb", "file:"+dbPath+"?mode=open&passphrase=go-secret&busy_timeout=500ms")
	if err != nil {
		t.Fatalf("sql.Open encrypted DSN failed: %v", err)
	}
	var docID int64
	if err := sqlDB.QueryRow("SELECT doc_id FROM fts_search('docs', 'vectorized kernel', conjunctive := true)").Scan(&docID); err != nil || docID != 1 {
		t.Fatalf("FTS DSN query got docID=%d err=%v", docID, err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatalf("sqlDB Close failed: %v", err)
	}

	// Raw 32-byte key roundtrip
	rawPath := filepath.Join(tmpDir, "raw.odb")
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = byte(i + 1)
	}
	if _, err := Create(rawPath, Options{Passphrase: "a", RawKey: rawKey}); err == nil {
		t.Fatalf("expected error specifying both Passphrase and RawKey")
	}
	rawDB, err := Create(rawPath, Options{RawKey: rawKey})
	if err != nil {
		t.Fatalf("raw Create failed: %v", err)
	}
	if _, err := rawDB.Execute("CREATE TABLE kv(k BIGINT PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("CREATE kv failed: %v", err)
	}
	if _, err := rawDB.Execute("INSERT INTO kv VALUES (11, 'go-raw')"); err != nil {
		t.Fatalf("INSERT kv failed: %v", err)
	}
	_ = rawDB.Close()

	reopenRaw, err := Open(rawPath, Options{RawKey: rawKey})
	if err != nil {
		t.Fatalf("raw Open failed: %v", err)
	}
	res, err := reopenRaw.Execute("SELECT v FROM kv WHERE k = 11")
	if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != "go-raw" {
		t.Fatalf("raw SELECT got res=%+v err=%v", res, err)
	}
	_ = reopenRaw.Close()
}
