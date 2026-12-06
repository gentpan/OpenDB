package opendb

/*
#cgo linux LDFLAGS: -ldl
#include "loader.h"
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"
)

const (
	CodeOK          int32 = C.ODB_GO_OK
	CodeInvalid     int32 = C.ODB_GO_INVALID
	CodeIO          int32 = C.ODB_GO_IO
	CodeLocked      int32 = C.ODB_GO_LOCKED
	CodeCorrupt     int32 = C.ODB_GO_CORRUPT
	CodeUnsupported int32 = C.ODB_GO_UNSUPPORTED
	CodePanic       int32 = C.ODB_GO_PANIC
	CodeCancelled   int32 = C.ODB_GO_CANCELLED
)

type ColumnType uint32

const (
	TypeNull    ColumnType = C.ODB_GO_NULL
	TypeInteger ColumnType = C.ODB_GO_INTEGER
	TypeBoolean ColumnType = C.ODB_GO_BOOLEAN
	TypeFloat   ColumnType = C.ODB_GO_FLOAT
	TypeText    ColumnType = C.ODB_GO_TEXT
	TypeBlob    ColumnType = C.ODB_GO_BLOB
)

func (t ColumnType) String() string {
	switch t {
	case TypeInteger:
		return "INTEGER"
	case TypeBoolean:
		return "BOOLEAN"
	case TypeFloat:
		return "DOUBLE"
	case TypeText:
		return "TEXT"
	case TypeBlob:
		return "BLOB"
	default:
		return "NULL"
	}
}

var (
	ErrClosed = errors.New("opendb: handle is closed")
)

type Error struct {
	Code    int32
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("opendb (%d)", e.Code)
	}
	return fmt.Sprintf("opendb (%d): %s", e.Code, e.Message)
}

type Column struct {
	Name     string
	Type     ColumnType
	Nullable bool
}

type Result struct {
	Columns      []Column
	Rows         [][]any
	AffectedRows uint64
}

type Info struct {
	ABIVersion    uint32
	FormatVersion uint32
	PageSize      uint32
	PageCount     uint64
	CatalogRoot   uint64
	Generation    uint64
	UUID          string
}

type Options struct {
	LibraryPath      string
	Passphrase       string
	RawKey           []byte
	BusyTimeout      time.Duration
	CachePages       uint32
	ColumnCacheBytes uint64
}

type StreamOptions struct {
	BatchRows       int
	MemoryBudget    int
	MaxBufferedRows int
	Spill           *SpillOptions
}

type SpillOptions struct {
	Directory  string
	MaxBytes   uint64
	MergeFanIn int
}

type loadedLib struct {
	api C.odb_api_t
}

var (
	libCacheMu sync.Mutex
	libCache   = map[string]*loadedLib{}
)

func nativeLibName() string {
	switch runtime.GOOS {
	case "darwin":
		return "libopendb_ffi.dylib"
	case "windows":
		return "opendb_ffi.dll"
	default:
		return "libopendb_ffi.so"
	}
}

func candidateLibraryPaths(explicit string) []string {
	if explicit != "" {
		return []string{explicit}
	}
	var out []string
	seen := map[string]struct{}{}
	add := func(p string) {
		if p == "" {
			return
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	if env := os.Getenv("OPENDB_LIB"); env != "" {
		add(env)
	}
	name := nativeLibName()
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		add(filepath.Join(exeDir, name))
		add(filepath.Join(exeDir, "lib", name))
	}
	addDirHierarchy := func(start string) {
		dir := start
		for i := 0; i < 6; i++ {
			add(filepath.Join(dir, "target", "release", name))
			add(filepath.Join(dir, "target", "debug", name))
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	if wd, err := os.Getwd(); err == nil {
		addDirHierarchy(wd)
	}
	if _, srcFile, _, ok := runtime.Caller(0); ok {
		addDirHierarchy(filepath.Dir(srcFile))
	}
	add(name)
	return out
}

func loadNative(explicit string) (*loadedLib, error) {
	candidates := candidateLibraryPaths(explicit)
	libCacheMu.Lock()
	defer libCacheMu.Unlock()

	if explicit != "" {
		if l, ok := libCache[explicit]; ok {
			return l, nil
		}
	} else if len(candidates) > 0 {
		for _, c := range candidates {
			if l, ok := libCache[c]; ok {
				return l, nil
			}
		}
	}

	var errMsgs []string
	var errBuf [1024]C.char
	for _, cand := range candidates {
		// Skip non-bare paths that do not exist on disk unless explicit or bare library name.
		if explicit == "" && strings.ContainsRune(cand, filepath.Separator) {
			if st, err := os.Stat(cand); err != nil || st.IsDir() {
				continue
			}
		}
		cpath := C.CString(cand)
		l := &loadedLib{}
		rc := C.odb_load_library(cpath, &l.api, &errBuf[0], C.size_t(len(errBuf)))
		C.free(unsafe.Pointer(cpath))
		if rc == 0 {
			libCache[cand] = l
			return l, nil
		}
		errMsgs = append(errMsgs, C.GoString(&errBuf[0]))
	}
	return nil, fmt.Errorf("opendb: unable to load native library (%s): %s", nativeLibName(), strings.Join(errMsgs, "; "))
}

func makeError(rc C.int32_t, errBuf *[4096]C.char) error {
	if rc == 0 {
		return nil
	}
	return &Error{Code: int32(rc), Message: C.GoString(&errBuf[0])}
}

type DB struct {
	mu     sync.Mutex
	lib    *loadedLib
	ptr    unsafe.Pointer
	closed bool
}

func OpenInMemory(opts ...Options) (*DB, error) {
	return openInternal(":memory:", false, true, opts...)
}

func Open(path string, opts ...Options) (*DB, error) {
	return openInternal(path, false, false, opts...)
}

func Create(path string, opts ...Options) (*DB, error) {
	return openInternal(path, true, false, opts...)
}

func openInternal(path string, create bool, inMemory bool, opts ...Options) (*DB, error) {
	if path == "" || strings.ContainsRune(path, 0) {
		return nil, &Error{Code: CodeInvalid, Message: "invalid database path"}
	}
	var cfg Options
	if len(opts) > 0 {
		cfg = opts[0]
	}
	if cfg.Passphrase != "" && len(cfg.RawKey) > 0 {
		return nil, &Error{Code: CodeInvalid, Message: "specify at most one of Passphrase or RawKey"}
	}
	if strings.ContainsRune(cfg.Passphrase, 0) {
		return nil, &Error{Code: CodeInvalid, Message: "Passphrase cannot contain NUL byte"}
	}
	if len(cfg.RawKey) > 0 && len(cfg.RawKey) != 32 {
		return nil, &Error{Code: CodeInvalid, Message: "RawKey must be 32 bytes"}
	}
	if cfg.BusyTimeout < 0 {
		return nil, &Error{Code: CodeInvalid, Message: "BusyTimeout cannot be negative"}
	}
	lib, err := loadNative(cfg.LibraryPath)
	if err != nil {
		return nil, err
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	var ptr unsafe.Pointer
	var errBuf [4096]C.char
	var rc C.int32_t
	useCreate := create && !inMemory && path != ":memory:"
	hasOpenOpts := cfg.Passphrase != "" || len(cfg.RawKey) > 0 || cfg.BusyTimeout > 0 || cfg.CachePages > 0 || cfg.ColumnCacheBytes > 0
	if hasOpenOpts {
		var cPass *C.char
		if cfg.Passphrase != "" {
			cPass = C.CString(cfg.Passphrase)
			defer C.free(unsafe.Pointer(cPass))
		}
		var cKey *C.uint8_t
		var keyLen C.size_t
		if len(cfg.RawKey) > 0 {
			rawPtr := C.CBytes(cfg.RawKey)
			defer C.free(rawPtr)
			cKey = (*C.uint8_t)(rawPtr)
			keyLen = C.size_t(len(cfg.RawKey))
		}
		timeoutMs := C.uint64_t(cfg.BusyTimeout.Milliseconds())
		if useCreate {
			rc = C.odb_shim_create_with_options(
				&lib.api,
				cpath,
				C.uint32_t(cfg.CachePages),
				C.uint64_t(cfg.ColumnCacheBytes),
				timeoutMs,
				cPass,
				cKey,
				keyLen,
				&ptr,
				&errBuf[0],
				C.size_t(len(errBuf)),
			)
		} else {
			rc = C.odb_shim_open_with_options(
				&lib.api,
				cpath,
				C.uint32_t(cfg.CachePages),
				C.uint64_t(cfg.ColumnCacheBytes),
				timeoutMs,
				cPass,
				cKey,
				keyLen,
				&ptr,
				&errBuf[0],
				C.size_t(len(errBuf)),
			)
		}
	} else if useCreate {
		rc = C.odb_shim_create(&lib.api, cpath, &ptr, &errBuf[0], C.size_t(len(errBuf)))
	} else {
		rc = C.odb_shim_open(&lib.api, cpath, &ptr, &errBuf[0], C.size_t(len(errBuf)))
	}
	if rc != 0 {
		return nil, makeError(rc, &errBuf)
	}
	return &DB{lib: lib, ptr: ptr}, nil
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed || db.ptr == nil {
		db.closed = true
		db.ptr = nil
		return nil
	}
	ptr := db.ptr
	db.ptr = nil
	db.closed = true
	var errBuf [4096]C.char
	rc := C.odb_shim_close(&db.lib.api, ptr, &errBuf[0], C.size_t(len(errBuf)))
	return makeError(rc, &errBuf)
}

func (db *DB) usable() error {
	if db.closed || db.ptr == nil {
		return ErrClosed
	}
	return nil
}

func encodeParams(args []any, allocs *[]unsafe.Pointer) ([]C.odb_go_value_t, error) {
	if len(args) == 0 {
		return nil, nil
	}
	vals := make([]C.odb_go_value_t, len(args))
	for i, arg := range args {
		switch v := arg.(type) {
		case nil:
			vals[i].tag = C.ODB_GO_NULL
		case bool:
			vals[i].tag = C.ODB_GO_BOOLEAN
			if v {
				vals[i].integer = 1
			}
		case int:
			vals[i].tag = C.ODB_GO_INTEGER
			vals[i].integer = C.int64_t(v)
		case int64:
			vals[i].tag = C.ODB_GO_INTEGER
			vals[i].integer = C.int64_t(v)
		case int32:
			vals[i].tag = C.ODB_GO_INTEGER
			vals[i].integer = C.int64_t(v)
		case uint32:
			vals[i].tag = C.ODB_GO_INTEGER
			vals[i].integer = C.int64_t(v)
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, &Error{Code: CodeUnsupported, Message: "non-finite float values are unsupported"}
			}
			vals[i].tag = C.ODB_GO_FLOAT
			vals[i].floating = C.double(v)
		case float32:
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return nil, &Error{Code: CodeUnsupported, Message: "non-finite float values are unsupported"}
			}
			vals[i].tag = C.ODB_GO_FLOAT
			vals[i].floating = C.double(f)
		case string:
			vals[i].tag = C.ODB_GO_TEXT
			if len(v) > 0 {
				ptr := C.CBytes([]byte(v))
				*allocs = append(*allocs, ptr)
				vals[i].data = (*C.uint8_t)(ptr)
				vals[i].len = C.size_t(len(v))
			}
		case []byte:
			vals[i].tag = C.ODB_GO_BLOB
			if len(v) > 0 {
				ptr := C.CBytes(v)
				*allocs = append(*allocs, ptr)
				vals[i].data = (*C.uint8_t)(ptr)
				vals[i].len = C.size_t(len(v))
			}
		case time.Time:
			s := v.UTC().Format("2006-01-02 15:04:05")
			ptr := C.CBytes([]byte(s))
			*allocs = append(*allocs, ptr)
			vals[i].tag = C.ODB_GO_TEXT
			vals[i].data = (*C.uint8_t)(ptr)
			vals[i].len = C.size_t(len(s))
		default:
			return nil, &Error{Code: CodeInvalid, Message: fmt.Sprintf("unsupported parameter type %T", arg)}
		}
	}
	return vals, nil
}

func freeAllocs(allocs []unsafe.Pointer) {
	for _, p := range allocs {
		C.free(p)
	}
}

func decodeCell(cell *C.odb_go_value_t) any {
	switch cell.tag {
	case C.ODB_GO_NULL:
		return nil
	case C.ODB_GO_INTEGER:
		return int64(cell.integer)
	case C.ODB_GO_BOOLEAN:
		return cell.integer != 0
	case C.ODB_GO_FLOAT:
		return float64(cell.floating)
	case C.ODB_GO_TEXT:
		if cell.len == 0 || cell.data == nil {
			return ""
		}
		return C.GoStringN((*C.char)(unsafe.Pointer(cell.data)), C.int(cell.len))
	case C.ODB_GO_BLOB:
		if cell.len == 0 || cell.data == nil {
			return []byte{}
		}
		return C.GoBytes(unsafe.Pointer(cell.data), C.int(cell.len))
	default:
		return nil
	}
}

func extractResult(api *C.odb_api_t, res unsafe.Pointer) (Result, error) {
	var nrows, ncols C.size_t
	var affected C.uint64_t
	var errBuf [4096]C.char
	rc := C.odb_shim_result_shape(api, res, &nrows, &ncols, &affected, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return Result{}, makeError(rc, &errBuf)
	}
	nr := int(nrows)
	nc := int(ncols)
	cols := make([]Column, nc)
	for i := 0; i < nc; i++ {
		var cm C.odb_go_result_column_t
		rc = C.odb_shim_result_column(api, res, C.size_t(i), &cm, &errBuf[0], C.size_t(len(errBuf)))
		if rc != 0 {
			return Result{}, makeError(rc, &errBuf)
		}
		var cname string
		if cm.name != nil && cm.name_len > 0 {
			cname = C.GoStringN((*C.char)(unsafe.Pointer(cm.name)), C.int(cm.name_len))
		}
		cols[i] = Column{
			Name:     cname,
			Type:     ColumnType(cm.data_type),
			Nullable: cm.nullable != 0,
		}
	}
	rows := make([][]any, 0, nr)
	if nr > 0 && nc > 0 {
		chunkRows := 65536 / nc
		if chunkRows < 1 {
			chunkRows = 1
		}
		buf := make([]C.odb_go_value_t, chunkRows*nc)
		for offset := 0; offset < nr; {
			take := nr - offset
			if take > chunkRows {
				take = chunkRows
			}
			rc = C.odb_shim_result_values(api, res, C.size_t(offset), C.size_t(take), &buf[0], C.size_t(len(buf)), &errBuf[0], C.size_t(len(errBuf)))
			if rc != 0 {
				return Result{}, makeError(rc, &errBuf)
			}
			for r := 0; r < take; r++ {
				row := make([]any, nc)
				base := r * nc
				for c := 0; c < nc; c++ {
					row[c] = decodeCell(&buf[base+c])
				}
				rows = append(rows, row)
			}
			offset += take
		}
	}
	return Result{Columns: cols, Rows: rows, AffectedRows: uint64(affected)}, nil
}

func (db *DB) Execute(sqlText string, args ...any) (Result, error) {
	if strings.ContainsRune(sqlText, 0) {
		return Result{}, &Error{Code: CodeInvalid, Message: "SQL query contains NUL byte"}
	}
	var allocs []unsafe.Pointer
	defer freeAllocs(allocs)
	params, err := encodeParams(args, &allocs)
	if err != nil {
		return Result{}, err
	}
	var paramPtr *C.odb_go_value_t
	if len(params) > 0 {
		paramPtr = &params[0]
	}

	csql := C.CString(sqlText)
	defer C.free(unsafe.Pointer(csql))

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return Result{}, err
	}
	var resPtr unsafe.Pointer
	var errBuf [4096]C.char
	rc := C.odb_shim_execute(&db.lib.api, db.ptr, csql, paramPtr, C.size_t(len(params)), &resPtr, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return Result{}, makeError(rc, &errBuf)
	}
	defer func() {
		var fErr [256]C.char
		C.odb_shim_result_free(&db.lib.api, resPtr, &fErr[0], C.size_t(len(fErr)))
	}()
	return extractResult(&db.lib.api, resPtr)
}

func (db *DB) Describe(sqlText string, args ...any) ([]Column, error) {
	if strings.ContainsRune(sqlText, 0) {
		return nil, &Error{Code: CodeInvalid, Message: "SQL query contains NUL byte"}
	}
	var allocs []unsafe.Pointer
	defer freeAllocs(allocs)
	params, err := encodeParams(args, &allocs)
	if err != nil {
		return nil, err
	}
	var paramPtr *C.odb_go_value_t
	if len(params) > 0 {
		paramPtr = &params[0]
	}
	csql := C.CString(sqlText)
	defer C.free(unsafe.Pointer(csql))

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return nil, err
	}
	var resPtr unsafe.Pointer
	var errBuf [4096]C.char
	rc := C.odb_shim_describe(&db.lib.api, db.ptr, csql, paramPtr, C.size_t(len(params)), &resPtr, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return nil, makeError(rc, &errBuf)
	}
	defer func() {
		var fErr [256]C.char
		C.odb_shim_result_free(&db.lib.api, resPtr, &fErr[0], C.size_t(len(fErr)))
	}()
	res, err := extractResult(&db.lib.api, resPtr)
	if err != nil {
		return nil, err
	}
	return res.Columns, nil
}

type Stmt struct {
	mu     sync.Mutex
	db     *DB
	ptr    unsafe.Pointer
	params int
	closed bool
}

func (db *DB) Prepare(sqlText string) (*Stmt, error) {
	if strings.ContainsRune(sqlText, 0) {
		return nil, &Error{Code: CodeInvalid, Message: "SQL query contains NUL byte"}
	}
	csql := C.CString(sqlText)
	defer C.free(unsafe.Pointer(csql))

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return nil, err
	}
	var stmtPtr unsafe.Pointer
	var errBuf [4096]C.char
	rc := C.odb_shim_prepare(&db.lib.api, db.ptr, csql, &stmtPtr, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return nil, makeError(rc, &errBuf)
	}
	var cnt C.size_t
	rc = C.odb_shim_stmt_param_count(&db.lib.api, stmtPtr, &cnt, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		var fErr [256]C.char
		C.odb_shim_stmt_free(&db.lib.api, stmtPtr, &fErr[0], C.size_t(len(fErr)))
		return nil, makeError(rc, &errBuf)
	}
	return &Stmt{db: db, ptr: stmtPtr, params: int(cnt)}, nil
}

func (s *Stmt) ParameterCount() int { return s.params }

func (s *Stmt) Execute(args ...any) (Result, error) {
	var allocs []unsafe.Pointer
	defer freeAllocs(allocs)
	params, err := encodeParams(args, &allocs)
	if err != nil {
		return Result{}, err
	}
	var paramPtr *C.odb_go_value_t
	if len(params) > 0 {
		paramPtr = &params[0]
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ptr == nil {
		return Result{}, ErrClosed
	}
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if err := s.db.usable(); err != nil {
		return Result{}, err
	}
	var resPtr unsafe.Pointer
	var errBuf [4096]C.char
	rc := C.odb_shim_stmt_execute(&s.db.lib.api, s.db.ptr, s.ptr, paramPtr, C.size_t(len(params)), &resPtr, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return Result{}, makeError(rc, &errBuf)
	}
	defer func() {
		var fErr [256]C.char
		C.odb_shim_result_free(&s.db.lib.api, resPtr, &fErr[0], C.size_t(len(fErr)))
	}()
	return extractResult(&s.db.lib.api, resPtr)
}

func (s *Stmt) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ptr == nil {
		s.closed = true
		s.ptr = nil
		return nil
	}
	ptr := s.ptr
	s.ptr = nil
	s.closed = true
	var errBuf [4096]C.char
	rc := C.odb_shim_stmt_free(&s.db.lib.api, ptr, &errBuf[0], C.size_t(len(errBuf)))
	return makeError(rc, &errBuf)
}

func (db *DB) dbOp(op C.int) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return err
	}
	var errBuf [4096]C.char
	rc := C.odb_shim_db_op(&db.lib.api, db.ptr, op, &errBuf[0], C.size_t(len(errBuf)))
	return makeError(rc, &errBuf)
}

func (db *DB) dbStrOp(op C.int, s string) error {
	if strings.ContainsRune(s, 0) {
		return &Error{Code: CodeInvalid, Message: "string contains NUL byte"}
	}
	cs := C.CString(s)
	defer C.free(unsafe.Pointer(cs))
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return err
	}
	var errBuf [4096]C.char
	rc := C.odb_shim_db_str_op(&db.lib.api, db.ptr, op, cs, &errBuf[0], C.size_t(len(errBuf)))
	return makeError(rc, &errBuf)
}

func (db *DB) Begin() error                     { return db.dbOp(0) }
func (db *DB) Commit() error                    { return db.dbOp(1) }
func (db *DB) Rollback() error                  { return db.dbOp(2) }
func (db *DB) Checkpoint() error                { return db.dbOp(3) }
func (db *DB) Savepoint(name string) error      { return db.dbStrOp(0, name) }
func (db *DB) ReleaseSavepoint(name string) error { return db.dbStrOp(1, name) }
func (db *DB) RollbackToSavepoint(name string) error { return db.dbStrOp(2, name) }
func (db *DB) RefreshColumnSnapshot(table string) error { return db.dbStrOp(3, table) }
func (db *DB) Backup(dest string) error         { return db.dbStrOp(4, dest) }

func (db *DB) Check() (uint64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return 0, err
	}
	var pages C.uint64_t
	var errBuf [4096]C.char
	rc := C.odb_shim_check(&db.lib.api, db.ptr, &pages, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return 0, makeError(rc, &errBuf)
	}
	return uint64(pages), nil
}

func (db *DB) Info() (Info, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return Info{}, err
	}
	var inf C.odb_go_info_t
	var errBuf [4096]C.char
	rc := C.odb_shim_info(&db.lib.api, db.ptr, &inf, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return Info{}, makeError(rc, &errBuf)
	}
	uuid := C.GoBytes(unsafe.Pointer(&inf.uuid[0]), 16)
	return Info{
		ABIVersion:    uint32(inf.abi_version),
		FormatVersion: uint32(inf.format_version),
		PageSize:      uint32(inf.page_size),
		PageCount:     uint64(inf.page_count),
		CatalogRoot:   uint64(inf.catalog_root),
		Generation:    uint64(inf.generation),
		UUID:          hex.EncodeToString(uuid),
	}, nil
}

func (db *DB) ReadSnapshot() (*DB, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return nil, err
	}
	var snap unsafe.Pointer
	var errBuf [4096]C.char
	rc := C.odb_shim_read_snapshot(&db.lib.api, db.ptr, &snap, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return nil, makeError(rc, &errBuf)
	}
	return &DB{lib: db.lib, ptr: snap}, nil
}

type streamSink struct {
	api *C.odb_api_t
	fn  func([]Column, [][]any) error
	err error
}

var (
	streamMu    sync.Mutex
	streamNext  uintptr = 1
	streamSinks         = map[uintptr]*streamSink{}
)

//export odbGoStreamBatchCallback
func odbGoStreamBatchCallback(ctx C.uintptr_t, batch unsafe.Pointer) C.int32_t {
	id := uintptr(ctx)
	streamMu.Lock()
	sink := streamSinks[id]
	streamMu.Unlock()
	if sink == nil {
		return 1
	}
	res, err := extractResult(sink.api, batch)
	if err != nil {
		sink.err = err
		return 1
	}
	if err := sink.fn(res.Columns, res.Rows); err != nil {
		sink.err = err
		return 1
	}
	return 0
}

func (db *DB) Stream(ctx context.Context, sqlText string, opts StreamOptions, fn func([]Column, [][]any) error, args ...any) (uint64, error) {
	if strings.ContainsRune(sqlText, 0) {
		return 0, &Error{Code: CodeInvalid, Message: "SQL query contains NUL byte"}
	}
	if fn == nil {
		return 0, &Error{Code: CodeInvalid, Message: "stream callback cannot be nil"}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var allocs []unsafe.Pointer
	defer freeAllocs(allocs)
	params, err := encodeParams(args, &allocs)
	if err != nil {
		return 0, err
	}
	var paramPtr *C.odb_go_value_t
	if len(params) > 0 {
		paramPtr = &params[0]
	}
	csql := C.CString(sqlText)
	defer C.free(unsafe.Pointer(csql))

	var spillDirPtr *C.char
	var spillMax C.uint64_t
	var spillFan C.size_t
	if opts.Spill != nil {
		if opts.Spill.Directory != "" {
			if strings.ContainsRune(opts.Spill.Directory, 0) {
				return 0, &Error{Code: CodeInvalid, Message: "spill directory contains NUL byte"}
			}
			spillDirPtr = C.CString(opts.Spill.Directory)
			defer C.free(unsafe.Pointer(spillDirPtr))
		}
		spillMax = C.uint64_t(opts.Spill.MaxBytes)
		spillFan = C.size_t(opts.Spill.MergeFanIn)
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.usable(); err != nil {
		return 0, err
	}

	var errBuf [4096]C.char
	var tok unsafe.Pointer
	rc := C.odb_shim_cancel_create(&db.lib.api, &tok, &errBuf[0], C.size_t(len(errBuf)))
	if rc != 0 {
		return 0, makeError(rc, &errBuf)
	}
	done := make(chan struct{})
	var watchWG sync.WaitGroup
	if ctx.Done() != nil {
		watchWG.Add(1)
		go func() {
			defer watchWG.Done()
			select {
			case <-ctx.Done():
				var cErr [256]C.char
				C.odb_shim_cancel_trigger(&db.lib.api, tok, &cErr[0], C.size_t(len(cErr)))
			case <-done:
			}
		}()
	}
	defer func() {
		close(done)
		watchWG.Wait()
		var fErr [256]C.char
		C.odb_shim_cancel_free(&db.lib.api, tok, &fErr[0], C.size_t(len(fErr)))
	}()

	sink := &streamSink{api: &db.lib.api, fn: fn}
	streamMu.Lock()
	id := streamNext
	streamNext++
	streamSinks[id] = sink
	streamMu.Unlock()
	defer func() {
		streamMu.Lock()
		delete(streamSinks, id)
		streamMu.Unlock()
	}()

	var batchRows, memBudget, maxRows C.size_t
	if opts.BatchRows > 0 {
		batchRows = C.size_t(opts.BatchRows)
	}
	if opts.MemoryBudget > 0 {
		memBudget = C.size_t(opts.MemoryBudget)
	}
	if opts.MaxBufferedRows > 0 {
		maxRows = C.size_t(opts.MaxBufferedRows)
	}

	var delivered C.uint64_t
	rc = C.odb_shim_stream(
		&db.lib.api,
		db.ptr,
		csql,
		paramPtr,
		C.size_t(len(params)),
		batchRows,
		memBudget,
		maxRows,
		tok,
		C.uintptr_t(id),
		spillDirPtr,
		spillMax,
		spillFan,
		&delivered,
		&errBuf[0],
		C.size_t(len(errBuf)),
	)
	if sink.err != nil {
		return uint64(delivered), sink.err
	}
	if int32(rc) == CodeCancelled && ctx.Err() != nil {
		return uint64(delivered), ctx.Err()
	}
	if rc != 0 {
		return uint64(delivered), makeError(rc, &errBuf)
	}
	return uint64(delivered), nil
}
