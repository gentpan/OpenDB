package opendb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
)

func init() {
	sql.Register("opendb", &Driver{})
}

type Driver struct{}

func (d *Driver) Open(dsn string) (driver.Conn, error) {
	return d.openDSN(dsn)
}

func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	return &connector{driver: d, dsn: dsn}, nil
}

type connector struct {
	driver *Driver
	dsn    string
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.driver.openDSN(c.dsn)
}

func (c *connector) Driver() driver.Driver { return c.driver }

func parseDSN(dsn string) (path string, mode string, opts Options, err error) {
	if dsn == "" || dsn == ":memory:" {
		return ":memory:", "memory", opts, nil
	}
	if !strings.HasPrefix(dsn, "file:") {
		return dsn, "rwc", opts, nil
	}
	rest := strings.TrimPrefix(dsn, "file:")
	qIdx := strings.IndexByte(rest, '?')
	mode = "rwc"
	if qIdx < 0 {
		path = rest
	} else {
		path = rest[:qIdx]
		q, qErr := url.ParseQuery(rest[qIdx+1:])
		if qErr != nil {
			return "", "", opts, qErr
		}
		if m := q.Get("mode"); m != "" {
			mode = strings.ToLower(m)
		}
		opts.LibraryPath = q.Get("library")
		opts.Passphrase = q.Get("passphrase")
		if bt := q.Get("busy_timeout"); bt != "" {
			if ms, intErr := strconv.ParseInt(bt, 10, 64); intErr == nil {
				if ms < 0 {
					return "", "", opts, fmt.Errorf("opendb: negative busy_timeout %q", bt)
				}
				opts.BusyTimeout = time.Duration(ms) * time.Millisecond
			} else if d, durErr := time.ParseDuration(bt); durErr == nil {
				if d < 0 {
					return "", "", opts, fmt.Errorf("opendb: negative busy_timeout %q", bt)
				}
				opts.BusyTimeout = d
			} else {
				return "", "", opts, fmt.Errorf("opendb: invalid busy_timeout %q", bt)
			}
		}
	}
	if path == "" || path == ":memory:" {
		return ":memory:", "memory", opts, nil
	}
	switch mode {
	case "open", "create", "rwc", "memory":
	default:
		return "", "", opts, fmt.Errorf("opendb: unsupported DSN mode %q", mode)
	}
	return path, mode, opts, nil
}

func (d *Driver) openDSN(dsn string) (driver.Conn, error) {
	path, mode, opts, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	var db *DB
	switch mode {
	case "memory":
		db, err = OpenInMemory(opts)
	case "open":
		db, err = Open(path, opts)
	case "create":
		db, err = Create(path, opts)
	default: // rwc
		if _, statErr := os.Stat(path); statErr == nil {
			db, err = Open(path, opts)
		} else {
			db, err = Create(path, opts)
		}
	}
	if err != nil {
		return nil, err
	}
	return &sqlConn{db: db}, nil
}

type sqlConn struct {
	db *DB
}

func (c *sqlConn) Close() error {
	return c.db.Close()
}

func (c *sqlConn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.db.Info()
	if err != nil {
		return driver.ErrBadConn
	}
	return nil
}

func (c *sqlConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *sqlConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stmt, err := c.db.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &sqlStmt{db: c.db, stmt: stmt, query: query}, nil
}

func (c *sqlConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *sqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.ReadOnly {
		return nil, errors.New("opendb: read-only SQL transactions use ReadSnapshot()")
	}
	if err := c.db.Begin(); err != nil {
		return nil, err
	}
	return &sqlTx{db: c.db}, nil
}

func convertNamedValues(args []driver.NamedValue) ([]any, error) {
	if len(args) == 0 {
		return nil, nil
	}
	out := make([]any, len(args))
	for i, nv := range args {
		if nv.Name != "" {
			return nil, fmt.Errorf("opendb: named parameters are not supported (%q)", nv.Name)
		}
		out[i] = nv.Value
	}
	return out, nil
}

func (c *sqlConn) CheckNamedValue(nv *driver.NamedValue) error {
	switch nv.Value.(type) {
	case nil, bool, int64, int, int32, uint32, float64, float32, string, []byte, time.Time:
		return nil
	default:
		return driver.ErrSkip
	}
}

func (c *sqlConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}
	res, err := c.db.Execute(query, params...)
	if err != nil {
		return nil, err
	}
	return sqlResult{affected: int64(res.AffectedRows)}, nil
}

func isSelectLike(query string) bool {
	trimmed := strings.TrimSpace(query)
	if len(trimmed) < 4 {
		return false
	}
	upper := strings.ToUpper(trimmed)
	return strings.HasPrefix(upper, "SELECT") ||
		strings.HasPrefix(upper, "WITH") ||
		strings.HasPrefix(upper, "VALUES") ||
		strings.HasPrefix(upper, "SHOW") ||
		strings.HasPrefix(upper, "DESCRIBE") ||
		strings.HasPrefix(upper, "EXPLAIN")
}

func (c *sqlConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}
	if ctx.Done() != nil && isSelectLike(query) {
		var cols []Column
		var allRows [][]any
		_, err := c.db.Stream(ctx, query, StreamOptions{}, func(cCols []Column, batch [][]any) error {
			if cols == nil {
				cols = cCols
			}
			allRows = append(allRows, batch...)
			return nil
		}, params...)
		if err != nil {
			// Fallback to Execute for SELECT-like constructs not yet streamable (e.g. DDL/SHOW/EXPLAIN).
			var odbErr *Error
			if errors.As(err, &odbErr) && odbErr.Code == CodeUnsupported {
				res, exErr := c.db.Execute(query, params...)
				if exErr != nil {
					return nil, exErr
				}
				return &sqlRows{cols: res.Columns, rows: res.Rows}, nil
			}
			return nil, err
		}
		if cols == nil {
			if desc, dErr := c.db.Describe(query, params...); dErr == nil {
				cols = desc
			}
		}
		return &sqlRows{cols: cols, rows: allRows}, nil
	}
	res, err := c.db.Execute(query, params...)
	if err != nil {
		return nil, err
	}
	return &sqlRows{cols: res.Columns, rows: res.Rows}, nil
}

type sqlTx struct {
	db *DB
}

func (t *sqlTx) Commit() error   { return t.db.Commit() }
func (t *sqlTx) Rollback() error { return t.db.Rollback() }

type sqlResult struct {
	affected int64
}

func (r sqlResult) LastInsertId() (int64, error) {
	return 0, errors.New("opendb: use RETURNING id instead of LastInsertId")
}

func (r sqlResult) RowsAffected() (int64, error) { return r.affected, nil }

type sqlStmt struct {
	db    *DB
	stmt  *Stmt
	query string
}

func (s *sqlStmt) Close() error { return s.stmt.Close() }

func (s *sqlStmt) NumInput() int { return s.stmt.ParameterCount() }

func (s *sqlStmt) Exec(args []driver.Value) (driver.Result, error) {
	params := make([]any, len(args))
	for i, v := range args {
		params[i] = v
	}
	res, err := s.stmt.Execute(params...)
	if err != nil {
		return nil, err
	}
	return sqlResult{affected: int64(res.AffectedRows)}, nil
}

func (s *sqlStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}
	res, err := s.stmt.Execute(params...)
	if err != nil {
		return nil, err
	}
	return sqlResult{affected: int64(res.AffectedRows)}, nil
}

func (s *sqlStmt) Query(args []driver.Value) (driver.Rows, error) {
	params := make([]any, len(args))
	for i, v := range args {
		params[i] = v
	}
	res, err := s.stmt.Execute(params...)
	if err != nil {
		return nil, err
	}
	return &sqlRows{cols: res.Columns, rows: res.Rows}, nil
}

func (s *sqlStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}
	res, err := s.stmt.Execute(params...)
	if err != nil {
		return nil, err
	}
	return &sqlRows{cols: res.Columns, rows: res.Rows}, nil
}

type sqlRows struct {
	cols []Column
	rows [][]any
	idx  int
}

func (r *sqlRows) Columns() []string {
	names := make([]string, len(r.cols))
	for i, c := range r.cols {
		names[i] = c.Name
	}
	return names
}

func (r *sqlRows) Close() error {
	r.rows = nil
	return nil
}

func (r *sqlRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.idx]
	r.idx++
	for i := 0; i < len(dest) && i < len(row); i++ {
		dest[i] = row[i]
	}
	return nil
}

func (r *sqlRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.cols) {
		return ""
	}
	return r.cols[index].Type.String()
}

func (r *sqlRows) ColumnTypeNullable(index int) (nullable, ok bool) {
	if index < 0 || index >= len(r.cols) {
		return false, false
	}
	return r.cols[index].Nullable, true
}

func (r *sqlRows) ColumnTypeScanType(index int) reflect.Type {
	if index < 0 || index >= len(r.cols) {
		return nil
	}
	switch r.cols[index].Type {
	case TypeInteger:
		return reflect.TypeOf(int64(0))
	case TypeBoolean:
		return reflect.TypeOf(false)
	case TypeFloat:
		return reflect.TypeOf(float64(0))
	case TypeText:
		return reflect.TypeOf("")
	case TypeBlob:
		return reflect.TypeOf([]byte(nil))
	default:
		return reflect.TypeOf((*any)(nil)).Elem()
	}
}
