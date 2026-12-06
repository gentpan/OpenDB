# OpenDB Go SDK & `database/sql` Driver

Standalone zero-dependency Go binding and standard `database/sql` driver for OpenDB.

- Pure CGo dynamic loader over `libopendb_ffi.{dylib,so,dll}` (no third-party Go dependencies).
- Standard `database/sql` registration (`_ "github.com/opendb-dev/opendb/bindings/go"` with driver name `"opendb"`).
- Direct Go API (`opendb.Open`, `opendb.Create`, `opendb.OpenInMemory`, `Savepoint`, `ReadSnapshot`, `Backup`, `Check`, `Info`, `Stream` with `context.Context` cancellation) plus `Options.{Passphrase, RawKey, BusyTimeout, CachePages, ColumnCacheBytes}` and DSN query parameters (`file:app.odb?passphrase=secret&busy_timeout=500ms`).

## Quick Start

```go
package main

import (
    "database/sql"
    "fmt"
    _ "github.com/opendb-dev/opendb/bindings/go"
)

func main() {
    db, err := sql.Open("opendb", ":memory:")
    if err != nil {
        panic(err)
    }
    defer db.Close()

    if _, err := db.Exec("CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT)"); err != nil {
        panic(err)
    }
    if _, err := db.Exec("INSERT INTO users VALUES (?, ?)", int64(1), "Alice"); err != nil {
        panic(err)
    }
    var name string
    if err := db.QueryRow("SELECT name FROM users WHERE id = ?", int64(1)).Scan(&name); err != nil {
        panic(err)
    }
    fmt.Println(name)
}
```

## Encryption & Open Options

```go
db, err := opendb.Create("secret.odb", opendb.Options{
    Passphrase:  "my-secret",
    BusyTimeout: 500 * time.Millisecond,
})
// Or via database/sql DSN:
sqlDB, err := sql.Open("opendb", "file:secret.odb?mode=open&passphrase=my-secret&busy_timeout=500ms")
```
