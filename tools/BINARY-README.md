# OpenDB native preview

The archive contains the OpenDB command-line tool and the experimental C SDK for the named platform. See `BUILD.json` for the build version and `CHANGELOG.md` for release scope.

From the unpacked directory:

```sh
./bin/opendb --version
./bin/opendb create demo.odb
./bin/opendb sql demo.odb 'CREATE TABLE visits(id BIGINT PRIMARY KEY, page TEXT NOT NULL)'
./bin/opendb sql demo.odb "INSERT INTO visits VALUES(1,'/home')"
./bin/opendb sql demo.odb 'SELECT * FROM visits'
./bin/opendb check demo.odb
```

To embed OpenDB in a C program, include `include/opendb.h` and link the shared library in `lib/`. For example:

```sh
cc -std=c11 -I include examples/c/basic.c -L lib -lopendb_ffi -Wl,-rpath,"$PWD/lib" -o demo-c
./demo-c demo-c.odb
```

OpenDB is a developer preview. A database file has one open handle at a time. Use a backup before upgrading and test the new build on a copy of your data.

On macOS, this preview is an ad hoc build without Developer ID notarization. The offline source installation is available for systems that require a trusted local build.
