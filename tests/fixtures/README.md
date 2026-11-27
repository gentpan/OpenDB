# Fixed binary compatibility fixture

`storage-v1.odb.bin` is an independently encoded format-v1 database, 12288 bytes.
It contains two superblocks and one raw data page. It was encoded using Python's
`struct.pack_into` and a reference CRC32C implementation, not Rust's encoders.

- UUID: `00112233-4455-4677-8899-aabbccddeeff`
- Superblock 0: generation 0, page count 2, no catalog.
- Superblock 1: generation 1, page count 3, no catalog.
- Page 2: kind 0, payload bytes `OpenDB fixture v1\x00\xff`.

Keep this fixture fixed. A format change should add a new fixture and an explicit
version/upgrade policy rather than silently regenerating the old one.
