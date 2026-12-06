"""Verify PostgreSQL wire protocol v3 server (`opendb serve`)."""
import pathlib
import socket
import struct
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
CLI = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT / "target/debug/opendb"


def find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF from PGWire server")
        buf.extend(chunk)
    return bytes(buf)


def send_startup(sock, user="postgres", database="opendb"):
    body = b"user\0" + user.encode() + b"\0database\0" + database.encode() + b"\0\0"
    pkt = struct.pack(">II", 8 + len(body), 196608) + body
    sock.sendall(pkt)


def send_ssl_request(sock):
    sock.sendall(struct.pack(">II", 8, 80877103))


def send_msg(sock, tag, body=b""):
    sock.sendall(tag + struct.pack(">I", 4 + len(body)) + body)


def read_msg(sock):
    hdr = recv_exact(sock, 5)
    tag = hdr[0:1]
    length = struct.unpack(">I", hdr[1:5])[0]
    body = recv_exact(sock, length - 4) if length > 4 else b""
    return tag, body


def read_until_ready(sock):
    msgs = []
    while True:
        tag, body = read_msg(sock)
        msgs.append((tag, body))
        if tag == b"Z":
            return msgs, chr(body[0])


def parse_row_desc(body):
    col_count = struct.unpack(">H", body[:2])[0]
    pos = 2
    cols = []
    for _ in range(col_count):
        nul = body.index(0, pos)
        name = body[pos:nul].decode()
        pos = nul + 1
        table_oid, attr, type_oid, type_size, type_mod, fmt = struct.unpack(
            ">Ihihih", body[pos : pos + 18]
        )
        pos += 18
        cols.append((name, type_oid, fmt))
    return cols


def parse_data_row(body):
    col_count = struct.unpack(">H", body[:2])[0]
    pos = 2
    vals = []
    for _ in range(col_count):
        vlen = struct.unpack(">i", body[pos : pos + 4])[0]
        pos += 4
        if vlen < 0:
            vals.append(None)
        else:
            vals.append(body[pos : pos + vlen].decode())
            pos += vlen
    return vals


def connect_and_auth(port, password):
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    # Test SSLRequest rejection ('N') first
    send_ssl_request(sock)
    ssl_reply = recv_exact(sock, 1)
    assert ssl_reply == b"N", ssl_reply

    send_startup(sock)
    tag, body = read_msg(sock)
    assert tag == b"R" and struct.unpack(">I", body)[0] == 3  # CleartextPassword
    send_msg(sock, b"p", password.encode() + b"\0")
    return sock


def main():
    with tempfile.TemporaryDirectory(prefix="opendb-pgwire-") as tmp:
        db_path = pathlib.Path(tmp) / "srv.odb"
        port = find_free_port()
        proc = subprocess.Popen(
            [
                str(CLI),
                "serve",
                str(db_path),
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--password",
                "pgsecret",
                "--passphrase",
                "disk-secret",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            ready_line = proc.stdout.readline()
            assert "OpenDB PGWire listening" in ready_line, (ready_line, proc.stderr.read())

            # 1. Wrong password fails cleanly with SQLSTATE 28P01
            bad_sock = connect_and_auth(port, "wrongpw")
            tag, body = read_msg(bad_sock)
            assert tag == b"E" and b"28P01" in body, (tag, body)
            bad_sock.close()

            # 2. Correct password authenticates cleanly
            sock = connect_and_auth(port, "pgsecret")
            tag, body = read_msg(sock)
            assert tag == b"R" and struct.unpack(">I", body)[0] == 0, (tag, body)
            startup_msgs, status = read_until_ready(sock)
            assert status == "I", status
            assert any(t == b"S" and b"server_version" in b for t, b in startup_msgs)

            # 3. Client compatibility queries & Simple Query DDL/DML/SELECT
            send_msg(sock, b"Q", b"SELECT version(); SET client_min_messages = warning\0")
            msgs, status = read_until_ready(sock)
            assert status == "I"
            ver_rows = [parse_data_row(b) for t, b in msgs if t == b"D"]
            assert ver_rows == [["PostgreSQL 16.0 (OpenDB)"]], ver_rows

            send_msg(
                sock,
                b"Q",
                b"CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, score DOUBLE, ok BOOLEAN, raw BLOB)\0",
            )
            msgs, status = read_until_ready(sock)
            assert status == "I" and any(t == b"C" for t, _ in msgs)

            send_msg(
                sock,
                b"Q",
                b"INSERT INTO items VALUES (1, 'alpha', 9.5, true, X'cafe'), (2, NULL, -1.25, false, NULL)\0",
            )
            msgs, status = read_until_ready(sock)
            assert any(t == b"C" and b"INSERT 0 2" in b for t, b in msgs), msgs

            send_msg(sock, b"Q", b"SELECT id, name, score, ok, raw FROM items ORDER BY id\0")
            msgs, status = read_until_ready(sock)
            row_desc = [parse_row_desc(b) for t, b in msgs if t == b"T"][0]
            assert [c[:2] for c in row_desc] == [
                ("id", 20),
                ("name", 25),
                ("score", 701),
                ("ok", 16),
                ("raw", 17),
            ], row_desc
            rows = [parse_data_row(b) for t, b in msgs if t == b"D"]
            assert rows == [
                ["1", "alpha", "9.5", "t", "\\xcafe"],
                ["2", None, "-1.25", "f", None],
            ], rows

            # 4. Extended Query (Parse / Describe / Bind / Execute / Sync)
            send_msg(
                sock,
                b"P",
                b"st1\0SELECT name, score FROM items WHERE id = $1 AND ok = $2\0"
                + struct.pack(">Hii", 2, 20, 16),
            )
            tag, _ = read_msg(sock)
            assert tag == b"1"

            send_msg(sock, b"D", b"Sst1\0")
            tag, pdesc = read_msg(sock)
            assert tag == b"t" and struct.unpack(">Hii", pdesc) == (2, 20, 16), pdesc
            tag, rdesc = read_msg(sock)
            assert tag == b"T" and [c[0] for c in parse_row_desc(rdesc)] == ["name", "score"]

            bind_body = (
                b"p1\0st1\0"
                + struct.pack(">H", 0)  # all text param formats
                + struct.pack(">H", 2)  # 2 param values
                + struct.pack(">i", 1) + b"1"
                + struct.pack(">i", 1) + b"t"
                + struct.pack(">H", 0)  # all text result formats
            )
            send_msg(sock, b"B", bind_body)
            tag, _ = read_msg(sock)
            assert tag == b"2"

            send_msg(sock, b"E", b"p1\0" + struct.pack(">i", 0))
            send_msg(sock, b"S", b"")
            msgs, status = read_until_ready(sock)
            assert status == "I"
            ext_rows = [parse_data_row(b) for t, b in msgs if t == b"D"]
            assert ext_rows == [["alpha", "9.5"]], ext_rows

            # 5. Transactions & error state ('T', 'E', 'I')
            send_msg(sock, b"Q", b"BEGIN\0")
            _, status = read_until_ready(sock)
            assert status == "T", status

            send_msg(sock, b"Q", b"INSERT INTO items VALUES (99, 'tmp', 0.0, false, NULL)\0")
            _, status = read_until_ready(sock)
            assert status == "T"

            # Failing query inside tx transitions ReadyForQuery to 'E' until ROLLBACK
            send_msg(sock, b"Q", b"SELECT * FROM no_such_table\0")
            msgs, status = read_until_ready(sock)
            assert any(t == b"E" for t, _ in msgs) and status == "E", status

            send_msg(sock, b"Q", b"SELECT 1\0")
            msgs, status = read_until_ready(sock)
            assert any(t == b"E" and b"25P02" in b for t, b in msgs) and status == "E"

            send_msg(sock, b"Q", b"ROLLBACK\0")
            _, status = read_until_ready(sock)
            assert status == "I"

            send_msg(sock, b"Q", b"SELECT COUNT(*) FROM items\0")
            msgs, status = read_until_ready(sock)
            assert [parse_data_row(b) for t, b in msgs if t == b"D"] == [["2"]]

            send_msg(sock, b"X", b"")
            sock.close()

            # 6. Adversarial framing, unknown message tag, abrupt tx rollback, and concurrency
            import threading

            # 6a. Unknown tag returns ErrorResponse 0A000 without killing connection
            s_adv = connect_and_auth(port, "pgsecret")
            tag, _ = read_msg(s_adv)
            assert tag == b"R"
            _, status = read_until_ready(s_adv)
            assert status == "I"
            send_msg(s_adv, b"Z", b"junk")
            msgs, status = read_until_ready(s_adv)
            assert any(t == b"E" and b"0A000" in b for t, b in msgs), msgs
            assert status == "I"

            # 6b. Begin tx + INSERT + abrupt TCP close rolls back uncommitted write
            send_msg(s_adv, b"Q", b"BEGIN\0")
            _, status = read_until_ready(s_adv)
            assert status == "T"
            send_msg(s_adv, b"Q", b"INSERT INTO items VALUES (888, 'ghost', 0.0, false, NULL)\0")
            _, status = read_until_ready(s_adv)
            assert status == "T"
            s_adv.close()

            # 6c. Oversized / invalid packet length drops only bad client; server remains healthy
            s_bad = socket.create_connection(("127.0.0.1", port), timeout=5)
            s_bad.sendall(struct.pack(">II", 0x7FFFFFF0, 196608))
            try:
                s_bad.recv(64)
            except OSError:
                pass
            s_bad.close()

            # 6d. Concurrent valid clients verify rollback & concurrent execution
            results = []
            errs = []

            def run_client(idx):
                try:
                    c = connect_and_auth(port, "pgsecret")
                    tag_c, _ = read_msg(c)
                    assert tag_c == b"R"
                    _, st_c = read_until_ready(c)
                    assert st_c == "I"
                    send_msg(c, b"Q", f"SELECT COUNT(*), {idx} FROM items\0".encode())
                    msgs_c, st_c = read_until_ready(c)
                    assert st_c == "I"
                    rows_c = [parse_data_row(b) for t, b in msgs_c if t == b"D"]
                    assert rows_c == [["2", str(idx)]], rows_c
                    send_msg(c, b"X", b"")
                    c.close()
                    results.append(idx)
                except Exception as exc:
                    errs.append(exc)

            threads = [threading.Thread(target=run_client, args=(i,)) for i in range(4)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()
            assert not errs, errs
            assert sorted(results) == [0, 1, 2, 3]
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    print("PASS: PGWire v3.0 server (SSLRequest, auth, Simple & Extended Query, OIDs, transactions & error recovery)")


if __name__ == "__main__":
    main()
