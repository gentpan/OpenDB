#!/usr/bin/env python3
"""Zero-dependency PEP 427 Python wheel builder and verifier for OpenDB."""

import argparse
import base64
import csv
import hashlib
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import zipfile

from package_source import ROOT, release_version

PLATFORM_TAGS = {
    ("Darwin", "arm64"): "macosx_11_0_arm64",
    ("Darwin", "x86_64"): "macosx_10_15_x86_64",
    ("Linux", "x86_64"): "manylinux_2_17_x86_64",
    ("Linux", "aarch64"): "manylinux_2_28_aarch64",
    ("Linux", "arm64"): "manylinux_2_28_aarch64",
    ("Windows", "AMD64"): "win_amd64",
    ("Windows", "x86_64"): "win_amd64",
    ("Windows", "ARM64"): "win_arm64",
}


def cargo_to_pep440(version):
    m = re.match(r"^([0-9]+\.[0-9]+\.[0-9]+)(?:-([A-Za-z0-9.-]+))?$", version)
    if not m:
        raise ValueError(f"Unsupported version string: {version}")
    base, pre = m.group(1), m.group(2)
    if not pre:
        return base
    pre_norm = pre.lower().replace("alpha.", "a").replace("beta.", "b").replace("rc.", "rc")
    return f"{base}{pre_norm}"


def native_lib_name():
    system = platform.system()
    if system == "Darwin":
        return "libopendb_ffi.dylib"
    if system == "Windows":
        return "opendb_ffi.dll"
    return "libopendb_ffi.so"


def b64_sha256(data):
    digest = hashlib.sha256(data).digest()
    return "sha256=" + base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def build_wheel(build_dir, output_dir, platform_tag=None):
    version = release_version()
    pep_ver = cargo_to_pep440(version)
    system = platform.system()
    machine = platform.machine()
    plat_tag = platform_tag or PLATFORM_TAGS.get((system, machine))
    if not plat_tag:
        raise ValueError(f"Unsupported host platform for wheel: {system}/{machine}")

    lib_name = native_lib_name()
    native_lib = (build_dir / lib_name).resolve()
    if not native_lib.is_file():
        raise FileNotFoundError(f"Missing native library: {native_lib}")

    output_dir.mkdir(parents=True, exist_ok=True)
    wheel_name = f"opendb-{pep_ver}-py3-none-{plat_tag}.whl"
    wheel_path = output_dir.resolve() / wheel_name
    sha_path = wheel_path.with_name(wheel_name + ".sha256")

    dist_info = f"opendb-{pep_ver}.dist-info"
    py_root = ROOT / "bindings" / "python" / "opendb"
    readme = (ROOT / "bindings" / "python" / "README.md").read_text(encoding="utf-8")

    metadata = (
        "Metadata-Version: 2.1\n"
        "Name: opendb\n"
        f"Version: {pep_ver}\n"
        "Summary: Embedded HTAP SQL database combining transactional row storage with columnar analytics and Apache Arrow zero-copy export\n"
        "License: MIT\n"
        "Requires-Python: >=3.9\n"
        "Description-Content-Type: text/markdown\n\n"
        f"{readme}"
    ).encode("utf-8")

    wheel_meta = (
        "Wheel-Version: 1.0\n"
        "Generator: opendb-build-wheel 0.1\n"
        "Root-Is-Purelib: false\n"
        f"Tag: py3-none-{plat_tag}\n"
    ).encode("utf-8")

    entries = []
    for path in sorted(py_root.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        rel = Path("opendb") / path.relative_to(py_root)
        entries.append((rel.as_posix(), path.read_bytes(), 0o644))

    entries.append((f"opendb/_native/{lib_name}", native_lib.read_bytes(), 0o755))
    entries.append((f"{dist_info}/METADATA", metadata, 0o644))
    entries.append((f"{dist_info}/WHEEL", wheel_meta, 0o644))
    entries.append((f"{dist_info}/top_level.txt", b"opendb\n", 0o644))
    entries.append((f"{dist_info}/LICENSE", (ROOT / "LICENSE").read_bytes(), 0o644))

    record_rows = []
    with zipfile.ZipFile(wheel_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for arc_name, data, mode in entries:
            zi = zipfile.ZipInfo(arc_name, date_time=(2026, 12, 1, 0, 0, 0))
            zi.create_system = 3
            zi.external_attr = (0o100000 | mode) << 16
            zf.writestr(zi, data)
            record_rows.append(f"{arc_name},{b64_sha256(data)},{len(data)}")
        record_rows.append(f"{dist_info}/RECORD,,")
        rec_bytes = ("\n".join(record_rows) + "\n").encode("utf-8")
        zi = zipfile.ZipInfo(f"{dist_info}/RECORD", date_time=(2026, 12, 1, 0, 0, 0))
        zi.create_system = 3
        zi.external_attr = (0o100000 | 0o644) << 16
        zf.writestr(zi, rec_bytes)

    digest = hashlib.sha256(wheel_path.read_bytes()).hexdigest()
    sha_path.write_text(f"{digest}  {wheel_name}\n", encoding="utf-8")
    return wheel_path, digest


def verify_wheel(wheel_path):
    with tempfile.TemporaryDirectory(prefix="opendb-wheel-verify-") as tmp:
        tmp_path = Path(tmp)
        with zipfile.ZipFile(wheel_path) as zf:
            zf.extractall(tmp_path)
        dist_infos = list(tmp_path.glob("*.dist-info"))
        if len(dist_infos) != 1:
            raise AssertionError(f"Expected 1 dist-info directory, found {dist_infos}")
        record_path = dist_infos[0] / "RECORD"
        with record_path.open(newline="", encoding="utf-8") as fh:
            for row in csv.reader(fh):
                arc, digest, size_str = row
                target = tmp_path / arc
                assert target.is_file(), f"Missing archived file: {arc}"
                if arc.endswith("/RECORD"):
                    assert digest == "" and size_str == ""
                else:
                    data = target.read_bytes()
                    assert len(data) == int(size_str), f"Size mismatch for {arc}"
                    assert b64_sha256(data) == digest, f"Digest mismatch for {arc}"

        env = os.environ.copy()
        env.pop("OPENDB_LIB", None)
        env["PYTHONPATH"] = str(tmp_path)
        smoke = (
            "from pathlib import Path; "
            "import opendb; "
            f"assert Path(opendb.__file__).resolve().is_relative_to(Path({repr(str(tmp_path))}).resolve()); "
            "conn = opendb.connect(':memory:'); "
            "conn.execute('CREATE TABLE w(id INTEGER, name TEXT)'); "
            "conn.execute(\"INSERT INTO w VALUES (1, 'wheel_ok')\"); "
            "cur = conn.execute('SELECT id, name FROM w'); "
            "rows = cur.fetchall(); "
            "assert rows == [(1, 'wheel_ok')], rows; "
            "s, a = cur.__arrow_c_array__(); "
            "st = cur.__arrow_c_stream__(); "
            "del s, a, st; "
            "cur.close(); conn.close(); "
            "print('PASS: wheel isolated runtime and Arrow capsule smoke test')"
        )
        subprocess.run([sys.executable, "-c", smoke], env=env, cwd=tmp_path, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "dist")
    parser.add_argument("--platform-tag", help="Override PEP 425 wheel platform tag")
    parser.add_argument("--verify", action="store_true", help="Verify RECORD hashes and run isolated import test")
    args = parser.parse_args()
    wheel_path, digest = build_wheel(args.build_dir, args.output_dir, args.platform_tag)
    print(f"{digest}  {wheel_path}")
    if args.verify:
        verify_wheel(wheel_path)


if __name__ == "__main__":
    main()
