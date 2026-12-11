#!/usr/bin/env python3
"""Build a verified, offline source archive from the public release tree."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
FILES = (
    "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "README.md", "LICENSE",
    "CHANGELOG.md", "RELEASING.md", "THIRD_PARTY_NOTICES.md", ".gitignore", ".cargo/config.toml",
)
DIRECTORIES = ("crates", "bindings", "examples", "tests", "vendor", "tools", "packaging", ".github/workflows", "benchmarks/runners", "docs/assets")
DOCS = (
    "api-spec", "append-fusion-design", "architecture", "backup", "benchmarks-20261206", "c-abi",
    "column-format", "executor", "external-aggregation", "external-sort",
    "hybrid-snapshots", "migration-and-operations", "query-planning", "sql-spec", "storage-format", "streaming", "transactions",
)
SOURCE_SUFFIXES = {
    ".c", ".cjs", ".go", ".h", ".json", ".lock", ".md", ".mod", ".pc", ".png", ".py",
    ".rb", ".rs", ".toml", ".ts", ".txt", ".upstream", ".yaml", ".yml",
}
LICENSE_NAMES = {"LICENSE", "LICENSE-APACHE", "LICENSE-MIT", "NOTICE"}
SKIP_DIRS = {"target", "dist", "node_modules", "__pycache__", ".git"}
FIXTURE = Path("tests/fixtures/storage-v1.odb.bin")


def release_version():
    _, _, metadata = (ROOT / "Cargo.toml").read_text().partition("[workspace.package]")
    package, _, _ = metadata.partition("\n[")
    version = re.search(r'^version = "([0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?)"$', package, re.M)
    if version is None:
        raise ValueError("Missing workspace package version")
    return version.group(1)


def source_files():
    paths = {ROOT / name for name in FILES}
    paths.update(ROOT / "docs" / f"{name}.md" for name in DOCS)
    paths.add(ROOT / FIXTURE)
    for directory in DIRECTORIES:
        for folder, directories, names in os.walk(ROOT / directory):
            directories[:] = [name for name in directories if name not in SKIP_DIRS and not name.startswith(".")]
            for name in names:
                path = Path(folder) / name
                if name.startswith(".") and name != ".cargo-checksum.json":
                    continue
                if path.name == "Cargo.lock" and "vendor" in path.relative_to(ROOT).parts:
                    continue
                if path.suffix.lower() in SOURCE_SUFFIXES or name in LICENSE_NAMES:
                    paths.add(path)
    for csum in sorted((ROOT / "vendor/registry").glob("*/.cargo-checksum.json")):
        paths.add(csum)
        for rel in json.loads(csum.read_text()).get("files", {}):
            paths.add(csum.parent / rel)
    return {path.relative_to(ROOT).as_posix(): path for path in sorted(paths)}


def write_archive(output, prefix, files):
    checksum = output.with_name(output.name + ".sha256")
    if output.exists() or checksum.exists():
        raise FileExistsError(f"Choose a new release destination: {output}")
    if not all(path.is_file() and not path.is_symlink() for path in files.values()):
        raise ValueError("Release inputs must be regular files")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".opendb-packaging-", dir=output.parent) as folder:
        pending = Path(folder) / output.name
        sums = {}
        with zipfile.ZipFile(pending, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, path in sorted(files.items()):
                data = path.read_bytes()
                sums[name] = hashlib.sha256(data).hexdigest()
                mode = 0o755 if os.access(path, os.X_OK) else 0o644
                add(archive, f"{prefix}/{name}", data, mode)
            manifest = "".join(f"{digest}  {name}\n" for name, digest in sums.items())
            add(archive, f"{prefix}/SHA256SUMS", manifest.encode(), 0o644)
        with zipfile.ZipFile(pending) as archive:
            invalid = archive.testzip()
            if invalid:
                raise ValueError(f"Archive CRC check failed: {invalid}")
            for name, digest in sums.items():
                if hashlib.sha256(archive.read(f"{prefix}/{name}")).hexdigest() != digest:
                    raise ValueError(f"Archive manifest check failed: {name}")
        pending_checksum = Path(folder) / checksum.name
        digest = hashlib.sha256(pending.read_bytes()).hexdigest()
        pending_checksum.write_text(f"{digest}  {output.name}\n")
        os.link(pending, output)
        try:
            os.link(pending_checksum, checksum)
        except OSError:
            output.unlink()
            raise
    return digest


def add(archive, name, data, mode):
    entry = zipfile.ZipInfo(name, date_time=(2026, 11, 27, 0, 0, 0))
    entry.create_system = 3
    entry.external_attr = (0o100000 | mode) << 16
    archive.writestr(entry, data, compress_type=zipfile.ZIP_DEFLATED)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    version = release_version()
    parser.add_argument("--version", action="version", version=version)
    parser.add_argument("--output", type=Path, default=ROOT / f"dist/OpenDB-{version}-source.zip")
    output = parser.parse_args().output.resolve()
    digest = write_archive(output, f"OpenDB-{version}", source_files())
    print(f"{digest}  {output}")


if __name__ == "__main__":
    main()
