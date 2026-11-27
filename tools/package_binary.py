#!/usr/bin/env python3
"""Package the native CLI and C SDK from a local release build."""

import argparse
import json
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile

from package_source import ROOT, release_version, write_archive

TARGETS = {
    ("Darwin", "arm64"): ("macos-arm64", "dylib"),
    ("Linux", "x86_64"): ("linux-x86_64", "so"),
}
NOTICES = (
    "LICENSE", "THIRD_PARTY_NOTICES.md",
    "vendor/sqlparser/LICENSE.TXT", "vendor/sqlparser/NOTICE.TXT",
    "vendor/log/LICENSE-MIT", "vendor/log/LICENSE-APACHE", "vendor/lz4_flex/LICENSE",
    "bindings/node/vendor/napi-sys/LICENSE",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "dist")
    args = parser.parse_args()
    system = platform.system()
    target = TARGETS.get((system, platform.machine()))
    if target is None:
        parser.error("This packager supports native macOS arm64 and Linux x86_64 builds")
    label, extension = target
    version = release_version()
    prefix = f"OpenDB-{version}-{label}"
    output = args.output_dir.resolve() / f"{prefix}.zip"
    cli = (args.build_dir / "opendb").resolve()
    reported = subprocess.check_output([str(cli), "--version"], text=True).strip()
    if reported != f"opendb {version}":
        raise ValueError(f"Expected OpenDB {version}, found {reported}")
    library_name = f"libopendb_ffi.{extension}"
    with tempfile.TemporaryDirectory(prefix="opendb-sdk-") as folder:
        staged = Path(folder)
        library = staged / library_name
        shutil.copy2(args.build_dir / library_name, library)
        if system == "Darwin":
            subprocess.run(["install_name_tool", "-id", f"@rpath/{library_name}", str(library)], check=True)
            subprocess.run(["codesign", "--force", "--sign", "-", str(library)], check=True, capture_output=True)
        build = staged / "BUILD.json"
        build.write_text(json.dumps({
            "version": version,
            "target": label,
            "compiler": subprocess.check_output(["rustc", "-Vv"], text=True).strip(),
        }, indent=2) + "\n")
        files = {name: ROOT / name for name in NOTICES}
        files.update({
            "README.md": ROOT / "tools/BINARY-README.md",
            "CHANGELOG.md": ROOT / "CHANGELOG.md",
            "BUILD.json": build,
            "bin/opendb": cli,
            "include/opendb.h": ROOT / "crates/opendb-ffi/include/opendb.h",
            f"lib/{library_name}": library,
        })
        for example in sorted((ROOT / "examples/c").glob("*.c")):
            files[f"examples/c/{example.name}"] = example
        digest = write_archive(output, prefix, files)
    print(f"{digest}  {output}")


if __name__ == "__main__":
    main()
