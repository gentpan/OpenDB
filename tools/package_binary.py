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
    ("Darwin", "x86_64"): ("macos-x86_64", "dylib"),
    ("Linux", "x86_64"): ("linux-x86_64", "so"),
    ("Linux", "aarch64"): ("linux-arm64", "so"),
    ("Linux", "arm64"): ("linux-arm64", "so"),
    ("Windows", "AMD64"): ("windows-x86_64", "dll"),
    ("Windows", "x86_64"): ("windows-x86_64", "dll"),
    ("Windows", "ARM64"): ("windows-arm64", "dll"),
}
NOTICES = (
    "LICENSE",
    "THIRD_PARTY_NOTICES.md",
    "vendor/sqlparser/LICENSE.TXT",
    "vendor/sqlparser/NOTICE.TXT",
    "vendor/log/LICENSE-MIT",
    "vendor/log/LICENSE-APACHE",
    "vendor/lz4_flex/LICENSE",
    "bindings/node/vendor/napi-sys/LICENSE",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "dist")
    args = parser.parse_args()
    system = platform.system()
    machine = platform.machine()
    target = TARGETS.get((system, machine))
    if target is None:
        parser.error(f"Unsupported host platform for packager: {system}/{machine}")
    label, extension = target
    version = release_version()
    prefix = f"OpenDB-{version}-{label}"
    output = args.output_dir.resolve() / f"{prefix}.zip"
    cli_name = "opendb.exe" if system == "Windows" else "opendb"
    cli = (args.build_dir / cli_name).resolve()
    reported = subprocess.check_output([str(cli), "--version"], text=True).strip()
    if reported != f"opendb {version}":
        raise ValueError(f"Expected OpenDB {version}, found {reported}")
    library_name = f"opendb_ffi.{extension}" if system == "Windows" else f"libopendb_ffi.{extension}"
    with tempfile.TemporaryDirectory(prefix="opendb-sdk-") as folder:
        staged = Path(folder)
        library = staged / library_name
        shutil.copy2(args.build_dir / library_name, library)
        if system == "Darwin":
            subprocess.run(["install_name_tool", "-id", f"@rpath/{library_name}", str(library)], check=True)
            subprocess.run(["codesign", "--force", "--sign", "-", str(library)], check=True, capture_output=True)
        build = staged / "BUILD.json"
        build.write_text(
            json.dumps(
                {
                    "version": version,
                    "target": label,
                    "compiler": subprocess.check_output(["rustc", "-Vv"], text=True).strip(),
                },
                indent=2,
            )
            + "\n"
        )
        files = {name: ROOT / name for name in NOTICES}
        files.update(
            {
                "README.md": ROOT / "tools/BINARY-README.md",
                "CHANGELOG.md": ROOT / "CHANGELOG.md",
                "BUILD.json": build,
                f"bin/{cli_name}": cli,
                "include/opendb.h": ROOT / "crates/opendb-ffi/include/opendb.h",
                f"lib/{library_name}": library,
            }
        )
        if system == "Windows":
            implib = args.build_dir / "opendb_ffi.dll.lib"
            if implib.is_file():
                files["lib/opendb_ffi.dll.lib"] = implib
        else:
            pc_file = staged / "opendb.pc"
            pc_file.write_text(
                "prefix=${pcfiledir}/../..\n"
                "includedir=${prefix}/include\n"
                "libdir=${prefix}/lib\n\n"
                "Name: opendb\n"
                "Description: Embedded HTAP SQL Database C ABI\n"
                f"Version: {version}\n"
                "Libs: -L${libdir} -lopendb_ffi\n"
                "Cflags: -I${includedir}\n"
            )
            files["lib/pkgconfig/opendb.pc"] = pc_file
        for example in sorted((ROOT / "examples/c").glob("*.c")):
            files[f"examples/c/{example.name}"] = example
        digest = write_archive(output, prefix, files)
    print(f"{digest}  {output}")


if __name__ == "__main__":
    main()
