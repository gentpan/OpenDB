"""Verify all vendored upstream bytes and narrowed offline build manifests."""
import hashlib
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2] / "vendor"

def main():
    provenance = json.loads((ROOT / "provenance.json").read_text())
    wanted_sources = set()
    for entry in provenance["files"]:
        name = "Cargo.toml.upstream" if entry["path"] == "Cargo.toml" else entry["path"]
        path = ROOT / entry["crate"] / name
        data = path.read_bytes()
        assert len(data) == entry["size"], path
        digest = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
        assert digest == entry["sha"], (path, digest, entry["sha"])
        if entry["path"].startswith("src/"):
            wanted_sources.add(path)
    actual_sources = {p for crate in ("sqlparser", "log") for p in (ROOT / crate / "src").rglob("*") if p.is_file()}
    assert wanted_sources == actual_sources, (wanted_sources ^ actual_sources)
    for path, digest in provenance["build_manifests"].items():
        assert hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == digest, path
    print(f"PASS: {len(provenance['files'])} vendored upstream files, Git blob SHA-1 and sizes; 2 offline build manifests SHA-256")

if __name__ == "__main__":
    main()
