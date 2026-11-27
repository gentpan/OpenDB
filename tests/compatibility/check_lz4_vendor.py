#!/usr/bin/env python3
"""Verify the pinned official LZ4 source without network access or dependencies."""
import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[2]
VENDOR = ROOT / "vendor" / "lz4_flex"
provenance = json.loads((VENDOR / "provenance.json").read_text())
assert provenance["repository"] == "https://github.com/PSeitz/lz4_flex"
assert provenance["tree_sha"] == "0c027fd21e7e3545c5b409f11699ac0c6a680111"
expected = set()
for entry in provenance["files"]:
    path = VENDOR / entry["path"]
    assert path.is_relative_to(VENDOR) and ".." not in path.parts
    expected.add(entry["path"])
    data = path.read_bytes()
    assert len(data) == entry["size"], f"Changed source length: {path}"
    blob = b"blob " + str(len(data)).encode() + b"\0" + data
    assert hashlib.sha1(blob).hexdigest() == entry["git_blob_sha1"], f"Changed upstream source: {path}"
actual_sources = {str(p.relative_to(VENDOR)) for p in (VENDOR / "src").rglob("*") if p.is_file()}
assert actual_sources == {p for p in expected if p.startswith("src/")}, "Source inventory changed"
manifest = (VENDOR / "Cargo.toml").read_bytes()
assert hashlib.sha256(manifest).hexdigest() == provenance["offline_manifest_sha256"], "Changed offline manifest"
text = manifest.decode()
assert re.search(r'^version = "0.14.0"$', text, re.M) and provenance["upstream_version"] == "0.14.0"
assert not re.search(r'^\[(?:.*\.)?dependencies(?:\.|\])', text, re.M), "Unexpected runtime dependency"
features = re.search(r'^default = (\[.*\])$', text, re.M)
assert features and set(json.loads(features[1])) == {"std", "safe-encode", "safe-decode", "checked-decode"}
assert not re.search(r'^frame\s*=', text, re.M), "Frame support is deliberately unavailable"
column = (ROOT / "crates" / "opendb-column" / "Cargo.toml").read_text()
dependency = re.search(r'^lz4_flex = \{(.*)\}$', column, re.M)
assert dependency and re.search(r'default-features\s*=\s*false', dependency[1])
features = re.search(r'features\s*=\s*(\[.*\])', dependency[1])
assert features and set(json.loads(features[1])) == {"std", "safe-encode", "safe-decode", "checked-decode"}
print(f"LZ4 vendor verified: {len(expected)} original files; Git tree {provenance['tree_sha']}; safe checked block-only build")
