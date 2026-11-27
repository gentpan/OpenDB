'use strict';
const { readFileSync } = require('node:fs');
const { createHash } = require('node:crypto');
const { join } = require('node:path');
const source=JSON.parse(readFileSync(join(__dirname,'vendor/provenance.json'),'utf8'));
for (const entry of source.files) {
  const bytes=readFileSync(join(__dirname,'vendor/napi-sys',entry.path));
  const sha=createHash('sha1').update(Buffer.from(`blob ${bytes.length}\0`)).update(bytes).digest('hex');
  if (sha!==entry.sha || bytes.length!==entry.size) throw new Error(`Vendored source mismatch: ${entry.path}`);
}
const manifest=readFileSync(join(__dirname,'vendor/napi-sys/Cargo.toml'));
if (createHash('sha256').update(manifest).digest('hex')!==source.profile_manifest_sha256) throw new Error('Adapted profile manifest mismatch');
console.log(`Verified ${source.files.length} official napi-sys files and offline profile manifest`);
