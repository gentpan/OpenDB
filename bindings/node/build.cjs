'use strict';
const { spawnSync } = require('node:child_process');
const { copyFileSync, mkdirSync, rmSync } = require('node:fs');
const { dirname, join } = require('node:path');
if (!['darwin', 'linux', 'win32'].includes(process.platform)) {
  throw new Error('This source profile supports macOS, Linux and Windows');
}
const profile = process.argv.includes('--debug') ? 'debug' : 'release';
const prebuild = process.argv.includes('--prebuild');
const args = ['build', '--offline', '--locked', '--manifest-path', join(__dirname, 'Cargo.toml')];
if (profile === 'release') args.push('--release');
const result = spawnSync(process.env.CARGO || 'cargo', args, {
  stdio: 'inherit',
  env: { ...process.env, CARGO_PROFILE_RELEASE_STRIP: process.env.CARGO_PROFILE_RELEASE_STRIP || 'none' },
});
if (result.error) throw result.error;
if (result.status !== 0) process.exit(result.status || 1);

const artifact =
  process.platform === 'darwin'
    ? 'libopendb_node.dylib'
    : process.platform === 'win32'
      ? 'opendb_node.dll'
      : 'libopendb_node.so';

const dest = prebuild
  ? join(__dirname, 'prebuilds', `${process.platform}-${process.arch}`, 'opendb.node')
  : join(__dirname, 'opendb.node');
mkdirSync(dirname(dest), { recursive: true });
// Remove prior addon so Apple Silicon macOS allocates a fresh inode instead of invalidating the cached CDHash.
rmSync(dest, { force: true });
copyFileSync(join(__dirname, 'target', profile, artifact), dest);
console.log('Built direct OpenDB Node-API addon:', dest);
