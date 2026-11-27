'use strict';
const { spawnSync } = require('node:child_process');
const { copyFileSync } = require('node:fs');
const { join } = require('node:path');
if (!['darwin', 'linux'].includes(process.platform)) throw new Error('This source profile supports macOS and Linux only');
const profile = process.argv.includes('--debug') ? 'debug' : 'release';
const args = ['build', '--offline', '--locked', '--manifest-path', join(__dirname, 'Cargo.toml')];
if (profile === 'release') args.push('--release');
const result = spawnSync(process.env.CARGO || 'cargo', args, {
  stdio: 'inherit',
  env: { ...process.env, CARGO_PROFILE_RELEASE_STRIP: process.env.CARGO_PROFILE_RELEASE_STRIP || 'none' },
});
if (result.error) throw result.error;
if (result.status !== 0) process.exit(result.status || 1);
copyFileSync(join(__dirname, 'target', profile, process.platform === 'darwin' ? 'libopendb_node.dylib' : 'libopendb_node.so'), join(__dirname, 'opendb.node'));
console.log('Built direct OpenDB Node-API addon:', join(__dirname, 'opendb.node'));
