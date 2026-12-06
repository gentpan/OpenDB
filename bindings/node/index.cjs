'use strict';
const { existsSync } = require('node:fs');
const { join } = require('node:path');

function loadNative() {
  const prebuild = join(__dirname, 'prebuilds', `${process.platform}-${process.arch}`, 'opendb.node');
  if (existsSync(prebuild)) {
    return require(prebuild);
  }
  return require('./opendb.node');
}

const native = loadNative();
const { Worker } = require('node:worker_threads');
const signalAborted = Object.getOwnPropertyDescriptor(AbortSignal.prototype, 'aborted').get;
const addAbortListener = EventTarget.prototype.addEventListener;
const removeAbortListener = EventTarget.prototype.removeEventListener;

function float(value) {
  if (typeof value !== 'number' || !Number.isFinite(value)) throw new TypeError('float requires a finite number');
  return Object.freeze({ type: 'float64', value });
}

function rowsAsObjects(result) {
  const names = result.columns.map(c => c.name);
  if (new Set(names).size !== names.length) throw new Error('Duplicate output names: use execute().rows or unique SQL aliases');
  return result.rows.map(row => Object.fromEntries(names.map((name, i) => [name, row[i]])));
}

function splitSqlStatements(script) {
  const out = [];
  let start = 0;
  let i = 0;
  const n = script.length;
  let inSingle = false;
  let inDouble = false;
  let inLineComment = false;
  let inBlockComment = false;
  while (i < n) {
    const ch = script[i];
    const nxt = i + 1 < n ? script[i + 1] : '';
    if (inLineComment) {
      if (ch === '\n') inLineComment = false;
      i += 1;
      continue;
    }
    if (inBlockComment) {
      if (ch === '*' && nxt === '/') {
        inBlockComment = false;
        i += 2;
        continue;
      }
      i += 1;
      continue;
    }
    if (inSingle) {
      if (ch === "'") {
        if (nxt === "'") { i += 2; continue; }
        inSingle = false;
      }
      i += 1;
      continue;
    }
    if (inDouble) {
      if (ch === '"') {
        if (nxt === '"') { i += 2; continue; }
        inDouble = false;
      }
      i += 1;
      continue;
    }
    if (ch === '-' && nxt === '-') { inLineComment = true; i += 2; continue; }
    if (ch === '/' && nxt === '*') { inBlockComment = true; i += 2; continue; }
    if (ch === "'") { inSingle = true; i += 1; continue; }
    if (ch === '"') { inDouble = true; i += 1; continue; }
    if (ch === ';') {
      const piece = script.slice(start, i).trim();
      if (piece.length > 0) out.push(piece);
      start = i + 1;
    }
    i += 1;
  }
  const tail = script.slice(start).trim();
  if (tail.length > 0) out.push(tail);
  return out;
}

function abortError() { const e = new Error('OpenDB query cancelled'); e.name = 'AbortError'; e.code = 'ODB_CANCELLED'; return e; }

class Statement {
  #db; #handle; #sql; #pluck = false; #raw = false;
  constructor(db, handle, sql) { this.#db = db; this.#handle = handle; this.#sql = sql; }
  get source() { return this.#sql; }
  get parameterCount() { return Number(native.parameterCount(this.#handle)); }
  pluck(toggle = true) { this.#pluck = Boolean(toggle); return this; }
  raw(toggle = true) { this.#raw = Boolean(toggle); return this; }
  columns(...parameters) {
    if (!this.#handle) throw new Error('statement is closed');
    return native.describe(this.#db._nativeHandle(), this.#sql, parameters);
  }
  execute(...parameters) { return this.#db._executePrepared(this.#handle, parameters); }
  run(...parameters) { return this.execute(...parameters); }
  all(...parameters) {
    const res = this.execute(...parameters);
    if (this.#pluck) return res.rows.map(r => r[0]);
    if (this.#raw) return res.rows;
    return rowsAsObjects(res);
  }
  get(...parameters) {
    const res = this.execute(...parameters);
    if (res.rows.length === 0) return undefined;
    if (this.#pluck) return res.rows[0][0];
    if (this.#raw) return res.rows[0];
    return rowsAsObjects(res)[0];
  }
  *iterate(...parameters) {
    const res = this.execute(...parameters);
    if (this.#pluck) {
      for (const row of res.rows) yield row[0];
      return;
    }
    if (this.#raw) {
      for (const row of res.rows) yield row;
      return;
    }
    const names = res.columns.map(c => c.name);
    if (new Set(names).size !== names.length) throw new Error('Duplicate output names: use execute().rows or unique SQL aliases');
    for (const row of res.rows) {
      yield Object.fromEntries(names.map((name, i) => [name, row[i]]));
    }
  }
  close() { if (this.#handle) { native.finalize(this.#handle); this.#handle = undefined; } }
  [Symbol.dispose]() { this.close(); }
}

class Database {
  #handle;
  constructor(
    path,
    {
      create = false,
      createIfMissing = false,
      passphrase = undefined,
      rawKey = undefined,
      busyTimeoutMs = undefined,
      cachePages = undefined,
      columnCacheBytes = undefined,
      _native = undefined,
    } = {},
  ) {
    if (_native !== undefined) {
      this.#handle = _native;
      return;
    }
    if (typeof path !== 'string' || path.includes('\0')) throw new TypeError('path must be a string without NUL');
    const openOpts = {};
    let hasOpenOpts = false;
    for (const [k, v] of [
      ['passphrase', passphrase],
      ['rawKey', rawKey],
      ['busyTimeoutMs', busyTimeoutMs],
      ['cachePages', cachePages],
      ['columnCacheBytes', columnCacheBytes],
    ]) {
      if (v !== undefined) {
        openOpts[k] = v;
        hasOpenOpts = true;
      }
    }
    const callNative = (fn, p) => (hasOpenOpts ? fn(p, openOpts) : fn(p));
    if (path === ':memory:') {
      this.#handle = callNative(native.open, ':memory:');
    } else if (create) {
      this.#handle = callNative(native.create, path);
    } else if (createIfMissing) {
      this.#handle = existsSync(path) ? callNative(native.open, path) : callNative(native.create, path);
    } else {
      this.#handle = callNative(native.open, path);
    }
  }
  static create(path, options = {}) { return new Database(path, { ...options, create: true }); }
  static open(path, options = {}) { return new Database(path, { ...options, create: false }); }
  static inMemory() { return new Database(':memory:'); }
  #get() { if (!this.#handle) throw new Error('database is closed'); return this.#handle; }
  _nativeHandle() { return this.#get(); }
  execute(sql, parameters = []) { return native.execute(this.#get(), sql, parameters); }
  exec(sql) { return this.execute(sql); }
  execScript(sql) {
    if (typeof sql !== 'string') throw new TypeError('sql must be a string');
    let last;
    for (const stmt of splitSqlStatements(sql)) {
      last = this.execute(stmt);
    }
    return last ?? { columns: [], rows: [], affectedRows: 0n };
  }
  prepare(sql) { return new Statement(this, native.prepare(this.#get(), sql), sql); }
  _executePrepared(handle, parameters) { return native.executePrepared(this.#get(), handle, parameters); }
  _query(sql, parameters, token) { return native.query(this.#get(), sql, parameters, token); }
  begin() { native.control(this.#get(), 'begin'); }
  commit() { native.control(this.#get(), 'commit'); }
  rollback() { native.control(this.#get(), 'rollback'); }
  checkpoint() { native.control(this.#get(), 'checkpoint'); }
  savepoint(name) { native.savepoint(this.#get(), 'savepoint', name); }
  releaseSavepoint(name) { native.savepoint(this.#get(), 'release', name); }
  rollbackToSavepoint(name) { native.savepoint(this.#get(), 'rollbackTo', name); }
  check() { return native.check(this.#get()); }
  info() { return native.info(this.#get()); }
  readSnapshot() { return new Database('', { _native: native.readSnapshot(this.#get()) }); }
  backup(destination) {
    if (typeof destination !== 'string' || destination.includes('\0')) throw new TypeError('destination must be a string without NUL');
    native.backup(this.#get(), destination);
  }
  get inTransaction() { return native.control(this.#get(), 'inTransaction'); }
  transaction(fn) {
    if (typeof fn !== 'function' || fn.constructor.name === 'AsyncFunction') throw new TypeError('transaction requires a synchronous callback');
    this.begin();
    try {
      const result = fn(this);
      if (result && typeof result.then === 'function') throw new TypeError('transaction callback must not return a Promise');
      this.commit(); return result;
    } catch (error) { if (this.inTransaction) this.rollback(); throw error; }
  }
  transactionFn(fn) {
    if (typeof fn !== 'function' || fn.constructor.name === 'AsyncFunction') throw new TypeError('transactionFn requires a synchronous callback');
    const wrapped = (...args) => this.transaction((db) => fn.apply(db, args));
    wrapped.default = wrapped;
    wrapped.deferred = wrapped;
    wrapped.immediate = wrapped;
    wrapped.exclusive = wrapped;
    return wrapped;
  }
  close() {
    if (this.#handle) { const handle = this.#handle; this.#handle = undefined; native.close(handle); }
  }
  [Symbol.dispose]() { this.close(); }
}

function revive(value) {
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (Array.isArray(value)) return value.map(revive);
  if (value && typeof value === 'object') { for (const key of Object.keys(value)) value[key] = revive(value[key]); }
  return value;
}

class AsyncStatement {
  #db; #id; #count;
  constructor(db, id, count) { this.#db = db; this.#id = id; this.#count = count; }
  get parameterCount() { return this.#count; }
  execute(...parameters) { return this.#db._request('prepared', { statement: this.#id, parameters }); }
  run(...parameters) { return this.execute(...parameters); }
  async all(...parameters) { return rowsAsObjects(await this.execute(...parameters)); }
  async get(...parameters) { return (await this.all(...parameters))[0]; }
  async close() { if (this.#id !== undefined) { const id=this.#id; this.#id=undefined; await this.#db._request('finalize', { statement:id }); } }
  [Symbol.asyncDispose]() { return this.close(); }
}

class AsyncDatabase {
  #worker; #pending = new Map(); #next = 1; #closed = false; #closing; #ready;
  constructor(path, create, options = {}) {
    this.#worker = new Worker(join(__dirname, 'worker.cjs'), { workerData: { path, create, options } });
    this.#ready = new Promise((resolve,reject) => this.#pending.set(0, {resolve,reject}));
    this.#worker.on('message', message => {
      const entry = this.#pending.get(message.id); if (!entry) return;
      this.#pending.delete(message.id); entry.cleanup?.();
      if (entry.wasAborted?.()) entry.reject(abortError());
      else if (message.error) { const e=new Error(message.error.message); e.code=message.error.code; e.name=message.error.name; entry.reject(e); }
      else entry.resolve(revive(message.result));
    });
    this.#worker.on('error', error => this.#fail(error));
    this.#worker.on('exit', code => { this.#closed=true; this.#fail(new Error(`OpenDB worker exited (${code})`)); });
  }
  #fail(error) { for (const entry of this.#pending.values()) { entry.cleanup?.(); entry.reject(error); } this.#pending.clear(); }
  static async create(path, options = {}) { const db=new AsyncDatabase(path, true, options); await db.#ready; return db; }
  static async open(path, options = {}) { const db=new AsyncDatabase(path, false, options); await db.#ready; return db; }
  static async inMemory() { return AsyncDatabase.open(':memory:'); }
  _request(operation, args = {}, signal) {
    return new Promise((resolve,reject) => {
      if (this.#closed) throw new Error('database is closed');
      if ('parameters' in args) {
        if (!Array.isArray(args.parameters)) throw new TypeError('parameters must be an array');
        if (args.parameters.length > 256) throw new RangeError('maximum 256 SQL parameters');
      }
      if (operation === 'backup' && (typeof args.destination !== 'string' || args.destination.includes('\0'))) throw new TypeError('destination must be a string without NUL');
      // Invoke the platform getter to validate the native AbortSignal brand.
      // Instance getters and listener methods cannot run arbitrary user code here.
      if (signal !== undefined && signalAborted.call(signal)) throw abortError();
      const id=this.#next++; let token; let abort; let aborted=false;
      const cleanup=()=>{
        if (token !== undefined) { native.releaseToken(token); token=undefined; }
        if (abort && signal !== undefined) removeAbortListener.call(signal,'abort',abort);
      };
      try {
        if (operation === 'query') {
          token=native.createToken(); abort=()=>{ aborted=true; native.cancelToken(token); };
          if (signal !== undefined) addAbortListener.call(signal,'abort',abort,{once:true});
        }
        this.#pending.set(id,{resolve,reject,cleanup,wasAborted:()=>aborted});
        this.#worker.postMessage({id,operation,...args,token});
      } catch(error) { this.#pending.delete(id); cleanup(); reject(error); }
    });
  }
  execute(sql, parameters = []) { return this._request('execute',{sql,parameters}); }
  exec(sql) { return this.execute(sql); }
  query(sql, parameters = [], {signal} = {}) { return this._request('query',{sql,parameters},signal); }
  async prepare(sql) { const value=await this._request('prepare',{sql}); return new AsyncStatement(this,value.statement,value.parameterCount); }
  begin() { return this._request('begin'); }
  commit() { return this._request('commit'); }
  rollback() { return this._request('rollback'); }
  checkpoint() { return this._request('checkpoint'); }
  savepoint(name) { return this._request('savepoint', { name }); }
  releaseSavepoint(name) { return this._request('releaseSavepoint', { name }); }
  rollbackToSavepoint(name) { return this._request('rollbackToSavepoint', { name }); }
  check() { return this._request('check'); }
  info() { return this._request('info'); }
  async backup(destination) { await this._request('backup',{destination}); }
  close() {
    if (this.#closing) return this.#closing;
    if (this.#closed) return Promise.resolve();
    this.#closing=this._request('close').finally(()=>this.#worker.terminate());
    this.#closed=true; return this.#closing;
  }
  [Symbol.asyncDispose]() { return this.close(); }
}
module.exports = { Database, Statement, AsyncDatabase, AsyncStatement, float };
