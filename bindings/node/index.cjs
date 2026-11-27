'use strict';
const native = require('./opendb.node');
const { Worker } = require('node:worker_threads');
const { join } = require('node:path');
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
function abortError() { const e = new Error('OpenDB query cancelled'); e.name = 'AbortError'; e.code = 'ODB_CANCELLED'; return e; }

class Statement {
  #db; #handle;
  constructor(db, handle) { this.#db = db; this.#handle = handle; }
  get parameterCount() { return Number(native.parameterCount(this.#handle)); }
  execute(...parameters) { return this.#db._executePrepared(this.#handle, parameters); }
  run(...parameters) { return this.execute(...parameters); }
  all(...parameters) { return rowsAsObjects(this.execute(...parameters)); }
  get(...parameters) { return this.all(...parameters)[0]; }
  close() { if (this.#handle) { native.finalize(this.#handle); this.#handle = undefined; } }
  [Symbol.dispose]() { this.close(); }
}
class Database {
  #handle;
  constructor(path, { create = false } = {}) {
    if (typeof path !== 'string' || path.includes('\0')) throw new TypeError('path must be a string without NUL');
    this.#handle = create ? native.create(path) : native.open(path);
  }
  static create(path) { return new Database(path, { create: true }); }
  static open(path) { return new Database(path); }
  #get() { if (!this.#handle) throw new Error('database is closed'); return this.#handle; }
  execute(sql, parameters = []) { return native.execute(this.#get(), sql, parameters); }
  exec(sql) { return this.execute(sql); }
  prepare(sql) { return new Statement(this, native.prepare(this.#get(), sql)); }
  _executePrepared(handle, parameters) { return native.executePrepared(this.#get(), handle, parameters); }
  _query(sql, parameters, token) { return native.query(this.#get(), sql, parameters, token); }
  begin() { native.control(this.#get(), 'begin'); }
  commit() { native.control(this.#get(), 'commit'); }
  rollback() { native.control(this.#get(), 'rollback'); }
  checkpoint() { native.control(this.#get(), 'checkpoint'); }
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
  constructor(path, create) {
    this.#worker = new Worker(join(__dirname, 'worker.cjs'), { workerData: { path, create } });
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
  static async create(path) { const db=new AsyncDatabase(path,true); await db.#ready; return db; }
  static async open(path) { const db=new AsyncDatabase(path,false); await db.#ready; return db; }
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
