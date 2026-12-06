'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { mkdtempSync, rmSync, existsSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { Worker } = require('node:worker_threads');
const { Database, AsyncDatabase, float } = require('../../bindings/node');
const native = require('../../bindings/node/opendb.node');
function fixture(t) { const dir=mkdtempSync(join(tmpdir(),'opendb-node-')); t.after(()=>rmSync(dir,{recursive:true,force:true})); return join(dir,'test.odb'); }

test('native SQL values, prepared execution, explicit REAL and exact i64', t => {
  const path=fixture(t); const db=Database.create(path); t.after(()=>db.close());
  db.exec('CREATE TABLE values_test(id BIGINT PRIMARY KEY, note TEXT, flag BOOLEAN, data BLOB, ratio DOUBLE PRECISION, missing TEXT)');
  const stmt=db.prepare('INSERT INTO values_test VALUES (?, ?, ?, ?, ?, ?)');
  assert.equal(stmt.parameterCount,6);
  const text='hello\0\u4e16\u754c'; const blob=Buffer.from([0,255,1]);
  assert.equal(stmt.run(9223372036854775807n,text,true,blob,float(1),null).affectedRows,1n);
  stmt.run(-9223372036854775808n,'negative',false,new Uint8Array([2,3]),float(-0),null);
  blob[0]=99;
  const rows=db.prepare('SELECT * FROM values_test ORDER BY id').all();
  assert.equal(rows[0].id,-9223372036854775808n);
  assert(Object.is(rows[0].ratio,-0));
  assert.equal(rows[1].id,9223372036854775807n);
  assert.equal(rows[1].note,text); assert.equal(rows[1].flag,true); assert.equal(rows[1].ratio,1); assert.equal(rows[1].missing,null);
  assert.deepEqual(rows[1].data,Buffer.from([0,255,1]));
  for (const n of [9223372036854775808n,-9223372036854775809n,9007199254740992,NaN,Infinity,undefined]) {
    assert.throws(()=>stmt.run(n,'bad',true,Buffer.alloc(0),float(0),null));
  }
  assert.throws(()=>stmt.run(3,'bad',true,Buffer.alloc(0),1,null), /type|Float|float/i);
  assert.throws(()=>stmt.run(3), /parameter/i);
  stmt.close(); assert.throws(()=>stmt.run(3));
  db.close();
  const reopened=Database.open(path); assert.equal(reopened.execute('SELECT COUNT(*) FROM values_test').rows[0][0],2n); reopened.close();
  // Results own their memory after connection and statement closure.
  assert.deepEqual(rows[1].data,Buffer.from([0,255,1]));
});

test('transactions, failed statement savepoint, duplicate names and resources', t => {
  const db=Database.create(fixture(t)); t.after(()=>db.close());
  db.exec('CREATE TABLE t(id BIGINT PRIMARY KEY, name TEXT)');
  db.begin(); db.execute('INSERT INTO t VALUES (?, ?)',[1,'first']);
  assert.throws(()=>db.execute('INSERT INTO t VALUES (?, ?)',[1,'duplicate']));
  assert.equal(db.inTransaction,true); db.commit();
  assert.throws(()=>db.transaction(connection=>{ connection.execute('INSERT INTO t VALUES (2, \'second\')'); throw new Error('rollback'); }), /rollback/);
  assert.equal(db.execute('SELECT COUNT(*) FROM t').rows[0][0],1n);
  assert.throws(()=>db.transaction(async()=>{}), /synchronous/);
  assert.throws(()=>db.transaction(()=>Promise.resolve()), /Promise/);
  assert.equal(db.inTransaction,false);
  const stmt=db.prepare('SELECT id AS x, name AS x FROM t');
  assert.throws(()=>stmt.all(), /Duplicate/); assert.deepEqual(stmt.execute().rows,[[1n,'first']]);
  const stale=db.prepare('SELECT * FROM t'); db.close(); db.close(); assert.throws(()=>stale.all(), /closed/); stale.close();
});

test('native type tags, getter reentrancy, shared memory rejection and pending exceptions', t => {
  const path=fixture(t); let handle=native.create(path);
  native.execute(handle,'CREATE TABLE t(id BIGINT, data BLOB)',[]);
  assert.throws(()=>native.close({}));
  assert.throws(()=>native.execute(handle,'SELECT * FROM t',new Array(2**32-1)), /256 SQL parameters/);
  const stmt=native.prepare(handle,'SELECT * FROM t'); assert.throws(()=>native.close(stmt));
  const getter=[]; Object.defineProperty(getter,0,{get(){ native.close(handle); return 1; }}); getter.length=1;
  assert.throws(()=>native.execute(handle,'SELECT * FROM t WHERE id = ?',getter), /closed/);
  handle=native.open(path);
  const thrown=new Error('original getter exception'); const bad=[]; Object.defineProperty(bad,0,{get(){throw thrown;}}); bad.length=1;
  assert.throws(()=>native.execute(handle,'SELECT * FROM t WHERE id = ?',bad), e=>e===thrown);
  const shared=new SharedArrayBuffer(8);
  for (const blob of [new Uint8Array(shared),Buffer.from(shared)]) assert.throws(()=>native.execute(handle,'INSERT INTO t VALUES (?, ?)',[1,blob]), /SharedArrayBuffer/);
  assert.throws(()=>native.execute(handle,'INSERT INTO t VALUES (?, ?)',[1,new Uint16Array(1)]), /Uint8Array/);
  native.finalize(stmt); native.finalize(stmt); native.close(handle);
});

test('native cancellation is sticky and connection remains usable', t => {
  const h=native.create(fixture(t)); native.execute(h,'CREATE TABLE t(id BIGINT)',[]);
  const token=native.createToken(); native.cancelToken(token);
  assert.throws(()=>native.query(h,'SELECT * FROM t',[],token), e=>e.code==='ODB_CANCELLED');
  native.releaseToken(token); assert.throws(()=>native.query(h,'SELECT * FROM t',[],token), /unknown cancellation token/);
  assert.equal(native.execute(h,'SELECT COUNT(*) FROM t',[]).rows[0][0],0n); native.close(h);
});

test('Rust cancellation registry is shared across actual Node workers', async t => {
  const path=fixture(t); const db=Database.create(path); db.exec('CREATE TABLE t(id BIGINT)'); db.close();
  const token=native.createToken(); t.after(()=>native.releaseToken(token)); native.cancelToken(token);
  const worker=new Worker(`
    const {parentPort,workerData}=require('node:worker_threads');
    const native=require(workerData.addon);
    const db=native.open(workerData.path); let code;
    try { native.query(db,'SELECT * FROM t',[],workerData.token); }
    catch(error) { code=error.code; }
    const count=native.execute(db,'SELECT COUNT(*) FROM t',[]).rows[0][0];
    native.close(db); parentPort.postMessage({code,count});
  `,{eval:true,workerData:{path,token,addon:require.resolve('../../bindings/node/opendb.node')}});
  t.after(()=>worker.terminate());
  const result=await new Promise((resolve,reject)=>{ worker.once('message',resolve); worker.once('error',reject); worker.once('exit',code=>{if(code!==0) reject(new Error(`worker exit ${code}`));}); });
  assert.deepEqual(result,{code:'ODB_CANCELLED',count:0n});
});

test('worker connection executes FIFO, preserves types, supports cancellation and closes', async t => {
  const path=fixture(t); const db=await AsyncDatabase.create(path); t.after(()=>db.close());
  await db.exec('CREATE TABLE t(id BIGINT PRIMARY KEY, data BLOB, ratio DOUBLE PRECISION)');
  await assert.rejects(db.execute('SELECT * FROM t',new Array(2**32-1)), /256 SQL parameters/);
  const stmt=await db.prepare('INSERT INTO t VALUES (?, ?, ?)'); assert.equal(stmt.parameterCount,3);
  const a=stmt.run(9007199254740993n,Buffer.from([0,255]),float(1));
  const b=db.execute('SELECT * FROM t'); await a;
  const rows=(await b).rows; assert.deepEqual(rows,[[9007199254740993n,Buffer.from([0,255]),1]]);
  await db.begin(); await stmt.run(2,Buffer.alloc(0),float(-0)); await db.rollback();
  assert.equal((await db.query('SELECT COUNT(*) FROM t')).rows[0][0],1n);
  const controller=new AbortController(); const pending=db.query('SELECT * FROM t',[],{signal:controller.signal}); controller.abort();
  await assert.rejects(pending,e=>e.code==='ODB_CANCELLED');
  await assert.rejects(db.query('SELECT * FROM t',[],{signal:controller.signal}),e=>e.name==='AbortError');
  let invalidSignal;
  assert.doesNotThrow(()=>{ invalidSignal=db.query('SELECT * FROM t',[],{signal:{aborted:false,addEventListener(){throw new Error('must not invoke user listener');}}}); });
  await assert.rejects(invalidSignal, /AbortSignal|receiver|instance|type/i);
  const genuine=new AbortController(); genuine.signal.addEventListener=()=>{throw new Error('instance override must not run');};
  assert.equal((await db.query('SELECT COUNT(*) FROM t',[],{signal:genuine.signal})).rows[0][0],1n);
  await stmt.close(); await assert.rejects(stmt.run(1,Buffer.alloc(0),float(0)),/closed/);
  await db.close(); await db.close(); await assert.rejects(db.execute('SELECT * FROM t'),/closed/);
  const reopened=await AsyncDatabase.open(path); assert.equal((await reopened.query('SELECT COUNT(*) FROM t')).rows[0][0],1n); await reopened.close();
});

test('worker leaves main event loop responsive during native write and scan', async t => {
  const db=await AsyncDatabase.create(fixture(t)); t.after(()=>db.close());
  await db.exec('CREATE TABLE t(id BIGINT PRIMARY KEY, data TEXT)');
  let ticks=0; const timer=setInterval(()=>ticks++,1); t.after(()=>clearInterval(timer));
  // Real Rust statements run on the worker; batches respect the SQL input limit.
  await db.begin();
  for (let start=0;start<12000;start+=48) {
    const values=Array.from({length:48},(_,i)=>`(${start+i}, 'xxxxxxxxxx')`).join(',');
    await db.execute(`INSERT INTO t VALUES ${values}`);
  }
  await db.commit();
  assert(ticks>0,'main event loop must advance during native work');
  ticks=0;
  const controller=new AbortController(); const query=db.query('SELECT * FROM t ORDER BY id DESC',[],{signal:controller.signal});
  const abort=setTimeout(()=>controller.abort(),1); t.after(()=>clearTimeout(abort));
  await assert.rejects(query,e=>e.code==='ODB_CANCELLED');
  assert(ticks>0);
  assert.equal((await db.query('SELECT COUNT(*) FROM t')).rows[0][0],12000n);
});

test('worker open failure rejects without hanging', async t => {
  await assert.rejects(AsyncDatabase.open(fixture(t)), /No such file|not found|I\/O/i);
});

test('native GC finalizer releases file lock and discards uncommitted changes', async t => {
  assert.equal(typeof global.gc,'function','run Node with --expose-gc');
  const path=fixture(t);
  function abandon() {
    const h=native.create(path); native.execute(h,'CREATE TABLE t(id BIGINT)',[]);
    native.control(h,'begin'); native.execute(h,'INSERT INTO t VALUES (1)',[]);
  }
  abandon(); let reopened;
  for(let attempt=0;attempt<20;attempt++) {
    global.gc(); await new Promise(resolve=>setImmediate(resolve));
    try { reopened=Database.open(path); break; } catch(error) { if(error.code!=='ODB_LOCKED') throw error; }
  }
  assert(reopened,'native finalizer should release file lock');
  assert.equal(reopened.execute('SELECT COUNT(*) FROM t').rows[0][0],0n); reopened.close();
});

test('sync and worker backup preserve values, independence, FIFO and staged transactions', async t => {
  const path=fixture(t); const destination=`${path}.backup`; const rejected=`${path}.transaction`; const workerBackup=`${path}.worker-backup`;
  const db=Database.create(path); t.after(()=>db.close());
  db.exec('CREATE TABLE t(id BIGINT PRIMARY KEY, data BLOB, ratio DOUBLE PRECISION)');
  assert.throws(()=>db.backup(null), /destination must be a string/);
  assert.throws(()=>native.backup({},rejected)); assert.equal(existsSync(rejected),false);
  const original=[9007199254740993n,Buffer.from([0,255,7]),float(-0)];
  db.execute('INSERT INTO t VALUES (?, ?, ?)',original);
  assert.equal(db.backup(destination),undefined);
  const copy=Database.open(destination); t.after(()=>copy.close());
  const row=copy.execute('SELECT * FROM t').rows[0];
  assert.equal(row[0],9007199254740993n); assert.deepEqual(row[1],Buffer.from([0,255,7])); assert(Object.is(row[2],-0));
  db.execute('INSERT INTO t VALUES (?, ?, ?)',[2,Buffer.from([2]),float(1)]);
  copy.execute('INSERT INTO t VALUES (?, ?, ?)',[3,Buffer.from([3]),float(1)]);
  assert.deepEqual(db.execute('SELECT id FROM t ORDER BY id').rows,[[2n],[9007199254740993n]]);
  assert.deepEqual(copy.execute('SELECT id FROM t ORDER BY id').rows,[[3n],[9007199254740993n]]);
  assert.throws(()=>db.backup(destination), /exist|replace|destination/i);
  assert.equal(copy.execute('SELECT COUNT(*) FROM t').rows[0][0],2n);
  db.begin(); db.execute('INSERT INTO t VALUES (?, ?, ?)',[4,Buffer.alloc(0),float(1)]);
  assert.throws(()=>db.backup(rejected), /active transaction/i);
  assert.equal(db.inTransaction,true); assert.equal(db.execute('SELECT COUNT(*) FROM t').rows[0][0],3n); assert.equal(existsSync(rejected),false);
  db.rollback(); copy.close(); db.close();
  const worker=await AsyncDatabase.open(path); t.after(()=>worker.close());
  await assert.rejects(worker.backup(null), /destination must be a string/);
  const before=worker.execute('INSERT INTO t VALUES (?, ?, ?)',[5,Buffer.from([5]),float(1)]);
  const backup=worker.backup(workerBackup);
  const after=worker.execute('INSERT INTO t VALUES (?, ?, ?)',[6,Buffer.from([6]),float(1)]);
  await before; assert.equal(await backup,undefined); await after;
  const workerCopy=Database.open(workerBackup); t.after(()=>workerCopy.close());
  assert.deepEqual(workerCopy.execute('SELECT id FROM t ORDER BY id').rows,[[2n],[5n],[9007199254740993n]]);
  assert.equal((await worker.query('SELECT COUNT(*) FROM t')).rows[0][0],4n);
  await assert.rejects(worker.backup(workerBackup), /exist|replace|destination/i);
  await worker.begin(); await worker.execute('INSERT INTO t VALUES (?, ?, ?)',[7,Buffer.alloc(0),float(1)]);
  await assert.rejects(worker.backup(rejected), /active transaction/i);
  assert.equal((await worker.query('SELECT COUNT(*) FROM t WHERE id = 7')).rows[0][0],1n); assert.equal(existsSync(rejected),false);
  await worker.rollback(); assert.equal((await worker.query('SELECT COUNT(*) FROM t WHERE id = 7')).rows[0][0],0n);
  workerCopy.close(); await worker.close();
});

test('commercial Node ergonomics: inMemory, createIfMissing, pluck, raw, iterate, columns, savepoints, snapshots, info, Zero-ETL', async t => {
  const path = fixture(t);
  const auto1 = new Database(path, { createIfMissing: true });
  auto1.execScript(`
    -- semicolon inside comment ;
    CREATE TABLE items(id BIGINT PRIMARY KEY, tag TEXT, amt DOUBLE);
    INSERT INTO items VALUES (1, 'a;b', 1.5), (2, 'c', 2.5);
  `);
  assert.equal(auto1.check() >= 2n, true);
  const inf = auto1.info();
  assert.equal(inf.pageSize, 4096);
  assert.equal(inf.uuid.length, 32);
  auto1.close();

  const auto2 = new Database(path, { createIfMissing: true });
  t.after(() => auto2.close());
  assert.equal(auto2.execute('SELECT COUNT(*) FROM items').rows[0][0], 2n);

  // better-sqlite3 style Statement API + columns()
  const st = auto2.prepare('SELECT id, tag, amt FROM items ORDER BY id');
  assert.equal(st.source, 'SELECT id, tag, amt FROM items ORDER BY id');
  assert.deepEqual(st.columns().map(c => c.name), ['id', 'tag', 'amt']);
  assert.deepEqual(st.raw().all(), [[1n, 'a;b', 1.5], [2n, 'c', 2.5]]);
  assert.deepEqual(st.raw(false).pluck().all(), [1n, 2n]);
  assert.equal(st.get(), 1n);
  st.pluck(false).raw(false);
  assert.deepEqual([...st.iterate()], [{ id: 1n, tag: 'a;b', amt: 1.5 }, { id: 2n, tag: 'c', amt: 2.5 }]);
  st.close();

  // Savepoints + transactionFn + readSnapshot
  const addItem = auto2.transactionFn((id, tag, amt) => {
    auto2.execute('INSERT INTO items VALUES (?, ?, ?)', [id, tag, float(amt)]);
    auto2.savepoint('sp');
    auto2.execute('INSERT INTO items VALUES (?, ?, ?)', [id + 100, 'drop', float(0)]);
    auto2.rollbackToSavepoint('sp');
    auto2.releaseSavepoint('sp');
  });
  addItem(3, 'd', 4.0);
  const snap = auto2.readSnapshot();
  t.after(() => snap.close());
  auto2.execute('INSERT INTO items VALUES (?, ?, ?)', [4, 'e', float(5.0)]);
  assert.equal(snap.execute('SELECT COUNT(*) FROM items').rows[0][0], 3n);
  assert.equal(auto2.execute('SELECT COUNT(*) FROM items').rows[0][0], 4n);

  // :memory: + Zero-ETL CSV/Parquet in both Database and AsyncDatabase
  const mem = Database.inMemory();
  t.after(() => mem.close());
  const pq = `${path}.parquet`;
  mem.exec('CREATE TABLE src(k TEXT, v BIGINT)');
  mem.exec("INSERT INTO src VALUES ('x', 10), ('y', 20)");
  mem.exec(`COPY src TO '${pq}' (FORMAT parquet, COMPRESSION 'snappy')`);
  assert.equal(mem.execute(`SELECT SUM(v) FROM '${pq}'`).rows[0][0], 30n);

  const asyncMem = await AsyncDatabase.inMemory();
  t.after(() => asyncMem.close());
  await asyncMem.exec('CREATE TABLE t(id BIGINT)');
  await asyncMem.begin();
  await asyncMem.savepoint('sp_a');
  await asyncMem.exec('INSERT INTO t VALUES (1)');
  await asyncMem.rollbackToSavepoint('sp_a');
  await asyncMem.releaseSavepoint('sp_a');
  await asyncMem.commit();
  assert.equal((await asyncMem.query('SELECT COUNT(*) FROM t')).rows[0][0], 0n);
  assert.equal((await asyncMem.info()).pageSize, 4096);
  assert.equal((await asyncMem.check()) >= 2n, true);
});

test('encryption (passphrase & rawKey), busyTimeoutMs, and BM25 FTS across sync & async', async (t) => {
  const path = fixture(t);
  const enc = Database.create(path, { passphrase: 'node-secret', busyTimeoutMs: 500, cachePages: 128 });
  enc.exec('CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT NOT NULL)');
  enc.exec("INSERT INTO docs VALUES (1, 'vectorized engine kernel'), (2, 'gardening roses')");
  enc.exec("CALL create_fts_index('docs', 'id', 'body')");
  enc.close();

  assert.throws(() => Database.open(path), /passphrase|key|decrypt/i);
  assert.throws(() => Database.open(path, { passphrase: 'wrong' }), /key|decrypt|passphrase/i);
  assert.throws(() => new Database(path, { create: true, passphrase: 'a', rawKey: Buffer.alloc(32, 1) }));

  const asyncEnc = await AsyncDatabase.open(path, { passphrase: 'node-secret', busyTimeoutMs: 500 });
  const res = await asyncEnc.query("SELECT doc_id FROM fts_search('docs', 'vectorized kernel', conjunctive := true)");
  assert.deepEqual(res.rows, [[1n]]);
  await asyncEnc.close();

  const rawPath = `${path}.raw`;
  const rawKey = Buffer.alloc(32, 0x5a);
  const shared = new SharedArrayBuffer(32);
  assert.throws(() => Database.create(rawPath, { rawKey: Buffer.from(shared) }), /SharedArrayBuffer/);
  const dbRaw = Database.create(rawPath, { rawKey });
  dbRaw.exec('CREATE TABLE kv(k BIGINT PRIMARY KEY, v TEXT)');
  dbRaw.exec("INSERT INTO kv VALUES (9, 'raw-node')");
  dbRaw.close();

  const reopened = Database.open(rawPath, { rawKey: new Uint8Array(rawKey) });
  t.after(() => reopened.close());
  assert.deepEqual(reopened.execute('SELECT v FROM kv WHERE k = 9').rows, [['raw-node']]);
});
