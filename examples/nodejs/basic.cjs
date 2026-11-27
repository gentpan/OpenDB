'use strict';
const { Database, AsyncDatabase, float } = require('../../bindings/node');
async function main() {
  const path=process.argv[2]; if (!path) throw new Error('usage: node examples/nodejs/basic.cjs NEW_DATABASE.odb');
  const db=Database.create(path);
  db.exec('CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION)');
  db.transaction(()=>db.prepare('INSERT INTO users VALUES (?, ?, ?)').run(9007199254740993n,'Peter',float(1)));
  console.log(db.prepare('SELECT * FROM users').all()); db.close();
  const worker=await AsyncDatabase.open(path);
  try { console.log(await worker.query('SELECT COUNT(*) AS users FROM users')); }
  finally { await worker.close(); }
}
main().catch(error=>{console.error(error);process.exitCode=1;});
