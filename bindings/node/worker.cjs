'use strict';
const { parentPort, workerData } = require('node:worker_threads');
const { Database } = require('./index.cjs');
const statements = new Map(); let nextStatement=1; let db;
function failure(error) { return { message:error.message,code:error.code || 'ODB_WORKER',name:error.name }; }
try { db=workerData.create ? Database.create(workerData.path, workerData.options) : Database.open(workerData.path, workerData.options); parentPort.postMessage({id:0,result:true}); }
catch(error) { parentPort.postMessage({id:0,error:failure(error)}); parentPort.close(); }
parentPort.on('message', message => {
  const {id,operation,sql,parameters,statement,token,destination,name}=message;
  try {
    let result;
    switch(operation) {
      case 'execute': result=db.execute(sql,parameters); break;
      case 'query': result=db._query(sql,parameters,token); break;
      case 'prepare': { const stmt=db.prepare(sql); const key=nextStatement++; statements.set(key,stmt); result={statement:key,parameterCount:stmt.parameterCount}; break; }
      case 'prepared': { const stmt=statements.get(statement); if (!stmt) throw new Error('statement is closed'); result=stmt.execute(...parameters); break; }
      case 'finalize': statements.get(statement)?.close(); statements.delete(statement); result=true; break;
      case 'begin': case 'commit': case 'rollback': case 'checkpoint': db[operation](); result=true; break;
      case 'savepoint': db.savepoint(name); result=true; break;
      case 'releaseSavepoint': db.releaseSavepoint(name); result=true; break;
      case 'rollbackToSavepoint': db.rollbackToSavepoint(name); result=true; break;
      case 'check': result=db.check(); break;
      case 'info': result=db.info(); break;
      case 'backup': db.backup(destination); result=true; break;
      case 'close': for(const stmt of statements.values()) stmt.close(); statements.clear(); db.close(); result=true; break;
      default: throw new Error('unknown worker operation');
    }
    parentPort.postMessage({id,result}); if(operation==='close') parentPort.close();
  } catch(error) { parentPort.postMessage({id,error:failure(error)}); }
});
