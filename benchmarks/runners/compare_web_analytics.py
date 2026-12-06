#!/usr/bin/env python3
"""Independent website-event profile. No engine changes or simplified-score replacement."""
import argparse,datetime as dt,hashlib,json,os,platform,re,shutil,sqlite3,statistics as st,sys,time
from pathlib import Path
import compare_engines_joint as common
ROOT=Path(__file__).resolve().parents[2]
SOURCE=ROOT/'benchmarks/runners/native_web_analytics.c'
common.SOURCE=SOURCE
QUERIES=('point','global_uv','window_stats','daily_uv','url_top','referrer_uv','country_uv','session_detail')
BASE=1761955200000
COUNTRIES=('US','CN','DE','UZ','GB','FR','IN','JP')
REFS=('https://search.example/','https://social.example/','https://news.example/','https://partner.example/')
def save(p,x):p.write_text(json.dumps(x,indent=2,ensure_ascii=False)+'\n')
def snapshot():
 d=common.source_snapshot();d['files'][str(Path(__file__).relative_to(ROOT))]=common.digest(__file__)
 d['sha256']=hashlib.sha256(json.dumps(d['files'],sort_keys=True).encode()).hexdigest();return d
def event(i):
 s=i//2;v=s%50003 if s%5==0 else s%600011;b=v%10;site=0 if b<3 else 1+(b-3)%4
 u=(i*17)%32 if i%10<8 else 32+(i*97)%20011
 timestamp=BASE+((s*37)%(7*86400-60))*1000+(i%2)*7000
 return [i,site,10000000000+v*104729,20000000000+s*7919,f'/products/{u}/detail?source=web',timestamp,timestamp//86400000,None if v%29==0 else COUNTRIES[v%8],None if s%3==0 else REFS[s%4],i*17%60000,v%3]
def cardinalities(n):
 visitors={s%50003 if s%5==0 else s%600011 for s in range((n+1)//2)}
 urls={(i*17)%32 if i%10<8 else 32+(i*97)%20011 for i in range(n)}
 site_pv=[0]*5;site_uv=[0]*5
 for v in visitors:
  b=v%10;site_uv[0 if b<3 else 1+(b-3)%4]+=1
 for session in range((n+1)//2):
  v=session%50003 if session%5==0 else session%600011;b=v%10;site_pv[0 if b<3 else 1+(b-3)%4]+=min(2,n-2*session)
 return dict(events=n,visitors=len(visitors),sessions=(n+1)//2,urls=len(urls),events_by_site=site_pv,visitors_by_site=site_uv)
def call(exe,mode,path,n,repeats=1,steps=0,extra=0):
 cmd=[str(exe),mode,str(path),str(n),str(repeats),str(steps),str(extra)]
 result=common.run(cmd,timeout=1800)
 return [json.loads(line) for line in result.splitlines()],cmd
def validate(exes,helper,folder):
 folder.mkdir();n=50000;ref=sqlite3.connect(':memory:')
 schema='CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,visitor_id BIGINT NOT NULL,session_id BIGINT NOT NULL,url TEXT NOT NULL,event_ts BIGINT NOT NULL,event_day BIGINT NOT NULL,country TEXT,referrer TEXT,duration_ms BIGINT NOT NULL,device INTEGER NOT NULL)'
 ref.execute(schema);rows=[event(i) for i in range(n)];ref.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)',rows)
 sqls=re.findall(r'"(SELECT[^"\n]+)"',SOURCE.read_text().split('static const char *sqls[]={',1)[1].split('static const char *names',1)[0]);assert len(sqls)==8
 def reference():
  args=([2],[],[0,BASE+5*86400000,BASE+7*86400000],[0],[0],[0],[0],[20000000000+7919])
  return [list(map(list,ref.execute(sql,p).fetchall())) for sql,p in zip(sqls,args)]
 expected=reference();evidence=[]
 assert dt.datetime.fromtimestamp(BASE/1000,dt.timezone.utc).isoformat()=='2025-11-01T00:00:00+00:00'
 for engine,exe in exes.items():
  dumped,cmd=call(exe,'fixture','-',n)
  assert dumped==rows,(engine,'generator mismatch')
  for start in (100000,499000,999000,1029000):
   chunk,_=call(exe,'fixture','-',1000,extra=start);assert chunk==[event(i) for i in range(start,start+1000)]
  db=folder/(engine+'.db');write,wcmd=call(exe,'write',db,n)
  actual,rcmd=call(exe,'verify',db,n);assert [x['rows'] for x in actual[:-1]]==expected,(engine,'SQL oracle mismatch')
  clone=folder/(engine+'-mixed.db');shutil.copyfile(db,clone)
  mixed,mcmd=call(exe,'mixed-heap',clone,n,steps=6)
  for j in range(6):
   key=40*((j*131)%(n//40))+2;ref.execute('UPDATE events SET duration_ms=? WHERE id=?',((j*997+1234)%60000,key));ref.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)',[event(i) for i in range(n+j*1000,n+(j+1)*1000)])
  recovered,hcmd=call(exe,'verify-history',clone,n,steps=6);assert [x['rows'] for x in recovered[:-1]]==reference(),(engine,'reopen/update mismatch')
  ref.execute('DELETE FROM events WHERE id>=?',(n,));ref.executemany('UPDATE events SET duration_ms=? WHERE id=?',[(r[9],r[0]) for r in rows])
  conversion=None
  if engine=='OpenDB':
   conversion=json.loads(common.run([helper,db],timeout=600));col,ccmd=call(exe,'verify',db,n);assert [x['rows'] for x in col[:-1]]==expected
   if conversion.get('access_path')!='analytics':
    cmix,_=call(exe,'mixed-column',db,n,steps=6)
    for j in range(6):
     key=40*((j*131)%(n//40))+2;ref.execute('UPDATE events SET duration_ms=? WHERE id=?',((j*997+1234)%60000,key));ref.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)',[event(i) for i in range(n+j*1000,n+(j+1)*1000)])
    colrec,_=call(exe,'verify-history',db,n,steps=6);assert [x['rows'] for x in colrec[:-1]]==reference()
    ref.execute('DELETE FROM events WHERE id>=?',(n,));ref.executemany('UPDATE events SET duration_ms=? WHERE id=?',[(r[9],r[0]) for r in rows])
  evidence.append(dict(engine=engine,fixture_rows_checked=n+4000,commands=[cmd,wcmd,rcmd,mcmd,hcmd],write=write,mixed=mixed,conversion=conversion,passed=True))
 ref.close();return dict(kind='independent Python formulas + Python SQLite SQL reference vs all three native engines',results=evidence,core_modified=False)
def sync_audit(folder,metadata):
 proc=__import__('subprocess').Popen(['otool','-tvV',str(ROOT/'target/release/libopendb_ffi.dylib')],stdout=__import__('subprocess').PIPE,text=True);lines=[];active=False
 for line in proc.stdout:
  if line.rstrip().endswith(':'):active=any(k in line for k in ('sync_all','File9sync_data','recovery6append'))
  if active:lines.append(line)
 assert proc.wait()==0;excerpt=''.join(lines);assert '#0x33' in excerpt and '_fcntl' in excerpt
 (folder/'opendb-sync-disassembly.txt').write_text(excerpt)
 pragmas='PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA checkpoint_fullfsync=ON; PRAGMA wal_autocheckpoint=0; PRAGMA cache_size=-65536; PRAGMA journal_mode; PRAGMA synchronous; PRAGMA fullfsync; PRAGMA checkpoint_fullfsync; PRAGMA wal_autocheckpoint; PRAGMA cache_size;'
 settings=common.run(['/opt/homebrew/opt/sqlite/bin/sqlite3',folder/'audit.sqlite',pragmas]).splitlines();assert settings==['wal','0','wal','2','1','1','0','-65536']
 return dict(opendb='actual fcntl(fd,51), F_FULLFSYNC; sync_all may share linked sync_data code',sqlite_readback=settings,duckdb_settings=common.run([ROOT/'benchmarks/results/overlay-20261113/audit_duckdb']).splitlines(),opendb_sha256=metadata['opendb_original_library_sha256'],policy_note='DuckDB STANDARD/fsync differs from OpenDB F_FULLFSYNC; SQLite fullfsync ON included')
def main():
 p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--rows',type=int,default=1000000);p.add_argument('--trials',type=int,default=3);p.add_argument('--steps',type=int,default=30);p.add_argument('--repeats',type=int,default=3);p.add_argument('--validate-only',action='store_true');p.add_argument('--comparison-baseline',type=Path);a=p.parse_args()
 assert not a.output.exists(),'new result filename required';assert a.rows%1000==0 and a.trials>=3 and 3<=a.steps<=30
 folder=a.output.parent;folder.mkdir(parents=True,exist_ok=True);build=folder/'bin';build.mkdir(exist_ok=True)
 exes,helper,metadata=common.build(build,True)
 if a.validate_only:
  vf=folder/'validation-fixtures';index=0
  while vf.exists():index+=1;vf=folder/f'validation-fixtures-{index}'
  result=validate(exes,helper,vf);save(a.output,result);print('Independent validation passed for all engines.',flush=True);return
 prior_reference=a.comparison_baseline or ROOT/'benchmarks/results/point-cache-20261113/joint-batch.json'
 prior=json.loads(prior_reference.read_text())
 unchanged=all(common.digest(ROOT/f)==h for f,h in prior['source_after']['files'].items() if f.startswith('crates/') or f in ('Cargo.toml','Cargo.lock'))
 if not a.comparison_baseline:
  assert unchanged,'Use --comparison-baseline for a validated optimization round'
  assert metadata['opendb_original_library_sha256']==prior['build']['opendb_original_library_sha256']
  assert metadata['snapshot_converter_original_sha256']==prior['build']['snapshot_converter_original_sha256']
 report=dict(schema_version=1,profile='web-analytics-v1; separate from simplified workload',started_utc=dt.datetime.now(dt.timezone.utc).isoformat(),command=[sys.executable,*sys.argv],configuration=dict(rows=a.rows,trials=a.trials,steps=a.steps,repeats=a.repeats,statement_rows=20,batch=1000,update_rows_per_batch=1,refresh_batches=3,opendb_aggregation_budget=64*1024*1024),host=dict(uname=platform.uname()._asdict(),cpu=common.optional_command(['sysctl','-n','machdep.cpu.brand_string']),rust=metadata['rustc']),build=metadata,source_before=snapshot(),engine_source_matches_reference_build=unchanged,prior_reference=str(prior_reference),initial_cardinalities=cardinalities(a.rows),final_cardinalities=cardinalities(a.rows+1000*a.steps),sql=re.findall(r'"(SELECT[^"\n]+)"',SOURCE.read_text().split('static const char *sqls[]={',1)[1].split('static const char *names',1)[0]),trials=[])
 assert a.rows+1000*a.steps < 2*600011,'normal visitor IDs must not wrap'
 if a.rows==1000000 and a.steps==30:assert report['final_cardinalities']['visitors']-report['initial_cardinalities']['visitors']==12000
 report['business_contract']={'normal_session_ids_do_not_wrap':True,'final_uv_growth':report['final_cardinalities']['visitors']-report['initial_cardinalities']['visitors'],'return_pool_sessions':'one in five; existing pool after initial warmup'}
 if a.comparison_baseline:
  baseline=json.loads(a.comparison_baseline.read_text())
  assert report['configuration']==baseline['configuration']
  assert report['initial_cardinalities']==baseline['initial_cardinalities'] and report['final_cardinalities']==baseline['final_cardinalities']
  assert report['sql']==baseline['sql']
  for k in ('native_source_sha256','sqlite_library_sha256','duckdb_static_sha256'):assert metadata[k]==baseline['build'][k],k
  report['comparison_baseline']=str(a.comparison_baseline);report['same_business_workload_as_baseline']=True
 save(folder/'sync-audit.json',sync_audit(folder,metadata));save(a.output,report)
 for trial in range(1,a.trials+1):
  order=list(common.ENGINES);order=order[(trial-1)%3:]+order[:(trial-1)%3]
  for engine in order:
   print(f'Trial {trial}/3 {engine}: website profile',flush=True);exe=exes[engine];db=folder/f'{trial}-{engine}.db';write,wcmd=call(exe,'write',db,a.rows);read,rcmd=call(exe,'read',db,a.rows,repeats=a.repeats)
   assert read[-1]['global_uv']==report['initial_cardinalities']['visitors']
   clone=folder/f'{trial}-{engine}-mixed.db';shutil.copyfile(db,clone);mixed,mcmd=call(exe,'mixed-heap',clone,a.rows,steps=a.steps);assert mixed[-1]['global_uv']==report['final_cardinalities']['visitors']
   record=dict(trial=trial,variant=engine,write=write[-1],read=read[-1],mixed=mixed[-1],commands=[wcmd,rcmd,mcmd]);report['trials'].append(record);save(a.output,report)
   if engine=='OpenDB':
    before_hash=common.digest(db);start=time.monotonic()
    try:
     converted=json.loads(common.run([helper,db],timeout=600));elapsed=time.monotonic()-start
    except RuntimeError as error:
     elapsed=time.monotonic()-start;assert common.digest(db)==before_hash,'failed conversion changed durable heap'
     audited,acmd=call(exe,'verify',db,a.rows);assert audited[-1]['global_uv']==report['initial_cardinalities']['visitors']
     report['trials'].append(dict(trial=trial,variant='OpenDB-column',status='conversion_failed',error=str(error),attempt_wall_seconds=elapsed,file_bytes=db.stat().st_size,heap_unchanged=True,audit_command=acmd));save(a.output,report);continue
    if converted.get('access_path')=='analytics':
     report['trials'].append(dict(trial=trial,variant='OpenDB-column',status='ok',mode='auto_analytics',conversion=converted,note='unified Analytics tier active; manual refresh_column_snapshot superseded',commands=[[str(helper),str(db)]]));save(a.output,report);continue
    colread,ccmd=call(exe,'read',db,a.rows,repeats=a.repeats);clone=folder/f'{trial}-OpenDB-column-mixed.db';shutil.copyfile(db,clone);colmix,cmcmd=call(exe,'mixed-column',clone,a.rows,steps=a.steps)
    assert colmix[-1]['global_uv']==report['final_cardinalities']['visitors']
    report['trials'].append(dict(trial=trial,variant='OpenDB-column',status='ok',conversion=converted,read=colread[-1],mixed=colmix[-1],commands=[[str(helper),str(db)],ccmd,cmcmd]));save(a.output,report)
 report['source_after']=snapshot();report['source_unchanged_during_measurement']=report['source_before']==report['source_after'];assert report['source_unchanged_during_measurement']
 report['completed_utc']=dt.datetime.now(dt.timezone.utc).isoformat();save(a.output,report);print('All three native engines completed three trials.',flush=True)
if __name__=='__main__':main()
