#!/usr/bin/env python3
"""Thirty-minute concurrent-request FIFO website soak; native overlap is probed separately.
No source/build mutations occur during measurement. Three real native engines only.
"""
from __future__ import annotations
import argparse,datetime as dt,hashlib,json,math,os,platform,selectors,shutil,signal,statistics as st,struct,subprocess,sys,time,zipfile
from pathlib import Path
import compare_engines_joint as common
import compare_web_analytics as web
ROOT=Path(__file__).resolve().parents[2]
SOURCE=ROOT/'benchmarks/runners/native_production_soak.c'
common.SOURCE=SOURCE
VARIANTS=('OpenDB','OpenDB-column','SQLite','DuckDB')
NAMES=('point','global_uv','window_stats','daily_uv','url_top','referrer_uv','country_uv','session_detail')
BASE=1761955200000
SCHEMA='CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,visitor_id BIGINT NOT NULL,session_id BIGINT NOT NULL,url TEXT NOT NULL,event_ts BIGINT NOT NULL,event_day BIGINT NOT NULL,country TEXT,referrer TEXT,duration_ms BIGINT NOT NULL,device INTEGER NOT NULL)'
CONFIG=dict(profile='production-fifo-soak-v1',initial_rows=1000000,seconds=1800,trials=3,seed=20261115,batch_rows=100,statement_rows=20,updates_per_batch=2,write_period_seconds=1,readers=3,point_period_seconds=.1,analytics_period_seconds=4,analytics_offsets=[.25,2.25],maintenance_every_batches=10,crash_phase='before_commit',native_overlap=False,column_bootstrap_every_rows=50000,column_initialization='incremental_from_empty',persistent_batch_journal=True,formal_injection_pause_us=0,opendb_aggregate_budget=67108864,opendb_column_cache=67108864,opendb_raw_cache_pages=64)
def clock():
 # Xcode Python 3.9 mach_absolute_time is process-relative; use the exact
 # process-independent POSIX clock used by the C workers and resumed process.
 return time.clock_gettime(time.CLOCK_MONOTONIC)
def save(p,x):
 p=Path(p);tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(x,indent=2,ensure_ascii=False)+'\n');tmp.replace(p)
def sha(p):return common.digest(p)
def source_snapshot():
 files=set(ROOT.glob('crates/**/*.rs'))|set(ROOT.glob('crates/**/Cargo.toml'))|set(ROOT.glob('benchmarks/runners/*.py'))|set(ROOT.glob('benchmarks/runners/*.c'))|{ROOT/'Cargo.toml',ROOT/'Cargo.lock',ROOT/'AGENTS.md',ROOT/'crates/opendb-ffi/include/opendb.h'}
 hashes={str(f.relative_to(ROOT)):sha(f) for f in sorted(files)}
 return dict(files=hashes,sha256=hashlib.sha256(json.dumps(hashes,sort_keys=True).encode()).hexdigest())
def args(exe,mode,path,rows,seconds,column=0,oracle='-'):
 return [str(exe),mode,str(path),str(rows),str(seconds),str(int(column)),str(oracle)]
def call(cmd,log=None,timeout=900):
 r=subprocess.run(cmd,cwd=ROOT,text=True,capture_output=True,timeout=timeout)
 if log:Path(log).write_text(r.stdout);Path(str(log)+'.stderr').write_text(r.stderr)
 if r.returncode:raise RuntimeError(f'{cmd}: exit {r.returncode}\n{r.stderr[-5000:]}\n{r.stdout[-2000:]}')
 return [json.loads(line) for line in r.stdout.splitlines() if line.strip()]
def build(p):
 p=Path(p);(p/'bin').mkdir(exist_ok=True);common.SOURCE=SOURCE
 exes,_,metadata=common.build(p/'bin',True)
 before=p/'bin-before';before.mkdir(exist_ok=True);shutil.copy2(p/'before-libopendb_ffi.dylib',before/'libopendb_ffi.dylib')
 common.run(['install_name_tool','-id','@rpath/libopendb_ffi.dylib',before/'libopendb_ffi.dylib'])
 cmd=['cc','-std=c11','-O3','-DDB_OPENDB','-I',str(ROOT/'crates/opendb-ffi/include'),str(SOURCE),'-L',str(before),'-lopendb_ffi','-Wl,-rpath,'+str(before),'-o',str(before/'opendb')]
 common.run(cmd);metadata['before_native_compile']=cmd;metadata['before_native_sha256']=sha(before/'opendb');metadata['before_original_library_sha256']=sha(p/'before-libopendb_ffi.dylib');metadata['before_loaded_library_sha256']=sha(before/'libopendb_ffi.dylib')
 save(p/'build.json',metadata);save(p/'sync-audit.json',web.sync_audit(p,metadata));return exes,metadata
def random_id(x,salt):
 mask=(1<<63)-1;x=(x^CONFIG['seed']^salt)&mask;x^=x>>30;x=x*0x3d20adea2d7a4d6d&mask;x^=x>>27;x=x*0x05526c56a6fcd6c3&mask;x^=x>>31;return x&mask
def event(i,rows):
 session=i//2;v=session%50003 if session%5==0 else session%600011;b=v%10;site=0 if b<3 else 1+(b-3)%4
 u=i*17%32 if i%10<8 else 32+i*97%20011
 ts=BASE+((session*37)%(7*86400-60))*1000+(i%2)*7000 if i<rows else BASE+7*86400000+(i-rows)*10
 countries=('US','CN','DE','UZ','GB','FR','IN','JP');refs=('https://search.example/','https://social.example/','https://news.example/','https://partner.example/')
 return [i,site,random_id(v,0x123456789),random_id(session,0x987654321),f'/products/{u}/detail?source=web',ts,ts//86400000,None if v%29==0 else countries[v%8],None if session%3==0 else refs[session%4],i*17%60000,v%3]
def update(seq,j,rows):return random_id(seq*2+j,0x7777777)%(min(rows,10000) if j else rows),(seq*997+j*313+1234)%60000
def sqlite_reference(rows,seconds,generation):
 import sqlite3
 db=sqlite3.connect(':memory:');db.execute(SCHEMA);db.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)',(event(i,rows) for i in range(rows+generation*100)))
 for seq in range(1,generation+1):
  for j in range(2):key,value=update(seq,j,rows);db.execute('UPDATE events SET duration_ms=? WHERE id=?',(value,key))
 high=BASE+7*86400000+seconds*1000;low=high-2*86400000
 sqls=__import__('re').findall(r'"(SELECT[^"\n]+)"',SOURCE.read_text().split('static const char *sqls[]={',1)[1].split('static const char *names',1)[0])
 parameters=([2],[],[0,low,high],[0],[0],[0],[0],[random_id(1,0x987654321)])
 expected=[list(map(list,db.execute(sql,param).fetchall())) for sql,param in zip(sqls,parameters)];db.close();return expected

def run_soak(exe,db,rows,seconds,column,oracle,out,crash=True,phase='before_commit',trial_tag='validation',injection_pause_us=0):
 out.mkdir();epoch=clock()+2;records=[];max_ack=0;reader_start=[0,0,0];interruption=None;all_usage=[];summary=None;epoch_validated=False;kill_clock=None
 for segment in range(2 if crash else 1):
  env={k:v for k,v in os.environ.items() if not k.startswith('SOAK_')};env['SOAK_EPOCH']=format(epoch,'.17g')
  if injection_pause_us:env['SOAK_TEST_PHASE_PAUSE_US']=str(injection_pause_us);env['SOAK_TEST_PAUSE_PHASE']=phase
  if segment:
   env['SOAK_MIN_ACK']=str(max_ack);env['SOAK_MAX_GENERATION']=str(max_ack+1)
   for i,start in enumerate(reader_start):env[f'SOAK_READER_START_{i}']=str(start)
  cmd=args(exe,'soak',db,rows,seconds,column,oracle)
  stderr=(out/f'segment-{segment}.stderr').open('wb');stdout=(out/f'segment-{segment}.jsonl').open('wb')
  spawn_started=clock();proc=subprocess.Popen(cmd,cwd=ROOT,env=env,stdout=subprocess.PIPE,stderr=stderr,bufsize=0)
  fd=proc.stdout.fileno();os.set_blocking(fd,False);select=selectors.DefaultSelector();select.register(fd,selectors.EVENT_READ);pending=b'';kill_sent=False;ready=None;timeout=False;crash_phase=None
  with (out/'events.jsonl').open('a') as combined:
   def process_line(line):
    nonlocal max_ack,summary,kill_sent,kill_clock,interruption,ready,crash_phase,epoch_validated
    obj=json.loads(line);obj['segment']=segment;obj['pid']=proc.pid;records.append(obj);combined.write(json.dumps(obj,separators=(',',':'))+'\n');combined.flush()
    kind=obj['type']
    if kind=='ack':max_ack=max(max_ack,obj['seq'])
    elif kind=='query':reader_start[obj['worker']]=max(reader_start[obj['worker']],obj['index']+1)
    elif kind=='ready':
     ready=obj;assert abs(obj['epoch']-epoch)<.000001
     assert spawn_started-.1<=epoch+obj['elapsed']<=clock()+.1,'Python/C monotonic clocks differ'
     epoch_validated=True
     if segment:
      assert max_ack<=obj['recovered_generation']<=max_ack+1
      interruption['ready_at']=clock()-epoch;interruption['downtime_seconds']=clock()-kill_clock;interruption['recovered_generation']=obj['recovered_generation'];interruption['open_seconds']=obj['open_seconds']
      if obj['recovered_generation']>max_ack:
       seq=obj['recovered_generation'];recovered=dict(type='recovered_ack',seq=seq,segment=segment,pid=proc.pid,latency_seconds=clock()-epoch-(seq-1),service_seconds=None,commit_seconds=None,maintenance_seconds=None)
       records.append(recovered);combined.write(json.dumps(recovered)+'\n');combined.flush();max_ack=seq
    elif kind=='summary':summary=obj
    if crash and not segment and not kill_sent and kind=='phase' and obj['phase']==phase and obj['seq']>=seconds//2+1:
     kill_clock=clock();kill_sent=True;crash_phase=obj;interruption=dict(signal='SIGKILL',phase_observed=phase,phase_seq=obj['seq'],elapsed=kill_clock-epoch,ack_before_signal=max_ack,service_started=obj['service_started']);os.kill(proc.pid,signal.SIGKILL)
    if kind=='memory' or (kind=='ack' and obj['seq']%30==0):
     save(out/'progress.json',dict(tag=trial_tag,segment=segment,elapsed=clock()-epoch,seconds=seconds,commits=max_ack,queries=reader_start,latest=obj,interruption=interruption))
   try:
    while True:
     if clock()>epoch+seconds+300 and not timeout:
      timeout=True
      try:os.kill(proc.pid,signal.SIGKILL)
      except ProcessLookupError:pass
     events=select.select(1)
     if not events:continue
     chunk=os.read(fd,65536)
     if not chunk:break
     stdout.write(chunk);stdout.flush();pending+=chunk
     while b'\n' in pending:
      line,pending=pending.split(b'\n',1)
      if line:process_line(line)
    if pending:raise RuntimeError('truncated JSON line from native worker')
   except BaseException:
    try:os.kill(proc.pid,signal.SIGKILL)
    except ProcessLookupError:pass
    select.close();stdout.close();stderr.close();proc.stdout.close()
    try:
     _,status,_=os.wait4(proc.pid,0);proc.returncode=os.waitstatus_to_exitcode(status)
    except ChildProcessError:pass
    raise
  select.close();stdout.close();stderr.close();proc.stdout.close();pid,status,usage=os.wait4(proc.pid,0);proc.returncode=os.waitstatus_to_exitcode(status)
  all_usage.append(dict(segment=segment,returncode=proc.returncode,peak_rss_bytes=usage.ru_maxrss,user_seconds=usage.ru_utime,system_seconds=usage.ru_stime,command=cmd))
  if timeout:raise RuntimeError('soak/drain deadline exceeded; raw samples retained')
  if not segment and crash:
   assert kill_sent and proc.returncode==-signal.SIGKILL,(kill_sent,proc.returncode)
   interruption['ack_after_pipe_drained']=max_ack
   interruption['interrupted_service_seconds']=max(0,kill_clock-epoch-crash_phase['service_started']) if max_ack<crash_phase['seq'] else 0
   continue
  if proc.returncode:raise RuntimeError(f'worker failed {proc.returncode}: '+(out/f'segment-{segment}.stderr').read_text()[-5000:])
  assert ready and summary and summary['verified'];break
 if interruption and injection_pause_us and phase=='after_commit':assert interruption['recovered_generation']==seconds//2+1 and interruption['ack_after_pipe_drained']==seconds//2,'unacknowledged durable commit branch not exercised'
 if interruption and injection_pause_us and phase=='before_commit':assert interruption['recovered_generation']==seconds//2 and interruption['ack_after_pipe_drained']==seconds//2,'pre-commit rollback branch not exercised'
 assert epoch_validated and max_ack==seconds
 acks=[r for r in records if r['type'] in ('ack','recovered_ack')];assert len(acks)==seconds and len({r['seq'] for r in acks})==seconds
 queries=[r for r in records if r['type']=='query'];expected_queries=[seconds*10,(seconds+3)//4,(seconds+1)//4 if seconds>2 else 0]
 for worker,n in enumerate(expected_queries):assert sorted(r['index'] for r in queries if r['worker']==worker)==list(range(n)),(worker,n)
 result=dict(status='ok',mode='concurrent_requests_fifo_serial_service',native_overlap=False,rows=rows,seconds=seconds,column=bool(column),summary=summary,interruption=interruption,segments=all_usage,sample_file=str((out/'events.jsonl').relative_to(out.parent)),acknowledgements=len(acks),query_count=len(queries),expected_query_counts=expected_queries)
 result['injection_pause_us']=injection_pause_us;save(out/'result.json',result);return result

def check_corruption(p,exe,source,rows,seconds,column,oracle):
 data=bytearray(source.read_bytes());anchor=next(i for i in range(2,len(data)//4096) if data[i*4096:i*4096+8]==b'ODBPAGE1' and int.from_bytes(data[i*4096+16:i*4096+18],'little')==5)
 evidence=[]
 for logical in [False,True]:
  damaged=bytearray(data);offset=anchor*4096
  if logical:
   damaged[offset+36:offset+44]=bytes(8);damaged[offset+28:offset+32]=bytes(4)
   crc=0xffffffff
   for byte in damaged[offset:offset+4096]:
    crc^=byte
    for _ in range(8):crc=(crc>>1)^(0x82f63b78 if crc&1 else 0)
   damaged[offset+28:offset+32]=(crc^0xffffffff).to_bytes(4,'little')
  else:damaged[offset+36]^=1
  path=p/(source.stem+('-logical-corrupt.db' if logical else '-crc-corrupt.db'));path.write_bytes(damaged)
  cmd=args(exe,'verify-full',path,rows,seconds,column,oracle);r=subprocess.run(cmd,cwd=ROOT,capture_output=True,text=True,timeout=180)
  assert r.returncode and 'corrupt' in r.stderr.lower(),(cmd,r.stdout,r.stderr)
  evidence.append(dict(command=cmd,logical_valid_crc=logical,anchor_page=anchor,returncode=r.returncode,stderr=r.stderr))
 return evidence

def validate(p,exes):
 folder=p/'validation';folder.mkdir();rows=50000;seconds=12;oracle=folder/'oracle.bin';call(args(exes['OpenDB'],'oracle',oracle,rows,seconds),folder/'oracle-build.jsonl')
 expected0=sqlite_reference(rows,seconds,0);expected_final=sqlite_reference(rows,seconds,seconds);evidence=[]
 for engine in common.ENGINES:
  exe=exes[engine]
  for first in (0,rows,rows+500):
   fixture=call(args(exe,'fixture','-',rows,seconds,oracle=str(first)));assert fixture==[event(i,rows) for i in range(first,first+1000)],(engine,'generator mismatch')
  base=folder/f'{engine}-base.db';call(args(exe,'write',base,rows,seconds),folder/f'{engine}-write.jsonl')
  before=call(args(exe,'verify',base,rows,seconds,oracle=oracle),folder/f'{engine}-verify-before.jsonl');assert [r['rows'] for r in before if 'query' in r]==expected0
  for column in ([False,True] if engine=='OpenDB' else [False]):
   variant='OpenDB-column' if column else engine;fixture=folder/f'{variant}.db'
   if column:call(args(exe,'write-column',fixture,rows,seconds,1,oracle),folder/'column-bootstrap.jsonl')
   else:shutil.copyfile(base,fixture)
   result=run_soak(exe,fixture,rows,seconds,column,oracle,folder/variant,True,'before_commit',variant,injection_pause_us=100000)
   actual=call(args(exe,'verify',fixture,rows,seconds,column,oracle),folder/f'{variant}-verify-after.jsonl');assert [r['rows'] for r in actual if 'query' in r]==expected_final,(variant,'independent SQLite differential')
   full=call(args(exe,'verify-full',fixture,rows,seconds,column,oracle),folder/f'{variant}-full.jsonl')[-1];assert full['rows_compared']==rows+seconds*100 and full['verified']
   corruption=check_corruption(folder,exe,fixture,rows,seconds,column,oracle) if engine=='OpenDB' else None
   evidence.append(dict(variant=variant,result=result,independent_sqlite_reference=True,full=full,corruption=corruption))
  probe=folder/f'{engine}-probe.db';shutil.copyfile(base,probe);r=call(args(exe,'native-probe',probe,rows,seconds,oracle=oracle),folder/f'{engine}-native-probe.jsonl')[-1]
  assert r['supported']==(engine!='OpenDB'),r
 save(p/'production-validation.json',dict(passed=True,rows=rows,seconds=seconds,kind='independent Python generator and SQLite SQL oracle; 4 FIFO concurrency + SIGKILL/restart + all-row checks; native API overlap probes separate',results=evidence))

def freeze(p):
 before=source_snapshot();files=set()
 for name in ('crates','vendor','tests','docs','benchmarks/runners','examples','.cargo'):
  files.update(f for f in (ROOT/name).rglob('*') if f.is_file() and '__pycache__' not in f.parts)
 files.update(ROOT/f for f in ('Cargo.toml','Cargo.lock','AGENTS.md','README.md','LICENSE','THIRD_PARTY_NOTICES.md'))
 with zipfile.ZipFile(p/'source.zip','w',zipfile.ZIP_DEFLATED) as z:
  for f in sorted(files):z.write(f,str(f.relative_to(ROOT)))
 save(p/'source-manifest.json',{str(f.relative_to(ROOT)):sha(f) for f in sorted(files)});(p/'source.zip.sha256').write_text(sha(p/'source.zip')+'  source.zip\n');return before

def run_all(p,seconds):
 assert not (p/'raw.json').exists(),'use a new result set';exes={e:p/'bin'/e.lower() for e in common.ENGINES};build_data=json.loads((p/'build.json').read_text());config=dict(CONFIG,seconds=seconds)
 assert json.loads((p/'production-validation.json').read_text())['passed'];assert json.loads((p/'million-pilot.json').read_text())['passed']
 assert sha(SOURCE)==build_data['native_source_sha256']
 assert sha(ROOT/'target/release/libopendb_ffi.dylib')==build_data['opendb_original_library_sha256']
 assert sha(p/'bin/libopendb_ffi.dylib')==build_data['opendb_loaded_library_sha256']
 before=freeze(p)
 oracle=p/'oracle.bin';call(args(exes['OpenDB'],'oracle',oracle,config['initial_rows'],seconds),p/'oracle-build.jsonl',timeout=1800)
 report=dict(profile='production-fifo-soak-v1; separate from simplified and web-analytics-v1',started_utc=dt.datetime.now(dt.timezone.utc).isoformat(),configuration=config,build=build_data,source_before=before,oracle_sha256=sha(oracle),oracle_header=list(struct.unpack('<8Q',oracle.read_bytes()[:64])),host=dict(uname=platform.uname()._asdict(),cpu=common.optional_command(['sysctl','-n','machdep.cpu.brand_string']),power=common.optional_command(['pmset','-g','batt']),thermal=common.optional_command(['pmset','-g','therm'])),trials=[])
 save(p/'raw.json',report)
 for trial in range(1,4):
  order=list(common.ENGINES);order=order[trial-1:]+order[:trial-1]
  for engine in order:
   exe=exes[engine];base=p/f'{trial}-{engine}-base.db';before_write=None
   def old_import():return call(args(p/'bin-before/opendb','write',p/f'{trial}-OpenDB-before.db',config['initial_rows'],seconds),p/f'{trial}-OpenDB-before-write.jsonl')[-1]
   if engine=='OpenDB' and trial%2:before_write=old_import()
   write=call(args(exe,'write',base,config['initial_rows'],seconds),p/f'{trial}-{engine}-write.jsonl')[-1]
   if engine=='OpenDB' and not trial%2:before_write=old_import()
   # Validate startup imports/probe between timed processes, never concurrently.
   base_check=call(args(exe,'verify',base,config['initial_rows'],seconds,oracle=oracle),p/f'{trial}-{engine}-base-check.jsonl')[-1];assert base_check['verified']
   native=p/f'{trial}-{engine}-native.db';shutil.copyfile(base,native);probe=call(args(exe,'native-probe',native,config['initial_rows'],seconds,oracle=oracle),p/f'{trial}-{engine}-native-probe.jsonl')[-1];assert probe['supported']==(engine!='OpenDB')
   for column in ([False,True] if engine=='OpenDB' else [False]):
    variant='OpenDB-column' if column else engine;database=p/f'{trial}-{variant}.db';conversion=None;variant_write=write;variant_before=before_write
    if column:
     def old_column():return call(args(p/'bin-before/opendb','write-column',p/f'{trial}-OpenDB-column-before.db',config['initial_rows'],seconds,True,oracle),p/f'{trial}-OpenDB-column-before-write.jsonl')[-1]
     if trial%2:variant_before=old_column()
     variant_write=call(args(exe,'write-column',database,config['initial_rows'],seconds,True,oracle),p/f'{trial}-{variant}-bootstrap.jsonl')[-1]
     if not trial%2:variant_before=old_column()
     conversion=dict(kind='incremental_during_bootstrap',snapshot_seconds=variant_write['snapshot_seconds'],snapshot_builds=variant_write['snapshot_builds'],bootstrap_total_seconds=variant_write['startup_total_seconds'],heap_reference_bytes=write['file_bytes'],after_bytes=variant_write['file_bytes'],includes_import=True)
    else:shutil.copyfile(base,database)
    print(f'Trial {trial}/3 {variant}: {seconds}s, FIFO concurrent requests; SIGKILL near midpoint',flush=True)
    result=run_soak(exe,database,config['initial_rows'],seconds,column,oracle,p/f'trial-{trial}-{variant}',True,'before_commit',f'{trial}-{variant}')
    check=call(args(exe,'verify-full',database,config['initial_rows'],seconds,column,oracle),p/f'{trial}-{variant}-full.jsonl',timeout=900)[-1];assert check['verified'] and check['rows_compared']==config['initial_rows']+seconds*100
    record=dict(trial=trial,variant=variant,write=variant_write,conversion=conversion,native_probe=probe,soak=result,full_verification=check,before_write=variant_before);report['trials'].append(record);save(p/'raw.json',report)
    print(f'Completed {trial}/3 {variant}; {result["acknowledgements"]} commits; all rows verified',flush=True)
 report['completed_utc']=dt.datetime.now(dt.timezone.utc).isoformat();report['source_after']=source_snapshot();report['source_unchanged_during_measurement']=before==report['source_after'];assert report['source_unchanged_during_measurement'];save(p/'raw.json',report)

def main():
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output',type=Path,required=True);parser.add_argument('--build',action='store_true');parser.add_argument('--validate-only',action='store_true');parser.add_argument('--run',action='store_true');parser.add_argument('--seconds',type=int,default=1800);a=parser.parse_args();p=a.output.resolve();p.mkdir(exist_ok=True,parents=True)
 if a.build:exes,_=build(p)
 else:exes={e:p/'bin'/e.lower() for e in common.ENGINES}
 if a.validate_only:validate(p,exes)
 if a.run:run_all(p,a.seconds)
if __name__=='__main__':main()
