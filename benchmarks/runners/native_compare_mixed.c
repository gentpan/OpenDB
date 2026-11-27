/* Fixed interleaved SQL ingestion/read experiment; all four query results are
 * checked independently. Snapshot maintenance is timed, never hidden in setup. */
#define main native_comparison_main
#include "native_compare_joint.c"
#undef main
static int mixed_updates=0;
static int64_t mixed_metric=2;
static void expected_mixed(int64_t total,Rows *grouped,Rows *distinct,Rows *trend,Rows *top) {
 int64_t counts[5][4]={{0}},month[12]={0};unsigned char seen[5][97]={{0}},all[97]={0};int64_t all_n=0,all_sum=0,all_distinct=0,all_nonnull=0;
 top->rows=0;top->columns=2;
 for(int64_t id=0;id<total;id++){if(id%5!=2)continue;Cell row[5];event(id,row);if(mixed_updates && id==2)row[3]=integer(mixed_metric);int c=row[2].tag?(int)(id%4)+1:0;counts[c][0]++;all_n++;month[id%12]++;if(row[3].tag){int m=(int)row[3].integer;counts[c][1]++;counts[c][3]+=m;all_nonnull++;all_sum+=m;if(!seen[c][m]){seen[c][m]=1;counts[c][2]++;}if(!all[m]){all[m]=1;all_distinct++;}}
  size_t pos=0;while(pos<top->rows&&!better(row[3],id,top->cells[pos][1],top->cells[pos][0].integer))pos++;if(pos<10){if(top->rows<10)top->rows++;for(size_t j=top->rows-1;j>pos;j--){top->cells[j][0]=top->cells[j-1][0];top->cells[j][1]=top->cells[j-1][1];}top->cells[pos][0]=integer(id);top->cells[pos][1]=row[3];}}
 int order[]={0,2,3,1,4};grouped->rows=0;grouped->columns=5;for(size_t i=0;i<5;i++){int c=order[i];if(!counts[c][0])continue;size_t r=grouped->rows++;grouped->cells[r][0]=c?text_value(countries[c-1]):null_value();for(size_t j=0;j<3;j++)grouped->cells[r][j+1]=integer(counts[c][j]);grouped->cells[r][4]=counts[c][1]?integer(counts[c][3]):null_value();}
 distinct->rows=1;distinct->columns=3;distinct->cells[0][0]=integer(all_n);distinct->cells[0][1]=integer(all_distinct);distinct->cells[0][2]=all_nonnull?integer(all_sum):null_value();trend->rows=0;trend->columns=2;for(size_t m=0;m<12;m++)if(month[m]){size_t r=trend->rows++;trend->cells[r][0]=integer((int64_t)m);trend->cells[r][1]=integer(month[m]);}
}

static uint64_t db_wal_bytes(const char *path) {
 uint64_t bytes=file_size(path);char name[4096];struct stat s;
 snprintf(name,sizeof name,"%s-wal",path);if(stat(name,&s)==0)bytes+=(uint64_t)s.st_size;
 snprintf(name,sizeof name,"%s.wal",path);if(stat(name,&s)==0)bytes+=(uint64_t)s.st_size;
 return bytes;
}
static void mixed_workload(const char *path,int64_t initial,int64_t batch,size_t steps,int column,int updates) {
 Db db={0};double start=now();open_db(&db,path,0);double opened=now()-start;
 Rows actual;query(&db,"SELECT COUNT(*) FROM events",&actual);require(actual.rows==1&&actual.cells[0][0].integer==initial,"mixed fixture size");
 char sql[1024]="INSERT INTO events VALUES";for(int i=0;i<50;i++)strcat(sql,i?",(?,?,?,?,?)":"(?,?,?,?,?)");
 Stmt insert={0},update={0},point={0},group={0},distinct={0},trend={0},top={0};
 prepare(&db,sql,&insert);prepare(&db,"UPDATE events SET metric=? WHERE id=?",&update);
 prepare(&db,"SELECT country,metric,website,month FROM events WHERE id=?",&point);
 prepare(&db,"SELECT country,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE website=? GROUP BY country ORDER BY country NULLS FIRST",&group);
 prepare(&db,"SELECT COUNT(*),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE website=?",&distinct);
 prepare(&db,"SELECT month,COUNT(*) AS visits FROM events WHERE website=? GROUP BY month ORDER BY month LIMIT 12",&trend);
 prepare(&db,"SELECT id,metric FROM events WHERE website=? ORDER BY metric DESC NULLS LAST,id ASC LIMIT 10",&top);
 double *commits=calloc(steps,sizeof(double)),*writes=calloc(steps,sizeof(double)),*maint=calloc(steps,sizeof(double)),*points=calloc(steps,sizeof(double)),*groups=calloc(steps,sizeof(double)),*distincts=calloc(steps,sizeof(double)),*trends=calloc(steps,sizeof(double)),*tops=calloc(steps,sizeof(double));
 require(commits&&writes&&maint&&points&&groups&&distincts&&trends&&tops,"mixed samples allocation");
 int64_t total=initial;Cell site=integer(2),key=integer(2);double oracle_seconds=0;uint64_t peak_files=db_wal_bytes(path);mixed_updates=updates;
 double cycle_start=now();
 for(size_t step=0;step<steps;step++){
  start=now();query(&db,"BEGIN",NULL);
  for(int64_t id=total;id<total+batch;id+=50){Cell values[250];for(int r=0;r<50;r++)event(id+r,values+r*5);execute(&db,&insert,values,250,NULL);}
  if(updates){mixed_metric=(int64_t)((step*11+17)%97);Cell parameters[2]={integer(mixed_metric),key};execute(&db,&update,parameters,2,NULL);}
  double commit_start=now();query(&db,"COMMIT",NULL);commits[step]=now()-commit_start;writes[step]=now()-start;total+=batch;
  uint64_t disk=db_wal_bytes(path);if(disk>peak_files)peak_files=disk;
#if defined(DB_OPENDB)
  if(column && (step+1)%3==0){start=now();odb_ok(odb_refresh_column_snapshot(db.db,"events"));maint[step]=now()-start;}
#else
  (void)column;
#endif
  start=now();Rows eg,ed,et,ek;expected_mixed(total,&eg,&ed,&et,&ek);Cell data[5];event(2,data);if(updates)data[3]=integer(mixed_metric);Rows ep={.rows=1,.columns=4};ep.cells[0][0]=data[2];ep.cells[0][1]=data[3];ep.cells[0][2]=data[1];ep.cells[0][3]=data[4];oracle_seconds+=now()-start;
  start=now();execute(&db,&point,&key,1,&actual);equal_rows(&actual,&ep);points[step]=now()-start;
  start=now();execute(&db,&group,&site,1,&actual);equal_rows(&actual,&eg);groups[step]=now()-start;
  start=now();execute(&db,&distinct,&site,1,&actual);equal_rows(&actual,&ed);distincts[step]=now()-start;
  start=now();execute(&db,&trend,&site,1,&actual);equal_rows(&actual,&et);trends[step]=now()-start;
  start=now();execute(&db,&top,&site,1,&actual);equal_rows(&actual,&ek);tops[step]=now()-start;
  disk=db_wal_bytes(path);if(disk>peak_files)peak_files=disk;
 }
 double cycle=now()-cycle_start;destroy(&insert);destroy(&update);destroy(&point);destroy(&group);destroy(&distinct);destroy(&trend);destroy(&top);
 start=now();checkpoint(&db);double cp=now()-start;start=now();close_db(&db);double closed=now()-start;
 printf("{\"engine\":\"%s\",\"version\":\"%s\",\"initial_rows\":%lld,\"final_rows\":%lld,\"steps\":%zu,\"batch_rows\":%lld,\"updates\":%s,\"column_maintenance\":%s,\"open_seconds\":%.9g,\"cycle_seconds_including_oracle\":%.9g,\"oracle_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,\"peak_db_wal_bytes\":%llu,\"file_bytes\":%llu,\"peak_rss_bytes\":%llu,",ENGINE,version(),(long long)initial,(long long)total,steps,(long long)batch,updates?"true":"false",column?"true":"false",opened,cycle,oracle_seconds,cp,closed,(unsigned long long)peak_files,(unsigned long long)file_size(path),(unsigned long long)rss());
 samples("write_seconds",writes,steps);printf(",");samples("commit_seconds",commits,steps);printf(",");samples("maintenance_seconds",maint,steps);printf(",");samples("point_seconds",points,steps);printf(",");samples("group_seconds",groups,steps);printf(",");samples("distinct_seconds",distincts,steps);printf(",");samples("trend_seconds",trends,steps);printf(",");samples("topk_seconds",tops,steps);printf("}\n");
 free(commits);free(writes);free(maint);free(points);free(groups);free(distincts);free(trends);free(tops);
}
int main(int argc,char **argv){
 if(argc==7 && (strcmp(argv[1],"mixed-heap")==0||strcmp(argv[1],"mixed-column")==0)){
  int64_t rows=strtoll(argv[3],NULL,10),batch=strtoll(argv[4],NULL,10);size_t steps=strtoull(argv[5],NULL,10);int updates=atoi(argv[6]);require(rows>=1000&&batch>0&&batch%50==0&&steps>=3,"mixed dimensions");mixed_workload(argv[2],rows,batch,steps,strcmp(argv[1],"mixed-column")==0,updates);return 0;
 }
 return native_comparison_main(argc,argv);
}
