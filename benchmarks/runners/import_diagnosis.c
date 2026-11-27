/* Matched OpenDB-version component diagnostic, not a three-engine ranking. */
#define main native_comparison_main
#include "native_compare_joint.c"
#undef main
static double cpu_now(void){struct timespec t;require(clock_gettime(CLOCK_PROCESS_CPUTIME_ID,&t)==0,"CPU clock");return t.tv_sec+t.tv_nsec*1e-9;}
int main(int argc,char **argv){
 require(argc==3,"import_diagnosis <new-file> <rows>");int64_t rows=strtoll(argv[2],NULL,10);require(rows>=1000&&rows%1000==0,"whole batches");
 Db db={0};open_db(&db,argv[1],1);query(&db,"CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,country TEXT,metric BIGINT,month INTEGER NOT NULL)",NULL);
 char sql[1024]="INSERT INTO events VALUES";for(int i=0;i<50;i++)strcat(sql,i?",(?,?,?,?,?)":"(?,?,?,?,?)");Stmt stmt={0};prepare(&db,sql,&stmt);
 size_t n=(size_t)(rows/1000);double *ins=calloc(n,sizeof(double)),*commits=calloc(n,sizeof(double)),*inscpu=calloc(n,sizeof(double)),*commitcpu=calloc(n,sizeof(double));require(ins&&commits&&inscpu&&commitcpu,"samples");double total_start=now();
 for(size_t i=0;i<n;i++){query(&db,"BEGIN",NULL);double w=now(),c=cpu_now();for(int64_t id=(int64_t)i*1000;id<(int64_t)(i+1)*1000;id+=50){Cell values[250];for(int r=0;r<50;r++)event(id+r,values+r*5);execute(&db,&stmt,values,250,NULL);}inscpu[i]=cpu_now()-c;ins[i]=now()-w;w=now();c=cpu_now();query(&db,"COMMIT",NULL);commitcpu[i]=cpu_now()-c;commits[i]=now()-w;}
 double total=now()-total_start;destroy(&stmt);double w=now();checkpoint(&db);double cp=now()-w;w=now();close_db(&db);double closed=now()-w;
 printf("{\"kind\":\"matched-version diagnostic, not formal three-engine performance claim\",\"rows\":%lld,\"total_seconds\":%.9g,\"checkpoint_seconds\":%.9g,\"close_seconds\":%.9g,",(long long)rows,total,cp,closed);samples("insert_wall_seconds",ins,n);printf(",");samples("commit_wall_seconds",commits,n);printf(",");samples("insert_cpu_seconds",inscpu,n);printf(",");samples("commit_cpu_seconds",commitcpu,n);printf("}\n");
 read_workload(argv[1],rows,1,10);free(ins);free(commits);free(inscpu);free(commitcpu);return 0;
}
