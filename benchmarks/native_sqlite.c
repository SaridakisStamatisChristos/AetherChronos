#include <sqlite3.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
static sqlite3 *db;
static void check(int rc,int expected){if(rc!=expected){fprintf(stderr,"%s (%d)\n",sqlite3_errmsg(db),rc);exit(1);}}
static void exec(const char *s){check(sqlite3_exec(db,s,0,0,0),SQLITE_OK);}
static double now(void){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec/1e9;}
int main(int argc,char **argv){if(argc!=3)return 2;uint64_t n=strtoull(argv[2],0,10);if(!n)return 2;check(sqlite3_open(argv[1],&db),SQLITE_OK);exec("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; CREATE TABLE kv(k INTEGER PRIMARY KEY,v BLOB NOT NULL)");sqlite3_stmt *s;check(sqlite3_prepare_v2(db,"INSERT INTO kv VALUES (?,?)",-1,&s,0),SQLITE_OK);double t=now();for(uint64_t k=0;k<n;k++){if(k%1000==0)exec("BEGIN");unsigned char v[8];for(int j=0;j<8;j++)v[j]=(unsigned char)(k>>(8*j));check(sqlite3_bind_int64(s,1,k),SQLITE_OK);check(sqlite3_bind_blob(s,2,v,8,SQLITE_TRANSIENT),SQLITE_OK);check(sqlite3_step(s),SQLITE_DONE);check(sqlite3_reset(s),SQLITE_OK);if(k%1000==999||k+1==n)exec("COMMIT");}printf("insert_seconds=%.9f\n",now()-t);sqlite3_finalize(s);check(sqlite3_prepare_v2(db,"SELECT v FROM kv WHERE k=?",-1,&s,0),SQLITE_OK);uint64_t seed=42;t=now();for(int i=0;i<100000;i++){seed=seed*UINT64_C(6364136223846793005)+1;uint64_t k=seed%n;check(sqlite3_bind_int64(s,1,k),SQLITE_OK);check(sqlite3_step(s),SQLITE_ROW);const unsigned char *v=sqlite3_column_blob(s,0);if(sqlite3_column_bytes(s,0)!=8)return 3;for(int j=0;j<8;j++)if(v[j]!=(unsigned char)(k>>(8*j)))return 3;check(sqlite3_reset(s),SQLITE_OK);}printf("lookup_seconds=%.9f\n",now()-t);sqlite3_finalize(s);check(sqlite3_close(db),SQLITE_OK);return 0;}
