"""Build a read-only diagnostic against the exact installed r60 layout, solely in the marked fixture."""
import json,pathlib,subprocess,socket,re
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
src=pathlib.Path('/work/pg-raft-src-r60-learner-admission-r2/src/raft_consensus.c').read_text()
structs=src[src.index('typedef struct RaftConsensusShmem'):src.index('static RaftGroupTable *RaftGroups')]
prefix='''#include "postgres.h"
#include "port/pg_crc32c.h"
#include "fmgr.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/guc.h"
#include "utils/timestamp.h"
#include "raft_membership.h"
#include "raft_data_prefix.h"
PG_MODULE_MAGIC;
'''
for name in ['RAFT_MAX_PEERS','RAFT_OP_LEN','RAFT_PAYLOAD_MAX','RAFT_LOG_CAPACITY','RAFT_HARDSTATE_RAW_MAX']:
 prefix+=re.search(r'^#define\s+'+name+r'\s+[^\n]+',src,re.M).group(0)+'\n'
c=prefix+structs+r'''
PG_FUNCTION_INFO_V1(r60_runtime_diagnostic);
Datum r60_runtime_diagnostic(PG_FUNCTION_ARGS) {
 bool found;int max=atoi(GetConfigOption("pg_raft.max_groups",false,false));StringInfoData s;int i;
 Size size=offsetof(RaftGroupTable,groups)+sizeof(RaftGroupState)*max;
 RaftGroupTable *table=ShmemInitStruct("pg_raft_groups",size,&found);
 if(!found)elog(ERROR,"fixture expected an existing shared Raft table");
 initStringInfo(&s);appendStringInfo(&s,"{\"now\":%lld,\"groups\":[",(long long)GetCurrentTimestamp());
 for(i=0;i<table->max_groups;i++){
  RaftGroupState *g=&table->groups[i];int state;bool no_shard,healthy,restored,admitted,member,closing;int64 gid,deadline;uint64 epoch,replayed;uint32 pins;
  SpinLockAcquire(&table->mutex);if(!g->in_use){SpinLockRelease(&table->mutex);continue;}
  gid=g->group_id;closing=g->closing;pins=g->lifetime_pins;SpinLockRelease(&table->mutex);
  SpinLockAcquire(&g->cons.mutex);state=g->cons.state;deadline=g->cons.election_deadline;healthy=!g->hs_failed&&!g->physical_conflict_pending;SpinLockRelease(&g->cons.mutex);
  SpinLockAcquire(&g->log.mutex);restored=g->log_restored;admitted=g->data_admitted;member=g->membership_replayed;epoch=g->log.mutation_epoch;replayed=g->membership_replayed_epoch;SpinLockRelease(&g->log.mutex);
  no_shard=g->no_local_shard;
  appendStringInfo(&s,"%s{\"gid\":%lld,\"state\":%d,\"deadline\":%lld,\"healthy\":%d,\"restored\":%d,\"admitted\":%d,\"member\":%d,\"epoch\":%llu,\"replayed\":%llu,\"no_shard\":%d,\"closing\":%d,\"pins\":%u}",i?",":"",(long long)gid,state,(long long)deadline,healthy,restored,admitted,member,(unsigned long long)epoch,(unsigned long long)replayed,no_shard,closing,pins);
 }
 appendStringInfoString(&s,"]}");PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(s.data)));
}
'''
out=root/'evidence/upgrade-learner-admission-r60';p=root/'r60-runtime-diagnostic.c';p.write_text(c)
bin=root/'r60-runtime-diagnostic.so'
b=subprocess.run(['cc','-shared','-fPIC','-I'+subprocess.check_output(['/work/pg-install/bin/pg_config','--includedir-server'],text=True).strip(),'-I/work/pg-raft-src-r60-learner-admission-r2/include',str(p),'-o',str(bin)],capture_output=True,text=True);(out/'runtime-diagnostic-build-r3.log').write_text(b.stdout+b.stderr);assert b.returncode==0,b.stderr
r={}
for n,port in [(2,18733),(3,18734)]:
 conn=psycopg2.connect(host='127.0.0.1',port=port,dbname='postgres',user='postgres',passfile=str(root/'pgpass'),options='-c statement_timeout=15000 -c lock_timeout=1000');conn.autocommit=True
 try:
  with conn.cursor() as q:
   q.execute("SELECT name,size FROM pg_shmem_allocations WHERE name='pg_raft_groups'");assert len(q.fetchall())==1
   q.execute("SET citus.enable_ddl_propagation=off")
   q.execute("CREATE OR REPLACE FUNCTION partdist.r60_runtime_diagnostic() RETURNS jsonb AS %s, 'r60_runtime_diagnostic' LANGUAGE C",(str(bin),))
   q.execute("SELECT partdist.r60_runtime_diagnostic()");r[n]=q.fetchone()[0]
 finally:conn.close()
(out/'runtime-diagnostic.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
