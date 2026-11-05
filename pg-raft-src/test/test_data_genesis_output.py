#!/usr/bin/env python3
"""Actual genesis constructor must replace dirty output, never inherit configuration."""
from pathlib import Path
import subprocess,tempfile,re
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
fn=re.search(r'static bool\s+data_group_replay_genesis\([^)]*\)\s*\{.*?\n\}',s,re.S).group(0)
code=r'''
#include "raft_membership.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
typedef uint64_t uint64;typedef uint32_t uint32;typedef int32_t int32;typedef int Oid;typedef uintptr_t Datum;
typedef struct {int64_t group_id;} RaftGroupCtx;
#define INT8OID 20
#define PG_UINT16_MAX UINT16_MAX
#define SPI_OK_SELECT 5
#define SPI_processed 1
#define DatumGetBool(x) ((bool)(x))
#define DatumGetInt32(x) ((int32)(x))
#define Int64GetDatum(x) ((Datum)(x))
static int pg_raft_verify_group_allocation;
static struct {void *vals[1];void *tupdesc;} table;
#define SPI_tuptable (&table)
static bool superuser(void){return true;}
static Datum DirectFunctionCall1(int fn,Datum d){(void)fn;return d>0;}
static bool raft_persist_spi_begin(bool*owned){*owned=true;return true;}
static void raft_persist_spi_end(bool owned){assert(owned);}
static int SPI_execute_with_args(const char*q,int n,Oid*t,Datum*v,void*z,bool ro,int limit){(void)q;(void)n;(void)t;(void)v;(void)z;(void)ro;(void)limit;return SPI_OK_SELECT;}
static Datum SPI_getbinval(void*a,void*b,int c,bool*n){(void)a;(void)b;(void)c;*n=false;return 3;}
static bool pg_raft_group_generation(int64_t gid,uint64*g){*g=(uint64)gid+1;return true;}
static bool pg_raft_cluster_identity(unsigned char*u){memset(u,0,16);u[0]=1;return true;}
'''+fn+r'''
int main(void){RaftGroupCtx c={42};RaftMembershipConfig got,want={0};
 want.identity.group_id=42;want.identity.group_generation=43;want.identity.cluster_uuid[0]=1;
 want.phase=RAFT_MEMBERSHIP_STABLE;want.old_count=1;want.old_voters[0]=3;
 for(int fill=0;fill<256;fill++){memset(&got,fill,sizeof got);assert(data_group_replay_genesis(&c,&got));assert(!memcmp(&got,&want,sizeof got));}
 c.group_id=0;memset(&got,0xa5,sizeof got);assert(!data_group_replay_genesis(&c,&got));memset(&want,0,sizeof want);assert(!memcmp(&got,&want,sizeof got));
 puts("PASS production genesis output constructor: 256 dirty-output patterns replaced by exact validated initial configuration; invalid group yields no residual authority.");return 0;}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_membership.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
