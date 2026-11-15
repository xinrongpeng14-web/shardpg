"""Isolated file-format smoke test; fake initdb, not a live database."""
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import time
import uuid

root=Path('/work/scale-e2e-v8')
run_name=os.environ.get('SHARDPG_GENESIS_TEST_RUN','new-genesis-components-r639')
build_name=os.environ.get('SHARDPG_GENESIS_TEST_BUILD','new-genesis-r641')
assert run_name.startswith('new-genesis-components-r') and '/' not in run_name
assert build_name.startswith('new-genesis-r') and '/' not in build_name
out=root/run_name
binary=root/build_name/'pg_raft_init_new_cluster'
assert os.geteuid()!=0 and Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert binary.is_file() and not out.exists()
out.mkdir();bin_dir=out/'bin';bin_dir.mkdir();target=out/'new-data'
for name,body in {'initdb':'#!/bin/sh\nexit 0\n',
                  'pg_controldata':'#!/bin/sh\necho "Database system identifier: 7777"\n'}.items():
 p=bin_dir/name;p.write_text(body);p.chmod(0o700)
result={'scope':__doc__,'started':time.time(),'passed':False,'steps':[]}
def run(label,args):
 p=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=180,check=False)
 (out/(label+'.log')).write_text(p.stdout)
 result['steps'].append({'label':label,'command':args,'code':p.returncode})
 return p
try:
 base=[str(binary),str(bin_dir),str(target),'--','47']
 for option in ('-X','--waldir','--wal','--no-sync','--no-s'):
  p=run('reject-'+option.replace('-','x'),base+[option,'/not-used'])
  assert p.returncode and not target.exists()
 p=run('create',base);assert p.returncode==0,p.stdout
 fields=dict(re.findall(r'(cluster|node|system|incarnation|request)=([^\s]+)',p.stdout))
 assert fields['node']=='47' and fields['system']=='7777'
 for key in ('cluster','incarnation','request'): assert uuid.UUID(fields[key]).int
 assert not (target/'postmaster.pid').exists()
 request=(target/'pg_raft_fresh_request').read_text()
 assert all(f'{k}={fields[k]}' in request for k in ('cluster','node','system','incarnation','request'))
 st=target.stat();assert f'dev={st.st_dev}' in request and f'ino={st.st_ino}' in request
 hard=(target/'pg_raft_hardstate').read_bytes()
 assert len(hard)==56 and struct.unpack('@IIqi4xqqqq',hard)==(0x52484654,3,0,0,0,0,0,0)
 seen=(target/'pg_raft_seen').read_bytes()
 assert len(seen)==32 and struct.unpack('@IIQqI4x',seen)[:4]==(0x5253454e,1,7777,0)
 assert (target/'pg_raft_durable_log.0').read_bytes()[:8]==b'SRLOG003'
 before={p.name:(p.stat().st_size,p.stat().st_ino) for p in target.iterdir()}
 p=run('existing',base);assert p.returncode!=0
 after={p.name:(p.stat().st_size,p.stat().st_ino) for p in target.iterdir()}
 assert before==after
 assert not list(out.glob('.shardpg-new-*'))
 result['passed']=True
finally:
 result['finished']=time.time();(out/'result.json').write_text(json.dumps(result,indent=2))
