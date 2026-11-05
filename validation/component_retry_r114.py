"""Retry corrected C extraction fixture; keep first build and harness failure logs."""
import pathlib,socket,subprocess,json,shutil,time
assert socket.gethostname()=='118ac2a4668c'
r=pathlib.Path('/work/scale-e2e-v8');assert json.loads((r/'evidence/quiesce-r114/result.json').read_text())['passed']
assert all(not (r/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
previous=json.loads((r/'evidence/build-r114/result.json').read_text());assert all(x['code']==0 for x in previous['steps'][:2])
out=r/'evidence/component-retry-r114';out.mkdir(exist_ok=False);result={'previous_fixture_failure':'ParWAL fixture PG_TRY shim syntax; follower fixture attempted a decreasing Raft term. Both product extension builds passed. These are harness failures, not runtime results.','steps':[]}
shutil.copyfile('/source/pg-raft-src/src/raft_consensus.c','/work/pg-raft-src-r114-recovery/src/raft_consensus.c')
try:
 for name in ('test_follower_batch_journal','test_durable_log_crc_compatibility','test_durable_log_read_window','test_parwal_batch_verification'):
  project='pg-partdist-src' if name=='test_parwal_batch_verification' else 'pg-raft-src'
  src=pathlib.Path('/source')/project/'test'/(name+'.py');dst=pathlib.Path('/work')/(project+'-r114-recovery')/'test'/src.name;shutil.copyfile(src,dst)
  t=time.monotonic()
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(['python3',str(dst)],stdout=f,stderr=subprocess.STDOUT,timeout=180)
  result['steps'].append({'name':name,'code':p.returncode,'seconds':time.monotonic()-t});assert p.returncode==0,name
  print(name,'PASS',flush=True)
 result['passed']=True
except BaseException as e:result['error']=repr(e);raise
finally:(out/'result.json').write_text(json.dumps(result,indent=2))
