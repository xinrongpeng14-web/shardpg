"""Build matched PG patches only inside the designated disposable container.

The host source is read through git archive at the documented base commit;
its existing uncommitted files, the SDK and every running environment stay
unchanged. A failed tree/log remains available under its original run name.
"""
import argparse
import json
from pathlib import Path
import re
import subprocess

CONTAINER = 'shardpg-complete-repair-20261102'
EXPECTED_ID = '118ac2a4668cd0de4d7af986b975f0c921d241b8c3239b2f135fd1cffbc2ad59'
BASE = '/work/scale-e2e-v8/normal-current-afa936b'
SOURCE = '/home/zhanhao/pg-citus-cluster/postgres-src'
COMMIT = 'e9067809ee722ed18152baed2191eaf92d770b29'
parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
args = parser.parse_args()
assert re.fullmatch(r'driver-kernel-r[0-9]+', args.run)
state = json.loads(subprocess.check_output(['docker', 'inspect', CONTAINER], text=True))[0]
assert state['Id'] == EXPECTED_ID and state['State']['Running']
assert state['HostConfig']['NetworkMode'] == 'none' and state['HostConfig']['NanoCpus'] == 2000000000
root = BASE + '/' + args.run
setup = r'''
from pathlib import Path
import socket,sys
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
for p in Path('/proc').glob('[0-9]*/comm'):
 try: assert p.read_text().strip() != 'postgres'
 except FileNotFoundError: pass
root = Path(sys.argv[1])
assert not root.exists()
(root/'source').mkdir(parents=True)
'''
subprocess.run(['docker', 'exec', CONTAINER, 'python3', '-c', setup, root], check=True)
archive = subprocess.Popen(['git', '-c', 'safe.directory=' + SOURCE, '-C', SOURCE,
                            'archive', '--format=tar', COMMIT], stdout=subprocess.PIPE)
try:
    extracted = subprocess.run(['docker', 'exec', '-i', CONTAINER, 'tar', '-xf', '-', '-C', root + '/source'], stdin=archive.stdout)
finally:
    archive.stdout.close()
assert archive.wait() == 0 and extracted.returncode == 0
script = r'''
from pathlib import Path
import hashlib,json,subprocess,sys,time
root=Path(sys.argv[1]);source=root/'source';status=root/'status.json'
patches=['0001-add-wal-insert-hook.patch','0001v2-wal-insert-hook-smgr.patch','0002-flushbuffer-lsn-exempt-hook.patch','0004-pre-record-commit-hook.patch','0005-shard-xid-stamping.patch','0006-shard-visibility-hooks.patch','0007-shard-xact-record-xids.patch','0008-shard-vacuum-read-hook.patch','0009-shard-twophase-rmgr.patch','0010-promote-advance-wal-insert-position.patch','0016-shard-key-grammar.patch','0017-psql-dt-shards.patch','0018-shard-worker-precreate-hook.patch','0019-shardpg-driver-prepare-hooks.patch','0020-scram-channel-binding-probe.patch','0021-native-prepared-image-scope.patch','0022-native-prepared-transaction-scope.patch','0023-native-prepared-finish-scope.patch','0024-native-prepared-required-verifier.patch','0025-explicit-rollback-drain.patch']
manifest={'source_commit':'e9067809ee722ed18152baed2191eaf92d770b29','patches':{},'commands':[],'started':time.time(),'prefix':str(root/'install')}
def run(command,stage,data=None):
 status.write_text(json.dumps({'stage':stage,'running':True,'time':time.time()}))
 log.write('\nSTAGE '+stage+'\n');log.flush()
 r=subprocess.run(command,cwd=source,input=data,stdout=log,stderr=subprocess.STDOUT,timeout=1200)
 manifest['commands'].append({'stage':stage,'args':command,'code':r.returncode})
 (root/'manifest.json').write_text(json.dumps(manifest,indent=2))
 if r.returncode:
  status.write_text(json.dumps({'stage':stage,'running':False,'returncode':r.returncode}));raise RuntimeError(stage)
with (root/'build.log').open('x') as log:
 for name in patches:
  data=(Path('/source/pg-partdist-src/patches')/name).read_bytes();manifest['patches'][name]=hashlib.sha256(data).hexdigest()
  run(['patch','-p1','--batch','--forward','--fuzz=0'],name,data)
 run(['./configure','--prefix='+str(root/'install'),'--with-openssl','--with-icu','--with-readline','--enable-depend'],'configure')
 run(['nice','-n','10','make','-j2'],'full-make')
 run(['make','install'],'private-install')
status.write_text(json.dumps({'stage':'complete','running':False,'returncode':0,'time':time.time()}))
print(json.dumps({'completed':True,'prefix':str(root/'install'),'log':str(root/'build.log')}))
'''
subprocess.run(['docker', 'exec', CONTAINER, 'python3', '-c', script, root], check=True)
