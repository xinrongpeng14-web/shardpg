"""Build the matching Citus hooks without installing over any runtime.

The only install target is DESTDIR inside a new disposable build directory.
The host Citus source, original SDK and private five-node runtime stay intact.
"""
import argparse
import json
import re
import subprocess

CONTAINER = 'shardpg-complete-repair-20261102'
EXPECTED_ID = '118ac2a4668cd0de4d7af986b975f0c921d241b8c3239b2f135fd1cffbc2ad59'
SOURCE = '/home/zhanhao/pg-citus-cluster/citus-src'
COMMIT = 'ad266a2c0a3c9bdab1426ed33d1bc2d9a7d74f45'
BASE = '/work/scale-e2e-v8/normal-current-afa936b'
parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
parser.add_argument('--kernel-build', default='driver-kernel-r2')
args = parser.parse_args()
assert re.fullmatch(r'driver-citus-r[0-9]+', args.run)
assert re.fullmatch(r'driver-kernel-r[0-9]+', args.kernel_build)
state = json.loads(subprocess.check_output(['docker', 'inspect', CONTAINER], text=True))[0]
assert state['Id'] == EXPECTED_ID and state['State']['Running']
assert state['HostConfig']['NetworkMode'] == 'none' and state['HostConfig']['NanoCpus'] == 2000000000
root = BASE+'/'+args.run
setup = r'''
from pathlib import Path
import json,socket,sys
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((Path(sys.argv[1]).parent/sys.argv[2]/'status.json').read_text())['stage']=='complete'
for p in Path('/proc').glob('[0-9]*/comm'):
 try: assert p.read_text().strip() != 'postgres'
 except FileNotFoundError: pass
p=Path(sys.argv[1]); assert not p.exists(); (p/'source').mkdir(parents=True)
'''
subprocess.run(['docker', 'exec', CONTAINER, 'python3', '-c', setup, root, args.kernel_build], check=True)
archive = subprocess.Popen(['git', '-c', 'safe.directory='+SOURCE, '-C', SOURCE,
                            'archive', '--format=tar', COMMIT], stdout=subprocess.PIPE)
try:
    extracted = subprocess.run(['docker', 'exec', '-i', CONTAINER, 'tar', '-xf', '-', '-C', root+'/source'], stdin=archive.stdout)
finally:
    archive.stdout.close()
assert archive.wait() == 0 and extracted.returncode == 0
build = r'''
from pathlib import Path
import hashlib,json,subprocess,sys,time
root=Path(sys.argv[1]); source=root/'source'; kernel=root.parent/sys.argv[2]
patches=['citus-0002-remote-transaction-begin-hook.patch','citus-0003-multi-shard-read-blocks.patch','citus-0004-first-shard-coordinator.patch','citus-0005-worker-shard-create-hook.patch','citus-0006-scoped-driver-prepare.patch','citus-0007-driver-prepare-cleanup.patch']
manifest={'source_commit':'ad266a2c0a3c9bdab1426ed33d1bc2d9a7d74f45','patches':{},'commands':[],'pg_config':str(kernel/'install/bin/pg_config'),'destdir':str(root/'stage')}
def run(argv,phase,data=None):
 (root/'status.json').write_text(json.dumps({'stage':phase,'running':True,'time':time.time()}))
 log.write('\nSTAGE '+phase+'\n'); log.flush()
 r=subprocess.run(argv,cwd=source,input=data,stdout=log,stderr=subprocess.STDOUT,timeout=1200)
 manifest['commands'].append({'stage':phase,'command':argv,'returncode':r.returncode})
 (root/'manifest.json').write_text(json.dumps(manifest,indent=2))
 if r.returncode:
  (root/'status.json').write_text(json.dumps({'stage':phase,'running':False,'returncode':r.returncode})); raise RuntimeError(phase)
with (root/'build.log').open('x') as log:
 for name in patches:
  data=(Path('/source/pg-partdist-src/patches')/name).read_bytes(); manifest['patches'][name]=hashlib.sha256(data).hexdigest()
  run(['patch','-p1','--batch','--forward','--fuzz=0'],name,data)
 run(['./configure','PG_CONFIG='+str(kernel/'install/bin/pg_config')],'configure')
 run(['nice','-n','10','make','-j2'],'full-make')
 run(['make','DESTDIR='+str(root/'stage'),'install'],'staged-install')
library=root/'stage'/str(kernel/'install/lib/postgresql/citus.so').lstrip('/')
symbols=subprocess.check_output(['nm','-D',str(library)],text=True)
required=['remote_transaction_branch_hook','remote_transaction_delegate_hook','remote_transaction_local_prepare_hook','shardpg_worker_create_task_hook','shardpg_worker_create_task_hook_version','shardpg_driver_prepare_cleanup_version','ShardpgDriverPreparedCommitNotify']
assert all(any(line.split()[-1]==symbol and ' U ' not in line for line in symbols.splitlines()) for symbol in required)
manifest['citus_library']=str(library); manifest['sha256']=hashlib.sha256(library.read_bytes()).hexdigest(); manifest['required_defined_symbols']=required
(root/'manifest.json').write_text(json.dumps(manifest,indent=2))
(root/'status.json').write_text(json.dumps({'stage':'complete','running':False,'returncode':0,'time':time.time()}))
print(json.dumps({'built':True,'library':str(library),'sha256':manifest['sha256'],'installed_in_existing_runtime':False}))
'''
subprocess.run(['docker', 'exec', CONTAINER, 'python3', '-c', build, root, args.kernel_build], check=True)
