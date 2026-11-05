"""Raise only the dedicated disposable fixture's CPU quota from 2 to 4 cores.
No database timeout, durability/membership setting, memory, network, volume,
other container or host configuration is changed. Preserve original evidence.
"""
import json,pathlib,subprocess,time,os
container='shardpg-complete-repair-20261102'
expected='118ac2a4668cd0de4d7af986b975f0c921d241b8c3239b2f135fd1cffbc2ad59'
out=pathlib.Path('validation/evidence_r221_resources');out.mkdir(exist_ok=False)
r={'scope':__doc__,'at':time.time(),'host_available_cpu_count':len(os.sched_getaffinity(0))}
(out/'precondition.json').write_text(json.dumps(r,indent=2))
assert r['host_available_cpu_count']>=4
fields='{{json .Id}} {{json .HostConfig.NanoCpus}} {{json .HostConfig.CpuQuota}} {{json .HostConfig.CpuPeriod}} {{json .HostConfig.Memory}} {{json .HostConfig.NetworkMode}}'
def inspect():
 raw=subprocess.check_output(['docker','inspect','--format',fields,container],text=True).strip()
 parts=raw.split();return {'id':json.loads(parts[0]),'nano_cpus':int(parts[1]),'quota':int(parts[2]),'period':int(parts[3]),'memory':int(parts[4]),'network':json.loads(parts[5])}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
r['before']=inspect();save();assert r['before']['id']==expected and r['before']['network']=='none' and r['before']['nano_cpus']==2000000000
marker=subprocess.check_output(['docker','exec',container,'cat','/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE'],text=True)
assert marker=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
command=['docker','update','--cpus','4',container];r['command']=command;save()
p=subprocess.run(command,capture_output=True,text=True);r['code']=p.returncode;r['stdout']=p.stdout;r['stderr']=p.stderr;save();assert p.returncode==0
r['after']=inspect();assert r['after']['nano_cpus']==4000000000
for k in ('id','memory','network'):assert r['before'][k]==r['after'][k]
r['passed']=True;save();print(json.dumps(r))
