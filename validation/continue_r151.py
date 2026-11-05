"""Sequential recovery repair and real acceptance in the dedicated container.
Never kill fault-test cleanup with a parent timeout. Failed prerequisites stop
dependent mutations and retain the original unknown business request.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r151';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
    end=time.monotonic()+900
    while True:
        p=root/'evidence/quiesce-r151/result.json'
        if p.exists():
            d=json.loads(p.read_text());assert not d.get('error'),d.get('error')
            if d.get('passed'):break
        assert time.monotonic()<end,'dedicated instances were not safely stopped'
        time.sleep(5)
    for script in ('build_r151','upgrade_recovery_r151','auto_warning_recovery_r150',
                   'business_vacu_r151','native_delivery_fault_r143',
                   'admit_fault_target_r148','prepare_fault_replicas_r149'):
        x={'script':script,'at':time.time()};r['steps'].append(x);save();print('starting',script,flush=True)
        with (out/(script+'.log')).open('w') as f:
            p=subprocess.run(['python3','/source/validation/'+script+'.py'],stdout=f,stderr=subprocess.STDOUT)
        x['code']=p.returncode;x['seconds']=time.time()-x['at'];save()
        assert p.returncode==0,script
        print('passed',script,flush=True)
    r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
