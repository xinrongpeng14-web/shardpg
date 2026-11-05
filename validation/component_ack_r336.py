"""Compile and execute the production sender scheduling component in the disposable container.
Network/clock are shims; no database durability acceptance is implied.
"""
import json,pathlib,socket,subprocess
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8');assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/ack-deadline-component-r336';out.mkdir(exist_ok=False)
r={'scope':__doc__,'prior_fixture_errors':[{'attempt':1,'tool_output':'AttributeError: NoneType has no attribute group; extraction regex stopped at function body semicolons'}, {'attempt':2,'tool_output':'step_down_if_higher stub asserted strict increase twice for equal higher-term replies from two peers; production helper is idempotent'}]}
p=subprocess.run(['python3','/source/pg-raft-src/test/test_batch_ack_deadline.py'],capture_output=True,text=True,timeout=60)
(out/'result.log').write_text(p.stdout+p.stderr);r['code']=p.returncode;r['passed']=p.returncode==0
(out/'result.json').write_text(json.dumps(r,indent=2));print(p.stdout+p.stderr,end='');assert p.returncode==0
