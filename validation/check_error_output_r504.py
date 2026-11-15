"""Check the final parser against captured real psql error text and mutations.
No database call and no real admission retry are performed.
"""
import hashlib,importlib.util,json,os,pathlib,socket,time,traceback
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/verify-error-parser-r501/result.json').read_text());assert prior['passed']
key=json.loads((root/'evidence/resume-admit-node64-r479/result.json').read_text())['operation_key']
out=root/'evidence/check-error-output-r504';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time()}
try:
 path=pathlib.Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py');r['cli_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
 spec=importlib.util.spec_from_file_location('scalecli_r504',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
 raw=prior['stderr'];stdout=prior['stdout'];code=prior['returncode'];expected='node admission paused at passive control-prefix catch-up'
 r['valid_recognized']=m._confirmed_add_pause(raw,key,stdout,code)==expected
 r['reject_unprefixed_disconnect']=m._confirmed_add_pause(raw+'server closed the connection unexpectedly\n',key,stdout,code) is None
 r['reject_whitespace_stdout']=m._confirmed_add_pause(raw,key,'\n',code) is None
 r['reject_wrong_key']=m._confirmed_add_pause(raw,key+'x',stdout,code) is None
 for punctuation in (' ', ';', ',', '('):
  altered=raw.replace('target_commit=12',punctuation+'operation=add:other')
  r['reject_second_key_'+repr(punctuation)]=m._confirmed_add_pause(altered,key,stdout,code) is None
 assert all(v is True for k,v in r.items() if k.startswith(('valid_','reject_')))
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();(out/'result.json').write_text(json.dumps(r,indent=2,ensure_ascii=False))
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
