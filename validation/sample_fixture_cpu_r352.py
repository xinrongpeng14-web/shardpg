"""Read-only CPU sampling of descendants of the five dedicated postmasters.
No SQL, signals, compiler or resource changes. This observation cannot prove
the cause of a failed transaction by itself.
"""
import json,pathlib,re,socket,time,os
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/fixture-cpu-r352';out.mkdir(exist_ok=False)
parents={int((root/f'node{n}/postmaster.pid').read_text().splitlines()[0]):n for n in (1,2,3,47,51)}
def snapshot():
 rows={}
 for p in pathlib.Path('/proc').iterdir():
  if not p.name.isdigit():continue
  try:
   raw=(p/'stat').read_text();parts=raw[raw.rfind(')')+2:].split()
   rows[int(p.name)]={'ppid':int(parts[1]),'ticks':int(parts[11])+int(parts[12]),'start':int(parts[19])}
  except (OSError,ValueError,IndexError):continue
 result={}
 for pid,row in rows.items():
  parent=pid;seen=set()
  while parent not in parents and parent in rows and parent not in seen:
   seen.add(parent);parent=rows[parent]['ppid']
  if parent not in parents:continue
  try:
   title=(pathlib.Path('/proc')/str(pid)/'cmdline').read_bytes().replace(b'\x00',b' ').decode(errors='replace').strip()
   if not title.startswith(('postgres:', '/work/pg-install/bin/postgres')):title='[non-postgres title omitted]'
   title=re.sub(r'(?i)password\s*=\s*\S+','password=[redacted]',title)
  except OSError:title='[exited]'
  result[pid]={**row,'node':parents[parent],'title':title}
 return result
a=snapshot();start=time.monotonic();time.sleep(8);b=snapshot();elapsed=time.monotonic()-start
hz=os.sysconf('SC_CLK_TCK');delta=[]
for pid,row in b.items():
 if pid in a and a[pid]['start']==row['start']:
  delta.append({'pid':pid,'node':row['node'],'title':row['title'],'cpu_seconds':(row['ticks']-a[pid]['ticks'])/hz})
delta.sort(key=lambda x:x['cpu_seconds'],reverse=True)
r={'scope':__doc__,'elapsed':elapsed,'top':delta[:30],'total_cpu_seconds':sum(x['cpu_seconds'] for x in delta),'complete':True}
for name in ('cpu.pressure','cpu.stat','memory.events'):
 p=pathlib.Path('/sys/fs/cgroup')/name
 if p.exists():r[name]=p.read_text()
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r,indent=2))
