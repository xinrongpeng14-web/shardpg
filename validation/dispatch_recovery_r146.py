"""Install bounded delivery scheduling in the one disposable cluster.
Resolve the original UNKNOWN COMMIT 94209 from canonical persisted ABORT;
never replay the INSERTs or manufacture a vote, decision or cleanup row.
"""
import hashlib,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/business-vacu-r145/result.json').read_text())
assert prior.get('error') and 'VACU transaction 94209' in prior['error'] and not prior.get('committed')
observed=json.loads((root/'evidence/observe-business-r145-r146/result.json').read_text())
assert observed['observation_complete']
for n in ('3','51'):
    assert observed['nodes'][n]['groups']['102012']['canonical']==[[2,0]]
out=root/'evidence/dispatch-recovery-r146';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'original_transaction':94209}
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
def save():
    p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
    item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
    try:
        c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
            passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=20,
            options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r146-dispatch-recovery')
        c.autocommit=True
        with c.cursor() as q:
            q.execute(s,args) if args else q.execute(s)
            item['rows']=q.fetchall() if q.description else None
            return item['rows']
    except psycopg2.Error as e:
        item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
    finally:
        if c:c.close()
        item['seconds']=time.time()-item['at'];save()
try:
    source=pathlib.Path('/source/pg-partdist-src/sql/first_shard_coordinator.sql').read_text()
    table=re.search(r'CREATE TABLE IF NOT EXISTS partdist\.dtx_dispatch_retry \(.*?REVOKE ALL ON partdist\.dtx_dispatch_retry FROM PUBLIC;',source,re.S).group()
    function=re.search(r'CREATE OR REPLACE FUNCTION partdist\.dtx_dispatch\(\).*?END \$\$;',source,re.S).group()
    body='BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+table+'\n'+function+'\nCOMMIT;'
    r['installed_sql_sha256']=hashlib.sha256(body.encode()).hexdigest();save()
    for n in ports:
        deadline=time.monotonic()+300
        while True:
            try:sql(n,body);break
            except psycopg2.Error as e:
                if e.pgcode not in ('55P03','57014') or time.monotonic()>deadline:raise
                time.sleep(3)
        r.setdefault('installed',[]).append(n);save()
    deadline=time.monotonic()+900
    while True:
        r['transactions']={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0] for n in (1,2,3,51)}
        r['original_route']=sql(1,'SELECT * FROM partdist.dtx_route WHERE gxid=94209')
        save()
        if all(v==(0,0,0,'on') for v in r['transactions'].values()) and not r['original_route']:break
        assert time.monotonic()<deadline,'original transaction cleanup did not converge; preserve its registration'
        time.sleep(5)
    r['terminal']={n:sql(n,'SELECT * FROM partdist.dtx_peek(102012,94209)') for n in (3,51)}
    assert all(x==[(2,0)] for x in r['terminal'].values())
    r['retry_hints']={n:sql(n,'SELECT count(*),min(next_attempt),max(next_attempt) FROM partdist.dtx_dispatch_retry') for n in (3,51)}
    ids=list(prior['chosen'].values())
    r['aborted_rows']=sql(1,'SELECT id FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[])',(ids,))
    assert not r['aborted_rows']
    r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
    for n in (1,3,51):
        p=root/f'node{n}/server.log'
        with p.open('rb') as f:
            f.seek(max(0,p.stat().st_size-250000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
