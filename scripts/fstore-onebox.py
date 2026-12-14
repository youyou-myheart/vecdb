#!/usr/bin/env python3
"""Run vecdb's real backend tests on 5 FServers, 3 FMetas and 1 FMaster.
Usage: fstore-onebox.py FSTORE_SOURCE FSTORE_BUILD TEST_BINARY ARTIFACT_DIR
Build TEST_BINARY with: go test -tags=fstore -c ./internal/vector
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import signal
from pathlib import Path
import subprocess
import sys
import time
import urllib.request

SOURCE, BUILD_ARG, TEST_BINARY, ROOT = sys.argv[1:]
SOURCE=Path(SOURCE).resolve();TEST_BINARY=str(Path(TEST_BINARY).resolve());ROOT=Path(ROOT).resolve()
sys.path.insert(0,str(SOURCE/'tests/integration'))
sys.argv=[sys.argv[0],BUILD_ARG]
from fmaster import BUILD, Process, endpoint

def verify(root):
    addresses = [endpoint() for _ in range(9)]
    servers, metas = [], []
    lines = ['cluster_id: "vecdb-test"', 'scheduling { replicas: 3 }']
    for i in range(5):
        disk = root / f'disk-{i}'; disk.mkdir()
        servers.append(Process([BUILD / 'chunk_server', disk, addresses[i], f'--server-id=s{i}'], addresses[i], root / f'server-{i}.log'))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(3):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6+i]}" }}')
        metas.append(Process([BUILD / 'fmeta', f'--data-dir={root / f"meta-{i}"}', f'--listen={addresses[6+i]}', f'--node-id=m{i}', '--cluster-id=vecdb-test', '--config-timeout-ms=10000'], addresses[6+i], root / f'meta-{i}.log'))
    lines += ['metadata { routing_version: 2 capacity: 1048576', *(f'voter_endpoints: "{a}"' for a in addresses[:5]), '}']
    topology=root/'topology.pbtxt';topology.write_text('\n'.join(lines))
    fha=root/'master.pbtxt';fha.write_text('\n'.join(['node_id: "master"','bucket_count: 1','capacity: 1048576','rpc_timeout_ms: 100','heartbeat_interval_ms: 100','election_timeout_ms: 1000',*(f'meta_endpoints: "{a}"' for a in addresses[:5]),'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }']))
    master=Process([BUILD/'fmaster',f'--data-dir={root/"master"}',f'--listen={addresses[5]}',f'--config={topology}',f'--fha-config={fha}','--heartbeat-interval-ms=100','--heartbeat-timeout-ms=3000','--probe-timeout-ms=200','--recovery-interval-ms=60000'],addresses[5],root/'master.log')
    def call(tool,address,*args):
        r=subprocess.run([BUILD/tool,address,*map(str,args)],capture_output=True,timeout=15)
        assert r.returncode==0,(tool,args,r.stdout,r.stderr)
        return json.loads(r.stdout)
    def state():return call('fmaster_cli',addresses[5],'list')
    def eventually(fn,reason,timeout=30):
        until=time.monotonic()+timeout
        while time.monotonic()<until:
            value=fn()
            if value:return value
            time.sleep(.1)
        raise AssertionError((reason,state()))
    def leaders():
        v=state();found={}
        for m in v['fmetas']:
            if m['ready'] and m['online']:
                for s in m['shards']:
                    if s['leader'] and not s['error']:found[s['shard_id']]=int(m['node_id'][1:])
        return found
    try:
        for p in servers+metas+[master]:p.start()
        call('fha_cli',addresses[5],'bootstrap',0);call('fha_cli',addresses[5],'campaign',0)
        eventually(lambda: all(s['online'] for s in state()['servers']),'FServers online')
        call('fmaster_cli',addresses[5],'space-create','vecdata',3,65536,'--placement=single-dc','--initial-pgs=17')
        pool=call('fmaster_cli',addresses[5],'pool-create','vecdb','vecdata','--shards=2')['pool']
        expected=set(pool['shard_ids']);eventually(lambda:set(leaders())==expected,'FMeta leaders')
        env=dict(os.environ,FSTORE_TEST_MASTER=addresses[5],VECDB_FSTORE_ARTIFACTS=str(root))
        def run(label, pattern, stage=''):
            with (root/(label+'.log')).open('w') as log:
                result=subprocess.run([TEST_BINARY,'-test.run='+pattern,'-test.v','-test.timeout=240s'],env=dict(env,VECDB_FSTORE_STAGE=stage),stdout=log,stderr=subprocess.STDOUT,timeout=250)
            if result.returncode:raise AssertionError((label,(root/(label+'.log')).read_text()))
            print('PASS',label,flush=True)
        fha_enabled = os.environ.get('VECDB_TEST_FHA') == '1'
        if fha_enabled:
            env['FSTORE_TEST_FHA_VOTERS'] = ','.join(addresses[:5])
            run('fha-journal', '^TestFStoreFHAJournal$')
            if 'PASS: TestFStoreFHAJournal' not in (root/'fha-journal.log').read_text():
                raise AssertionError('FHA test missing, build with -tags="fstore fha"')
        run('adapter', '^TestFStore(Transactions|Objects|MultiTenantRecovery|Fencing|ClusterCapabilities|OrdinaryMutationsConcurrentWAL|OrdinaryGroupCapacity|BlobJournal|JournalRecoveryEdges|LegacyJournalRejected|LegacyMigration)$')
        run('write-before-crash','^TestFStoreProcessRestart$','write')
        info=json.loads((root/'scenario.json').read_text())
        first=leaders()[info['shard']];metas[first].stop(kill=True)
        # Catalog, collection data and object indices can route to different
        # Shards. The killed FMeta may lead all of them: one replacement leader
        # is insufficient evidence that the subsequent full Load can start.
        def replacements_ready():
            observed=leaders()
            if set(observed)!=expected or first in observed.values():return False
            (root/'replacement-leaders.json').write_text(json.dumps(observed,indent=2)+'\n')
            return True
        eventually(replacements_ready,'replacement leaders for every Pool Shard')
        servers[0].stop(kill=True)
        run('recover-after-crash','^TestFStoreProcessRestart$','recover')
        servers[0].start();metas[first].start()
        eventually(lambda: all(s['online'] for s in state()['servers']),'FServer rejoin')
        run('recover-after-rejoin','^TestFStoreProcessRestart$','recover')
        if server_binary:=os.environ.get('VECDB_FSTORE_SERVER_BINARY'):
            address=endpoint()
            app_env=dict(env,STORAGE_BACKEND='fstore',FSTORE_MASTER=addresses[5],FSTORE_POOL='vecdb',FSTORE_BUCKET='vecdb-api-tests',NAMESPACE='api-test',DIMENSION='2',PARTITIONS='1',LISTEN_ADDR=address,API_TOKEN='vecdb-fstore-test-secret',DATA_BACKEND='txn')
            if fha_enabled:
                # The journal test already provisioned this Pool.
                app_env['FSTORE_FHA_VOTERS'] = env['FSTORE_TEST_FHA_VOTERS']
            def request(path,data=None,method=None,target=address):
                body=None if data is None else json.dumps(data).encode()
                req=urllib.request.Request('http://'+target+path,data=body,method=method,headers={'Authorization':'Bearer vecdb-fstore-test-secret','Content-Type':'application/json'})
                with urllib.request.urlopen(req,timeout=15) as response:return json.load(response)
            def wait_server(process, target):
                deadline = time.monotonic() + 30
                while True:
                    try:
                        request('/healthz', target=target)
                        return
                    except Exception:
                        if process.poll() is not None or time.monotonic() > deadline:
                            raise
                        time.sleep(.1)

            def fha_failover(primary):
                standby = endpoint()
                with (root/'vecdb-fha-standby.log').open('w') as log:
                    peer = subprocess.Popen([server_binary], env=dict(app_env, LISTEN_ADDR=standby),
                                            stdout=log, stderr=subprocess.STDOUT)
                    try:
                        wait_server(peer, standby)
                        assert request('/v1/records/a', target=standby)['vector'] == [1, 2]
                        primary.send_signal(signal.SIGSTOP)
                        try:
                            # No step-down. The standby must win a new term,
                            # close the old chain and recover it before ACK.
                            result = request('/v1/records/b', {'request_id':'during-stop', 'vector':[3,4]}, 'PUT', standby)
                            assert result['durable'], result
                        finally:
                            primary.send_signal(signal.SIGCONT)
                        assert request('/v1/records/b')['vector'] == [3, 4]
                        assert request('/v1/records/c', {'request_id':'after-resume', 'vector':[5,6]}, 'PUT')['durable']
                        assert request('/v1/records/c', target=standby)['vector'] == [5, 6]
                        print('PASS FHA two-process SIGSTOP, failover, SIGCONT and forwarded writes', flush=True)
                    finally:
                        peer.kill()
                        peer.wait(timeout=10)

            for iteration in range(2):
                with (root/f'vecdb-server-{iteration}.log').open('w') as log:
                    process=subprocess.Popen([server_binary],env=app_env,stdout=log,stderr=subprocess.STDOUT)
                    try:
                        wait_server(process, address)
                        if iteration==0:
                            assert request('/v1/records/a',{'request_id':'api-write','vector':[1,2]},'PUT')['durable']
                            request('/v1/checkpoint',{},'POST')
                            if fha_enabled:
                                fha_failover(process)
                                fault = os.getenv('VECDB_FHA_FAILBACK_FAULT', '')
                                if fault:
                                    if fault not in ('step', 'kill'):
                                        raise ValueError('expected step or kill')
                                    # Interrupt FMeta while vecdb is fencing the previous
                                    # owner. Every GET below is one HTTP attempt.
                                    current = leaders()
                                    time.sleep(1.7)
                                    stopped = None
                                    try:
                                        if fault == 'step':
                                            for shard in sorted(expected):
                                                call('fha_cli', metas[current[shard]].address, 'step-down', shard)
                                        else:
                                            stopped = metas[current[min(expected)]]
                                            stopped.stop(kill=True)
                                        start = time.monotonic()
                                        with ThreadPoolExecutor(max_workers=8) as pool:
                                            reads = list(pool.map(request, ['/v1/records/a'] * 8))
                                        assert all(r['vector'] == [1, 2] for r in reads), reads
                                        print('PASS concurrent failback GETs', fault, len(reads),
                                              round(time.monotonic() - start, 3), 's', flush=True)
                                    finally:
                                        if stopped:
                                            stopped.start()
                                    eventually(lambda: set(leaders()) == expected, 'FMeta recovery')
                        elif fha_enabled:
                            assert request('/v1/records/b')['vector'] == [3, 4]
                            assert request('/v1/records/c')['vector'] == [5, 6]
                        rec=request('/v1/records/a');assert rec['vector']==[1,2],rec
                        result=request('/v1/search',{'vector':[1,2],'k':1,'exact':True},'POST')
                        assert result['hits'] and result['hits'][0]['id']=='a',result
                    finally:
                        process.kill();process.wait(timeout=10)
            print('PASS vector-server HTTP API and process crash/restart on FStore only',flush=True)
        print('PASS vecdb on FStore: CAS, route isolation, scans, fencing, immutable Blobs, checkpoint/WAL recovery, FMeta failover, FServer outage, restartable collection GC',flush=True)
    finally:
        for p in reversed(servers+metas+[master]):p.stop()

if __name__=='__main__':
    ROOT.mkdir(parents=True,exist_ok=False)
    verify(ROOT)
