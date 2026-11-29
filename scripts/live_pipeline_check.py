#!/usr/bin/env python3
"""Owner-run bounded continuous capture; run after fault experiments restore."""
import argparse
import copy
import datetime as dt
import hashlib
import ipaddress
import json
import os
import re
import signal
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from observability.paired import get,kube,KUBE,save,website_ready,quiescent
from observability import signals
from scripts.cct10_pilot import manifests,health_inventory


def command(args,timeout=30):
    p=subprocess.run(args,text=True,capture_output=True,timeout=timeout)
    if p.returncode:raise RuntimeError(p.stderr[-1500:])
    return p.stdout


def collector_ready():
    for _ in range(90):
        d=get(['-n','cct-observability','get','deployment','cct-collector','-o','json'])
        s=d.get('status',{})
        if s.get('observedGeneration',0)>=d['metadata']['generation'] and all(s.get(k)==1 for k in ('replicas','updatedReplicas','readyReplicas','availableReplicas')):return
        time.sleep(1)
    raise RuntimeError('Collector did not recover')


def forward(directory):
    with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
    log=(directory/'collector-forward.log').open('w')
    proc=subprocess.Popen([a for a in KUBE if not a.startswith('--request-timeout=')]+[
        '--request-timeout=0','-n','cct-observability','port-forward','--address=127.0.0.1','svc/cct-collector',f'{port}:4318'],stdout=log,stderr=log)
    for _ in range(50):
        try:
            with socket.create_connection(('127.0.0.1',port),timeout=.2):return proc,log,f'http://127.0.0.1:{port}'
        except OSError:time.sleep(.2)
    proc.terminate();proc.wait();log.close();raise RuntimeError('Collector forwarding failed')


def replace(kind,name,path,before,after):
    patch=[{'op':'test','path':path,'value':before},{'op':'replace','path':path,'value':after}]
    kube(['-n','cct-observability','patch',kind,name,'--type=json','-p',json.dumps(patch)])


def run(a):
    from ingestion.kafka_io import initialize,snapshot
    from processing.live import percentile
    import pyarrow.parquet as pq
    if not re.fullmatch(r'cct-probe-[a-z0-9-]{1,45}',a.run_id):raise ValueError('Use a unique cct-probe DNS label')
    if Path(os.environ.get('KUBECONFIG','')).resolve()!=(ROOT/'.local/kubeconfig').resolve():
        raise ValueError('Load the prepared .local/env before reading live telemetry')
    parent=json.loads((a.after_campaign/'receipt.json').read_text())
    if not parent['passed'] or parent['restoration_errors']:raise ValueError('Fault campaign has not passed/restored')
    if get(['get','networkchaos','-A','-o','json'])['items']:raise ValueError('A fault is active')
    directory=ROOT/'outputs/live-pipeline'/a.run_id;directory.mkdir(parents=True,exist_ok=False)
    receipt={'run_id':a.run_id,'passed':False,'restoration_errors':[],'mode':'continuous OTLP/Kafka/Spark/Parquet capture'}
    receipt['source_revision']=command(['git','rev-parse','HEAD']).strip()
    receipt['source_sha256']={name:hashlib.sha256((ROOT/name).read_bytes()).hexdigest() for name in (
        'scripts/live_pipeline_check.py','processing/live.py','processing/live_features.py','processing/normalize.py','ingestion/contract.py','workload/live_probe.py')}
    original_cm=original_deploy=expected_data=expected_template=None
    broker_created=False;stream=None;processes=[];workload=False;logs=[];source_stopped=False
    name='cct-live-'+a.run_id.removeprefix('cct-probe-');volume=name+'-data'
    python=sys.executable;bootstrap='127.0.0.1:19093';output=directory/'stream'
    try:
        if command(['docker','ps','-a','--filter','name=^/'+name+'$','--format','{{.ID}}']).strip():raise ValueError('Broker name exists')
        with socket.socket() as s:s.bind(('127.0.0.1',19093))
        network=json.loads(command(['docker','network','inspect','kind']))[0]
        subnet=ipaddress.ip_network(next(v['Subnet'] for v in network['IPAM']['Config'] if ':' not in v['Subnet']))
        used={v['IPv4Address'].split('/')[0] for v in network.get('Containers',{}).values()}
        broker_ip=next(str(subnet.network_address+i) for i in range(250,200,-1) if str(subnet.network_address+i) not in used)
        env={'KAFKA_NODE_ID':'1','KAFKA_PROCESS_ROLES':'broker,controller',
            'KAFKA_LISTENERS':'INTERNAL://0.0.0.0:9092,HOST://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094',
            'KAFKA_ADVERTISED_LISTENERS':f'INTERNAL://{broker_ip}:9092,HOST://127.0.0.1:19093',
            'KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
            'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,HOST:PLAINTEXT,CONTROLLER:PLAINTEXT',
            'KAFKA_CONTROLLER_QUORUM_VOTERS':'1@localhost:9094','KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1',
            'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1',
            'KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0',
            'KAFKA_LOG_DIRS':'/var/lib/kafka/data','KAFKA_HEAP_OPTS':'-Xms256m -Xmx512m','CLUSTER_ID':'MkU3OEVBNTcwNTJENDM2Qk'}
        image='apache/kafka:3.9.1@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed'
        args=['docker','run','-d','--name',name,'--network','kind','--ip',broker_ip,'--memory','1g','--cpus','1','--pids-limit','256',
              '-p','127.0.0.1:19093:9093','-v',volume+':/var/lib/kafka/data']
        for k,v in env.items():args+=['-e',k+'='+v]
        broker_created=True;command(args+[image]);save(directory/'broker-config.private.json',{'args':args+[image]})
        for _ in range(35):
            try:initialize(bootstrap);break
            except Exception:time.sleep(2)
        else:raise RuntimeError('Broker initialization failed')
        print('Dedicated private broker ready',flush=True)
        initial=snapshot(bootstrap);save(directory/'offsets.before.json',initial)
        if initial['message_count']:raise ValueError('Broker was not empty at capture start')
        original_cm=get(['-n','cct-observability','get','configmap','cct-collector','-o','json'])
        original_deploy=get(['-n','cct-observability','get','deployment','cct-collector','-o','json'])
        save(directory/'collector.before.json',{'configmap':original_cm,'deployment':original_deploy})
        cfg=json.loads(original_cm['data']['config.yaml'])
        cfg['exporters']['kafka/live']={'brokers':[broker_ip+':9092'],'producer':{'required_acks':-1},
            **{signal:{'topic':'cct.'+signal,'encoding':'otlp_json'} for signal in ('traces','metrics','logs')}}
        for signal_name in ('traces','metrics','logs'):cfg['service']['pipelines'][signal_name]['exporters'].append('kafka/live')
        text=json.dumps(cfg,indent=2);config=directory/'collector.live.json';config.write_text(text+'\n')
        cimage=original_deploy['spec']['template']['spec']['containers'][0]['image']
        command(['docker','run','--rm','-v',str(config)+':/conf/live.json:ro',cimage,'validate','--config=/conf/live.json'],60)
        expected_data=copy.deepcopy(original_cm['data']);expected_data['config.yaml']=text
        expected_template=copy.deepcopy(original_deploy['spec']['template'])
        expected_template['metadata']['annotations']['cct.config-sha256']=hashlib.sha256(text.encode()).hexdigest()
        replace('configmap','cct-collector','/data',original_cm['data'],expected_data)
        replace('deployment','cct-collector','/spec/template',original_deploy['spec']['template'],expected_template);collector_ready()
        print('Collector live export configured and ready',flush=True)
        proc,log,endpoint=forward(directory);processes.append(proc);logs.append(log)
        streamlog=(directory/'spark.log').open('w');logs.append(streamlog)
        stream=subprocess.Popen([python,'-u','-m','processing.live','--bootstrap',bootstrap,'--run-id',a.run_id,'--output',str(output)],stdout=streamlog,stderr=streamlog,cwd=ROOT)
        for _ in range(100):
            if stream.poll() is not None:raise RuntimeError('Spark stream stopped during startup; see spark.log')
            if (output/'READY').exists():break
            time.sleep(1)
        else:raise RuntimeError('Spark stream startup deadline')
        print('Spark query ready; starting bounded shopping source',flush=True)
        baseline=health_inventory(get(['get','pods','-A','-o','json'])['items'])
        cm,pod=manifests(a.run_id,'balanced','healthy');cm['data']['capture.py']=(ROOT/'workload/live_probe.py').read_text()
        workload=True;kube(['create','-f','-'],cm);kube(['create','-f','-'],pod)
        started=dt.datetime.now(dt.timezone.utc);cursor=started
        deadline=time.monotonic()+210;index=0;report=None
        while time.monotonic()<deadline:
            if stream.poll() is not None:raise RuntimeError('Spark stream failed; see spark.log')
            if health_inventory(get(['get','pods','-A','-o','json'])['items'])!=baseline:raise RuntimeError('App/monitoring identity or health changed')
            code=subprocess.run(KUBE+['-n','cct-app','exec',a.run_id,'--','cat','/results/exit-code'],capture_output=True,text=True,timeout=10)
            if code.returncode==0 and code.stdout.strip()!='0':raise RuntimeError('Live workload exited with failure')
            result=subprocess.run(KUBE+['-n','cct-app','exec',a.run_id,'--','cat','/results/report.json'],capture_output=True,text=True,timeout=10)
            now=dt.datetime.now(dt.timezone.utc)-dt.timedelta(seconds=1)
            if (now-cursor).total_seconds()>=10:
                node=get(['get','node','cloud-chaos-twin-control-plane','-o','json'])
                usage=get(['get','--raw','/api/v1/nodes/cloud-chaos-twin-control-plane/proxy/stats/summary'])['node']
                capacity=int(node['status']['capacity']['memory'].removesuffix('Ki'))*1024
                conditions={c['type']:c['status'] for c in node['status']['conditions']}
                with (directory/'resources.jsonl').open('a') as f:f.write(json.dumps({'observed_ms':time.time_ns()//1000000,'node':usage,'capacity_bytes':capacity})+'\n')
                if usage['memory']['workingSetBytes']>.8*capacity or conditions.get('Ready')!='True' or any(conditions.get(k)!='False' for k in ('MemoryPressure','DiskPressure','PIDPressure')):
                    raise RuntimeError('Live processing host headroom/health stop condition')
                summaries=signals.capture(a.run_id,cursor.isoformat().replace('+00:00','Z'),now.isoformat().replace('+00:00','Z'),directory/f'signals-{index:03d}',endpoint)
                if summaries['read_errors']:raise RuntimeError('Selected log capture failed')
                cursor=now;index+=1
                print(json.dumps({'signal_intervals':index,'committed_microbatches':len(list(output.glob('batch-*/receipt.json')))}),flush=True)
            if result.returncode==0:report=json.loads(result.stdout);break
            time.sleep(2)
        if not report or report['failures']:raise RuntimeError('Live workload did not complete successfully')
        save(directory/'workload-report.json',report);receipt['workload']=report
        time.sleep(2)
        tail=dt.datetime.now(dt.timezone.utc)-dt.timedelta(seconds=1)
        if tail>cursor:signals.capture(a.run_id,cursor.isoformat().replace('+00:00','Z'),tail.isoformat().replace('+00:00','Z'),directory/'signals-tail',endpoint)
        time.sleep(7)
        replace('configmap','cct-collector','/data',expected_data,original_cm['data'])
        replace('deployment','cct-collector','/spec/template',expected_template,original_deploy['spec']['template']);collector_ready();source_stopped=True
        time.sleep(3);save(directory/'offsets.after.json',snapshot(bootstrap))
        (output/'STOP').touch();stream.wait(timeout=180)
        if stream.returncode:raise RuntimeError('Spark stream did not finish successfully')
        batches=[json.loads(p.read_text()) for p in sorted(output.glob('batch-*/receipt.json'))]
        receipt['batches']=len(batches);receipt['commits_while_workload_active']=sum(report['started_epoch']*1000<=r['persisted_ms']<report['ended_epoch']*1000 for r in batches)
        receipt['counts']={table:sum(r['counts'][table] for r in batches) for table in ('spans','metrics','logs')}
        receipt['broker_messages']=sum(r['raw_messages'] for r in batches)
        if receipt['broker_messages']!=json.loads((directory/'offsets.after.json').read_text())['message_count']:raise ValueError('Stream offset counts differ from broker')
        observed={}
        for path in output.glob('batch-*/raw'):
            for row in pq.read_table(path,columns=['topic','partition','offset']).to_pylist():
                observed.setdefault((row['topic'],str(row['partition'])),[]).append(row['offset'])
        ending=json.loads((directory/'offsets.after.json').read_text())
        for topic,parts in ending['endingOffsets'].items():
            for partition,hi in parts.items():
                lo=initial['endingOffsets'][topic][partition]
                if sorted(observed.get((topic,partition),[]))!=list(range(lo,hi)):
                    raise ValueError('Physical Kafka partition offsets are missing or duplicated')
        receipt['all_partition_offsets_reconciled']=True
        receipt['delay_ms']={};identities={}
        for table in receipt['counts']:
            rows=[r for p in sorted(output.glob('batch-*/'+table)) for r in pq.read_table(p).to_pylist()]
            if len(rows)!=receipt['counts'][table]:raise ValueError('Physical Parquet counts differ')
            for row in rows:
                key=table,row['identity']
                if key in identities:raise ValueError('Duplicate normalized identity across batches')
                identities[key]=row['content_hash']
            event=[];broker=[]
            for batch in batches:
                for row in pq.read_table(output/f"batch-{batch['batch_id']:06d}"/table).to_pylist():
                    event.append(batch['persisted_ms']-row['event_ns']/1000000);broker.append(batch['persisted_ms']-row['broker_ms'])
            receipt['delay_ms'][table]={'samples':len(event),'event_to_commit_p50':percentile(event,.5),'event_to_commit_p95':percentile(event,.95),
                'broker_to_commit_p50':percentile(broker,.5),'broker_to_commit_p95':percentile(broker,.95),'negative_count':sum(v<0 for v in event+broker)}
        # Measure first and latest publication of revisable windows separately.
        # Observation-only features cannot certify independent trace coverage.
        receipt['features']={}
        for table,keys in [('service_windows',('service','start_ms')),('edge_windows',('source','target','start_ms'))]:
            first={};latest={};updates=0;active_commits=0
            for batch in batches:
                rows=pq.read_table(output/f"batch-{batch['batch_id']:06d}"/table).to_pylist()
                selected=[r for r in rows if r['start_ms']>=report['started_epoch']*1000 and r['end_ms']<=report['ended_epoch']*1000]
                active_commits+=bool(selected) and batch['persisted_ms']<report['ended_epoch']*1000
                for row in selected:
                    if row['available_ms']>batch['persisted_ms']:raise ValueError('Feature availability is in the future')
                    key=tuple(row[k] for k in keys)
                    first.setdefault(key,batch['persisted_ms']-row['end_ms'])
                    if key not in latest or latest[key][1]!=row:
                        latest[key]=(batch['persisted_ms']-row['end_ms'],row);updates+=1
                    if table=='service_windows' and row['complete']:raise ValueError('Ingestion fabricated independent coverage')
            initial=list(first.values());final=[v[0] for v in latest.values()]
            receipt['features'][table]={'distinct_windows':len(first),'nonempty_commits_during_workload':active_commits,
                'published_versions':updates,'first_publication_p50_ms':percentile(initial,.5),
                'first_publication_p95_ms':percentile(initial,.95),'latest_observed_revision_p95_ms':percentile(final,.95),
                'scope':'observed-so-far revisions; no finalized coverage, health or live prediction claim'}
            if not initial or min(initial)<0:raise ValueError('Missing or negative feature publication delay')
        def batch_hashes():
            return {str(p.relative_to(output)):hashlib.sha256(p.read_bytes()).hexdigest() for d in output.glob('batch-*') for p in d.rglob('*') if p.is_file()}
        hashes=batch_hashes()
        restartlog=(directory/'spark-restart.log').open('w');logs.append(restartlog)
        restart=subprocess.run([python,'-u','-m','processing.live','--bootstrap',bootstrap,'--run-id',a.run_id,'--output',str(output)],stdout=restartlog,stderr=restartlog,cwd=ROOT,timeout=120)
        receipt['restart_data_unchanged']=restart.returncode==0 and hashes==batch_hashes()
        receipt['passed']=receipt['commits_while_workload_active']>=3 and all(receipt['counts'].values()) and receipt['restart_data_unchanged'] and not any(v['negative_count'] for v in receipt['delay_ms'].values()) and all(v['nonempty_commits_during_workload']>=3 for v in receipt['features'].values())
    except BaseException as error:receipt['error']=str(error)
    finally:
        signal.signal(signal.SIGINT,signal.SIG_IGN);signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if expected_data is not None and original_cm is not None and not source_stopped:
            try:
                current=get(['-n','cct-observability','get','configmap','cct-collector','-o','json'])['data']
                if current!=original_cm['data']:replace('configmap','cct-collector','/data',expected_data,original_cm['data'])
                current=get(['-n','cct-observability','get','deployment','cct-collector','-o','json'])['spec']['template']
                if current!=original_deploy['spec']['template']:replace('deployment','cct-collector','/spec/template',expected_template,original_deploy['spec']['template'])
                collector_ready()
            except Exception as e:receipt['restoration_errors'].append('collector: '+str(e))
        if stream and stream.poll() is None:
            (output/'STOP').touch()
            try:stream.wait(timeout=45)
            except subprocess.TimeoutExpired:stream.terminate();stream.wait(timeout=10)
        for proc in processes:proc.terminate();proc.wait(timeout=5)
        for log in logs:log.close()
        if workload:
            for kind in ('pod','configmap'):
                try:kube(['-n','cct-app','delete',kind,a.run_id,'--ignore-not-found','--wait=false'])
                except Exception as e:receipt['restoration_errors'].append(str(e))
        if broker_created:
            try:
                (directory/'broker.log').write_text(command(['docker','logs',name],20));command(['docker','stop','-t','15',name],25)
            except Exception as e:receipt['restoration_errors'].append('broker: '+str(e))
        try:website_ready();quiescent();receipt['shared_app_ready']=True
        except Exception as e:receipt['restoration_errors'].append('shared app: '+str(e))
        receipt['passed']=bool(receipt['passed'] and not receipt['restoration_errors'])
        save(directory/'receipt.json',receipt);print(json.dumps(receipt),flush=True)
    return 0 if receipt['passed'] else 1


if __name__=='__main__':
    def interrupted(*_):raise KeyboardInterrupt('Live capture stop requested')
    signal.signal(signal.SIGINT,interrupted);signal.signal(signal.SIGTERM,interrupted)
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--run-id',required=True);p.add_argument('--after-campaign',type=Path,required=True)
    sys.exit(run(p.parse_args()))
