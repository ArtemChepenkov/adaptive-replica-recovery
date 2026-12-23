"""Portable evidence-tamper tests; no Docker, historical archives or services."""
import base64
import csv
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

SPEC=importlib.util.spec_from_file_location('task12_audit',Path(__file__).with_name('verify-task12-audit.py'))
MODULE=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(MODULE)


def test_hashing_is_portable_to_python_without_file_digest(tmp_path,monkeypatch):
    monkeypatch.delattr(MODULE.hashlib,'file_digest',raising=False)
    for name,payload in (('empty.bin',b''),('multiple-chunks.bin',bytes(range(256))*4097)):
        path=tmp_path/name;path.write_bytes(payload)
        assert MODULE.sha(path)==hashlib.sha256(payload).hexdigest()


def write(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value),encoding='utf-8')


def mutate(path,change):
    value=json.loads(path.read_text());change(value);write(path,value)


@pytest.fixture
def evidence(tmp_path):
    lab,static,network=(tmp_path/name for name in ('lab','static','network'))
    checks=[]
    for rw in ('read','write','randread','randwrite'):
        direction='read' if rw.endswith('read') else 'write';target=4 if direction=='read' else 2
        for size in (4096,MODULE.MIB):
            checks.append(dict(broker='broker-4',rw=rw,blockSizeBytes=size,passed=True,targetMiBps=target,meanMiBps=target,deviationFraction=0))
            write(lab/f'disk-calibration/broker-4-{rw}-{size}.json',{'jobs':[{'error':0,'job options':{'direct':'1'},direction:{'bw_bytes':target*MODULE.MIB,'runtime':60000}}]})
    write(lab/'summary.json',dict(passed=True,exitCode=0,cleanupTwice=True,runtimeEmpty=True))
    write(lab/'disk-calibration/summary.json',dict(success=True,matchedTarget=True,checks=checks,cleanup={'success':True}))
    (lab/'disk-calibration-exit.txt').write_text('0')
    write(lab/'admissions/v2-disk-only/admission.json',dict(success=True,profile='v2-disk-only',
        profileSha256=MODULE.sha(MODULE.ROOT/'infrastructure/profiles/v2-disk-only.yaml'),disk={'success':True,'checks':checks},brokers={'broker-4':{'containerId':'b4'}}))
    netchecks=[dict(broker='broker-4',direction=d,targetMbit=20,runtimeSeconds=60,meanMbit=19,passed=True) for d in ('egress','ingress')]
    for direction in ('egress','ingress'):
        write(network/f'network-calibration/broker-4-{direction}-client.json',{'end':{'sum_received':{'seconds':60,'bits_per_second':19000000}}})
    write(network/'network-calibration-summary.json',dict(success=True,matchedTarget=True,runtimeSeconds=60,checks=netchecks,cleanup={'success':True},unverifiedConstraints=[]))
    write(network/'network-calibration/admission-snapshot.json',dict(success=True,profile='v2-network-only',
        profileSha256=MODULE.sha(MODULE.ROOT/'infrastructure/profiles/v2-network-only.yaml'),network={'checks':netchecks},
        hostIdentity={'bootId':'previous-boot','dockerServerId':'same-engine'},brokers={'broker-4':{'containerId':'old-b4'}}))
    quota=dict(mode='none',liveCollected=True,runtimeVerified=True,entries=[],callbackClass=None,physicalThrottleVerified=False,
        effective=dict(complete=True,clientId='client',sources={key:'unlimited' for key in ('producer_byte_rate','consumer_byte_rate','request_percentage','controller_mutation_rate')}))
    partitions=[{'partition':p,'replicas':[1,2,6]} for p in (0,4,8)]
    actual=[dict(topic='topic',**p,isr=[6,1,2]) for p in partitions]
    fixture=dict(schemaVersion=2,scenario='final-broker-failure',clientId='client',clientQuotaMode='none',recordBytes=32768,
        topics=[dict(topic='topic',records=6,partitions=partitions)],logicalPayloadBytes=196608,measuredPayloadBytes=196608,actualPlacement=actual,faultBroker=6)
    write(lab/'fixture/fixture.json',fixture);write(lab/'fixture/fixture-verified.json',fixture)
    write(lab/'fixture/quota-audit-verified.json',quota)
    write(lab/'fixture/producer-verified.json',dict(scope='FIXTURE_SEED_PRODUCER',clientId='client',messageSizeBytes=32768,properties={'acks':'all','enable.idempotence':True}))
    write(lab/'fixture/measured-bytes-verified.json',dict(measuredPayloadBytes=196608,payloadReads={'topic':{'records':6}},replicas=[{'logBytes':590000}],measuredReplicaLogBytes=590000))
    write(lab/'fixture/environment-verified.json',{'brokers':{f'broker-{i}':{'containerId':f'b{i}','cpu':{'NanoCpus':1000000000}} for i in range(1,7)}})
    (lab/'fixture/read-final-recovery.log').write_text('Processed a total of 6 messages')
    write(lab/'fixture/seed-offsets.json',{'topic':[2,2,2]})
    (lab/'runtime').mkdir(exist_ok=True)
    (lab/'runtime/compose.log').write_text('\n'.join(f'broker-{i}-1 | Kafka version: 4.0.2' for i in range(1,7)))
    session='11111111-1111-1111-1111-111111111111';source='22222222-2222-2222-2222-222222222222';prefix=lab/f'runtime/load-output/{session}'
    write(prefix/'source.json',dict(loadSessionId=session,sourceInstanceId=source,seed=17,load={'topic':'topic','targetPartitions':[0,4,8],'messageSizeBytes':1024}))
    write(prefix/'completion.json',dict(loadSessionId=session,sourceInstanceId=source,drainComplete=True,counters={'planned':3,'completed':3,'successful':3}))
    write(prefix/'producer.json',dict(loadSessionId=session,sourceInstanceId=source,clientId='client',settingsAvailable=True,settings={'acks':'-1','enable.idempotence':True},
        messageSizeBytes=1024,brokerRoutingVerified=False,routing={'topic':'topic','targetPartitions':[0,4,8]}))
    rows=[dict(schemaVersion='2',loadSessionId=session,sourceInstanceId=source,sequence=str(i),success='true',outcome='SUCCESS') for i in range(3)]
    with (prefix/'requests.csv').open('w',newline='') as handle:
        writer=csv.DictWriter(handle,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    snapshot=[dict(type='begin',schemaVersion=1,topic='topic',offsets={str(p):dict(start=0,end=3) for p in (0,4,8)})]
    for i,p in enumerate((0,4,8)):
        snapshot.extend(dict(type='record',topic='topic',partition=p,offset=j,keyBase64=None) for j in (0,1))
        snapshot.append(dict(type='record',topic='topic',partition=p,offset=2,keyBase64=base64.b64encode(f'17:{i}'.encode()).decode()))
    snapshot.append(dict(type='end',complete=True,records=9))
    (lab/'broker-routing.jsonl').write_text('\n'.join(json.dumps(x) for x in snapshot))
    route_spec=importlib.util.spec_from_file_location('routing_test_fixture',MODULE.ROOT/'infrastructure/tests/verify-live-routing.py');route_module=importlib.util.module_from_spec(route_spec);route_spec.loader.exec_module(route_module)
    result=route_module.verify(snapshot,rows,topic='topic',seed=17,partitions=[0,4,8],session=session,source=source,first_sequence=0,planned_count=3)
    result['inputs']={str(p):MODULE.sha(p) for p in (lab/'broker-routing.jsonl',prefix/'requests.csv')}
    write(lab/'live-routing-verified.json',result)
    for name in ('cleanup-first.json','cleanup-second.json'):
        write(lab/name,dict(success=True,errors=[],details={'clientQuotas':{'complete':True,'status':'RESTORED'}}))
    (lab/'runtime/remaining-docker-resources.txt').write_text('')
    (lab/'runtime/platform-jars.sha256').write_text('a'*64+' runner.jar\n'+'b'*64+' load.jar\n')
    (lab/'runtime/cruise-control-jar.sha256').write_text('c'*64+' cruise-control.jar\n')
    (lab/'jars-after.sha256').write_text('a'*64+' experiment-runner.jar\n'+'b'*64+' load-generator.jar\n'+'c'*64+' cruise-control.jar\n')
    source_map={'file.py':'a'*64};tree=hashlib.sha256(json.dumps(source_map,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
    for name in ('source-fingerprint.json','source-fingerprint-after-build.json'):write(lab/'runtime'/name,dict(fileCount=1,sourceSha256=source_map,treeSha256=tree))
    write(static/'summary.json',dict(status='MEASURED',passed=True,cleanup={'success':True},kafkaTopologyAdmitted=False,
        baseline={d:dict(meanMiBps=100) for d in ('read','write')},capped={d:dict(meanMiBps=v) for d,v in (('read',4),('write',2))}))
    for direction,target in (('read',4),('write',2)):
        for mode,rate in (('baseline',100),('capped',target)):
            write(static/f'{mode}-{direction}.json',{'jobs':[{'error':0,'job options':{'direct':'1'},direction:{'bw_bytes':rate*MODULE.MIB,'runtime':60000}}]})
    write(static/'device.json',dict(device='8:48'));(static/'capped-io-max.txt').write_text('8:48 rbps=4194304 wbps=2097152')
    for name in ('baseline','capped'):write(static/f'{name}-inspect.json',dict(Image='same-image',HostConfig={'NanoCpus':1000000000,'NetworkMode':'none'}))
    power=tmp_path/'power.json';write(power,dict(state='COMPLETED',exitCode=0,executionStateReleased=True))
    return lab,static,network,power


def test_complete_evidence_is_qualified_without_claiming_future_admission(evidence):
    result=MODULE.audit(*evidence)
    assert result['passed'],result
    assert result['requestOutcomes']=={'SUCCESS':3}
    assert result['historicalNetwork']['futureTopologyAdmitted'] is False
    assert result['standaloneStatic']['kafkaTopologyAdmitted'] is False


@pytest.mark.parametrize('relative,change,reason',[
    ('disk-calibration/summary.json',lambda x:x.update(success=False),'DISK_CALIBRATION_NOT_PASSED'),
    ('disk-calibration/broker-4-read-4096.json',lambda x:x['jobs'][0]['read'].update(bw_bytes=100000000),'RAW_DISK_MEASUREMENT_NOT_QUALIFIED'),
    ('admissions/v2-disk-only/admission.json',lambda x:x.update(profileSha256='wrong'),'DISK_ADMISSION_OR_PROFILE_MISMATCH'),
    ('fixture/quota-audit-verified.json',lambda x:x.update(runtimeVerified=False),'LIVE_QUOTA_NONE_UNCONFIRMED'),
    ('fixture/producer-verified.json',lambda x:x.update(scope='LIVE_PRODUCER'),'SEED_PRODUCER_PASSPORT_MISMATCH'),
    ('cleanup-second.json',lambda x:x['details']['clientQuotas'].update(ownershipLost=['client']),'DOUBLE_CLEANUP_OR_QUOTA_RESTORE_UNCONFIRMED'),
    ('runtime/source-fingerprint-after-build.json',lambda x:x.update(fileCount=2),'SOURCES_CHANGED_DURING_RUNTIME_PREPARATION'),
])
def test_driver_pass_does_not_hide_failed_independent_requirement(evidence,relative,change,reason):
    lab,*_=evidence
    assert json.loads((lab/'summary.json').read_text())['passed'] is True
    mutate(lab/relative,change)
    result=MODULE.audit(*evidence)
    assert result['passed'] is False and reason in result['reasons'][0]


def test_saved_routing_pass_does_not_hide_modified_raw_input(evidence):
    lab,*_=evidence
    with (lab/'broker-routing.jsonl').open('a') as handle:handle.write('\n')
    result=MODULE.audit(*evidence)
    assert result['passed'] is False and result['reasons']==['SAVED_ROUTING_INPUT_HASH_MISMATCH']


def test_cleanup_and_power_finally_are_required(evidence):
    *_,power=evidence;mutate(power,lambda x:x.update(executionStateReleased=False))
    assert MODULE.audit(*evidence)['reasons']==['DRIVER_OR_POWER_FINALLY_UNCONFIRMED']


def test_jar_drift_is_rejected(evidence):
    lab,*_=evidence;(lab/'jars-after.sha256').write_text('d'*64+' unexpected.jar\n')
    assert MODULE.audit(*evidence)['reasons']==['JARS_CHANGED_DURING_AUDIT']


def test_requested_static_cap_is_not_actual_io_max(evidence):
    _,static,*_=evidence;(static/'capped-io-max.txt').write_text('')
    assert MODULE.audit(*evidence)['reasons']==['STATIC_IO_MAX_READBACK_MISMATCH']


def test_old_network_admission_is_required_not_mutable_global_file(evidence):
    _,_,network,_=evidence;mutate(network/'network-calibration/admission-snapshot.json',lambda x:x.update(profileSha256='changed'))
    assert MODULE.audit(*evidence)['reasons']==['HISTORICAL_NETWORK_ADMISSION_MISMATCH']


def test_network_summary_pass_does_not_hide_wrong_raw_rate(evidence):
    _,_,network,_=evidence
    mutate(network/'network-calibration/broker-4-egress-client.json',lambda x:x['end']['sum_received'].update(bits_per_second=100000000))
    assert MODULE.audit(*evidence)['reasons']==['RAW_NETWORK_MEASUREMENT_MISMATCH']


def test_source_map_internal_digest_is_checked(evidence):
    lab,*_=evidence
    for name in ('source-fingerprint.json','source-fingerprint-after-build.json'):
        mutate(lab/'runtime'/name,lambda x:x.update(treeSha256='wrong'))
    assert MODULE.audit(*evidence)['reasons']==['ARCHIVED_SOURCE_MAP_DIGEST_MISMATCH']
