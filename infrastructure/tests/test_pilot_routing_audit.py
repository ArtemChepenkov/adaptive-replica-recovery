"""Post-terminal broker reads prove routing only, with the live producer identity."""
import base64
import csv
import importlib.util
import json
from pathlib import Path
import subprocess

import pytest

ROOT=Path(__file__).resolve().parents[2]


@pytest.fixture
def helper():
    spec=importlib.util.spec_from_file_location('pilot_routing_audit',ROOT/'infrastructure/tests/pilot-routing-audit.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


def fixture(tmp_path):
    attempt=tmp_path/'results/attempt';run=attempt/'runtime/experiments/own'
    source_dir=attempt/'runtime/load-output/session';run.mkdir(parents=True);source_dir.mkdir(parents=True)
    write=lambda path,value:path.write_text(json.dumps(value),encoding='utf-8')
    spec={'seed':42,'load':{'topic':'final-recovery','clientId':'replica-recovery-v2',
        'messageSizeBytes':1024,'targetPartitions':list(range(12))}}
    write(attempt/'input.json',spec)
    write(attempt/'plan.json',{'scope':'INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL',
        'case':'network-r4-c6','scenario':spec,'baseline':{'scenario':'network','kind':'candidate'}})
    record={'id':'own','spec':spec,'state':'COMPLETED','measurementEndedAt':'2026-12-25T00:00:00Z'}
    write(run/'experiment.json',record);write(attempt/'experiment-final.json',record)
    passport={'schemaVersion':2,'loadSessionId':'session','sourceInstanceId':'source',
        'clientId':'replica-recovery-v2','messageSizeBytes':1024,'settingsAvailable':True,
        'settings':{'client.id':'replica-recovery-v2','acks':'-1','enable.idempotence':True},
        'routing':{'topic':'final-recovery','partitionPolicy':'EXPLICIT_ROUND_ROBIN','targetPartitions':list(range(12))}}
    write(run/'producer.json',passport);write(source_dir/'producer.json',passport)
    write(source_dir/'source.json',{'schemaVersion':2,'loadSessionId':'session','sourceInstanceId':'source',
        'seed':42,'controlHash':'a'*64,'load':spec['load']})
    write(run/'source-completion.json',{'schemaVersion':2,'loadSessionId':'session','sourceInstanceId':'source',
        'controlHash':'a'*64,'state':'COMPLETED','drainComplete':True,
        'counters':{'planned':12,'actuallySubmitted':12,'completed':12,'successful':12}})
    write(attempt/'pilot-run.json',{'environment':'REAL_KAFKA','experimentId':'own',
        'experimentDirectory':'runtime/experiments/own','scope':'INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL'})
    fields=['schemaVersion','loadSessionId','sourceInstanceId','sequence','success','outcome','bytes']
    with (run/'requests.csv').open('w',newline='',encoding='utf-8') as stream:
        writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader()
        for i in range(12):writer.writerow(dict(schemaVersion=2,loadSessionId='session',sourceInstanceId='source',
            sequence=i,success='true',outcome='SUCCESS',bytes=1024))
    snapshot=[{'type':'begin','schemaVersion':1,'topic':'final-recovery',
        'offsets':{str(i):{'start':0,'end':1} for i in range(12)}}]
    snapshot += [dict(type='record',topic='final-recovery',partition=i,offset=0,
        keyBase64=base64.b64encode(f'42:{i}'.encode()).decode()) for i in range(12)]
    snapshot += [dict(type='end',complete=True,records=12)]
    return attempt,run,snapshot


def executor(snapshot):
    def execute(args,**kwargs):
        if args[-1]=='-version':return subprocess.CompletedProcess(args,0,stdout='',stderr='openjdk version "17.0.20"')
        if '-d' in args:
            classes=Path(args[args.index('-d')+1]);(classes/'KafkaLiveRoutingReader.class').write_bytes(b'unit-fixture')
        else:
            assert args[-2:]==['570','1000000']
            for value in snapshot:kwargs['stdout'].write(json.dumps(value)+'\n')
        return subprocess.CompletedProcess(args,0)
    return execute


def capture(helper,tmp_path,attempt,run,snapshot):
    return helper.capture(attempt,run,'localhost:9092','/java17/bin/java','cached-libs/*',
        execute=executor(snapshot),root=tmp_path)


def test_capture_and_independent_replay_bind_all_twelve_actual_partitions(helper,tmp_path):
    attempt,run,snapshot=fixture(tmp_path)
    result=capture(helper,tmp_path,attempt,run,snapshot)
    assert result['passed'] and result['brokerRoutingVerified']
    report=helper.replay(attempt)
    assert report['passed'] and report['targetPartitions']==list(range(12))
    assert report['scope']=='POST_H_DRAIN_ROUTING_ONLY_NOT_RECOVERY_PROOF'
    assert report['provesHorizonOrRecovery'] is False
    assert attempt/'routing-audit/raw-broker-routing.jsonl' in report['inputFiles']


@pytest.mark.parametrize('bad',['snapshot','requests','passport','source','seed','plan','completion','report','preflight'])
def test_replay_rejects_changed_bound_inputs_or_claims(helper,tmp_path,bad):
    attempt,run,snapshot=fixture(tmp_path);capture(helper,tmp_path,attempt,run,snapshot)
    paths={'snapshot':attempt/'routing-audit/raw-broker-routing.jsonl','requests':run/'requests.csv',
        'passport':run/'producer.json','source':attempt/'runtime/load-output/session/source.json',
        'seed':attempt/'input.json','plan':attempt/'plan.json','completion':run/'source-completion.json',
        'report':attempt/'routing-audit/report.json','preflight':attempt/'routing-audit/java-preflight.json'}
    path=paths[bad]
    if bad=='report':
        value=json.loads(path.read_text());value['result']['successfulRequests']=999;path.write_text(json.dumps(value))
    else:path.write_text(path.read_text()+'\n')
    with pytest.raises(ValueError):helper.replay(attempt)


@pytest.mark.parametrize('bad',['running','seed-passport','wrong-source','wrong-seed','undrained'])
def test_capture_requires_closed_live_producer_not_fixture_passport(helper,tmp_path,bad):
    attempt,run,snapshot=fixture(tmp_path)
    path={'running':attempt/'experiment-final.json','seed-passport':run/'producer.json',
        'wrong-source':run/'producer.json','wrong-seed':attempt/'runtime/load-output/session/source.json',
        'undrained':run/'source-completion.json'}[bad]
    data=json.loads(path.read_text())
    if bad=='running':data['state']='RUNNING'
    elif bad=='seed-passport':data={'schemaVersion':2,'scope':'FIXTURE_SEED_PRODUCER','messageSizeBytes':32768}
    elif bad=='wrong-source':data['sourceInstanceId']='foreign'
    elif bad=='wrong-seed':data['seed']=99
    else:data['drainComplete']=False
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError):capture(helper,tmp_path,attempt,run,snapshot)


def test_complete_file_with_wrong_partition_never_becomes_routing_proof(helper,tmp_path):
    attempt,run,snapshot=fixture(tmp_path);snapshot[1]['partition']=1
    assert not capture(helper,tmp_path,attempt,run,snapshot)['passed']
    assert not helper.replay(attempt)['passed']


def test_driver_runs_audit_only_after_capture_for_new_case_scope():
    text=(ROOT/'infrastructure/tests/run-coordinated-pilot.sh').read_text(encoding='utf-8')
    assert 'pilot-routing-audit.py' in text
    assert text.index('capture --output')<text.index('pilot-routing-audit.py" capture')
    assert text.index('pilot-routing-audit.py" preflight')<text.index('start_acceptance_runtime "$output/runtime"')
    assert 'INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL' in text


def test_capture_bounds_all_helper_jvms_and_binds_successful_preflight(helper,tmp_path):
    attempt,run,snapshot=fixture(tmp_path);commands=[];working_directories=[];fake=executor(snapshot)
    def execute(args,**kwargs):
        commands.append(args)
        working_directories.append(kwargs.get('cwd'))
        return fake(args,**kwargs)
    helper.capture(attempt,run,'localhost:9092','/java17/bin/java','cached-libs/*',execute=execute,root=tmp_path)
    expected=['-Xms16m','-Xmx256m','-XX:+UseSerialGC','-XX:ActiveProcessorCount=2']
    assert commands[0][1:-1]==expected
    assert commands[1][1:5]==['-J'+flag for flag in expected]
    assert commands[2][1:5]==expected
    receipt=attempt/'routing-audit/java-preflight.json';value=json.loads(receipt.read_text())
    assert value['passed'] and value['exitCode']==0 and value['timedOut'] is False
    assert all(cwd==value['cwd'] for cwd in working_directories)
    assert Path(value['cwd']).is_absolute() and Path(value['cwd']).is_dir()
    report=json.loads((attempt/'routing-audit/report.json').read_text())
    assert report['helperWorkingDirectory']==value['cwd']
    assert report['inputs']['routing-audit/java-preflight.json']==helper.sha(receipt)
    assert helper.replay(attempt)['passed']


def test_helpers_do_not_inherit_an_unusable_working_directory(helper,tmp_path):
    attempt,run,snapshot=fixture(tmp_path);fake=executor(snapshot);calls=[]
    def execute(args,**kwargs):
        calls.append(args)
        if not kwargs.get('cwd'):
            return subprocess.CompletedProcess(args,1,stdout='Properties init: Could not determine current working directory.',stderr='')
        assert Path(kwargs['cwd']).is_absolute() and Path(kwargs['cwd']).is_dir()
        assert not Path(kwargs['cwd']).is_relative_to(attempt)
        return fake(args,**kwargs)
    result=helper.capture(attempt,run,'localhost:9092','/java17/bin/java','cached-libs/*',execute=execute,root=tmp_path)
    assert result['passed'] and len(calls)==3


def test_replay_rejects_working_directory_claim_different_from_startup_receipt(helper,tmp_path):
    attempt,run,snapshot=fixture(tmp_path);capture(helper,tmp_path,attempt,run,snapshot)
    path=attempt/'routing-audit/report.json';value=json.loads(path.read_text())
    value['helperWorkingDirectory']='different-cwd';path.write_text(json.dumps(value))
    with pytest.raises(ValueError):helper.replay(attempt)


@pytest.mark.parametrize('failure',['exit','timeout','wrong-version','start'])
def test_failed_java_preflight_preserves_diagnostics_and_never_reads_brokers(helper,tmp_path,failure):
    attempt,run,snapshot=fixture(tmp_path);calls=[]
    def execute(args,**kwargs):
        calls.append(args)
        assert args[-1]=='-version'
        if failure=='timeout':raise subprocess.TimeoutExpired(args,10,output=b'partial stdout',stderr=b'partial stderr')
        if failure=='start':raise OSError('cannot start JVM')
        return subprocess.CompletedProcess(args,1 if failure=='exit' else 0,
            stdout='resource diagnostic'*10000,stderr='JVM startup failed' if failure=='exit' else 'openjdk version "21.0.1"')
    with pytest.raises(ValueError,match='Java preflight failed'):
        helper.capture(attempt,run,'localhost:9092','/java17/bin/java','cached-libs/*',execute=execute,root=tmp_path)
    value=json.loads((attempt/'routing-audit/java-preflight.json').read_text())
    assert not value['passed'] and len(calls)==1
    assert len(value['stdout'].encode())<=65536 and len(value['stderr'].encode())<=65536
    if failure=='exit':
        assert value['exitCode']==1 and value['stderr']=='JVM startup failed' and value['stdoutTruncated']
    elif failure=='timeout':
        assert value['timedOut'] and value['stdout']=='partial stdout' and value['stderr']=='partial stderr'
    elif failure=='start':assert value['error']=='OSError: cannot start JVM'
    else:assert value['exitCode']==0 and value['reason']=='JAVA17_REQUIRED'
    assert not (attempt/'routing-audit/raw-broker-routing.jsonl').exists()
    assert not (attempt/'routing-audit/report.json').exists()


def test_standalone_preflight_cli_does_not_require_a_runner_result(helper,tmp_path,monkeypatch):
    attempt=tmp_path/'results/preflight-only';attempt.mkdir(parents=True)
    monkeypatch.setattr(helper,'ROOT',tmp_path)
    original=helper.java_preflight
    monkeypatch.setattr(helper,'java_preflight',lambda java,path:original(java,path,execute=executor([])))
    assert helper.main(['preflight','--attempt',str(attempt),'--java','/java17/bin/java'])==0
    receipt=attempt/'java-preflight.json'
    assert json.loads(receipt.read_text())['passed']
    assert helper.main(['preflight','--attempt',str(attempt),'--java','/java17/bin/java'])==2
    assert json.loads(receipt.read_text())['passed']


def test_reader_failure_is_not_retried_or_converted_into_a_pass(helper,tmp_path):
    attempt,run,snapshot=fixture(tmp_path);calls=[];fake=executor(snapshot)
    def execute(args,**kwargs):
        calls.append(args)
        if 'KafkaLiveRoutingReader' in args:raise subprocess.CalledProcessError(1,args)
        return fake(args,**kwargs)
    with pytest.raises(subprocess.CalledProcessError):
        helper.capture(attempt,run,'localhost:9092','/java17/bin/java','cached-libs/*',execute=execute,root=tmp_path)
    assert len(calls)==3 and not (attempt/'routing-audit/report.json').exists()
