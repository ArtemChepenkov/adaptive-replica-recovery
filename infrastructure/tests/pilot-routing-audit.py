#!/usr/bin/env python3
"""Post-terminal broker routing audit; never evidence of recovery or SLO in H."""
import argparse
import csv
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

ROOT=Path(__file__).resolve().parents[2]
SCOPE='POST_H_DRAIN_ROUTING_ONLY_NOT_RECOVERY_PROOF'
MAX_REQUESTS=250000
MAX_RECORDS=1000000
JAVA_VM_OPTIONS=('-Xms16m','-Xmx256m','-XX:+UseSerialGC','-XX:ActiveProcessorCount=2')
JAVA_DIAGNOSTIC_BYTES=65536


def sha(path):
    digest=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1048576),b''):digest.update(block)
    return digest.hexdigest()


def bound(root,relative):
    if not isinstance(relative,str) or not relative or Path(relative).is_absolute() \
            or '\\' in relative or ':' in relative or '..' in Path(relative).parts:
        raise ValueError('owned relative audit path required')
    path=root/relative
    if any(p.is_symlink() or getattr(p,'is_junction',lambda:False)() for p in (path,*path.parents)):
        raise ValueError('audit symlink/junction is not an immutable binding')
    if not path.resolve().is_relative_to(root.resolve()):raise ValueError('audit path escapes attempt')
    return path


def read(path):
    if not path.is_file() or path.stat().st_size>128*1048576:raise ValueError('bounded audit input required')
    return json.loads(path.read_text(encoding='utf-8-sig'))


def inputs(attempt,run_relative,*,final_binding):
    attempt=Path(attempt).resolve();run=bound(attempt,run_relative)
    if not run.is_relative_to(attempt/'runtime/experiments'):raise ValueError('owned Runner result required')
    paths=[attempt/'plan.json',attempt/'input.json',attempt/'experiment-final.json',
           run/'producer.json',run/'source-completion.json',run/'requests.csv']
    plan,declared,record=map(read,paths[:3]);actual=read(run/'experiment.json')
    if plan.get('scope')!='INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL' \
            or (plan.get('baseline') or {}).get('scenario') not in ('load-step','network','disk') \
            or plan.get('scenario')!=declared or declared.get('seed')!=record['spec'].get('seed'):
        raise ValueError('declared case input/seed differs from actual run')
    if record.get('state') not in ('COMPLETED','FAILED','CANCELLED') \
            or any(actual.get(key)!=record.get(key) for key in ('id','state','spec')) \
            or run.name!=record.get('id'):
        raise ValueError('routing reader requires the original terminal Runner result')
    if final_binding:
        binding=read(attempt/'pilot-run.json')
        if binding.get('environment')!='REAL_KAFKA' or binding.get('scope')!=plan['scope'] \
                or binding.get('experimentId')!=record['id'] or bound(attempt,binding['experimentDirectory'])!=run:
            raise ValueError('closed driver identity differs from routing audit')
    passport,completion=map(read,paths[3:5]);session=completion.get('loadSessionId');source_id=completion.get('sourceInstanceId')
    if not isinstance(session,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',session) \
            or not isinstance(source_id,str) or not source_id:
        raise ValueError('closed live source identity required')
    source_dir=bound(attempt,'runtime/load-output/'+session)
    paths.extend([source_dir/'source.json',source_dir/'producer.json'])
    source=read(paths[-2]);original_passport=read(paths[-1]);spec=record['spec'];load=spec['load']
    if declared.get('load')!=load and any(declared['load'].get(key)!=load.get(key)
            for key in ('topic','clientId','messageSizeBytes','targetPartitions')):
        raise ValueError('declared live routing differs from actual producer')
    if any(type(value.get('schemaVersion')) is not int or value['schemaVersion']!=2 \
            or value.get('loadSessionId')!=session or value.get('sourceInstanceId')!=source_id
            for value in (passport,completion,source)):
        raise ValueError('live source/session/passport identity differs')
    if completion.get('drainComplete') is not True or completion.get('state')!='COMPLETED' \
            or source.get('seed')!=spec['seed'] or source.get('load')!=load \
            or not re.fullmatch(r'[0-9a-f]{64}',source.get('controlHash','')) \
            or source['controlHash']!=completion.get('controlHash'):
        raise ValueError('live source seed/settings/drain are not closed and bound')
    if passport!=original_passport or passport.get('settingsAvailable') is not True \
            or passport.get('clientId')!=load['clientId'] or passport.get('messageSizeBytes')!=load['messageSizeBytes'] \
            or passport.get('settings',{}).get('client.id')!=load['clientId'] \
            or passport.get('routing')!=dict(topic=load['topic'],partitionPolicy='EXPLICIT_ROUND_ROBIN',
                targetPartitions=load['targetPartitions']) or load['targetPartitions']!=list(range(12)):
        raise ValueError('live producer passport is not the declared all-partition workload')
    counts=completion.get('counters') or {};planned=counts.get('planned')
    if type(planned) is not int or not 1<=planned<=MAX_REQUESTS \
            or counts.get('actuallySubmitted')!=planned or counts.get('completed')!=planned:
        raise ValueError('bounded complete planned/submitted/completed archive required')
    try:
        with paths[5].open(encoding='utf-8-sig',newline='') as stream:
            rows=[]
            for row in csv.DictReader(stream):
                if len(rows)>=MAX_REQUESTS:raise ValueError('request routing audit cap exceeded')
                if row.get('bytes')!=str(load['messageSizeBytes']):raise ValueError('request payload differs from live passport')
                rows.append(row)
    except csv.Error as error:
        raise ValueError('malformed live request CSV') from error
    if len(rows)!=planned:raise ValueError('closed source planned count differs from request archive')
    if counts.get('successful')!=sum(row.get('outcome')=='SUCCESS' for row in rows):
        raise ValueError('closed source successes differ from request archive')
    return dict(attempt=attempt,run=run,paths=paths,rows=rows,record=record,
        parameters=dict(topic=load['topic'],seed=spec['seed'],partitions=load['targetPartitions'],
            session=session,source=source_id,first_sequence=0,planned_count=planned))


def verify_raw(value,snapshot):
    if not snapshot.is_file() or snapshot.stat().st_size>256*1048576:raise ValueError('bounded broker snapshot required')
    records=[]
    with snapshot.open(encoding='utf-8') as stream:
        for line in stream:
            if len(line)>65536 or len(records)>=MAX_RECORDS+2:raise ValueError('broker snapshot cap exceeded')
            records.append(json.loads(line))
    module_spec=importlib.util.spec_from_file_location('post_run_live_routing_verifier',ROOT/'infrastructure/tests/verify-live-routing.py')
    verifier=importlib.util.module_from_spec(module_spec);module_spec.loader.exec_module(verifier)
    return verifier.verify(records,value['rows'],**value['parameters'])


def native_java_cwd():
    # Do not inherit a WSL workspace cwd for auxiliary JVM startup.
    directory=Path('/tmp') if os.name=='posix' else Path(tempfile.gettempdir())
    directory=directory.resolve(strict=True)
    if not directory.is_dir():raise ValueError('native Java working directory must exist')
    return str(directory)


def java_preflight(java,receipt,*,execute=subprocess.run):
    """One bounded startup probe; persist diagnostics before propagating failure."""
    command=[java,*JAVA_VM_OPTIONS,'-version']
    value=dict(schemaVersion=1,scope='ROUTING_AUDIT_JAVA_PREFLIGHT_NOT_KAFKA_PROOF',
        command=command,vmOptions=list(JAVA_VM_OPTIONS),timeoutSeconds=10,cwd=native_java_cwd(),
        exitCode=None,timedOut=False,error=None,passed=False)
    def bounded(raw):
        data=raw if isinstance(raw,bytes) else (raw or '').encode('utf-8',errors='replace')
        return data[:JAVA_DIAGNOSTIC_BYTES].decode('utf-8',errors='ignore'),len(data)>JAVA_DIAGNOSTIC_BYTES
    # Exclusive creation also prevents rerunning a probe into an existing receipt.
    with receipt.open('x',encoding='utf-8') as stream:
        stdout=stderr=''
        try:
            result=execute(command,capture_output=True,text=True,timeout=10,check=False,cwd=value['cwd'])
            value['exitCode']=result.returncode;stdout=result.stdout;stderr=result.stderr
        except (OSError,subprocess.SubprocessError) as error:
            value['error']=type(error).__name__+': '+str(error)
            value['timedOut']=isinstance(error,subprocess.TimeoutExpired)
            value['exitCode']=getattr(error,'returncode',None)
            stdout=getattr(error,'stdout',None);stderr=getattr(error,'stderr',None)
        value['stdout'],value['stdoutTruncated']=bounded(stdout)
        value['stderr'],value['stderrTruncated']=bounded(stderr)
        java17=bool(re.search(r'version\s+"17(?:\.|\")',value['stdout']+value['stderr']))
        value['passed']=value['exitCode']==0 and value['error'] is None and java17
        value['reason']='JAVA17_READY' if value['passed'] else 'JAVA17_REQUIRED' \
            if value['exitCode']==0 and value['error'] is None else 'JAVA_STARTUP_FAILED'
        json.dump(value,stream,indent=2);stream.write('\n')
    return value


def capture(attempt,experiment,bootstrap,java,classpath,*,execute=subprocess.run,root=ROOT):
    attempt=Path(attempt).resolve();root=Path(root).resolve()
    if not attempt.is_relative_to(root/'results'):raise ValueError('owned results attempt required')
    run_relative=Path(experiment).resolve().relative_to(attempt).as_posix()
    value=inputs(attempt,run_relative,final_binding=False)
    audit=bound(attempt,'routing-audit');audit.mkdir()
    source=ROOT/'infrastructure/tests/KafkaLiveRoutingReader.java'
    preflight=audit/'java-preflight.json'
    startup=java_preflight(java,preflight,execute=execute)
    if not startup['passed']:
        raise ValueError('Java preflight failed; see routing-audit/java-preflight.json')
    cwd=startup['cwd']
    compiler=str(Path(java).with_name('javac')) if '/' in java or '\\' in java else shutil.which('javac')
    if not compiler:raise ValueError('Java 17 compiler unavailable')
    classes=audit/'classes';classes.mkdir()
    with (audit/'compile.log').open('x',encoding='utf-8') as log:
        execute([compiler,*['-J'+flag for flag in JAVA_VM_OPTIONS],'-cp',classpath,'-d',str(classes),str(source)],stdout=log,stderr=subprocess.STDOUT,
                text=True,timeout=60,check=True,cwd=cwd)
    snapshot=audit/'raw-broker-routing.jsonl'
    with snapshot.open('x',encoding='utf-8') as output,(audit/'reader.stderr').open('x',encoding='utf-8') as errors:
        execute([java,*JAVA_VM_OPTIONS,'-cp',str(classes)+(';' if __import__('os').name=='nt' else ':')+classpath,
            'KafkaLiveRoutingReader',bootstrap,value['parameters']['topic'],'570','1000000'],
            stdout=output,stderr=errors,text=True,timeout=600,check=True,cwd=cwd)
    result=verify_raw(value,snapshot)
    paths=value['paths']+[snapshot,preflight]
    report=dict(schemaVersion=1,scope=SCOPE,stage='AFTER_RUNNER_TERMINAL_AND_SOURCE_DRAIN_AFTER_RUNNER_CLEANUP',
        provesHorizonOrRecovery=False,runDirectory=run_relative,parameters=value['parameters'],
        readerSourceSha256=sha(source),readerMaximumRecords=MAX_RECORDS,readerTimeoutSeconds=600,
        helperVmOptions=list(JAVA_VM_OPTIONS),helperWorkingDirectory=cwd,
        inputs={p.relative_to(attempt).as_posix():sha(p) for p in paths},result=result)
    with (audit/'report.json').open('x',encoding='utf-8') as stream:json.dump(report,stream,indent=2);stream.write('\n')
    return dict(result,scope=SCOPE,provesHorizonOrRecovery=False)


def replay(attempt):
    attempt=Path(attempt).resolve();report_path=bound(attempt,'routing-audit/report.json');report=read(report_path)
    if type(report.get('schemaVersion')) is not int or report['schemaVersion']!=1 or report.get('scope')!=SCOPE \
            or report.get('provesHorizonOrRecovery') is not False \
            or report.get('readerMaximumRecords')!=MAX_RECORDS or report.get('readerTimeoutSeconds')!=600 \
            or report.get('stage')!='AFTER_RUNNER_TERMINAL_AND_SOURCE_DRAIN_AFTER_RUNNER_CLEANUP':
        raise ValueError('explicit routing-only post-run scope required')
    value=inputs(attempt,report['runDirectory'],final_binding=True)
    snapshot=bound(attempt,'routing-audit/raw-broker-routing.jsonl')
    preflight=bound(attempt,'routing-audit/java-preflight.json');startup=read(preflight)
    if startup.get('passed') is not True or startup.get('exitCode')!=0 or startup.get('timedOut') is not False \
            or startup.get('vmOptions')!=list(JAVA_VM_OPTIONS) or report.get('helperVmOptions')!=list(JAVA_VM_OPTIONS) \
            or not isinstance(startup.get('cwd'),str) or not startup['cwd'] \
            or report.get('helperWorkingDirectory')!=startup['cwd']:
        raise ValueError('successful bounded Java preflight required')
    paths=value['paths']+[snapshot,preflight]
    expected={p.relative_to(attempt).as_posix():sha(p) for p in paths}
    if report.get('inputs')!=expected or report.get('parameters')!=value['parameters'] \
            or report.get('readerSourceSha256')!=sha(ROOT/'infrastructure/tests/KafkaLiveRoutingReader.java'):
        raise ValueError('routing audit bound inputs changed')
    result=verify_raw(value,snapshot)
    if result!=report.get('result'):raise ValueError('routing audit claims differ from raw broker replay')
    return dict(result,scope=SCOPE,provesHorizonOrRecovery=False,inputFiles=paths+[report_path,attempt/'pilot-run.json'],inputs=expected)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('command',choices=('preflight','capture','replay'))
    parser.add_argument('--attempt',type=Path,required=True);parser.add_argument('--experiment',type=Path)
    parser.add_argument('--bootstrap');parser.add_argument('--java',default='java');parser.add_argument('--classpath')
    args=parser.parse_args(argv)
    try:
        if args.command=='preflight':
            attempt=args.attempt.resolve()
            if not attempt.is_relative_to(ROOT.resolve()/'results'):raise ValueError('owned results attempt required')
            result=java_preflight(args.java,bound(attempt,'java-preflight.json'))
            print(json.dumps(result));return 0 if result['passed'] else 2
        result=capture(args.attempt,args.experiment,args.bootstrap,args.java,args.classpath) if args.command=='capture' else replay(args.attempt)
        print(json.dumps({key:value for key,value in result.items() if key!='inputFiles'}));return 0 if result['passed'] else 2
    except (ValueError,TypeError,KeyError,OSError,subprocess.SubprocessError) as error:
        print(json.dumps(dict(passed=False,scope=SCOPE,provesHorizonOrRecovery=False,error=str(error))));return 2


if __name__=='__main__':raise SystemExit(main())
