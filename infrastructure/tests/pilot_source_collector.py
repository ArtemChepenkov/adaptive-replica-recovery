#!/usr/bin/env python3
"""Owned independent source/executor HTTP samplers; no recovery actuators or clock rewriting."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import threading
import time
from urllib.parse import urlsplit

PROVENANCE = 'INDEPENDENT_SOURCE_HTTP_COLLECTOR_V1'
MAX_BODY_BYTES = 4 * 1024 * 1024
OWNED = ('source-samples.jsonl', 'source-current.json', '.source-collector.claim',
         'source-collector-ready.json', 'source-collector-summary.json', 'source-collector.stop')


def process_identity(pid):
    """Linux start ticks prevent an unrelated recycled PID from becoming the owner."""
    try:
        fields = Path('/proc',str(pid),'stat').read_text().rsplit(')',1)[1].split()
        return dict(pid=int(pid),pgid=int(fields[2]),startTicks=fields[19])
    except (OSError,ValueError,IndexError):
        return None


def _atomic_json(path, value):
    temporary = path.with_name('.'+path.name+'.'+str(os.getpid())+'.tmp')
    try:
        with temporary.open('x',encoding='utf-8') as stream:
            stream.write(json.dumps(value,allow_nan=False,separators=(',',':'))+'\n')
            stream.flush()
        os.replace(temporary,path)
    finally:
        temporary.unlink(missing_ok=True)


def _reject_constant(value):
    raise ValueError('non-finite JSON value: '+value)


def _request(args, stopping):
    """curl has a total deadline; cancellation also reaps its child before returning."""
    command=[args.curl,'--noproxy','127.0.0.1','--silent','--show-error','--max-time',str(args.timeout),
             '--connect-timeout',str(args.timeout),'--max-filesize',str(MAX_BODY_BYTES),
             '--header','Accept: application/json','--write-out','\n%{http_code}','--',args.url]
    child=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    deadline=time.monotonic()+args.timeout+.3
    try:
        while True:
            if stopping():
                return None
            remaining=deadline-time.monotonic()
            if remaining<=0:
                return dict(body=None,unavailable='HTTP_DEADLINE_EXCEEDED')
            try:
                raw,errors=child.communicate(timeout=min(.05,remaining))
                break
            except subprocess.TimeoutExpired:
                pass
        body,separator,status=raw.rpartition(b'\n')
        code=int(status) if separator and status.isdigit() else None
        if child.returncode:
            return dict(body=None,unavailable='HTTP_REQUEST_FAILED',httpStatus=code,
                        transportExitCode=child.returncode,error=errors.decode(errors='replace')[:2048])
        if code!=200:
            return dict(body=None,unavailable='HTTP_STATUS_'+str(code),httpStatus=code)
        if len(body)>MAX_BODY_BYTES:
            return dict(body=None,unavailable='HTTP_BODY_TOO_LARGE',httpStatus=code)
        try:
            document=json.loads(body,parse_constant=_reject_constant)
            if not isinstance(document,dict):raise ValueError('source response must be an object')
        except (ValueError,UnicodeDecodeError) as error:
            return dict(body=None,unavailable='INVALID_JSON',httpStatus=code,error=str(error)[:2048])
        return dict(body=document,httpStatus=code)
    finally:
        if child.poll() is None:
            child.terminate()
            try:child.communicate(timeout=.3)
            except subprocess.TimeoutExpired:
                child.kill();child.communicate(timeout=.3)
        else:
            child.communicate()


def run(args, stop_event):
    kind=getattr(args,'kind','source')
    if kind not in ('source','executor'):raise ValueError('unknown collector kind')
    owned=tuple(name.replace('source',kind,1) for name in OWNED)
    parsed=urlsplit(args.url)
    endpoint_ok=(parsed.path=='/api/load/v2/metrics/current' and not parsed.query) if kind=='source' else (
        parsed.path=='/kafkacruisecontrol/state' and parsed.query=='json=true&verbose=true')
    if parsed.scheme!='http' or parsed.hostname!='127.0.0.1' or parsed.username or parsed.password \
            or not endpoint_ok or parsed.fragment:
        raise ValueError(kind+' URL must be its exact local read-only production endpoint')
    if type(args.origin) is not int or args.origin<0 or args.origin>time.monotonic_ns() \
            or not isinstance(args.clock_id,str) or not args.clock_id:
        raise ValueError('valid shared monotonic origin and clock identity required')
    if not all(isinstance(v,(float,int)) and not isinstance(v,bool) and math.isfinite(v)
               for v in (args.period,args.timeout)) or not 0<args.timeout<args.period<=2:
        raise ValueError('finite timeout < period <= 2 seconds required')
    if args.timeout>1.5:raise ValueError('source request timeout must not exceed 1.5 seconds')
    if type(args.parent_pid) is not int or args.parent_pid<=0:raise ValueError('positive parent PID required')
    parent=process_identity(args.parent_pid)
    identity=process_identity(os.getpid())
    if identity is None or parent is None or parent['startTicks']!=args.parent_start_ticks:
        raise ValueError('live owned parent identity required')
    output=Path(args.output)
    for component in (output,*output.parents):
        if component.is_symlink() or getattr(component,'is_junction',lambda:False)():
            raise ValueError('collector output must not traverse symlinks or junctions')
    if not output.is_dir():raise ValueError('existing attempt directory required')
    if any((output/name).exists() or (output/name).is_symlink() for name in owned):
        raise ValueError('fresh exclusively owned source artifacts required')
    common=dict(schemaVersion=1,provenance=PROVENANCE if kind=='source' else 'INDEPENDENT_EXECUTOR_HTTP_COLLECTOR_V1',collectorKind=kind,observerClockId=args.clock_id,originNanos=args.origin,
        **identity,parentPid=args.parent_pid,parentStartTicks=args.parent_start_ticks,url=args.url,
        periodSeconds=args.period,timeoutSeconds=args.timeout,
        sourceSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    # Never unlink the claim: even a closed collector must not be silently restarted in an attempt.
    with (output/('.'+kind+'-collector.claim')).open('x',encoding='utf-8') as claim:
        claim.write(json.dumps(common)+'\n');claim.flush()
    count=failures=started=cancelled=0;reason=None;failure=None
    def stopping():
        nonlocal reason
        if stop_event.is_set():reason='STOP_EVENT'
        elif (output/(kind+'-collector.stop')).exists():reason='STOP_FILE'
        else:
            owner=process_identity(args.parent_pid)
            if owner is None or owner['startTicks']!=args.parent_start_ticks:reason='PARENT_IDENTITY_LOST'
        return reason is not None
    try:
        journal=os.open(output/(kind+'-samples.jsonl'),os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_APPEND,0o600)
        with os.fdopen(journal,'w',encoding='utf-8',newline='\n') as stream:
            _atomic_json(output/(kind+'-collector-ready.json'),dict(common,ready=True))
            next_query=time.monotonic()
            while not stopping():
                remaining=next_query-time.monotonic()
                if remaining>0:
                    stop_event.wait(min(.05,remaining));continue
                before=time.monotonic_ns()-args.origin
                started+=1
                result=_request(args,stopping)
                after=time.monotonic_ns()-args.origin
                if result is None or stopping():
                    cancelled+=1;break
                if kind=='executor' and result['body'] is None:
                    result=dict(result,httpUnavailableReason=result['unavailable'],unavailable='HTTP_REQUEST_FAILED')
                frame=dict(observerClockId=args.clock_id,observerStartElapsedNanos=before,
                           observerElapsedNanos=after,**result)
                stream.write(json.dumps(frame,allow_nan=False,separators=(',',':'))+'\n');stream.flush()
                count+=1;failures+=int(result['body'] is None)
                if result['body'] is not None:_atomic_json(output/(kind+'-current.json'),result['body'])
                next_query+=args.period
                # Missed deadlines are skipped, never replayed in a catch-up burst.
                if next_query<=time.monotonic():next_query=time.monotonic()+args.period
    except Exception as error:
        failure=type(error).__name__+': '+str(error)
        reason='COLLECTOR_FAILURE'
    passed=failure is None and reason in ('STOP_FILE','STOP_EVENT')
    _atomic_json(output/(kind+'-collector-summary.json'),dict(common,passed=passed,helperClosed=True,
        stopRequested=reason in ('STOP_FILE','STOP_EVENT'),stopReason=reason,samples=count,
        unavailableSamples=failures,startedQueries=started,cancelledQueries=cancelled,childProcessesReaped=True,
        error=failure,exitCode=0 if passed else 1,
        closedElapsedNanos=time.monotonic_ns()-args.origin))
    return 0 if passed else 1


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kind',choices=('source','executor'),default='source')
    parser.add_argument('--url',required=True);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--origin',type=int,required=True);parser.add_argument('--clock-id',required=True)
    parser.add_argument('--parent-pid',type=int,required=True);parser.add_argument('--parent-start-ticks',required=True)
    parser.add_argument('--period',type=float,default=2);parser.add_argument('--timeout',type=float,default=1.5)
    parser.add_argument('--curl',default='curl')
    args=parser.parse_args(argv)
    if os.name!='posix' or args.parent_pid!=os.getppid():parser.error('Linux and the actual parent PID required')
    stopped=threading.Event()
    for name in (signal.SIGTERM,signal.SIGINT):signal.signal(name,lambda *_:stopped.set())
    try:return run(args,stopped)
    except (OSError,ValueError) as error:parser.exit(2,str(error)+'\n')

if __name__=='__main__':raise SystemExit(main())
