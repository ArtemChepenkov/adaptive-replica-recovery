"""Independent source polling: real HTTP timing, ownership and bounded shutdown."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading
import time
from argparse import Namespace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen

import pytest

SOURCE = Path(__file__).with_name('pilot_source_collector.py')
ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture
def subject(monkeypatch):
    spec = importlib.util.spec_from_file_location('pilot_source_collector_subject', SOURCE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if os.name != 'posix':
        monkeypatch.setattr(module, 'process_identity', lambda pid: dict(pid=pid, pgid=pid, startTicks='test-start'))
    return module

@pytest.fixture
def server():
    state = dict(status=200, delay=0, calls=[], cc_started=threading.Event(), cc_release=threading.Event(),
                 body=dict(schemaVersion=2,snapshotSequence=1), executor_calls=[])
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path=='/cc':
                state['cc_started'].set();state['cc_release'].wait(6)
                self.send_response(200);self.end_headers();self.wfile.write(b'{}');return
            if self.path=='/kafkacruisecontrol/state?json=true&verbose=true':
                state['executor_calls'].append(time.monotonic())
                self.send_response(state['status']);self.end_headers()
                self.wfile.write(b'{"ExecutorState":{"state":"NO_TASK_IN_PROGRESS"}}');return
            if self.path!='/api/load/v2/metrics/current':
                self.send_response(404);self.end_headers();return
            state['calls'].append(time.monotonic())
            time.sleep(state['delay'])
            body = state.get('raw',json.dumps(state['body']).encode())
            self.send_response(state['status']); self.end_headers()
            try: self.wfile.write(body)
            except (BrokenPipeError,ConnectionResetError,ConnectionAbortedError): pass
        def log_message(self,*args): pass
    http = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    threading.Thread(target=http.serve_forever,daemon=True).start()
    yield state, 'http://127.0.0.1:'+str(http.server_port)+'/api/load/v2/metrics/current'
    state['cc_release'].set();http.shutdown(); http.server_close()

def args(subject,tmp_path,url,period=.1,timeout=.08):
    parent = subject.process_identity(os.getpid())
    return Namespace(url=url, output=tmp_path, origin=time.monotonic_ns(), clock_id='lab:pilot-collector',
        parent_pid=parent['pid'],parent_start_ticks=parent['startTicks'], period=period,timeout=timeout,
        curl=shutil.which('curl.exe') or shutil.which('curl'))

def start(subject,config):
    done=threading.Event(); result=[]
    worker=threading.Thread(target=lambda:result.append(subject.run(config,done)))
    worker.start()
    return done,result,worker

def wait_for(predicate,timeout=3):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        if predicate(): return
        time.sleep(.01)
    raise AssertionError('condition not reached')

def records(tmp_path):
    p=tmp_path/'source-samples.jsonl'
    return [json.loads(v) for v in p.read_text().splitlines()] if p.exists() else []

def test_real_source_cadence_is_independent_of_delayed_other_collector(subject,server,tmp_path):
    state,url=server; cfg=args(subject,tmp_path,url,period=2,timeout=1.5)
    def slow_cc():
        with urlopen(url.replace('/api/load/v2/metrics/current','/cc'),timeout=7) as reply:reply.read()
    cc=threading.Thread(target=slow_cc);cc.start();assert state['cc_started'].wait(2)
    stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(state['calls'])>=3,timeout=5)
        assert cc.is_alive()
        gaps=[b-a for a,b in zip(state['calls'],state['calls'][1:])]
        assert min(gaps)>1.7 and max(gaps)<2.7
        assert len(records(tmp_path))>=2
    finally:
        stop.set();worker.join(3);state['cc_release'].set();cc.join(1)
    assert not worker.is_alive() and result==[0]
    receipt=json.loads((tmp_path/'source-collector-summary.json').read_text())
    assert receipt['helperClosed'] is True and receipt['stopRequested'] is True
    assert receipt['observerClockId']==cfg.clock_id and receipt['originNanos']==cfg.origin

def test_frames_use_actual_query_bounds_and_current_is_complete_json(subject,server,tmp_path):
    state,url=server; cfg=args(subject,tmp_path,url)
    stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(records(tmp_path))>=3)
        for row in records(tmp_path):
            assert 0<=row['observerStartElapsedNanos']<=row['observerElapsedNanos']<=time.monotonic_ns()-cfg.origin
            assert row['observerClockId']==cfg.clock_id and row['body']==state['body']
        assert json.loads((tmp_path/'source-current.json').read_text())==state['body']
    finally: stop.set(); worker.join(2)
    assert result==[0]

@pytest.mark.parametrize('status',[409,404,503])
def test_unavailable_http_is_typed_and_does_not_replace_current(subject,server,tmp_path,status):
    state,url=server; cfg=args(subject,tmp_path,url); state['status']=status
    stop,result,worker=start(subject,cfg)
    try: wait_for(lambda:len(records(tmp_path))>=1)
    finally: stop.set();worker.join(2)
    row=records(tmp_path)[0]
    assert row['body'] is None and row['httpStatus']==status
    assert row['unavailable']=='HTTP_STATUS_'+str(status)
    assert not (tmp_path/'source-current.json').exists()
    assert result==[0]

def test_timeout_no_overlapping_requests_or_catchup_burst_and_stop_drains(subject,server,tmp_path):
    state,url=server;state['delay']=.7;cfg=args(subject,tmp_path,url,period=.15,timeout=.1)
    stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(records(tmp_path))>=2)
        count=len(records(tmp_path));before=time.monotonic();stop.set();worker.join(1)
        assert not worker.is_alive() and time.monotonic()-before<.8
        frames=records(tmp_path)
        assert all(r['body'] is None for r in frames)
        # Server arrival includes variable curl startup/accept delay; cadence is
        # defined by the collector's actual request brackets in one clock.
        assert all(r['observerStartElapsedNanos']<r['observerElapsedNanos'] for r in frames)
        assert all((b['observerStartElapsedNanos']-a['observerStartElapsedNanos'])/1e9>=.13
                   for a,b in zip(frames,frames[1:]))
        assert all(a['observerElapsedNanos']<=b['observerStartElapsedNanos']
                   for a,b in zip(frames,frames[1:]))
        final=len(frames);time.sleep(.2);assert len(records(tmp_path))==final
    finally: stop.set();worker.join(2)
    assert result==[0]

@pytest.mark.parametrize('name',['source-samples.jsonl','source-current.json','source-collector-ready.json',
    'source-collector-summary.json','.source-collector.claim','source-collector.stop'])
def test_existing_owned_artifact_rejected_without_overwrite(subject,server,tmp_path,name):
    _,url=server; original=tmp_path/name;original.write_text('owned-before')
    cfg=args(subject,tmp_path,url)
    with pytest.raises((ValueError,FileExistsError)):subject.run(cfg,threading.Event())
    assert original.read_text()=='owned-before'

def test_second_worker_cannot_append_to_first_claim(subject,server,tmp_path):
    _,url=server;cfg=args(subject,tmp_path,url); stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:(tmp_path/'source-collector-ready.json').exists())
        with pytest.raises((ValueError,FileExistsError)):subject.run(cfg,threading.Event())
    finally:stop.set();worker.join(2)
    assert result==[0]

def test_parent_identity_mismatch_fails_before_network(subject,server,tmp_path):
    state,url=server;cfg=args(subject,tmp_path,url);cfg.parent_start_ticks='foreign-start'
    with pytest.raises(ValueError):subject.run(cfg,threading.Event())
    assert state['calls']==[]

def test_stop_file_is_owned_bounded_shutdown(subject,server,tmp_path):
    _,url=server;cfg=args(subject,tmp_path,url);stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(records(tmp_path))>=1)
        (tmp_path/'source-collector.stop').touch();worker.join(2)
    finally:stop.set();worker.join(2)
    assert result==[0]
    assert json.loads((tmp_path/'source-collector-summary.json').read_text())['stopReason']=='STOP_FILE'

def test_driver_starts_independent_source_before_post_and_stops_before_hash():
    text=(ROOT/'infrastructure/tests/run-coordinated-pilot.sh').read_text()
    assert 'pilot_source_collector.py' in text
    assert 'sample "$load/v2/metrics/current" source-samples.jsonl source' not in text
    start=text.index('\nstart_source_collector\n')
    assert start<text.index('bash "$ROOT/infrastructure/scripts/run-experiment.sh"')
    cleanup=text[text.index('cleanup() {'):]
    assert cleanup.index('stop_source_collector')<cleanup.index('stop_acceptance_runtime')<cleanup.index('hashes={')


@pytest.mark.parametrize('raw',[b'{invalid',b'[]',b'{"bad":NaN}'])
def test_invalid_json_never_becomes_source_current(subject,server,tmp_path,raw):
    state,url=server;state['raw']=raw;cfg=args(subject,tmp_path,url)
    stop,result,worker=start(subject,cfg)
    try:wait_for(lambda:len(records(tmp_path))>=1)
    finally:stop.set();worker.join(2)
    assert records(tmp_path)[0]['unavailable']=='INVALID_JSON'
    assert not (tmp_path/'source-current.json').exists()
    assert result==[0]


def test_failure_preserves_last_successful_atomic_current(subject,server,tmp_path):
    state,url=server;cfg=args(subject,tmp_path,url);stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:(tmp_path/'source-current.json').exists())
        expected=(tmp_path/'source-current.json').read_bytes();state['status']=503
        wait_for(lambda:any(r.get('httpStatus')==503 for r in records(tmp_path)))
        assert (tmp_path/'source-current.json').read_bytes()==expected
    finally:stop.set();worker.join(2)
    assert result==[0]


def test_parent_disappears_worker_reaps_and_records_failed_receipt(subject,server,tmp_path,monkeypatch):
    state,url=server;cfg=args(subject,tmp_path,url)
    original=subject.process_identity;gone=threading.Event()
    def identity(pid):return None if gone.is_set() and pid==cfg.parent_pid else original(pid)
    monkeypatch.setattr(subject,'process_identity',identity)
    stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(records(tmp_path))>=1);gone.set();worker.join(2)
    finally:stop.set();worker.join(2)
    assert result==[1] and not worker.is_alive()
    receipt=json.loads((tmp_path/'source-collector-summary.json').read_text())
    assert receipt['helperClosed'] is True and receipt['passed'] is False
    assert receipt['stopReason']=='PARENT_IDENTITY_LOST'


@pytest.mark.parametrize('period,timeout',[(2,2),(2,0),(3,1.5),(2,float('nan')),(True,.1)])
def test_nonbounded_timing_is_rejected(subject,server,tmp_path,period,timeout):
    state,url=server;cfg=args(subject,tmp_path,url,period,timeout)
    with pytest.raises(ValueError):subject.run(cfg,threading.Event())
    assert not state['calls'] and not (tmp_path/'.source-collector.claim').exists()


def test_late_request_completion_after_stop_is_not_published(subject,server,tmp_path):
    state,url=server;state['delay']=.7;cfg=args(subject,tmp_path,url,period=2,timeout=1.5)
    stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(state['calls'])==1);stop.set();worker.join(1)
        assert not worker.is_alive() and records(tmp_path)==[]
        time.sleep(.8);assert records(tmp_path)==[]
    finally:stop.set();worker.join(2)
    assert result==[0]


@pytest.mark.parametrize('kind',['source','executor'])
@pytest.mark.parametrize('mode',['normal-stop','parent-loss','start-fails','early-pid-exit'])
def test_real_linux_driver_process_identity_and_cleanup_without_kafka(tmp_path,mode,kind):
    def linux(path):
        value=Path(path).as_posix()
        return '/mnt/'+value[0].lower()+value[2:] if os.name=='nt' else value
    # WSL's stdlib Python runs only the real helper and extracted production lifecycle functions.
    script=r'''import ctypes,json,os,signal,subprocess,sys,threading,time
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
base,root,mode,kind=Path(sys.argv[1]),Path(sys.argv[2]),sys.argv[3],sys.argv[4]
ctypes.CDLL(None).prctl(36,1,0,0,0) # reap an adopted helper if its owning shell disappears
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        endpoint='/api/load/v2/metrics/current' if kind=='source' else '/kafkacruisecontrol/state?json=true&verbose=true'
        if self.path!=endpoint:
            self.send_response(404);self.end_headers();return
        time.sleep(.2)
        self.send_response(200);self.end_headers()
        try:self.wfile.write(b'{"schemaVersion":2,"snapshotSequence":1}' if kind=='source' else b'{"ExecutorState":{"state":"NO_TASK_IN_PROGRESS"}}')
        except (BrokenPipeError,ConnectionResetError):pass
    def log_message(self,*args):pass
http=ThreadingHTTPServer(('127.0.0.1',0),Handler)
threading.Thread(target=http.serve_forever,daemon=True).start()
source=(root/'infrastructure/tests/run-coordinated-pilot.sh').read_text()
functions=source[source.index('source_collector_alive() {'):source.index('stop_observer() {')]
if mode=='start-fails':(base/(kind+'-current.json')).write_text('prior-owner')
shell='set -eu\n'+functions+'\nstart_'+kind+'_collector\n'
if mode=='normal-stop':shell+='sleep .3\nstop_'+kind+'_collector\n'
env=dict(os.environ,PYTHON=sys.executable,ROOT=str(root),output=str(base),
    load='http://127.0.0.1:'+str(http.server_port)+'/api/load',origin=str(time.monotonic_ns()),
    cc='http://127.0.0.1:'+str(http.server_port)+'/kafkacruisecontrol',
    COMPOSE_PROJECT_NAME='fake-owned',source_collector_pid='',source_collector_ticks='',executor_collector_pid='',executor_collector_ticks='')
if mode=='early-pid-exit':
    wrapper=base/'early-exit-python'
    wrapper.write_text('#!/bin/bash\nif [[ "$1" == *pilot_source_collector.py ]]; then exit 17; fi\nsleep .2\nexec '+sys.executable+' "$@"\n')
    wrapper.chmod(0o700);env['PYTHON']=str(wrapper)
process=subprocess.Popen(['bash','-c',shell],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
try:
    out,err=process.communicate(timeout=15)
    if mode in ('start-fails','early-pid-exit'):
        assert process.returncode!=0,(out,err)
        assert b'FileNotFoundError' not in err and b'Traceback' not in err,err
        if mode=='start-fails':assert (base/(kind+'-current.json')).read_text()=='prior-owner'
    else:
        assert process.returncode==0,(out,err)
        ready=json.loads((base/(kind+'-collector-ready.json')).read_text())
        until=time.monotonic()+3
        while not (base/(kind+'-collector-summary.json')).exists() and time.monotonic()<until:time.sleep(.02)
        receipt=json.loads((base/(kind+'-collector-summary.json')).read_text())
        assert ready['pid']==ready['pgid'] and ready['parentPid']==process.pid
        assert receipt['helperClosed'] is True and receipt['childProcessesReaped'] is True
        if mode=='normal-stop':
            assert receipt['passed'] is True and receipt['stopReason']=='STOP_FILE'
            frames=[json.loads(line) for line in (base/(kind+'-samples.jsonl')).read_text().splitlines()]
            assert any(row.get('httpStatus')==200 and isinstance(row.get('body'),dict) for row in frames),frames
            current=json.loads((base/(kind+'-current.json')).read_text())
            assert current.get('schemaVersion')==2 if kind=='source' else current['ExecutorState']['state']=='NO_TASK_IN_PROGRESS'
            cleanup=json.loads((base/(kind+'-collector-process-cleanup.json')).read_text())
            assert cleanup['processGroupGone'] is True and cleanup['exitCode']==0
        else:
            assert receipt['passed'] is False and receipt['stopReason']=='PARENT_IDENTITY_LOST'
            os.waitpid(ready['pid'],0)
        try:os.killpg(ready['pgid'],0)
        except ProcessLookupError:pass
        else:raise AssertionError('owned collector group survived')
    print(json.dumps(dict(mode=mode,kind=kind,passed=True,sourceOnlyFakeHTTP=True)))
finally:
    if process.poll() is None:process.kill();process.wait(timeout=2)
    ready_path=base/(kind+'-collector-ready.json')
    if ready_path.exists():
        ready=json.loads(ready_path.read_text())
        try:os.killpg(ready['pgid'],signal.SIGKILL)
        except ProcessLookupError:pass
        try:os.waitpid(ready['pid'],os.WNOHANG)
        except ChildProcessError:pass
    http.shutdown();http.server_close()
'''
    command=['wsl','-d','Ubuntu','--exec','python3','-',linux(tmp_path),linux(ROOT),mode,kind] if os.name=='nt' else [
        sys.executable,'-',str(tmp_path),str(ROOT),mode,kind]
    result=subprocess.run(command,input=script,capture_output=True,text=True,timeout=25)
    assert result.returncode==0,result.stdout+result.stderr
    assert json.loads(result.stdout)['passed'] is True


@pytest.mark.parametrize('wrong_path',['/v2/metrics/current','/api/load/metrics/current','/api/load/v2/current'])
def test_nonproduction_source_endpoint_rejected_before_claim(subject,server,tmp_path,wrong_path):
    state,url=server;cfg=args(subject,tmp_path,url.replace('/api/load/v2/metrics/current',wrong_path))
    stopped=threading.Event();stopped.set()
    with pytest.raises(ValueError,match='source URL'):subject.run(cfg,stopped)
    assert state['calls']==[] and not (tmp_path/'.source-collector.claim').exists()



def test_executor_role_has_independent_cadence_and_owned_artifacts(subject,server,tmp_path):
    state,url=server;cfg=args(subject,tmp_path,url.replace('/api/load/v2/metrics/current','/kafkacruisecontrol/state?json=true&verbose=true'),period=2,timeout=1.5)
    cfg.kind='executor'
    (tmp_path/'.source-collector.claim').write_text('independent source owner')
    def slow_other():
        with urlopen(url.replace('/api/load/v2/metrics/current','/cc'),timeout=7) as reply:reply.read()
    other=threading.Thread(target=slow_other);other.start();assert state['cc_started'].wait(2)
    stop,result,worker=start(subject,cfg)
    try:
        wait_for(lambda:len(state['executor_calls'])>=3,timeout=5)
        assert other.is_alive()
        assert max(b-a for a,b in zip(state['executor_calls'],state['executor_calls'][1:]))<2.7
        frames=[json.loads(line) for line in (tmp_path/'executor-samples.jsonl').read_text().splitlines()]
        assert frames and all(row['body']['ExecutorState']['state']=='NO_TASK_IN_PROGRESS' for row in frames)
        assert all(row['observerStartElapsedNanos']<row['observerElapsedNanos'] for row in frames)
        assert json.loads((tmp_path/'executor-current.json').read_text())['ExecutorState']['state']=='NO_TASK_IN_PROGRESS'
    finally:stop.set();worker.join(3);state['cc_release'].set();other.join(1)
    assert result==[0]
    receipt=json.loads((tmp_path/'executor-collector-summary.json').read_text())
    assert receipt['provenance']=='INDEPENDENT_EXECUTOR_HTTP_COLLECTOR_V1' and receipt['helperClosed']
    assert (tmp_path/'.source-collector.claim').read_text()=='independent source owner'
    assert not (tmp_path/'source-samples.jsonl').exists()


@pytest.mark.parametrize('bad_url',[
    '/kafkacruisecontrol/state?json=true',
    '/kafkacruisecontrol/state?json=true&verbose=false',
    '/api/load/v2/metrics/current',
    '/kafkacruisecontrol/rebalance?json=true&verbose=true'])
def test_executor_role_rejects_non_readonly_production_endpoint(subject,server,tmp_path,bad_url):
    state,url=server;cfg=args(subject,tmp_path,url.replace('/api/load/v2/metrics/current',bad_url));cfg.kind='executor'
    done=threading.Event();done.set()
    with pytest.raises(ValueError):subject.run(cfg,done)
    assert not list(tmp_path.iterdir()) and not state['executor_calls']


def test_executor_negative_http_retains_typed_diagnostics_in_legacy_unknown_frame(subject,server,tmp_path):
    state,url=server;state['status']=503
    cfg=args(subject,tmp_path,url.replace('/api/load/v2/metrics/current','/kafkacruisecontrol/state?json=true&verbose=true'));cfg.kind='executor'
    stop,result,worker=start(subject,cfg)
    try:wait_for(lambda:(tmp_path/'executor-samples.jsonl').exists() and (tmp_path/'executor-samples.jsonl').stat().st_size>0)
    finally:stop.set();worker.join(2)
    row=json.loads((tmp_path/'executor-samples.jsonl').read_text().splitlines()[0])
    assert row['body'] is None and row['unavailable']=='HTTP_REQUEST_FAILED'
    assert row['httpUnavailableReason']=='HTTP_STATUS_503' and row['httpStatus']==503
    assert not (tmp_path/'executor-current.json').exists() and result==[0]


def test_driver_collects_executor_independently_before_post_until_cleanup():
    text=(ROOT/'infrastructure/tests/run-coordinated-pilot.sh').read_text()
    assert 'sample "$cc/state?json=true&verbose=true" executor-samples.jsonl executor' not in text
    assert text.index('\nstart_executor_collector\n')<text.index('bash "$ROOT/infrastructure/scripts/run-experiment.sh"')
    cleanup=text[text.index('cleanup() {'):]
    assert cleanup.index('stop_executor_collector')<cleanup.index('stop_acceptance_runtime')<cleanup.index('hashes={')
