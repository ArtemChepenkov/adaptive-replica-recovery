"""Independently qualify Task12 evidence, never trusting the combined driver PASS.

This verifies a past experiment; admissions remain bound to its old containers.
It does not admit a future topology or claim SLO/recovery performance advantage.
"""
import argparse
from collections import Counter
import csv
import hashlib
import importlib.util
import json
from pathlib import Path
import re

import yaml

ROOT = Path(__file__).resolve().parents[2]
MIB = 1048576


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _audit(lab, static, network, power_receipt):
    sources = {}

    def path(base, relative):
        candidate = base / relative
        require(candidate.resolve().is_relative_to(base.resolve()) and not candidate.is_symlink(),
                'INPUT_OUTSIDE_DECLARED_EVIDENCE_DIRECTORY')
        sources[str(candidate)] = sha(candidate)
        return candidate

    def read(base, relative):
        return json.loads(path(base, relative).read_text(encoding='utf-8-sig'))

    def text(base, relative):
        return path(base, relative).read_text(encoding='utf-8-sig')

    profiles = {}
    for kind in ('disk', 'network'):
        file = ROOT / f'infrastructure/profiles/v2-{kind}-only.yaml'
        sources[str(file)] = sha(file)
        profiles[kind] = yaml.safe_load(file.read_text())
    require(profiles['disk']['cpu'] == profiles['network']['cpu'] == {'cpus': 1.0}, 'PROFILE_CPU_NOT_ISOLATED')
    require(profiles['disk']['network'] == dict(egressMbit=None, ingressMbit=None, delayMs=0, jitterMs=0, lossPercent=0),
            'DISK_PROFILE_ALSO_CHANGES_NETWORK')
    require(profiles['network']['disk'] == dict(readMiBps=None, writeMiBps=None), 'NETWORK_PROFILE_ALSO_CHANGES_DISK')
    driver = read(lab, 'summary.json')
    require(driver.get('passed') is True and driver.get('exitCode') == 0
            and driver.get('cleanupTwice') is True and driver.get('runtimeEmpty') is True,
            'LAB_DRIVER_COMPLETION_UNCONFIRMED')

    disk = read(lab, 'disk-calibration/summary.json')
    admission = read(lab, 'admissions/v2-disk-only/admission.json')
    require(text(lab, 'disk-calibration-exit.txt').strip() == '0' and disk.get('success') is True
            and disk.get('matchedTarget') is True, 'DISK_CALIBRATION_NOT_PASSED')
    require(admission.get('success') is True and admission.get('profile') == 'v2-disk-only'
            and admission['profileSha256'] == sha(ROOT/'infrastructure/profiles/v2-disk-only.yaml'),
            'DISK_ADMISSION_OR_PROFILE_MISMATCH')
    require(admission['disk']['checks'] == disk['checks'] and admission['disk']['success'] is True,
            'DISK_ADMISSION_CHECKS_MISMATCH')
    expected = {(rw, bs) for rw in ('read', 'write', 'randread', 'randwrite') for bs in (4096, MIB)}
    require(len(disk['checks']) == 8 and {(c['rw'], c['blockSizeBytes']) for c in disk['checks']} == expected,
            'DISK_CHECK_SET_INCOMPLETE')
    for check in disk['checks']:
        direction = 'read' if check['rw'].endswith('read') else 'write'
        target = profiles['disk']['disk'][direction + 'MiBps']
        raw = read(lab, f"disk-calibration/broker-4-{check['rw']}-{check['blockSizeBytes']}.json")
        require(len(raw['jobs']) == 1, 'DISK_FIO_JOB_SET_CHANGED')
        job = raw['jobs'][0]
        rate = job[direction]['bw_bytes'] / MIB
        require(job['error'] == 0 and str(job['job options']['direct']) == '1'
                and job[direction]['runtime'] >= 59000 and check['passed'] is True
                and check['targetMiBps'] == target and abs(rate-check['meanMiBps']) < 1e-9
                and abs(rate-target)/target <= .1, 'RAW_DISK_MEASUREMENT_NOT_QUALIFIED')
    require(disk['cleanup']['success'] is True, 'DISK_CALIBRATION_CLEANUP_UNCONFIRMED')

    net = read(network, 'network-calibration-summary.json')
    net_admission = read(network, 'network-calibration/admission-snapshot.json')
    require(net.get('success') is True and net.get('matchedTarget') is True and net.get('runtimeSeconds', 0) >= 60
            and not net.get('unverifiedConstraints') and net['cleanup']['success'] is True,
            'HISTORICAL_NETWORK_MEASUREMENT_NOT_QUALIFIED')
    require(net_admission.get('success') is True and net_admission.get('profile') == 'v2-network-only'
            and net_admission['profileSha256'] == sha(ROOT/'infrastructure/profiles/v2-network-only.yaml')
            and net_admission['network']['checks'] == net['checks'], 'HISTORICAL_NETWORK_ADMISSION_MISMATCH')
    require(set(net_admission['brokers']) == {'broker-4'} and net_admission['hostIdentity'].get('bootId')
            and net_admission['hostIdentity'].get('dockerServerId') and net_admission['brokers']['broker-4'].get('containerId'),
            'HISTORICAL_NETWORK_IDENTITY_MISSING')
    require({c['direction'] for c in net['checks']} == {'egress','ingress'} and len(net['checks']) == 2,
            'NETWORK_DIRECTION_COVERAGE_INCOMPLETE')
    for check in net['checks']:
        require(check['passed'] is True and check['broker'] == 'broker-4' and check['targetMbit'] == 20 and check['runtimeSeconds'] >= 59
                and abs(check['meanMbit']-20)/20 <= .1, 'NETWORK_MEASUREMENT_OUTSIDE_TARGET')
        iperf = read(network, f"network-calibration/broker-4-{check['direction']}-client.json")
        received = iperf['end']['sum_received']
        require(received['seconds'] >= 59 and abs(received['bits_per_second']/1000000-check['meanMbit']) < 1e-9,
                'RAW_NETWORK_MEASUREMENT_MISMATCH')

    fixture = read(lab, 'fixture/fixture.json')
    verified = read(lab, 'fixture/fixture-verified.json')
    quota = read(lab, 'fixture/quota-audit-verified.json')
    measured = read(lab, 'fixture/measured-bytes-verified.json')
    seed = read(lab, 'fixture/producer-verified.json')
    environment = read(lab, 'fixture/environment-verified.json')
    for key in ('schemaVersion', 'scenario', 'clientId', 'clientQuotaMode', 'topics', 'logicalPayloadBytes'):
        require(fixture[key] == verified[key], 'VERIFIED_FIXTURE_CHANGED_DECLARATION')
    require(verified['schemaVersion'] == 2 and verified['clientQuotaMode'] == 'none'
            and quota['mode'] == 'none' and quota['liveCollected'] is True and quota['runtimeVerified'] is True
            and quota['effective']['complete'] is True and not quota['entries'] and quota['callbackClass'] is None
            and quota['effective']['clientId'] == verified['clientId']
            and set(quota['effective']['sources'].values()) == {'unlimited'}, 'LIVE_QUOTA_NONE_UNCONFIRMED')
    require(quota['physicalThrottleVerified'] is False, 'QUOTA_AUDIT_MISREPRESENTED_AS_THROTTLE_MEASUREMENT')
    require(seed['scope'] == 'FIXTURE_SEED_PRODUCER' and seed['clientId'] == verified['clientId']
            and seed['properties']['acks'] == 'all' and seed['properties']['enable.idempotence'] is True
            and seed['messageSizeBytes'] == verified['recordBytes'], 'SEED_PRODUCER_PASSPORT_MISMATCH')
    records = sum(topic['records'] for topic in verified['topics'])
    payload = records * verified['recordBytes']
    require(payload == verified['logicalPayloadBytes'] == verified['measuredPayloadBytes'] == measured['measuredPayloadBytes']
            and sum(v['records'] for v in measured['payloadReads'].values()) == records
            and sum(v['logBytes'] for v in measured['replicas']) == measured['measuredReplicaLogBytes'],
            'MEASURED_FIXTURE_BYTES_INCONSISTENT')
    require(f'Processed a total of {records} messages' in text(lab, 'fixture/read-final-recovery.log'),
            'SEED_CONSUMER_READ_UNCONFIRMED')
    expected_placement = {(topic['topic'], p['partition']):p['replicas'] for topic in verified['topics'] for p in topic['partitions']}
    actual = {(p['topic'],p['partition']):p for p in verified['actualPlacement']}
    require(set(actual) == set(expected_placement), 'PLACEMENT_PARTITIONS_MISMATCH')
    for key, replicas in expected_placement.items():
        require(actual[key]['replicas'] == replicas and set(actual[key]['isr']) == set(replicas), 'PLACEMENT_OR_ISR_MISMATCH')
    brokers = environment['brokers']
    require(set(brokers) == {f'broker-{i}' for i in range(1,7)}
            and all(b['cpu']['NanoCpus'] == 1000000000 for b in brokers.values())
            and admission['brokers']['broker-4']['containerId'] == brokers['broker-4']['containerId'],
            'KAFKA_CALIBRATION_CONTAINER_IDENTITY_MISMATCH')
    logs = text(lab, 'runtime/compose.log')
    require(all(re.search(rf'broker-{i}-1\s*\|.*Kafka version: 4\.0\.2', logs) for i in range(1,7)),
            'ACTUAL_BROKER_VERSION_NOT_EVIDENCED')

    saved_route = read(lab, 'live-routing-verified.json')
    session = saved_route['loadSessionId']
    require(re.fullmatch(r'[a-f0-9-]{36}', session) is not None, 'INVALID_SESSION_DIRECTORY')
    prefix = f'runtime/load-output/{session}'
    source = read(lab, prefix+'/source.json')
    completion = read(lab, prefix+'/completion.json')
    producer = read(lab, prefix+'/producer.json')
    require(all(s['loadSessionId'] == session and s['sourceInstanceId'] == saved_route['sourceInstanceId']
                for s in (source,completion,producer)) and completion['drainComplete'] is True,
            'LIVE_SOURCE_IDENTITY_OR_DRAIN_MISMATCH')
    require(producer['clientId'] == verified['clientId'] and producer['settingsAvailable'] is True
            and producer['settings']['enable.idempotence'] is True and producer['settings']['acks'] in ('all','-1')
            and producer['brokerRoutingVerified'] is False, 'LIVE_PRODUCER_OR_IMMUTABLE_PASSPORT_MISMATCH')
    routing = producer['routing']
    targets = routing['targetPartitions']
    require(routing['topic'] == source['load']['topic'] == saved_route['topic']
            and targets == source['load']['targetPartitions'] == saved_route['targetPartitions']
            and producer['messageSizeBytes'] == source['load']['messageSizeBytes']
            and all((routing['topic'],p) in expected_placement and verified['faultBroker'] in expected_placement[(routing['topic'],p)]
                    for p in targets), 'LIVE_TARGETS_NOT_IN_RECOVERING_PARTITION_PLAN')
    request_path = path(lab, prefix+'/requests.csv')
    with request_path.open(encoding='utf-8-sig',newline='') as handle:
        rows = list(csv.DictReader(handle))
    snapshot_path = path(lab, 'broker-routing.jsonl')
    snapshot = [json.loads(line) for line in snapshot_path.read_text().splitlines() if line.strip()]
    for expected in (request_path,snapshot_path):
        matching = [value for key,value in saved_route['inputs'].items()
                    if key.replace('\\','/').endswith(str(expected.relative_to(lab)).replace('\\','/'))]
        require(len(matching) == 1 and matching[0] == sha(expected), 'SAVED_ROUTING_INPUT_HASH_MISMATCH')
    spec = importlib.util.spec_from_file_location('task12_routing', ROOT/'infrastructure/tests/verify-live-routing.py')
    routing_module = importlib.util.module_from_spec(spec);spec.loader.exec_module(routing_module)
    planned = completion['counters']['planned']
    result = routing_module.verify(snapshot, rows, topic=routing['topic'], seed=source['seed'], partitions=targets,
        session=session, source=source['sourceInstanceId'], first_sequence=0, planned_count=planned)
    require(result['passed'] is True and saved_route['passed'] is True, 'LIVE_BROKER_ROUTING_NOT_QUALIFIED')
    for key in ('plannedCount','successfulRequests','matchingBrokerRecords','snapshotOffsetsExpected','snapshotOffsetsRead','ignoredOtherKeys'):
        require(result[key] == saved_route[key], 'SAVED_ROUTING_RESULT_MISMATCH')
    counts = Counter(row['outcome'] for row in rows)
    require(completion['counters']['completed'] == len(rows) == planned
            and completion['counters']['successful'] == counts['SUCCESS'], 'REQUEST_OUTCOME_COUNTS_MISMATCH')
    seed_offsets = read(lab,'fixture/seed-offsets.json')
    require(result['ignoredOtherKeys'] == sum(sum(v) for v in seed_offsets.values()) == records,
            'SEED_AND_LIVE_RECORD_COUNTS_MISMATCH')

    for name in ('cleanup-first.json','cleanup-second.json'):
        cleanup = read(lab, name)
        quotas = cleanup['details']['clientQuotas']
        require(cleanup['success'] is True and not cleanup['errors'] and quotas['complete'] is True
                and quotas['status'] in ('RESTORED','ALREADY_RESTORED') and not quotas.get('ownershipLost'),
                'DOUBLE_CLEANUP_OR_QUOTA_RESTORE_UNCONFIRMED')
    require(not text(lab,'runtime/remaining-docker-resources.txt').strip(), 'RUNTIME_RESOURCES_REMAIN')
    power = json.loads(power_receipt.read_text(encoding='utf-8-sig'))
    sources[str(power_receipt)] = sha(power_receipt)
    require(power['state'] == 'COMPLETED' and power['exitCode'] == 0 and power['executionStateReleased'] is True,
            'DRIVER_OR_POWER_FINALLY_UNCONFIRMED')
    before = text(lab,'runtime/platform-jars.sha256') + text(lab,'runtime/cruise-control-jar.sha256')
    after = text(lab,'jars-after.sha256')
    jar_hashes = lambda raw: [line.split()[0] for line in raw.splitlines() if line.strip()]
    require(jar_hashes(before) == jar_hashes(after) and len(jar_hashes(before)) == 3, 'JARS_CHANGED_DURING_AUDIT')
    fingerprint = read(lab,'runtime/source-fingerprint.json')
    require(fingerprint == read(lab,'runtime/source-fingerprint-after-build.json')
            and fingerprint['fileCount'] == len(fingerprint['sourceSha256']) > 0, 'SOURCES_CHANGED_DURING_RUNTIME_PREPARATION')
    canonical = json.dumps(fingerprint['sourceSha256'],sort_keys=True,ensure_ascii=False,separators=(',',':')).encode('utf-8')
    require(hashlib.sha256(canonical).hexdigest() == fingerprint['treeSha256'], 'ARCHIVED_SOURCE_MAP_DIGEST_MISMATCH')

    storage = read(static,'summary.json')
    require(storage['status'] == 'MEASURED' and storage['passed'] is True and storage['cleanup']['success'] is True
            and storage['kafkaTopologyAdmitted'] is False, 'STANDALONE_STATIC_STORAGE_PROBE_NOT_QUALIFIED')
    for direction,target in (('read',4),('write',2)):
        for mode in ('baseline','capped'):
            job = read(static,mode+'-'+direction+'.json')['jobs'][0]
            rate = job[direction]['bw_bytes']/MIB
            require(job['error'] == 0 and str(job['job options']['direct']) == '1' and job[direction]['runtime'] >= 59000
                    and abs(rate-storage[mode][direction]['meanMiBps']) < 1e-9, 'RAW_STATIC_STORAGE_MEASUREMENT_MISMATCH')
        require(storage['baseline'][direction]['meanMiBps'] >= 1.5*target
                and abs(storage['capped'][direction]['meanMiBps']-target)/target <= .2, 'STATIC_STORAGE_TARGET_NOT_MEASURED')
    device = read(static,'device.json')
    cap = next((line.split()[1:] for line in text(static,'capped-io-max.txt').splitlines() if line.split()[0] == device['device']), [])
    fields = dict(v.split('=',1) for v in cap)
    require(fields.get('rbps') == str(4*MIB) and fields.get('wbps') == str(2*MIB), 'STATIC_IO_MAX_READBACK_MISMATCH')
    baseline = read(static,'baseline-inspect.json'); capped = read(static,'capped-inspect.json')
    require(baseline['Image'] == capped['Image'] and baseline['HostConfig']['NanoCpus'] == capped['HostConfig']['NanoCpus'] == 1000000000
            and baseline['HostConfig']['NetworkMode'] == capped['HostConfig']['NetworkMode'] == 'none',
            'STATIC_BASELINE_CAP_ENVIRONMENT_MISMATCH')
    return dict(passed=True,scope='TASK12_TECHNICAL_FIXTURE_AND_RESOURCE_CLOSURE_NOT_EFFICACY',
        disk=dict(checks=8,maxDeviationPercent=max(c['deviationFraction'] for c in disk['checks'])*100,
                  mode='RUNTIME_DOCKER_API_ON_RUNNING_BROKER',admission=admission),
        historicalNetwork=dict(checks=net['checks'],admissionIdentity=net_admission,
                               futureTopologyAdmitted=False),
        standaloneStatic=dict(status=storage['status'],kafkaTopologyAdmitted=False),
        routing=result,requestOutcomes=dict(counts),seedRecords=records,logicalPayloadBytes=payload,
        sourceScope='ARCHIVED_BEFORE_AFTER_NOT_CURRENT_BINARY_ATTESTATION',
        jarSha256=jar_hashes(before),inputSha256=sources,
        verificationImplementation={str(p):sha(p) for p in (Path(__file__), ROOT/'infrastructure/tests/verify-live-routing.py')},
        limitations=['Admissions retain original host/container/device identities and do not admit a future topology',
                     'Routing matches successful writes; request errors are retained and are not proven data loss',
                     'Producer throttle diagnostics absent/unknown are not converted to zero',
                     'Single-PC resource calibration is not industrial-system equivalence or comparative method benefit'])


def audit(lab, static, network, power_receipt):
    try:
        return _audit(Path(lab),Path(static),Path(network),Path(power_receipt))
    except (OSError,ValueError,TypeError,KeyError,IndexError) as error:
        return dict(passed=False,scope='TASK12_TECHNICAL_FIXTURE_AND_RESOURCE_CLOSURE_NOT_EFFICACY',
                    reasons=[str(error)])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lab',type=Path,required=True)
    parser.add_argument('--static',type=Path,required=True)
    parser.add_argument('--network',type=Path,required=True)
    parser.add_argument('--power-receipt',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    require(not args.output.exists() and args.output.resolve().is_relative_to((ROOT/'results').resolve()),
            'Choose a NEW output under workspace results')
    result=audit(args.lab,args.static,args.network,args.power_receipt)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(result,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')
    print(json.dumps({key:result[key] for key in ('passed','scope')}|{'reasons':result.get('reasons',[])}))
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
