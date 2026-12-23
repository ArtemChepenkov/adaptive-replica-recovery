#!/usr/bin/env python3
"""Measure startup-only io limits on an isolated volume; never mutate host cgroups.

This is a storage capability probe, not admission of a running Kafka topology.
Exit 0 = measured, 3 = NOT_ADMITTED, 1 = failed (including cleanup failure).
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
import uuid

import yaml

ROOT = Path(__file__).resolve().parents[2]
LABEL = 'replica-recovery.static-disk-owner'
MIB = 1048576


class NotAdmitted(RuntimeError):
    pass


class StartupRejected(RuntimeError):
    pass


def save(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')


def io_limits(raw, device):
    matches = [line.split()[1:] for line in raw.splitlines() if line.split() and line.split()[0] == device]
    if len(matches) != 1:
        return None
    return dict(item.split('=', 1) for item in matches[0])


def measurement(raw, direction, seconds):
    jobs = json.loads(raw)['jobs']
    if len(jobs) != 1 or jobs[0].get('error') != 0:
        raise ValueError('fio must return one successful job')
    reading = jobs[0][direction]
    rate = float(reading['bw_bytes']) / MIB
    duration = float(reading['runtime']) / 1000
    if not math.isfinite(rate) or rate <= 0 or duration < seconds - 1:
        raise ValueError('fio did not produce a positive complete measurement')
    return dict(meanMiBps=rate, runtimeSeconds=duration, direct=True)


def assess(baseline, capped, targets, tolerance=.2):
    checks = {}
    for direction in ('read', 'write'):
        target = targets[direction]
        before, after = baseline[direction]['meanMiBps'], capped[direction]['meanMiBps']
        deviation = abs(after - target) / target
        checks[direction] = dict(targetMiBps=target, baselineMiBps=before, cappedMiBps=after,
                                 deviationFraction=deviation, baselineAboveTarget=before >= 1.5 * target,
                                 passed=before >= 1.5 * target and deviation <= tolerance)
    return checks


class Probe:
    def __init__(self, output, runner=subprocess.run):
        self.output, self.runner = output, runner
        self.token = uuid.uuid4().hex
        self.volume = 'v2-static-disk-' + self.token
        self.names = [self.volume + '-baseline', self.volume + '-capped']

    def docker(self, *args, timeout=30, check=True):
        result = self.runner(['docker', *map(str, args)], capture_output=True, text=True, timeout=timeout)
        self.last_result = result
        with (self.output / 'commands.jsonl').open('a') as handle:
            handle.write(json.dumps(dict(arguments=list(map(str, args)), exitCode=result.returncode,
                                         stdout=result.stdout, stderr=result.stderr)) + '\n')
        if check and result.returncode:
            raise RuntimeError(f'Docker {args[0]} failed: {result.stderr or result.stdout}')
        return result.stdout.strip()

    def inspect(self, kind, name):
        return json.loads(self.docker(kind, 'inspect', name))[0] if kind == 'volume' else json.loads(self.docker('inspect', name))[0]

    def start(self, name, image, lifetime, caps=None):
        arguments = ['run', '--pull=never', '-d', '--name', name, '--label', LABEL + '=' + self.token,
                     '--cpus', '1', '--network', 'none', '--cgroupns', 'private', '-u', '0',
                     '--mount', f'type=volume,source={self.volume},target=/var/lib/kafka/data']
        if caps:
            device, targets = caps
            for direction in ('read', 'write'):
                arguments += ['--device-' + direction + '-bps', f'{device}:{int(targets[direction] * MIB)}']
        try:
            self.docker(*arguments, '--entrypoint', 'sleep', image, str(lifetime))
        except RuntimeError as error:
            raise StartupRejected(str(error)) from error
        info = self.inspect('container', name)
        save(self.output / (name.rsplit('-', 1)[-1] + '-inspect.json'), info)
        if info['Config'].get('Labels', {}).get(LABEL) != self.token:
            raise RuntimeError('Container ownership mismatch')
        if info['HostConfig']['NanoCpus'] != 1000000000 or info['HostConfig']['NetworkMode'] != 'none':
            raise RuntimeError('CPU/network isolation not confirmed')
        return info

    def execute(self, name, *args, timeout=30):
        return self.docker('exec', name, *args, timeout=timeout)

    def fio(self, name, label, direction, seconds, prepare=False):
        filename = '/var/lib/kafka/data/static-disk-probe.bin'
        arguments = ['fio', '--name=' + label, '--filename=' + filename, '--size=256m',
                     '--rw=' + direction, '--bs=1m', '--ioengine=psync', '--iodepth=1',
                     '--direct=1', '--numjobs=1', '--output-format=json', '--end_fsync=1']
        if not prepare:
            arguments += ['--allow_file_create=0', '--time_based=1', '--runtime=' + str(seconds), '--ramp_time=3']
        limit = 120 if prepare else seconds + 35
        before = self.execute(name, 'cat', '/sys/fs/cgroup/io.stat')
        raw = self.execute(name, 'timeout', str(limit), *arguments, timeout=limit + 10)
        (self.output / (label + '.json')).write_text(raw + '\n')
        after = self.execute(name, 'cat', '/sys/fs/cgroup/io.stat')
        save(self.output / (label + '-io-stat.json'), dict(before=before, after=after))
        if prepare:
            if any(job.get('error') != 0 for job in json.loads(raw)['jobs']):
                raise RuntimeError('fio prepare failed')
            return None
        return measurement(raw, direction, seconds)

    def cleanup(self):
        errors = []
        for kind, name in [('container', n) for n in self.names] + [('volume', self.volume)]:
            try:
                raw = self.docker('volume' if kind == 'volume' else 'container', 'inspect', name, check=False)
                if self.last_result.returncode:
                    if not re.search(r'[Nn]o such (?:container|volume|object)', self.last_result.stderr):
                        raise RuntimeError('Cannot verify resource absence: ' + self.last_result.stderr)
                    continue
                info = json.loads(raw)[0]
                labels = info.get('Labels', {}) if kind == 'volume' else info['Config'].get('Labels', {})
                if labels.get(LABEL) != self.token:
                    raise RuntimeError('Ownership mismatch; resource not removed: ' + name)
                self.docker('volume', 'rm', name) if kind == 'volume' else self.docker('rm', '-f', name)
                remaining = self.docker('volume' if kind == 'volume' else 'container', 'inspect', name, check=False)
                if (self.last_result.returncode == 0 or
                        not re.search(r'[Nn]o such (?:container|volume|object)', self.last_result.stderr)):
                    raise RuntimeError('Resource still exists: ' + name)
            except Exception as error:
                errors.append(str(error))
        return dict(success=not errors, errors=errors)

    def run(self, image, targets, seconds):
        # Inspect is local-only; docker run is explicitly --pull=never.
        save(self.output / 'image-inspect.json', json.loads(self.docker('image', 'inspect', image)))
        (self.output / 'docker-version.json').write_text(self.docker('version', '--format', '{{json .}}'))
        self.docker('volume', 'create', '--label', LABEL + '=' + self.token, self.volume)
        volume = self.inspect('volume', self.volume)
        if volume.get('Labels', {}).get(LABEL) != self.token:
            raise RuntimeError('Volume ownership mismatch')
        save(self.output / 'volume-inspect.json', volume)
        first = self.names[0]
        info = self.start(first, image, max(600, seconds * 5 + 180))
        device = json.loads(self.execute(first, 'python3', '-c',
            'import os,json;d=os.stat("/var/lib/kafka/data").st_dev;'
            'print(json.dumps({"device":str(os.major(d))+":"+str(os.minor(d)), '
            '"bootId":open("/proc/sys/kernel/random/boot_id").read().strip()}))'))
        try:
            raw = self.execute(first, 'cat', '/sys/dev/block/' + device['device'] + '/uevent')
        except RuntimeError as error:
            raise NotAdmitted('Data-volume device is not exposed through /sys/dev/block: ' + str(error)) from error
        devname = next((line[8:] for line in raw.splitlines() if line.startswith('DEVNAME=')), None)
        if not devname or not re.fullmatch(r'[A-Za-z0-9/_-]+', devname):
            raise NotAdmitted('Actual data-volume block-device path is unavailable')
        device['devicePath'] = '/dev/' + devname
        device['runtimeIoMaxWritable'] = self.execute(first, 'python3', '-c',
            'import os;print(os.access("/sys/fs/cgroup/io.max",os.W_OK))') == 'True'
        save(self.output / 'device.json', device)
        try:
            initial = self.execute(first, 'cat', '/sys/fs/cgroup/io.max')
        except RuntimeError as error:
            raise NotAdmitted('Cgroup-v2 io.max readback is unavailable: ' + str(error)) from error
        (self.output / 'baseline-io-max.txt').write_text(initial)
        baseline_limits = io_limits(initial, device['device']) or {}
        if any(baseline_limits.get(k, 'max') != 'max' for k in ('rbps', 'wbps')):
            raise NotAdmitted('Baseline already has a finite disk cap')
        self.fio(first, 'prepare', 'write', seconds, prepare=True)
        baseline = {d:self.fio(first, 'baseline-' + d, d, seconds) for d in ('read', 'write')}
        self.docker('rm', '-f', first)
        try:
            self.start(self.names[1], image, max(600, seconds * 3 + 120), (device['devicePath'], targets))
        except StartupRejected as error:
            raise NotAdmitted('Docker rejected startup-only disk cap: ' + str(error)) from error
        try:
            current = self.execute(self.names[1], 'cat', '/sys/fs/cgroup/io.max')
        except RuntimeError as error:
            raise NotAdmitted('Startup io.max readback is unavailable: ' + str(error)) from error
        (self.output / 'capped-io-max.txt').write_text(current)
        limits = io_limits(current, device['device'])
        if limits is None or any(limits.get(k) != str(int(targets[d] * MIB)) for d,k in [('read','rbps'),('write','wbps')]):
            raise NotAdmitted('Startup request was not confirmed by actual io.max for the data device')
        capped = {d:self.fio(self.names[1], 'capped-' + d, d, seconds) for d in ('read', 'write')}
        checks = assess(baseline, capped, targets)
        return dict(status='MEASURED' if all(c['passed'] for c in checks.values()) else 'NOT_ADMITTED',
                    checks=checks, baseline=baseline, capped=capped, runtimeIoMaxWritable=device['runtimeIoMaxWritable'],
                    reason=None if all(c['passed'] for c in checks.values()) else 'Measured throughput/baseline did not qualify',
                    staticStartupReadbackVerified=True, kafkaTopologyAdmitted=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile', required=True, choices=['v2-disk-only'])
    parser.add_argument('--image', required=True)
    parser.add_argument('--seconds', type=int, default=60)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 10 <= args.seconds <= 300:
        parser.error('--seconds must be 10..300')
    output = args.output.resolve()
    if not output.is_relative_to((ROOT/'results').resolve()):
        parser.error('Output must be a NEW directory under workspace results')
    output.mkdir(parents=True, exist_ok=False)
    profile_path = ROOT/'infrastructure/profiles'/ (args.profile + '.yaml')
    profile = yaml.safe_load(profile_path.read_text())
    save(output/'profile.json', dict(profile=profile, sha256=hashlib.sha256(profile_path.read_bytes()).hexdigest()))
    targets = {d:float(profile['disk'][d+'MiBps']) for d in ('read', 'write')}
    probe = Probe(output)
    summary = dict(scope='ISOLATED_STATIC_STARTUP_STORAGE_CAPABILITY_NOT_KAFKA_ADMISSION',
                   image=args.image, seconds=args.seconds, startedAtUtc=datetime.now(timezone.utc).isoformat())
    try:
        summary.update(probe.run(args.image, targets, args.seconds))
    except NotAdmitted as error:
        summary.update(status='NOT_ADMITTED', reason=str(error))
    except Exception as error:
        summary.update(status='FAILED', reason=str(error))
    finally:
        summary['cleanup'] = probe.cleanup()
        if not summary['cleanup']['success']:
            summary['status'] = 'FAILED'
        summary['passed'] = summary['status'] == 'MEASURED' and summary['cleanup']['success']
        summary['endedAtUtc'] = datetime.now(timezone.utc).isoformat()
        save(output/'summary.json', summary)
    print(json.dumps(summary))
    return 0 if summary['passed'] else 3 if summary['status'] == 'NOT_ADMITTED' else 1


if __name__ == '__main__':
    raise SystemExit(main())
