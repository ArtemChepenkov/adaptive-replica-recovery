"""A measured network profile needs real HTB/IFB settings, not its name."""
import copy
import importlib.util
import json
from pathlib import Path

import pytest

ROOT=Path(__file__).resolve().parents[2]


@pytest.fixture
def helper():
    spec=importlib.util.spec_from_file_location('network_pilot',ROOT/'infrastructure/tests/coordinated-pilot.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


def raw(rows,key):
    return dict(exitCode=0,raw=json.dumps(rows),**{key:rows})


def snapshot():
    brokers={f'broker-{i}':dict(containerId=f'id-{i}',running=i!=6,
        resources=dict(NanoCpus=1000000000,CpuPeriod=0,CpuQuota=0),
        network={'eth0':raw([{'kind':'noqueue'}],'qdiscs')},ioMax=dict(exitCode=0,raw='')) for i in range(1,7)}
    classes=[{'class':'htb','handle':'9a:1','rate':2500000,'ceil':2500000}]
    filters=[{'pref':49152,'protocol':'all','options':{'actions':[
        {'kind':'mirred','mirred_action':'redirect','direction':'egress','to_dev':'recovery-ifb0'}]}}]
    actual=raw([{'kind':'htb','handle':'9a:','root':True},{'kind':'ingress'}],'qdiscs')
    actual.update(classes=raw(copy.deepcopy(classes),'classes'),
        ingressIfb=dict(name='recovery-ifb0',qdisc=raw([{'kind':'htb','handle':'9a:','root':True}],'qdiscs'),
                        classes=raw(copy.deepcopy(classes),'classes')),
        ingressFilters=raw(filters,'filters'))
    brokers['broker-4']['network']['eth0']=actual
    return dict(calibrationVerified=True,brokers=brokers,metadata=dict(
        profile=dict(name='v2-network-only',cpu={'cpus':1.0},disk=dict(readMiBps=None,writeMiBps=None),
                     network=dict(egressMbit=20,ingressMbit=20,delayMs=0,jitterMs=0,lossPercent=0)),
        hostIdentity=dict(dockerServerId='engine',bootId='boot'),
        brokers={'broker-4':dict(containerId='id-4',device='8:48',interfaces=['eth0'])}))


def test_network_only_admission_replays_actual_egress_and_ingress_limits(helper):
    result=helper.resource_admission(snapshot())
    assert result['admitted'] is True,result
    assert result['calibrationPath']=='network-calibration'
    assert result['admissionSnapshotPath']=='network-calibration/admission-snapshot.json'


@pytest.mark.parametrize('mutation',[
    lambda x:x['brokers']['broker-4']['network']['eth0'].pop('classes'),
    lambda x:x['brokers']['broker-4']['network']['eth0']['classes'].update(raw='[]',classes=[]),
    lambda x:x['brokers']['broker-4']['network']['eth0']['classes']['classes'][0].update(rate=999999),
    lambda x:x['brokers']['broker-4']['network']['eth0']['ingressIfb'].update(name='wrong-ifb'),
    lambda x:x['brokers']['broker-4']['network']['eth0'].pop('ingressFilters'),
    lambda x:x.update(calibrationVerified=False),
])
def test_missing_changed_or_fabricated_network_readback_is_not_admitted(helper,mutation):
    value=snapshot();mutation(value)
    assert helper.resource_admission(value)['admitted'] is False
