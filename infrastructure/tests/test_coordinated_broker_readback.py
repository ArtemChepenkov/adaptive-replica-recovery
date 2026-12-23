import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location("broker_readback", Path(__file__).with_name("coordinated-broker-readback.py"))
parser = importlib.util.module_from_spec(spec)
spec.loader.exec_module(parser)

RAW = """Dynamic configs for broker 1 are:
  leader.replication.throttled.rate=1048576
  follower.replication.throttled.rate=1048576
Dynamic configs for broker 2 are:
  leader.replication.throttled.rate=2097152
  follower.replication.throttled.rate=2097152
Dynamic configs for broker 3 are:
Default configs for brokers in the cluster are:
  leader.replication.throttled.rate=999
"""


def test_each_broker_keeps_its_own_actual_values_without_default_inheritance():
    actual = parser.broker_configs(RAW, {"1": {}, "2": {}, "3": {}})
    assert set(actual) == {"1", "2", "3"}
    assert "1048576" in actual["1"] and "2097152" not in actual["1"]
    assert "2097152" in actual["2"] and "1048576" not in actual["2"]
    assert actual["3"] == "Dynamic configs for broker 3 are:"
    assert all("999" not in text for text in actual.values())


def test_missing_broker_and_duplicate_sections_fail_instead_of_using_another_broker():
    with pytest.raises(ValueError):
        parser.broker_configs(RAW, {"4": {}})
    with pytest.raises(ValueError):
        parser.broker_configs(RAW + "Dynamic configs for broker 1 are:\n", {"1": {}})


@pytest.mark.parametrize("expected", [{}, {"unknown": {}}, {str(i): {} for i in range(7)}])
def test_requires_bounded_explicit_participants(expected):
    with pytest.raises(ValueError):
        parser.broker_configs(RAW, expected)


def test_observation_phase_churn_does_not_queue_duplicate_config_queries():
    def key(generation, phase, status='CONFIRMED'):
        return parser.readback_signature({'coordinatedControl': {'phase': phase,
            'lastAction': {'actionGeneration': generation, 'status': status}}})
    sequence = [key(1, phase) for phase in ('EVALUATING_ACTION', 'OBSERVING') * 100]
    sequence += [key(1, 'METRICS_STALE')] * 3
    sequence += [key(2, 'METRICS_STALE'), key(2, 'OBSERVING'), key(2, 'EVALUATING_ACTION')]
    dispatched = [value for i, value in enumerate(sequence) if i == 0 or value != sequence[i-1]]
    assert dispatched == ['1:CURRENT', '1:METRICS_STALE', '2:METRICS_STALE', '2:CURRENT']
    assert key(3, 'EVALUATING_ACTION', 'APPLYING') == ''


@pytest.mark.parametrize('document', [{}, {'coordinatedControl': None},
    {'coordinatedControl': {'lastAction': {'status': 'CONFIRMED', 'actionGeneration': True}}},
    {'coordinatedControl': {'lastAction': {'status': 'CONFIRMED', 'actionGeneration': -1}}}])
def test_unconfirmed_or_invalid_generation_cannot_dispatch_readback(document):
    assert parser.readback_signature(document) == ''
