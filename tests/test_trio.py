import json
from datetime import date
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'k8s/trio'))
import event_demo
from k8s.trio.render import resources
from src.streaming.validator import classify


def test_live_contract():
    rows, expected = event_demo.readings(date(2025, 1, 1), 9, 23.4, True, True)
    assert len(rows) == 28 and expected['value'] == 46.4
    assert all(classify(json.dumps(row).encode()) is None for row in rows)
    assert classify(b'{}') is not None


def test_isolation():
    pool, kafka, *topics = resources('kafka')
    assert pool['spec']['replicas'] == 3
    assert all(t['spec']['replicas'] == 3 for t in topics)
    assert kafka['spec']['kafka']['config']['min.insync.replicas'] == 2
    live, _, config, _ = resources('live')
    load, scaler, *_ = resources('load')
    for deployment, prefix in ((live, 'live'), (load, 'autoscale')):
        cmd = deployment['spec']['template']['spec']['containers'][0]['command']
        for suffix in ('in', 'valid', 'dlq'):
            topic = f'{prefix}-{suffix}'
            assert topic in cmd and topic in {t['metadata']['name'] for t in topics}
    for obj in [live, load]:
        assert obj['spec']['template']['spec']['enableServiceLinks'] is False
    assert scaler['spec']['triggers'][0]['metadata']['topic'] == 'autoscale-in'
    assert config['data']['STREAM_TOPIC'] == 'live-valid'
