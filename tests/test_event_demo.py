"""No Kubernetes, Mongo or Spark process is needed for these tests."""
from datetime import date, datetime
from pathlib import Path
import sys
from unittest.mock import MagicMock

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "k8s/trio"))
import event_demo as demo


def test_day():
    rows, expected = demo.readings(date(2025, 1, 1), 9, 23.4, True, True)
    assert len(rows) == 28
    assert rows[0]["datetime"] == "2024-12-31T17:00:00Z"
    assert expected["datetime"] == "2025-01-01T16:00:00Z"
    assert expected["value"] == 46.4
    assert rows[24] == expected
    assert rows[26]["value"] is None and rows[27]["datetime"] == "bad-date"
    with pytest.raises(ValueError):
        demo.readings(date.today().replace(year=2099, day=1), 9, 10)


@pytest.fixture
def fake(monkeypatch):
    calls = []
    def kube(*args, **kwargs):
        calls.append(args)
        if args[:2] == ("get", "deploy/consumer"):
            return "1"
        return ""

    monkeypatch.setattr(demo, "kube", kube)
    checkpoints = iter([dict(query="test", batch=2, offsets={"0": 3}),
                        dict(query="test", batch=3, offsets={"0": 4})])
    monkeypatch.setattr(demo, "snapshot", lambda: next(checkpoints))
    offsets = iter([{"0": 3}, {"0": 4}])
    monkeypatch.setattr(demo, "kafka_offsets", lambda: next(offsets))
    return calls


def test_recovery(monkeypatch, fake):
    rows, expected = demo.readings(date(2025, 1, 1), 9, 23.4)
    coll = MagicMock()
    coll.count_documents.side_effect = [0, 0, 1]
    coll.find_one.return_value = dict(value=23.4, event_time=datetime.fromisoformat("2025-01-01T02:00:00+00:00"))
    demo.exercise(coll, rows, expected, True, lambda *_: None)
    assert [args[0] for args in fake] == ["get", "scale", "get", "exec", "scale", "rollout"]
    assert fake[1][-1] == "--replicas=0" and fake[4][-1] == "--replicas=1"


def test_send_failure_restores_consumer(monkeypatch, fake):
    coll = MagicMock()
    coll.count_documents.return_value = 0
    monkeypatch.setattr(demo, "send", MagicMock(side_effect=TimeoutError()))
    with pytest.raises(TimeoutError):
        demo.exercise(coll, *demo.readings(date(2025, 1, 1), 9, 23.4), True, lambda *_: None)
    assert fake[-2][-1] == "--replicas=1"


def test_busy_topic_never_scales(monkeypatch, fake):
    coll = MagicMock()
    coll.count_documents.return_value = 0
    monkeypatch.setattr(demo, "kafka_offsets", lambda: {"0": 4})
    with pytest.raises(RuntimeError, match="Kafka"):
        demo.exercise(coll, *demo.readings(date(2025, 1, 1), 9, 23.4), True, lambda *_: None)
    assert not fake


def test_form(monkeypatch, tmp_path):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import event_check
    import pymongo
    from src.dashboard import common
    monkeypatch.setenv("MONGODB_URI", "mongodb://live-reader:fake@127.0.0.1:1/")
    monkeypatch.setattr(pymongo, "MongoClient", MagicMock())
    monkeypatch.setattr(demo, "snapshot", lambda: {})
    monkeypatch.setattr(demo, "kafka_offsets", lambda: {})
    monkeypatch.setattr(common, "db", MagicMock())
    docs = []
    loader = MagicMock(side_effect=lambda: pd.DataFrame(docs))
    monkeypatch.setattr(common, "latest", loader)
    monkeypatch.setattr("src.dashboard.views.live.latest", loader)

    def exercise(coll, rows, expected, restart, log):
        assert restart == (len(rows) == 28)
        dt = datetime.fromisoformat(expected["datetime"].replace("Z", "+00:00")).astimezone(demo.VN)
        docs.append(dict(expected, event_time=dt))
        log("Mongo", {"event_time": dt.isoformat(), "value": expected["value"]})

    monkeypatch.setattr(demo, "exercise", exercise)
    event_check.rehearse()


def test_current_time_and_write_timing():
    from datetime import timedelta
    start = datetime.now(demo.VN).replace(microsecond=0)
    rows, expected = demo.readings(None, 9, 23.4)
    assert len(rows) == 1
    assert start <= datetime.fromisoformat(expected["datetime"].replace("Z", "+00:00")) <= datetime.now(demo.VN)
    with pytest.raises(ValueError):
        demo.readings(None, 9, 23.4, True)
    assert demo.write_timing(start, start + timedelta(milliseconds=2345))["send_to_write_ms"] == 2345
    assert "send_to_write_ms" not in demo.write_timing(start, None)
    assert "send_to_write_ms" not in demo.write_timing(start, start - timedelta(seconds=1))


def test_partition_lag_requires_comparable_offsets():
    assert demo.offset_gap({"0": 8, "1": 5}, {"1": 1, "0": 6}) == 6
    assert demo.offset_gap({"0": 8}, {"1": 1}) is None
    assert demo.offset_gap({"0": 8}, {"0": 9}) is None
    assert demo.offset_gap(None, {}) is None


def test_series_is_bounded_and_keeps_station(monkeypatch):
    rows, expected = demo.readings(None, 0, 23.4)
    messages, counts = [], []
    monkeypatch.setattr(demo, "send", messages.extend)
    monkeypatch.setattr(demo.clock, "sleep", lambda _: None)
    report = lambda _, data: counts.append(data["count"])
    with pytest.raises(ValueError):
        demo.send_series(rows, expected, 13, 3, report)
    assert not messages
    demo.send_series(rows, expected, 6, 3, report)
    assert counts == list(range(1, 7))
    assert len({r["station_id"] for r in messages}) == 1
    assert [r["value"] for r in messages] == [23.4, 25.4, 28.4, 26.4, 31.4, 27.4]
    assert rows == messages and rows[-1] == expected
    assert all(r["value_raw"] == str(r["value"]) for r in messages)


def test_replay_plot_marks_only_verified_latest():
    from stream_monitor import plot_signal
    rows, expected = demo.readings(date(2025, 1, 1), 9, 23.4, True, True)
    slot = MagicMock()
    plot_signal(slot, rows[:24], None)
    assert len(slot.plotly_chart.call_args.args[0].data) == 1
    plot_signal(slot, rows[:24], expected)
    chart = slot.plotly_chart.call_args.args[0]
    assert len(chart.data[0].x) == 24
    assert list(chart.data[1].x) == ["23:00:00"]
    assert list(chart.data[1].y) == [46.4]
