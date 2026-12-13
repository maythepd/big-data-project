"""Circuit breaker of the producers (src/ingestion/circuit_breaker.py): an API outage stops the
calls after a few failures instead of one timeout per station, and the API is tried again later.
No network and no Kafka: the API is a stub, the producer runs dry."""

import pytest
import requests

from src.ingestion.base_producer import BaseProducer
from src.ingestion.circuit_breaker import CircuitBreaker, CircuitOpen


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def http_error(status):
    r = requests.Response()
    r.status_code = status
    return requests.HTTPError(response=r)


def down():
    raise requests.ConnectionError("api down")


def test_opens_after_consecutive_outages_and_refuses_at_once():
    clock = Clock()
    b = CircuitBreaker("api", failure_threshold=3, reset_seconds=60, clock=clock)
    for _ in range(3):
        with pytest.raises(requests.ConnectionError):
            b.call(down)
    assert b.state == "open"
    with pytest.raises(CircuitOpen):
        b.call(lambda: "never called")
    assert b.stats == {"calls": 3, "refused": 1, "failures": 3, "opened": 1}


def test_half_open_trial_closes_on_success_and_doubles_the_wait_on_failure():
    clock = Clock()
    b = CircuitBreaker("api", failure_threshold=1, reset_seconds=60, clock=clock)
    with pytest.raises(requests.ConnectionError):
        b.call(down)
    clock.t = 61
    with pytest.raises(requests.ConnectionError):
        b.call(down)                                   # trial fails: open again, 120 s
    assert (b.state, b.reset_seconds) == ("open", 120)
    clock.t = 61 + 100
    with pytest.raises(CircuitOpen):
        b.call(lambda: "ok")
    clock.t = 61 + 121
    assert b.call(lambda: "ok") == "ok"
    assert (b.state, b.reset_seconds, b.failures) == ("closed", 60, 0)


def test_client_errors_do_not_open_the_breaker():
    b = CircuitBreaker("api", failure_threshold=2, clock=Clock())

    def not_found():
        raise http_error(404)
    for _ in range(5):
        with pytest.raises(requests.HTTPError):
            b.call(not_found)
    assert b.state == "closed"

    def server_error():
        raise http_error(503)
    for _ in range(2):
        with pytest.raises(requests.HTTPError):
            b.call(server_error)
    assert b.state == "open"


class StubProducer(BaseProducer):
    source = "stub"
    breaker_failures = 5
    stations = 62

    def fetch(self):
        for i in range(self.stations):
            self.safe_get(f"https://api.example/stations/{i}")
        return iter(())


def test_a_cycle_against_a_dead_api_makes_only_threshold_calls():
    p = StubProducer(dry_run=True)
    calls = []

    def dead_get(url, **kwargs):
        calls.append(url)
        raise requests.Timeout("30 s")
    p.api.get = dead_get
    p.run_once()
    assert len(calls) == 5                             # not 62 timeouts
    assert p.breaker.stats["refused"] == 57


def test_failed_request_does_not_log_credentials(monkeypatch, caplog):
    class Demo(BaseProducer):
        source = "demo"

    producer = Demo(dry_run=True)
    url = "https://example.invalid/data?appid=sentinel-key"

    def fail(*args, **kwargs):
        response = requests.Response()
        response.status_code = 401
        raise requests.HTTPError(f"401 for {url}", response=response)

    monkeypatch.setattr(producer.api, "get", fail)
    assert producer.safe_get(url) is None
    monkeypatch.setattr(producer, "run_once", fail)
    producer.run(once=True)
    assert "sentinel-key" not in caplog.text
    assert "HTTPError" in caplog.text and "401" in caplog.text
