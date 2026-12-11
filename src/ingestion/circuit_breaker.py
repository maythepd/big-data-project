"""Circuit breaker for the producers' API calls.

Without it, an API that is down costs every station of every cycle a full request timeout
(30 s): the 223 OpenWeather stations keep one cycle busy for ~112 min, all of it spent calling an
API that cannot answer. The breaker counts consecutive failures of one API:

  closed     calls go through; `failure_threshold` failures in a row open it
  open       calls are refused at once (CircuitOpen) for `reset_seconds`
  half-open  after that, one trial call goes through: success closes the breaker, failure opens
             it again with the wait doubled, up to `max_reset_seconds`

Only failures that say the API is unavailable count: connection errors, timeouts and HTTP 5xx.
A 4xx is the request's fault (bad station id, bad key) and does not open the breaker; 429 is
already handled by the rate limiter.
"""
import logging
import time

import requests


class CircuitOpen(Exception):
    """Raised instead of calling an API whose breaker is open."""


def is_outage(exc):
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code >= 500
    return False


class CircuitBreaker:
    def __init__(self, name, failure_threshold=5, reset_seconds=60, max_reset_seconds=1800, clock=time.monotonic):
        self.name, self.clock = name, clock
        self.failure_threshold = failure_threshold
        self.base_reset, self.max_reset = reset_seconds, max_reset_seconds
        self.reset_seconds = reset_seconds
        self.state, self.failures, self.opened_at = "closed", 0, None
        self.stats = {"calls": 0, "refused": 0, "failures": 0, "opened": 0}
        self.log = logging.getLogger(f"breaker.{name}")

    def call(self, fn, *args, **kwargs):
        if self.state == "open":
            if self.clock() - self.opened_at < self.reset_seconds:
                self.stats["refused"] += 1
                raise CircuitOpen(f"{self.name}: open, retry in "
                                  f"{self.reset_seconds - (self.clock() - self.opened_at):.0f} s")
            self.state = "half-open"
            self.log.info("half-open: one trial call")
        self.stats["calls"] += 1
        try:
            result = fn(*args, **kwargs)
        except Exception as exc:
            if is_outage(exc):
                self._failure(exc)
            raise
        self._success()
        return result

    def _failure(self, exc):
        self.stats["failures"] += 1
        self.failures += 1
        if self.state == "half-open":
            self.reset_seconds = min(self.reset_seconds * 2, self.max_reset)
            self._open(f"trial call failed ({type(exc).__name__})")
        elif self.failures >= self.failure_threshold:
            self._open(f"{self.failures} failures in a row, last {type(exc).__name__}")

    def _open(self, why):
        self.state, self.opened_at = "open", self.clock()
        self.stats["opened"] += 1
        self.log.warning("open for %d s: %s", self.reset_seconds, why)

    def _success(self):
        if self.state != "closed":
            self.log.info("closed again after %d failures", self.failures)
        self.state, self.failures, self.reset_seconds = "closed", 0, self.base_reset
