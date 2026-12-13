"""Shared producer logic: rate limiting, the poll loop, dedupe and sending to Kafka.

Each source subclasses BaseProducer and only implements fetch(), which yields
messages already in the shared format (see schema.make_message).
"""
import argparse, json, logging, time
from datetime import datetime, timedelta, timezone
import requests
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer
from src.common.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_NAME
from src.ingestion.circuit_breaker import CircuitBreaker, CircuitOpen


class RateLimiter:
    """At most one request every `min_interval` seconds; waits and retries on HTTP 429."""

    def __init__(self, min_interval=1.0):
        self.min_interval = min_interval
        self.last_call = 0.0

    def get(self, url, **kwargs):
        while True:
            wait = self.min_interval - (time.monotonic() - self.last_call)
            if wait > 0:
                time.sleep(wait)
            self.last_call = time.monotonic()
            r = requests.get(url, timeout=30, **kwargs)

            if r.status_code == 429:
                reset = int(r.headers.get("retry-after") or r.headers.get("x-ratelimit-reset") or 60)
                logging.warning("rate limited, sleeping %ss", reset)
                time.sleep(reset)
                continue
            r.raise_for_status()

            if r.headers.get("x-ratelimit-remaining") == "0":
                time.sleep(int(r.headers.get("x-ratelimit-reset", 60)))
            return r


class BaseProducer:
    source = None                    # e.g. "openaq"
    poll_seconds = 600               # time between cycles
    min_interval = 1.0               # seconds between API requests
    max_age = timedelta(days=1)      # skip readings older than this
    breaker_failures = 5             # consecutive API outages (timeout, connection, 5xx) that open the breaker
    breaker_reset = 60               # seconds the breaker stays open (doubled on each failed trial)

    def __init__(self, dry_run=False):
        self.log = logging.getLogger(self.source)
        self.api = RateLimiter(self.min_interval)
        self.breaker = CircuitBreaker(self.source, self.breaker_failures, self.breaker_reset)
        self.dry_run = dry_run
        self.last_seen = {}          # (source, sensor/station identity, parameter) -> last timestamp
        self.producer = None if dry_run else KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            key_serializer=DefaultSerializer(),      # str -> utf-8 bytes
            value_serializer=JsonSerializer(),       # dict -> JSON bytes
            acks="all",
        )

    def fetch(self):
        """Yield messages in the shared format (None values are ignored)."""
        raise NotImplementedError

    def safe_get(self, url, **kwargs):
        """GET through the circuit breaker and the rate limiter; logs and returns None on failure
        so one bad station doesn't stop the whole cycle. While the API is down the breaker is open
        and the remaining stations are skipped at once instead of each waiting for a timeout."""
        try:
            return self.breaker.call(self.api.get, url, **kwargs)
        except CircuitOpen:
            return None
        except Exception as exc:
            # Prepared URLs and HTTP exception messages can contain API keys.
            status = getattr(getattr(exc, "response", None), "status_code", None)
            self.log.error("request failed (%s, status=%s)", type(exc).__name__, status)
            return None

    def run_once(self):
        cutoff = datetime.now(timezone.utc) - self.max_age
        pending = {}                     # (station_id, parameter) -> (datetime, send future) this cycle
        for msg in self.fetch():
            if msg is None:
                continue
            if datetime.fromisoformat(msg["datetime"].replace("Z", "+00:00")) < cutoff:
                continue                 # stale reading
            key = (msg["source"], msg.get("sensors_id", msg["station_id"]), msg["parameter"])
            sent_datetime = pending[key][0] if key in pending else self.last_seen.get(key)
            if sent_datetime == msg["datetime"]:
                continue                 # already sent this or last cycle

            if self.dry_run:
                print(json.dumps(msg, ensure_ascii=False))
                future = None
            else:
                future = self.producer.send(TOPIC_NAME, key=msg["station_id"], value=msg)
            pending[key] = (msg["datetime"], future)

        if self.producer:
            self.producer.flush()        # returns once every send has succeeded or failed

        # only readings Kafka acknowledged count as seen; failed ones are sent again next cycle
        errors = []
        for key, (dt, future) in pending.items():
            if future is None or future.succeeded():
                self.last_seen[key] = dt
            else:
                errors.append(future.exception)
        if errors:
            self.log.error("%d readings failed to send, retrying next cycle: %r", len(errors), errors[0])
        self.log.info("cycle done, sent %d new readings; breaker %s %s", len(pending) - len(errors),
                      self.breaker.state, self.breaker.stats)

    def run(self, once=False):
        while True:
            try:
                self.run_once()
            except Exception as exc:
                self.log.error("cycle failed (%s), retrying next cycle", type(exc).__name__)
            if once:
                return
            time.sleep(self.poll_seconds)

    @classmethod
    def main(cls):
        parser = argparse.ArgumentParser(description=f"{cls.source} producer")
        parser.add_argument("--once", action="store_true", help="run one cycle and exit")
        parser.add_argument("--dry-run", action="store_true",
                            help="print messages instead of sending them (implies --once)")
        args = parser.parse_args()

        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        logging.getLogger("kafka").setLevel(logging.WARNING)
        cls(dry_run=args.dry_run).run(once=args.once or args.dry_run)
