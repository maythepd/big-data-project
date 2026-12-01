# Continuous integration and the producers' circuit breaker

Two small pieces that make the pipeline safer to change and to run: every push now runs the test
suite, and a producer stops calling an API that is down instead of waiting for a timeout per
station.

## Summary

- **CI.** `.github/workflows/tests.yml` runs `pytest` on every push and on pull requests to `main`
  (Ubuntu, Python 3.11, Java 17). Locally the suite has 66 passing tests and 1 expected failure
  (a known gap marked `xfail(strict=True)`) in about 2 minutes, plus the tests added on this
  branch.
- **One missing dependency found.** `tests/test_autoscale.py` (branch `feat/forecast-autoscale`)
  reaches `import jsonschema`, which was only installed in `docker/producer/Dockerfile`. It is now
  in `requirements-dev.txt` (same version, 4.23.0), so CI will not break when that branch is merged.
- **Circuit breaker.** When an API is down, a producer cycle used to wait 30 s per station: about
  31 min for the 62 OpenAQ stations, all spent on an API that cannot answer. With the breaker the
  cycle makes **5 calls**, refuses the other 57 at once, and tries the API again 60 s later.

## CI

| Step | What it does |
|---|---|
| Trigger | every push (any branch), pull requests to `main`; a newer push cancels the running job of the same branch |
| Environment | `ubuntu-latest`, Temurin Java 17 (the Spark tests start a `local[1]` SparkSession), Python 3.11 with pip cache |
| Install | `pip install -r requirements-dev.txt` (runtime requirements + `pyspark==3.5.9`, `pytest`, `jsonschema`) |
| Run | `python -m pytest -q -ra`; time limit 20 min |

The tests use no lake, MongoDB, Kafka or network: Spark tests build small DataFrames, S3 and
APIs are stubs, files go to `tmp_path`. Every third-party module that a test imports (directly or
through the code it tests, including imports inside functions) was checked against the
requirements files.

| Test file | Covers |
|---|---|
| `tests/test_aqi.py`, `tests/test_gold_tables.py` | AQI breakpoints, NowCast, Gold tables |
| `tests/test_chaos.py` | fault injection and which Silver rule catches which fault |
| `tests/test_late_data.py` | late-data listing, Bronze versions, Near-Silver rebuild, version log, rebuild plan |
| `tests/test_custom_aggregations.py` | pandas UDAFs against built-in aggregations |
| `tests/test_circuit_breaker.py` | breaker states and a producer cycle against a dead API |

Run locally the same way: `pip install -r requirements-dev.txt && python -m pytest -q`.

## Circuit breaker

`src/ingestion/circuit_breaker.py`, used by `BaseProducer.safe_get`. All three producers
(OpenAQ, WAQI, OpenWeather) call their API through `safe_get`, so each producer has one breaker
for its API.

```mermaid
stateDiagram-v2
  [*] --> closed
  closed --> open: 5 outages in a row
  open --> half_open: after the wait (60 s)
  half_open --> closed: trial call succeeds
  half_open --> open: trial call fails, wait doubled (max 30 min)
```

| Rule | Why |
|---|---|
| Only connection errors, timeouts and HTTP 5xx count | they mean the API is unavailable |
| HTTP 4xx does not count | the request is wrong (station id, key), not the API; opening the breaker would hide it |
| HTTP 429 is left to the rate limiter | it already waits for `retry-after` |
| While open, `safe_get` returns `None` at once | the cycle goes on with the stations it can still read and ends quickly |
| Wait doubles after each failed trial, up to 1,800 s | a long outage is not probed every minute |

Settings are class attributes of `BaseProducer` (`breaker_failures = 5`, `breaker_reset = 60`)
and can be changed per producer. Each cycle's log line ends with the breaker state and its
counters (`calls`, `refused`, `failures`, `opened`).

### Results

| Test | Result |
|---|---|
| 3 outages in a row (threshold 3) | open; the next call is refused without calling the API |
| Trial call fails after the wait | open again, wait 60 → 120 s; after 121 s a successful call closes it and resets the wait |
| Five 404s, then two 503s (threshold 2) | stays closed on the 404s, opens on the 503s |
| One cycle of 62 stations against an API that always times out | **5 API calls, 57 refused** (before: 62 timeouts) |

## Not done yet

- The breaker has not been run against the real APIs and Kafka (needs the streaming stack; planned
  together with the stream windowing work).
- The circuit breaker covers API calls only. Kafka sends already retry: a reading that Kafka did
  not acknowledge is sent again in the next cycle.
- CI has not run on GitHub yet (it starts with the first push of this branch).

## Files

| File | Role |
|---|---|
| `.github/workflows/tests.yml` (new) | CI workflow |
| `requirements-dev.txt` (changed) | adds `jsonschema==4.23.0` |
| `src/ingestion/circuit_breaker.py` (new) | `CircuitBreaker`, `CircuitOpen`, `is_outage` |
| `src/ingestion/base_producer.py` (changed) | one breaker per producer, used by `safe_get`; state in the cycle log |
| `tests/test_circuit_breaker.py` (new) | 4 tests, no network, no Kafka |
