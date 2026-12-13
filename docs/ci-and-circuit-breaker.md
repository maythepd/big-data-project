# Continuous integration and the producers' circuit breaker

Two small pieces that make the pipeline safer to change and to run: every push now runs the test
suite, and a producer stops calling an API that is down instead of waiting for a timeout per
station.

## Summary

- **CI.** `.github/workflows/tests.yml` runs `pytest` on every push and on pull requests to `main`
  (Ubuntu, Python 3.11, Java 17). The original local run had 66 passing tests and 1 expected failure
  (a known gap marked `xfail(strict=True)`) in about 2 minutes, plus the tests added on this
  branch. Silver v1.3 now requires the malformed-number regression to pass.
- **One missing dependency found.** `tests/test_autoscale.py` (branch `feat/forecast-autoscale`)
  reaches `import jsonschema`, which was only installed in `docker/producer/Dockerfile`. It is now
  in `requirements-dev.txt` (same version, 4.23.0), so CI will not break when that branch is merged.
- **Circuit breaker.** When an API is down, a producer cycle used to wait 30 s per station. With
  the breaker the cycle makes **5 calls** and refuses the rest at once. Measured against the real
  APIs, with the API host made unreachable:
  - OpenWeather (223 stations): 150 s instead of about 112 min.
  - OpenAQ (6 stations): 150 s instead of 180 s.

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

### Unit tests

| Test | Result |
|---|---|
| 3 outages in a row (threshold 3) | open; the next call is refused without calling the API |
| Trial call fails after the wait | open again, wait 60 → 120 s; after 121 s a successful call closes it and resets the wait |
| Five 404s, then two 503s (threshold 2) | stays closed on the 404s, opens on the 503s |
| One cycle of 62 stations against an API that always times out | **5 API calls, 57 refused** (before: 62 timeouts) |

### Against the real APIs

`src/chaos/breaker_live.py` runs a producer's cycles (`run_once`) against the real API and Kafka.

- **The outage.** For the cycles marked "down", the API host resolves to `192.0.2.1` inside the
  process. That is a TEST-NET address that never answers, so each request hangs until its 30 s
  timeout, as when the API does not respond.
- **Cycles.** There are 120 s between cycles; production waits 600–3,600 s.

| Cycle | API | OpenWeather, 223 stations, breaker on | OpenAQ, 6 stations, breaker on | OpenAQ, 6 stations, breaker off |
|---|---|---|---|---|
| 1 | up | 223 s, 223 calls, 1,784 readings | 5.4 s, 6 calls, 35 readings | 5.8 s, 6 calls |
| 2 | down | **150 s**: 5 timeouts, 218 refused | **150 s**: 5 timeouts, 1 refused | **180 s**: 6 timeouts |
| 3 | down | 30 s: 1 trial call, 222 refused | 30 s: 1 trial call, 5 refused | |
| 4 | down | | 30 s: 1 trial call, 5 refused | |
| next | up again | first call succeeds at once | refused for 120 s more, then 6/6 calls succeed | |

- **Without the breaker,** every station waits for its timeout. A down cycle of OpenWeather
  therefore takes 223 × 30 s ≈ 112 min, longer than its 1-hour polling interval. The breaker
  matters most for producers with many stations.
- **Recovery has a cost.** The wait doubles after each failed trial (60 → 120 → 240 s), so after a
  long outage the producer may skip one more cycle once the API is back. In the OpenAQ run it
  waited 120 s more. With production intervals of 600 s or more, the wait has usually passed by
  the next cycle; it is capped at 30 min.
- **Not tested:** HTTP 5xx from the real API, which cannot be provoked from here.

```bash
python src/chaos/breaker_live.py --run-id breaker_live_ow_on --source openweather --plan up:1,down:2,up:2
# -> LAKE/reports/<run>/breaker.json: one entry per cycle and per API call
```

## Not done yet

- The circuit breaker covers API calls only. Kafka sends already retry: a reading that Kafka did
  not acknowledge is sent again in the next cycle.
- CI runs on GitHub from the first push of this branch; its runs were not checked from here.

## Files

| File | Role |
|---|---|
| `.github/workflows/tests.yml` (new) | CI workflow |
| `requirements-dev.txt` (changed) | adds `jsonschema==4.23.0` |
| `src/ingestion/circuit_breaker.py` (new) | `CircuitBreaker`, `CircuitOpen`, `is_outage` |
| `src/ingestion/base_producer.py` (changed) | one breaker per producer, used by `safe_get`; state in the cycle log |
| `tests/test_circuit_breaker.py` (new) | 4 tests, no network, no Kafka |
| `src/chaos/breaker_live.py` (new) | producer cycles against the real API with an outage in the middle |
