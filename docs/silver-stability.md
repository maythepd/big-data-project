# Silver v1.3 RC2 stability review · 13 December 2026

See the [follow-up evaluation and RC2 freeze decision](rule-review.md).

**Keep the published lake unchanged.** RC2 is a candidate for isolated replay. The [183-month scan](silver-history.md) and [Hanoi and Boston trials](silver-v13-results.json) predate RC2. They cannot establish that RC2 changes only the 638 previously identified keys. The old configuration SHA-256 was `f5ad902a23d9f8131ff8dc7163d4bb91006975a96253a839993b47eceead769a`. Never resume that pilot into RC2. Check the full configuration digest before incremental processing, even when the version string matches.

## What the regression tests establish

[Independent expectations](../tests/test_rule_stability.py) exercise the Spark batch and Kafka micro-batch transforms on equivalent inputs. The input is constructed in memory. Broker delivery, checkpoint recovery and a live event-time watermark are outside this test.

| Rules | Verified decision | Remaining risk |
|---|---|---|
| R01–R03 | Quarantine shifted columns and broken keys. Repair −03:-30 to −210 minutes. RC2 rejects fractional IDs before a cast can merge 31.8 with 31. Normalize 0033 before looking up sensor actions. | A missing sensor can be rejected by the stream envelope before the shared no-key check. Verify historical raw IDs before replacement. |
| R04 | Both time bounds are inclusive. One second outside is invalid. | Different build timestamps can classify future data differently. |
| R05–R06 | Normalize aliases and micro signs. Check ppb, mass-to-ppm and Fahrenheit conversion numerically. | Gas conversions assume the configured reference conditions. |
| R06b, R12 | Relabelled channels may pass Gold. Unresolved units are excluded. Check 5 °C, 10 °C, 24 hours and three neighbours at the decision boundaries. | Neighbour agreement cannot establish calibration. Gas twin row counts cannot determine which sensor is newer when tied. |
| R07–R10 | Reject invalid pairs, sentinel before conversion, extremes and PM2.5 beyond −10 or 1500. A small negative is suspect. Hard invalidity overrides suspect. | Plausible scaling errors can survive. |
| R11 | Reject invalid coordinates. Only fill a complete valid fixed reference. Mobile or incomplete references stay null. | Both swapped numbers may be geographically legal. The coordinate flag alone does not block a value from Gold. |
| R13 | Collapse exact repeats. Exclude equal-priority conflicting keys from Gold and AQI. Preserve candidates in the audit output. | A later competing event needs reconciliation across batches. |
| R14 | Require at least six readings. Check 6/24/168 hours, half a second short, separate parameters, the 500 PM2.5 difference and a 15 °C fall. | Batch sees ±3 h. Live state looks back only. A first-hour spike followed by three ordinary hours is batch-only. Sparse readings can span long gaps. |
| R15 | Distinguish missing text, bad syntax and nonfinite numbers. Keep the source string and publish a null invalid value. | A syntactically valid number can still have the wrong magnitude. |

## WSL incident and reproduction

Times are UTC+7. The previous Linux kernel reported exhausted swap and killed processes around 08:23, including a Python process with 6,496,736 KiB anonymous RSS (PID 24097). MongoDB, Java and CoreDNS were also affected. An uncapped PyArrow dataset preview I ran immediately beforehand is the leading explanation. A one-row preview can schedule reads ahead. The log lacks the killed process's full command line. Later journal entries repeat PIDs, show shutdown timeouts and an OOM result for init.scope. They do not establish two separate memory spikes. WSL booted at 08:32 while Windows retained its earlier boot time.

The guest has about 7.5 GiB RAM and 2 GiB swap. Use the [bounded runner](../scripts/experiments/silver_stability.sh) with a systemd user manager and cgroup v2. It checks a 1.5 GiB hard cap and zero job swap before launching. One named service prevents overlapping runs. The sample reader iterates 32,768 records at a time without prefetch. The test JVM exhausted a separate 180-task limit during diagnosis. The runner allows 440 threads/processes with the same memory cap.

```bash
bash scripts/experiments/silver_stability.sh sample "$HOME/openaq_lake"
bash scripts/experiments/silver_stability.sh test
bash scripts/experiments/silver_stability.sh audit > /tmp/silver-stability.json
```

## Measured scope and results

The [aggregate evidence](silver-stability.json) records the configuration digest. The deterministic sensor sample contains 104,549 of 33,085,632 published Silver rows in January 2025 and 282,571 of 62,491,793 in October 2026. No sampled row violated the finite-value/status check or marked a blocking soft flag as valid. The sample already passed earlier Silver processing. It omits quarantined rows and cannot recover discarded duplicate candidates.

The [experiment](../src/bench/stability_audit.py) used raw PM2.5 values in 1–70 µg/m³ with nonzero in-range coordinates, without selecting by status. It chose the first varying 25-hour sequence per eligible sensor-month (25 plus 36), one observation per hour. Each of 61 starting observations produced 12 keys with synthetic IDs. No unit or location lookup was supplied. Batch and micro-batch agreed on all 732 keys for UTC, status, flags, value, coordinates, multiplicity and Gold eligibility.

| Input per group | Flagged | Excluded from Gold | Interpretation |
|---|---:|---:|---|
| Unchanged control | 0/61 | 0/61 | No false alarms under the control assumption |
| Missing, malformed, infinite, sentinel, above maximum, conflicting pair | 61/61 each | 61/61 each | Zero misses for these injected faults |
| Identical pair | 61/61 | 0/61 | Informational duplicate flag |
| Latitude 91° | 61/61 | 0/61 | Coordinates removed |
| Swapped coordinates | 35/61 | 0/61 | 26 misses |
| Multiply by 1.6 or divide by 1000 | 0/61 each | 0/61 each | 61 misses per group |

With timestamps aligned to the hour, both R14 implementations flagged all 61 constant sequences and all 61 sequences with a central 900 µg/m³ spike. Neither flagged a control window or a central 200 µg/m³ injection. This measures sensitivity to specified interventions. A real 200 µg/m³ reading may reflect pollution. There are no independent field labels to estimate population false-positive or false-negative rates. Check suspicious changes against fixed station metadata and nearby calibrated instruments before introducing harder thresholds.

The single-session suite passed 132 tests in 293.62 seconds with 329 deprecation warnings. Peak cgroup memory was 1,511,063,552 bytes for the suite and 699,281,408 for the paired audit, with zero OOM events. The runner now splits the suite to reduce JVM retention. The incremental marker test also passed after moving its config path out of the Spark import. Five of five k3d pods were ready after testing.

**Release gate.** Replay raw keys and dimension lookups under RC2 in isolation. Recompute affected R14 windows including neighbours and reconcile blocked keys, Gold, AQI and dashboard totals against the published snapshot. Preserve the old snapshot pending approval.

Verify this snapshot from the repository root with `sha256sum -c docs/silver-stability.sha256`.
