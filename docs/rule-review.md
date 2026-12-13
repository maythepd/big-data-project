# Decision on Silver rules · 13 December 2026

**Freeze the RC2 candidate for isolated replay.** The [rule digest](silver-stability.sha256) still applies. Do not change Gold admission based on these diagnostics. The reference tables and controls are observational. Independent field labels are unavailable.

## R11 · detecting swaps that pass range checks

Of 387,120 sampled Silver rows, 387,110 retained source coordinates. Reverse the two numbers on each of these rows and check whether the latitude is out of range. A second check compares the reversed pair with a fixed station's dominant coordinates. Require a valid reference, at least 95% of valid coordinate observations at that rounded pair, an absolute difference of at least one degree between its two numbers and a per-axis tolerance of 0.0000051 degrees (the reference stores five decimals). These are screening assumptions, not validated geographical thresholds.

| Month | Source coordinates | Range catches | Additional matches to fixed reference | Missed |
|---|---:|---:|---:|---:|
| 2025-01 | 104,539 | 61,771 | 34,748 | 8,020 |
| 2026-10 | 282,571 | 74,459 | 198,539 | 9,573 |
| Total | 387,110 | 136,230 | 233,287 | 17,593 |

Detection rose from 35.2% to 95.5% on injected swaps. No unchanged row matched the swap warning. The dimension derives from the same data and repeated rows overweight busy stations. This result supports a review flag in the audit. Preserve the source coordinates and avoid silently relocating stations. The previous 35/61 result used a different, smaller sample.

## R06b and R12 · deciding when to trust a unit change

Replaying the existing neighbour decisions for 24,535 unpaired temperature channels yielded 12 relabels to Celsius, two to Fahrenheit and 43 suspect channels. All 14 relabels improved fit to the same reference used to decide the action. Median channel error declined from 26.74 to 1.47 °C. This comparison is in-sample.

The [review queue](rule-review.json) identifies 13 relabels covering 240,760 source rows with fewer than 24 reference hours or fewer than three median neighbours. Those cutoffs are a sensitivity check borrowed from the far-from-neighbours rule. Recheck these channels with independent station metadata before tightening the rule. The row count is exposure, not proven errors. None of 103 detected gas twin pairs had equal row counts. Such a tie still cannot identify the newer sensor.

For PM2.5, use the first 19 hours as history and compare the last six using the larger of the recent-to-history median ratio and its reciprocal. Modify only those last six hours. Use the same 61 varying windows as the [paired audit](silver-stability.md), with raw readings restricted to 1–70 µg/m³.

| Trigger | Unchanged windows flagged | ×1.6 flagged | ÷1000 flagged |
|---|---:|---:|---:|
| ≥1.5 | 26 | 35 | 61 |
| ≥2 | 6 | 21 | 61 |
| ≥10 | 0 | 0 | 61 |
| ≥100 | 0 | 0 | 61 |

[Monthly results](scale-review.json). The 1.5 threshold flags 42.6% of controls. Keep extreme shifts as an investigation signal. The bounded input selection favours detection of injected large shifts. This experiment cannot justify a new invalidation threshold or measure real calibration accuracy.

## R14 · temporal coverage and Gold eligibility

Replay 386,476 non-invalid rows in sensor, parameter and UTC order, separately per month. Use normalized Silver values for both algorithms. No timestamps collided at millisecond resolution. Batch and live logic see the same month with no adjacent context. This isolates the algorithms from Kafka and unit conversion.

| Scenario | Both flatline | Batch-only flatline | Both spike | Batch-only spike | Live-only spike | Only batch excludes | Only live excludes |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ordered, retained state | 4,010 | 0 | 8 | 1 | 7 | 0 | 7 |
| Reset after gaps over 3 hours | 3,500 | 510 | 8 | 1 | 7 | 491 | 7 |

No flatline was exclusive to live state. The last two columns count distinct readings after considering other disqualifying soft flags. They estimate admission differences if either signal is used for Gold. They do not count changed station-hours. The gap scenario approximates timeout sensitivity. Real state eviction depends on event-time watermark progression. Batch uses three hours on either side and can revise early alerts. Preserve batch reconciliation and label live warnings provisional. Do not equate a missed flatline with a proven malfunction.

## Reproduction

Run sequentially from the repository root with the [bounded runner](../scripts/experiments/silver_stability.sh). The review reads the two published samples, location dimension and historical unit evidence. The identity check reads the original Near-Silver key columns only.

```bash
bash scripts/experiments/silver_stability.sh sample "$HOME/openaq_lake"
bash scripts/experiments/silver_stability.sh review "$HOME/openaq_lake" > /tmp/review.json
bash scripts/experiments/silver_stability.sh scale > /tmp/scale-review.json
bash scripts/experiments/silver_stability.sh identity "$HOME/openaq_lake" > /tmp/key-review.json
bash scripts/experiments/silver_stability.sh verify "$HOME/openaq_lake" > /tmp/verify-key.json
```

## Historical key reconciliation

The [dictionary scan](identity-review.json) covered 4,024,753,644 input rows. All sensor and location IDs on 4,023,662,419 rows across 183 ordinary month partitions were canonical signed 64-bit integer strings. The separate timestamp repair partition contained 32,513 malformed entries in each ID field. These are per-column counts and must not be added as distinct rows.

The [Spark comparison](verify-identity.json) applied the two key policies to the same prepared rows. Both admitted 1,026,150 rows to further cleaning and quarantined the same 65,075 as split multiline records. No row changed quarantine status. The fixed-location dimension had zero invalid coordinate pairs under the stricter reference test. This rules out a change from those two checks on this snapshot. Full R14 and downstream reconstruction remain separate work.

The 13 targeted tests passed, including ten new review cases. The largest measured peak among the review jobs was below 750 MiB. The [review checksums](rule-review.sha256) cover the diagnostics, tests and outputs separately from the frozen RC2 manifest.
