# Silver RC2 through Gold and AQI · 13 December 2026

[Aggregate results and month lists](rc2-shadow.json) · [Replay script](../scripts/experiments/rc2_shadow.sh)

This isolated impact run scanned 651,312,931 rows including 72 month partitions and the separate timestamp repair folder. It rebuilt all input from 30 affected months through February 2016. In the 27 later affected months it filtered on the 29 sensors previously identified by the [historical audit](silver-history.md). It included neighbouring data for the 168-hour temporal windows. The script requires the matching local snapshot and the previously audited key set. It writes only to a separate workspace.

| Check | Result |
|---|---:|
| Input retained for Spark | 2,203,472 |
| Unique Silver measurements before and after R14 | 976,527 |
| Quarantine in retained input | 0 |
| R13 evidence records | 393,344 |
| Previously identified ambiguous keys blocked | 638 |
| R14 flagged rows | 6,249 |
| Previously usable readings lost | 637 |
| Station-pollutant-hours removed | 637 |
| Affected stations | 17 |
| Affected Vietnamese hours | 0 |
| US hourly AQI values removed | 3 |
| VN hourly AQI values removed | 0 |
| Daily AQI records removed | 3, with both indices already null |

The scoped Gold rebuild produced 800,476 rows. All 637 removed hours had only one reading. Each was checked against published Gold. The AQI replay retained the other published channels at affected stations and recomputed rolling means and local days. It checked for competing pollutant hours within 48 hours of the three isolated AQI events. Neither the ML development period nor the 2026 holdout overlaps the 57 affected months.

The resulting scope is incomplete outside the targeted sensor histories. Do not promote this folder, equate these counts to a full lake rebuild, or use it as ML training input. Publication still requires complete partitions, downstream validation, a rollback snapshot and approval.
