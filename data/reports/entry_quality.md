# Entry Quality Report

Generated at: `2026-12-26T19:30:05Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 87 |
| pass | 91,993 |
| source_gap | 11,308 |
| warn | 75 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,775 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 963 |
| missing_stock_sector | 483 |
| low_company_name_overlap | 88 |
| missing_etf_category | 74 |
| official_isin_mismatch | 29 |
| official_name_mismatch | 28 |
| country_isin_mismatch | 20 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,489 | 2 | 3,243 | 17 | 0 |
| XSTU | 0 | 0 | 2,772 | 1 | 0 |
| FSX | 7,593 | 0 | 548 | 2 | 0 |
| BATS | 1,366 | 0 | 344 | 0 | 0 |
| NASDAQ | 4,523 | 6 | 312 | 1 | 0 |
| AMS | 591 | 0 | 287 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,535 | 0 | 222 | 2 | 0 |
| Munich | 0 | 0 | 222 | 1 | 0 |
| XDUS | 0 | 0 | 198 | 1 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| ASX | 2,152 | 2 | 168 | 7 | 0 |
| TSX | 2,406 | 0 | 173 | 2 | 0 |
| NYSE ARCA | 2,639 | 2 | 169 | 1 | 0 |
| LSE | 7,975 | 0 | 150 | 10 | 0 |
| Euronext | 1,764 | 0 | 150 | 3 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,088 | 68 | 134 | 2 | 0 |
| NYSE | 1,921 | 0 | 98 | 0 | 0 |
| NSE_IN | 3,510 | 0 | 94 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
