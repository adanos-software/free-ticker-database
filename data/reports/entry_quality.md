# Entry Quality Report

Generated at: `2026-12-17T15:19:13Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 87,637 |
| source_gap | 11,030 |
| warn | 49 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,708 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 713 |
| missing_stock_sector | 543 |
| missing_etf_category | 213 |
| official_isin_mismatch | 25 |
| official_name_mismatch | 24 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,496 | 2 | 3,243 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,602 | 0 | 541 | 0 | 0 |
| NASDAQ | 4,479 | 6 | 307 | 2 | 0 |
| XETRA | 5,449 | 0 | 259 | 1 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| AMS | 559 | 0 | 228 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,421 | 0 | 180 | 1 | 0 |
| ASX | 2,097 | 2 | 156 | 4 | 0 |
| LSE | 7,052 | 0 | 152 | 2 | 0 |
| NYSE ARCA | 2,555 | 2 | 153 | 1 | 0 |
| Euronext | 1,360 | 0 | 148 | 1 | 0 |
| TSXV | 1,281 | 0 | 137 | 4 | 0 |
| HKEX | 3,148 | 0 | 129 | 3 | 0 |
| BATS | 1,292 | 0 | 109 | 0 | 0 |
| NYSE | 1,907 | 0 | 108 | 0 | 0 |
| NSE_IN | 3,472 | 0 | 94 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
