# Entry Quality Report

Generated at: `2026-12-16T18:49:03Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 87,563 |
| source_gap | 11,010 |
| warn | 47 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,683 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 718 |
| missing_stock_sector | 545 |
| missing_etf_category | 213 |
| official_isin_mismatch | 24 |
| official_name_mismatch | 23 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,496 | 2 | 3,243 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,601 | 0 | 542 | 0 | 0 |
| NASDAQ | 4,478 | 6 | 308 | 2 | 0 |
| XETRA | 5,449 | 0 | 259 | 1 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| AMS | 559 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,420 | 0 | 181 | 1 | 0 |
| ASX | 2,098 | 2 | 156 | 3 | 0 |
| LSE | 7,051 | 0 | 153 | 2 | 0 |
| NYSE ARCA | 2,555 | 2 | 153 | 1 | 0 |
| Euronext | 1,355 | 0 | 145 | 1 | 0 |
| TSXV | 1,280 | 0 | 138 | 4 | 0 |
| HKEX | 3,148 | 0 | 129 | 3 | 0 |
| NYSE | 1,906 | 0 | 109 | 0 | 0 |
| BATS | 1,292 | 0 | 109 | 0 | 0 |
| NSE_IN | 3,472 | 0 | 94 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
