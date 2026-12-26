# Entry Quality Report

Generated at: `2026-12-26T09:44:22Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 87 |
| pass | 91,992 |
| source_gap | 11,317 |
| warn | 66 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,772 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 972 |
| missing_stock_sector | 488 |
| low_company_name_overlap | 88 |
| missing_etf_category | 74 |
| official_isin_mismatch | 29 |
| official_name_mismatch | 28 |
| country_isin_mismatch | 11 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,491 | 2 | 3,243 | 15 | 0 |
| XSTU | 0 | 0 | 2,772 | 1 | 0 |
| FSX | 7,594 | 0 | 548 | 1 | 0 |
| BATS | 1,366 | 0 | 344 | 0 | 0 |
| NASDAQ | 4,521 | 6 | 314 | 1 | 0 |
| AMS | 591 | 0 | 287 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,536 | 0 | 222 | 1 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| ASX | 2,152 | 2 | 168 | 7 | 0 |
| TSX | 2,406 | 0 | 173 | 2 | 0 |
| NYSE ARCA | 2,639 | 2 | 169 | 1 | 0 |
| LSE | 7,976 | 0 | 150 | 9 | 0 |
| Euronext | 1,766 | 0 | 149 | 2 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,088 | 68 | 133 | 2 | 0 |
| NYSE | 1,919 | 0 | 100 | 0 | 0 |
| NSE_IN | 3,507 | 0 | 97 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
