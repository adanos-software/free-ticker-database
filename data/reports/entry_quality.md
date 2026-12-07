# Entry Quality Report

Generated at: `2026-12-07T13:03:43Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 86,930 |
| source_gap | 10,814 |
| warn | 46 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,543 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 660 |
| missing_stock_sector | 553 |
| missing_etf_category | 154 |
| official_isin_mismatch | 23 |
| official_name_mismatch | 23 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,499 | 2 | 3,240 | 11 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,606 | 0 | 537 | 0 | 0 |
| NASDAQ | 4,497 | 6 | 268 | 3 | 0 |
| XETRA | 5,370 | 0 | 257 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| AMS | 556 | 0 | 194 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,282 | 0 | 175 | 1 | 0 |
| ASX | 2,099 | 2 | 156 | 2 | 0 |
| LSE | 6,881 | 0 | 141 | 2 | 0 |
| Euronext | 1,333 | 0 | 142 | 1 | 0 |
| TSXV | 1,280 | 0 | 139 | 3 | 0 |
| NYSE ARCA | 2,545 | 2 | 134 | 1 | 0 |
| HKEX | 3,149 | 0 | 128 | 2 | 0 |
| NYSE | 1,927 | 0 | 100 | 0 | 0 |
| NSE_IN | 3,464 | 0 | 94 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
