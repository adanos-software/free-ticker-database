# Entry Quality Report

Generated at: `2026-12-22T16:24:07Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 88,721 |
| source_gap | 11,026 |
| warn | 48 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,688 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 807 |
| missing_stock_sector | 496 |
| missing_etf_category | 147 |
| official_isin_mismatch | 24 |
| official_name_mismatch | 24 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,496 | 2 | 3,243 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,607 | 0 | 536 | 0 | 0 |
| NASDAQ | 4,494 | 6 | 298 | 2 | 0 |
| BATS | 1,299 | 0 | 266 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| AMS | 578 | 0 | 222 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| XETRA | 5,505 | 0 | 194 | 1 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| ASX | 2,098 | 2 | 155 | 4 | 0 |
| TSX | 2,422 | 0 | 156 | 1 | 0 |
| LSE | 7,238 | 0 | 147 | 2 | 0 |
| Euronext | 1,483 | 0 | 148 | 1 | 0 |
| NYSE ARCA | 2,571 | 2 | 140 | 1 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,150 | 0 | 122 | 2 | 0 |
| NYSE | 1,912 | 0 | 106 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
