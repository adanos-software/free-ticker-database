# Entry Quality Report

Generated at: `2026-12-31T06:59:13Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 113 |
| pass | 92,019 |
| source_gap | 11,249 |
| warn | 93 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,797 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 915 |
| missing_stock_sector | 445 |
| low_company_name_overlap | 117 |
| missing_etf_category | 79 |
| official_isin_mismatch | 34 |
| official_name_mismatch | 33 |
| country_isin_mismatch | 28 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,485 | 3 | 3,243 | 20 | 0 |
| XSTU | 0 | 5 | 2,766 | 2 | 0 |
| FSX | 7,585 | 7 | 547 | 4 | 0 |
| BATS | 1,365 | 0 | 345 | 0 | 0 |
| NASDAQ | 4,525 | 6 | 308 | 2 | 0 |
| AMS | 591 | 0 | 287 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,517 | 0 | 241 | 2 | 0 |
| Munich | 0 | 0 | 222 | 1 | 0 |
| XDUS | 0 | 0 | 198 | 1 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| NYSE ARCA | 2,638 | 2 | 175 | 1 | 0 |
| LSE | 7,962 | 6 | 149 | 18 | 0 |
| ASX | 2,163 | 2 | 156 | 8 | 0 |
| Euronext | 1,764 | 0 | 150 | 3 | 0 |
| TSX | 2,440 | 0 | 139 | 2 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,093 | 68 | 134 | 2 | 0 |
| NYSE | 1,917 | 0 | 101 | 0 | 0 |
| TASE | 709 | 0 | 92 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
