# Entry Quality Report

Generated at: `2026-12-24T07:42:17Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 87 |
| pass | 91,883 |
| source_gap | 11,341 |
| warn | 49 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,697 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 974 |
| missing_stock_sector | 504 |
| missing_etf_category | 161 |
| low_company_name_overlap | 88 |
| official_isin_mismatch | 25 |
| official_name_mismatch | 24 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,496 | 2 | 3,243 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,610 | 0 | 533 | 0 | 0 |
| BATS | 1,308 | 0 | 402 | 0 | 0 |
| NASDAQ | 4,491 | 6 | 341 | 2 | 0 |
| AMS | 579 | 0 | 288 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| NYSE ARCA | 2,606 | 2 | 202 | 1 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,402 | 0 | 178 | 1 | 0 |
| ASX | 2,155 | 2 | 168 | 4 | 0 |
| XETRA | 5,550 | 0 | 159 | 1 | 0 |
| LSE | 7,982 | 0 | 150 | 3 | 0 |
| Euronext | 1,777 | 0 | 139 | 1 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,088 | 68 | 133 | 2 | 0 |
| NYSE | 1,915 | 0 | 104 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
