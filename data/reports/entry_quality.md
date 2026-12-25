# Entry Quality Report

Generated at: `2026-12-25T01:28:37Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 87 |
| pass | 92,010 |
| source_gap | 11,209 |
| warn | 54 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,697 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 973 |
| missing_stock_sector | 493 |
| low_company_name_overlap | 88 |
| missing_etf_category | 37 |
| official_isin_mismatch | 28 |
| official_name_mismatch | 27 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,495 | 2 | 3,243 | 11 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,615 | 0 | 528 | 0 | 0 |
| BATS | 1,366 | 0 | 344 | 0 | 0 |
| NASDAQ | 4,518 | 6 | 315 | 1 | 0 |
| AMS | 579 | 0 | 288 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,406 | 0 | 173 | 2 | 0 |
| ASX | 2,154 | 2 | 168 | 5 | 0 |
| NYSE ARCA | 2,639 | 2 | 169 | 1 | 0 |
| XETRA | 5,551 | 0 | 158 | 1 | 0 |
| LSE | 7,979 | 0 | 150 | 6 | 0 |
| Euronext | 1,777 | 0 | 139 | 1 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,088 | 68 | 133 | 2 | 0 |
| NYSE | 1,918 | 0 | 101 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
