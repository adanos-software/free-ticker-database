# Entry Quality Report

Generated at: `2027-01-02T13:38:46Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 123 |
| pass | 92,027 |
| source_gap | 11,244 |
| warn | 93 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,804 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 908 |
| missing_stock_sector | 432 |
| low_company_name_overlap | 129 |
| missing_etf_category | 80 |
| official_isin_mismatch | 34 |
| official_name_mismatch | 33 |
| country_isin_mismatch | 28 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,484 | 4 | 3,243 | 20 | 0 |
| XSTU | 0 | 5 | 2,766 | 2 | 0 |
| FSX | 7,580 | 9 | 550 | 4 | 0 |
| BATS | 1,365 | 0 | 346 | 0 | 0 |
| NASDAQ | 4,532 | 6 | 302 | 2 | 0 |
| AMS | 591 | 0 | 287 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,513 | 1 | 244 | 2 | 0 |
| Munich | 0 | 0 | 222 | 1 | 0 |
| XDUS | 0 | 0 | 198 | 1 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| NYSE ARCA | 2,638 | 2 | 178 | 1 | 0 |
| LSE | 7,961 | 7 | 149 | 18 | 0 |
| ASX | 2,163 | 3 | 156 | 8 | 0 |
| Euronext | 1,761 | 0 | 153 | 3 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| HKEX | 3,096 | 69 | 134 | 1 | 0 |
| TSX | 2,453 | 0 | 126 | 2 | 0 |
| NYSE | 1,917 | 0 | 101 | 0 | 0 |
| TASE | 708 | 0 | 93 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
