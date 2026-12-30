# Entry Quality Report

Generated at: `2026-12-30T16:30:07Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 100 |
| pass | 92,029 |
| source_gap | 11,262 |
| warn | 83 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,797 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 920 |
| missing_stock_sector | 452 |
| low_company_name_overlap | 101 |
| missing_etf_category | 79 |
| official_isin_mismatch | 33 |
| official_name_mismatch | 28 |
| country_isin_mismatch | 24 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,488 | 2 | 3,243 | 18 | 0 |
| XSTU | 0 | 4 | 2,767 | 2 | 0 |
| FSX | 7,587 | 4 | 549 | 3 | 0 |
| BATS | 1,365 | 0 | 345 | 0 | 0 |
| NASDAQ | 4,521 | 6 | 312 | 2 | 0 |
| AMS | 591 | 0 | 287 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,517 | 0 | 241 | 2 | 0 |
| Munich | 0 | 0 | 222 | 1 | 0 |
| XDUS | 0 | 0 | 198 | 1 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| NYSE ARCA | 2,638 | 2 | 175 | 1 | 0 |
| ASX | 2,164 | 2 | 156 | 7 | 0 |
| LSE | 7,972 | 2 | 149 | 12 | 0 |
| Euronext | 1,764 | 0 | 150 | 3 | 0 |
| HKEX | 3,088 | 68 | 139 | 2 | 0 |
| TSX | 2,440 | 0 | 139 | 2 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| NYSE | 1,917 | 0 | 101 | 0 | 0 |
| TASE | 709 | 0 | 92 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
