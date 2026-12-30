# Entry Quality Report

Generated at: `2026-12-30T01:31:50Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 87 |
| pass | 92,036 |
| source_gap | 11,271 |
| warn | 78 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,795 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 921 |
| missing_stock_sector | 459 |
| low_company_name_overlap | 88 |
| missing_etf_category | 77 |
| official_isin_mismatch | 31 |
| official_name_mismatch | 28 |
| country_isin_mismatch | 21 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,488 | 2 | 3,243 | 18 | 0 |
| XSTU | 0 | 0 | 2,772 | 1 | 0 |
| FSX | 7,591 | 0 | 550 | 2 | 0 |
| BATS | 1,365 | 0 | 345 | 0 | 0 |
| NASDAQ | 4,521 | 6 | 313 | 1 | 0 |
| AMS | 591 | 0 | 287 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,516 | 0 | 242 | 2 | 0 |
| Munich | 0 | 0 | 222 | 1 | 0 |
| XDUS | 0 | 0 | 198 | 1 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| NYSE ARCA | 2,638 | 2 | 173 | 1 | 0 |
| ASX | 2,164 | 2 | 156 | 7 | 0 |
| LSE | 7,975 | 0 | 149 | 11 | 0 |
| Euronext | 1,764 | 0 | 150 | 3 | 0 |
| HKEX | 3,086 | 68 | 141 | 2 | 0 |
| TSX | 2,440 | 0 | 139 | 2 | 0 |
| TSXV | 1,284 | 0 | 134 | 4 | 0 |
| NYSE | 1,918 | 0 | 100 | 0 | 0 |
| TASE | 709 | 0 | 92 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
