# Entry Quality Report

Generated at: `2026-12-20T18:54:42Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 37 |
| pass | 88,207 |
| source_gap | 11,091 |
| warn | 49 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,708 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 840 |
| missing_stock_sector | 532 |
| missing_etf_category | 150 |
| low_company_name_overlap | 38 |
| official_isin_mismatch | 25 |
| official_name_mismatch | 24 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,496 | 2 | 3,243 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,604 | 0 | 539 | 0 | 0 |
| NASDAQ | 4,492 | 6 | 304 | 2 | 0 |
| BATS | 1,299 | 0 | 270 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| AMS | 576 | 0 | 222 | 0 | 0 |
| XETRA | 5,501 | 0 | 198 | 1 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,437 | 0 | 164 | 1 | 0 |
| ASX | 2,098 | 2 | 155 | 4 | 0 |
| LSE | 7,132 | 0 | 148 | 2 | 0 |
| NYSE ARCA | 2,571 | 2 | 149 | 1 | 0 |
| Euronext | 1,379 | 0 | 148 | 1 | 0 |
| TSXV | 1,281 | 0 | 137 | 4 | 0 |
| HKEX | 3,129 | 19 | 123 | 3 | 0 |
| NYSE | 1,912 | 0 | 106 | 0 | 0 |
| NSE_IN | 3,473 | 0 | 93 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
