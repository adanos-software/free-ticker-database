# Entry Quality Report

Generated at: `2026-12-20T18:01:56Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 64 |
| pass | 87,995 |
| source_gap | 11,276 |
| warn | 49 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,708 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 1,029 |
| missing_stock_sector | 532 |
| missing_etf_category | 150 |
| low_company_name_overlap | 65 |
| official_isin_mismatch | 25 |
| official_name_mismatch | 24 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,496 | 2 | 3,243 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,604 | 0 | 539 | 0 | 0 |
| NASDAQ | 4,475 | 6 | 321 | 2 | 0 |
| BATS | 1,277 | 0 | 292 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| AMS | 576 | 0 | 222 | 0 | 0 |
| XETRA | 5,501 | 0 | 198 | 1 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| NEO | 183 | 0 | 191 | 0 | 0 |
| TSX | 2,424 | 0 | 177 | 1 | 0 |
| NYSE ARCA | 2,546 | 2 | 174 | 1 | 0 |
| ASX | 2,098 | 2 | 155 | 4 | 0 |
| LSE | 7,132 | 0 | 148 | 2 | 0 |
| Euronext | 1,379 | 0 | 148 | 1 | 0 |
| TSXV | 1,281 | 0 | 137 | 4 | 0 |
| HKEX | 3,099 | 49 | 123 | 3 | 0 |
| NYSE | 1,910 | 0 | 108 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
