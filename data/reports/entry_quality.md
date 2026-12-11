# Entry Quality Report

Generated at: `2026-12-11T08:09:38Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 87,281 |
| source_gap | 10,910 |
| warn | 48 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,628 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 665 |
| missing_stock_sector | 550 |
| missing_etf_category | 168 |
| official_isin_mismatch | 25 |
| official_name_mismatch | 23 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,497 | 2 | 3,242 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,599 | 0 | 544 | 0 | 0 |
| NASDAQ | 4,495 | 6 | 279 | 3 | 0 |
| XETRA | 5,446 | 0 | 259 | 1 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| AMS | 559 | 0 | 220 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,292 | 0 | 165 | 1 | 0 |
| ASX | 2,099 | 2 | 156 | 2 | 0 |
| LSE | 7,035 | 0 | 153 | 2 | 0 |
| Euronext | 1,355 | 0 | 145 | 1 | 0 |
| TSXV | 1,280 | 0 | 138 | 4 | 0 |
| NYSE ARCA | 2,545 | 2 | 137 | 1 | 0 |
| HKEX | 3,147 | 0 | 130 | 3 | 0 |
| NYSE | 1,925 | 0 | 102 | 0 | 0 |
| NSE_IN | 3,469 | 0 | 97 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
