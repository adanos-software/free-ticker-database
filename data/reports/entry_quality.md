# Entry Quality Report

Generated at: `2026-12-14T08:44:37Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 87,303 |
| source_gap | 10,906 |
| warn | 47 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,630 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 676 |
| missing_stock_sector | 528 |
| missing_etf_category | 184 |
| official_isin_mismatch | 24 |
| official_name_mismatch | 23 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,497 | 2 | 3,242 | 10 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,603 | 0 | 540 | 0 | 0 |
| NASDAQ | 4,495 | 6 | 282 | 3 | 0 |
| XETRA | 5,450 | 0 | 255 | 1 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| AMS | 559 | 0 | 220 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,293 | 0 | 164 | 1 | 0 |
| ASX | 2,099 | 2 | 156 | 2 | 0 |
| LSE | 7,035 | 0 | 153 | 2 | 0 |
| Euronext | 1,355 | 0 | 145 | 1 | 0 |
| NYSE ARCA | 2,544 | 2 | 143 | 1 | 0 |
| TSXV | 1,282 | 0 | 136 | 4 | 0 |
| HKEX | 3,149 | 0 | 129 | 2 | 0 |
| NYSE | 1,925 | 0 | 102 | 0 | 0 |
| NSE_IN | 3,475 | 0 | 91 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
