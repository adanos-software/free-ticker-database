# Entry Quality Report

Generated at: `2026-12-03T08:12:19Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 86,921 |
| source_gap | 10,837 |
| warn | 48 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,577 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 672 |
| missing_stock_sector | 550 |
| missing_etf_category | 131 |
| official_name_mismatch | 27 |
| official_isin_mismatch | 21 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,498 | 2 | 3,240 | 12 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,622 | 0 | 521 | 0 | 0 |
| NASDAQ | 4,496 | 6 | 283 | 4 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,366 | 0 | 236 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| AMS | 555 | 0 | 194 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| NYSE ARCA | 2,537 | 2 | 181 | 1 | 0 |
| TSX | 2,278 | 0 | 178 | 1 | 0 |
| ASX | 2,099 | 2 | 156 | 2 | 0 |
| LSE | 6,881 | 0 | 141 | 2 | 0 |
| Euronext | 1,333 | 0 | 142 | 1 | 0 |
| TSXV | 1,280 | 0 | 139 | 3 | 0 |
| HKEX | 3,148 | 0 | 121 | 3 | 0 |
| NYSE | 1,925 | 0 | 100 | 2 | 0 |
| NSE_IN | 3,463 | 0 | 92 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
