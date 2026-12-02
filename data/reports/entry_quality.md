# Entry Quality Report

Generated at: `2026-12-02T11:38:08Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 86,922 |
| source_gap | 10,817 |
| warn | 44 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,575 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 651 |
| missing_stock_sector | 549 |
| missing_etf_category | 114 |
| official_name_mismatch | 24 |
| official_isin_mismatch | 20 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,499 | 2 | 3,239 | 12 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,622 | 0 | 521 | 0 | 0 |
| NASDAQ | 4,497 | 6 | 274 | 3 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| XETRA | 5,366 | 0 | 236 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| AMS | 555 | 0 | 194 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,278 | 0 | 178 | 1 | 0 |
| NYSE ARCA | 2,537 | 2 | 177 | 1 | 0 |
| ASX | 2,099 | 2 | 156 | 2 | 0 |
| LSE | 6,881 | 0 | 141 | 2 | 0 |
| Euronext | 1,333 | 0 | 142 | 1 | 0 |
| TSXV | 1,280 | 0 | 139 | 3 | 0 |
| HKEX | 3,148 | 0 | 121 | 3 | 0 |
| NYSE | 1,926 | 0 | 100 | 0 | 0 |
| NSE_IN | 3,462 | 0 | 93 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
