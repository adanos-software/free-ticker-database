# Entry Quality Report

Generated at: `2026-12-08T10:20:29Z`

## Status Counts

| Status | Rows |
|---|---:|
| notice | 14 |
| pass | 87,077 |
| source_gap | 10,816 |
| warn | 47 |

## Issue Counts

| Issue | Rows |
|---|---:|
| official_reference_gap | 6,558 |
| venue_missing_official_source | 3,287 |
| expected_missing_primary_isin | 648 |
| missing_stock_sector | 549 |
| missing_etf_category | 145 |
| official_name_mismatch | 24 |
| official_isin_mismatch | 23 |
| low_company_name_overlap | 15 |
| country_isin_mismatch | 1 |

## Top Flagged Exchanges

| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |
|---|---:|---:|---:|---:|---:|
| OTC | 8,499 | 2 | 3,240 | 11 | 0 |
| XSTU | 0 | 0 | 2,773 | 0 | 0 |
| FSX | 7,607 | 0 | 536 | 0 | 0 |
| NASDAQ | 4,494 | 6 | 269 | 3 | 0 |
| XETRA | 5,408 | 0 | 257 | 0 | 0 |
| BMV | 91 | 0 | 253 | 0 | 0 |
| Munich | 0 | 0 | 223 | 0 | 0 |
| XDUS | 0 | 0 | 199 | 0 | 0 |
| AMS | 557 | 0 | 194 | 0 | 0 |
| BVB | 55 | 0 | 192 | 0 | 0 |
| TSX | 2,292 | 0 | 165 | 1 | 0 |
| ASX | 2,099 | 2 | 156 | 2 | 0 |
| LSE | 6,934 | 0 | 149 | 2 | 0 |
| Euronext | 1,343 | 0 | 142 | 1 | 0 |
| TSXV | 1,280 | 0 | 138 | 4 | 0 |
| NYSE ARCA | 2,545 | 2 | 134 | 1 | 0 |
| HKEX | 3,149 | 0 | 128 | 2 | 0 |
| NYSE | 1,925 | 0 | 101 | 0 | 0 |
| NSE_IN | 3,467 | 0 | 92 | 0 | 0 |
| TASE | 711 | 0 | 90 | 0 | 0 |

## Notes

- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.
- `notice` marks soft alias-review hints; it is not a structural row warning.
- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.
- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.
