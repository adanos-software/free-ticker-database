# Completion Backlog

Generated at: `2026-12-28T16:33:18Z`

## Summary

- Missing primary ISIN rows: `961`
- Missing stock sectors: `504`
- Missing ETF categories: `68`
- Official symbol collisions tracked in exchange references: `9456`
- Core rows hidden only by the legacy global-ticker compatibility export: `5521`

## Next Safe Batches

| Rank | Exchange | Field | Missing | Safe action | Evidence path | Review |
|---|---|---|---:|---|---|---|
| 1 | BATS | missing_isin_primary | 335 | candidate_for_official_followup | Official fund/trust masterfile, prospectus, or reviewed identifier feed. | yes |
| 2 | NYSE ARCA | missing_isin_primary | 142 | candidate_for_official_followup | Official fund/trust masterfile, prospectus, or reviewed identifier feed. | yes |
| 3 | NASDAQ | missing_isin_primary | 120 | candidate_for_official_followup | Official US exchange directories where available; EODHD or strict Yahoo for reviewed ETF residuals. | yes |
| 4 | ASX | missing_isin_primary | 98 | candidate_for_official_followup | asx_listed_companies plus reviewed scope decision for core, extended, or exclude before identifier work. | yes |
| 5 | FSX | missing_sector_stock | 168 | candidate_for_official_followup | Implemented official venue source layer; residual row needs a stronger official taxonomy/detail source. | yes |
| 6 | TSX | missing_isin_primary | 82 | candidate_for_official_followup | Official CSD, issuer, prospectus, transfer-agent, or reviewed identifier source exposing a valid ISIN. | yes |
| 7 | OTC | missing_sector_stock | 81 | candidate_for_official_followup | SEC SIC, issuer filings, OTCMarkets profile, or reviewed secondary company profile. | yes |
| 8 | HKEX | missing_sector_stock | 61 | candidate_for_official_followup | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 9 | TSXV | missing_isin_primary | 47 | candidate_for_official_followup | Official CSD, issuer, prospectus, transfer-agent, or reviewed identifier source exposing a valid ISIN. | yes |
| 10 | NEO | missing_isin_primary | 40 | candidate_for_official_followup | Official CSD, issuer, prospectus, transfer-agent, or reviewed Canada identifier source exposing a valid ISIN. | yes |
| 11 | NSE_IN | missing_sector_stock | 38 | candidate_for_official_followup | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 12 | XETRA | missing_etf_category | 36 | candidate_for_official_followup | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |

These are orchestration candidates only. They do not authorize direct data changes without the listed official or review-gated evidence.

## Top Missing Primary ISINs

| Rank | Exchange | Asset type | Missing | Venue | Source | Review |
|---|---|---|---:|---|---|---|
| 1 | BATS | All | 335 | official_full | Official US exchange directories where available; EODHD or strict Yahoo for reviewed ETF residuals. | yes |
| 2 | NYSE ARCA | All | 142 | official_full | Official US exchange directories where available; EODHD or strict Yahoo for reviewed ETF residuals. | yes |
| 3 | NASDAQ | All | 120 | official_full | Official US exchange directories where available; EODHD or strict Yahoo for reviewed ETF residuals. | yes |
| 4 | ASX | All | 98 | official_partial | Official ASX ISIN workbook. | no |
| 5 | TSX | All | 82 | official_full | TMX official issuer/ETF feeds first; EODHD and strict Yahoo only as reviewed fallbacks. | yes |
| 6 | TSXV | All | 47 | official_full | TMX official issuer/ETF feeds first; EODHD and strict Yahoo only as reviewed fallbacks. | yes |
| 7 | NEO | All | 40 | official_full | TMX official issuer/ETF feeds first; EODHD and strict Yahoo only as reviewed fallbacks. | yes |
| 8 | SSE_CL | All | 17 | official_full | Official exchange masterfile or reviewed secondary identifier source. | yes |
| 9 | SZSE | All | 11 | official_partial | Official SSE/SZSE share and ETF feeds first; reviewed EODHD/XTB fallback only for unresolved rows. | yes |
| 10 | NYSE | All | 11 | official_full | Official US exchange directories where available; EODHD or strict Yahoo for reviewed ETF residuals. | yes |
| 11 | B3 | All | 10 | official_full | Official B3 InstrumentsEquities first; FinanceDatabase reviewed fallback for residual identifiers. | yes |
| 12 | SET | All | 10 | official_full | Official exchange masterfile or reviewed secondary identifier source. | yes |

## Top Missing Stock Sectors

| Rank | Exchange | Asset type | Missing | Venue | Source | Review |
|---|---|---|---:|---|---|---|
| 1 | FSX | Stock | 168 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 2 | OTC | Stock | 81 | official_full | SEC SIC, Alpha Vantage OVERVIEW, and FinanceDatabase as reviewed stock-sector signals. | yes |
| 3 | HKEX | Stock | 61 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 4 | NSE_IN | Stock | 38 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 5 | CSE_LK | Stock | 20 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 6 | NASDAQ | Stock | 20 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 7 | BSE_IN | Stock | 16 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 8 | BVB | Stock | 14 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 9 | B3 | Stock | 12 | official_full | FinanceDatabase and same-ISIN peer propagation, with official industry feeds preferred when available. | yes |
| 10 | HNX | Stock | 10 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 11 | XSTU | Stock | 10 | missing | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |
| 12 | SGX | Stock | 7 | official_full | Official industry classification or reviewed FinanceDatabase sector fallback. | yes |

## Top Missing ETF Categories

| Rank | Exchange | Asset type | Missing | Venue | Source | Review |
|---|---|---|---:|---|---|---|
| 1 | XETRA | ETF | 36 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |
| 2 | NYSE ARCA | ETF | 12 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |
| 3 | NASDAQ | ETF | 12 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |
| 4 | BATS | ETF | 4 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |
| 5 | TSX | ETF | 2 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |
| 6 | AMS | ETF | 1 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |
| 7 | Euronext | ETF | 1 | official_full | Same-ISIN peer propagation plus a reviewed ETF-name category classifier; official fund category feeds where available. | yes |

## Combined Sector/ETF Category Priority

| Rank | Exchange | Missing total | Missing stock_sector | Missing etf_category | Venue |
|---|---|---:|---:|---:|---|
| 1 | FSX | 168 | 168 | 0 | official_full |
| 2 | OTC | 81 | 81 | 0 | official_full |
| 3 | HKEX | 61 | 61 | 0 | official_full |
| 4 | XETRA | 41 | 5 | 36 | official_full |
| 5 | NSE_IN | 38 | 38 | 0 | official_full |
| 6 | NASDAQ | 32 | 20 | 12 | official_full |
| 7 | CSE_LK | 20 | 20 | 0 | official_full |
| 8 | BSE_IN | 16 | 16 | 0 | official_full |
| 9 | BVB | 14 | 14 | 0 | official_full |
| 10 | B3 | 12 | 12 | 0 | official_full |
| 11 | NYSE ARCA | 12 | 0 | 12 | official_full |
| 12 | HNX | 10 | 10 | 0 | official_full |

## Model Migration Prep

- `stock_sector` should become the internal target for stock sector backfills.
- `etf_category` should become the internal target for ETF category backfills.
- The legacy `sector` export has been removed to avoid duplicating typed metadata.
- `core_listings.csv` is the collision-safe canonical core export keyed by `listing_key`.
- `tickers.csv` remains the legacy one-row-per-global-ticker compatibility export.

## Source Block Order

1. High-count primary ISIN residuals
2. High-count stock-sector residuals
3. High-count ETF-category residuals
4. OTC warning review queue
5. Source-gap venues by missing count
6. Missing venues
