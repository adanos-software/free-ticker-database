# Source-of-Truth Decisions

Generated at: `2026-12-26T00:28:31Z`

This report converts residual source-gap classes into release-trackable outcomes. It does not fill fields and does not drop rows automatically.

## Outcomes

| Value | Rows |
|---|---:|
| accepted_source_gap | 5105 |
| official_fill_required | 2356 |
| core_exclusion_candidate | 878 |

## Top Classes

| Value | Rows |
|---|---:|
| official_reference_unmatched_source_gap | 5423 |
| official_reference_symbol_collision_gap | 1349 |
| fund_or_trust_identifier_gap | 671 |
| official_industry_taxonomy_unavailable_gap | 381 |
| official_identifier_not_exposed_source_gap | 122 |
| debt_or_securitized_identifier_gap | 114 |
| otc_sector_source_gap | 81 |
| official_product_taxonomy_unavailable_gap | 53 |
| fundlike_stock_sector_gap | 29 |
| capital_pool_or_halted_identifier_gap | 27 |
| exchange_industry_source_gap | 21 |
| inactive_or_legacy_identifier_gap | 17 |
| official_identifier_reference_unmatched_gap | 13 |
| equity_etf_category_gap | 9 |
| adr_cdr_or_depositary_identifier_gap | 7 |
| shell_or_cpc_sector_gap | 7 |
| adr_cdr_or_depositary_sector_gap | 6 |
| commodity_etf_category_gap | 4 |
| fixed_income_etf_category_gap | 2 |
| official_current_directory_absent_identifier_gap | 2 |

## Policy

- `official_fill_required`: get a source/parser or reviewed override before filling.
- `accepted_source_gap`: keep the blank value as a documented source gap.
- Extended OTC official-source gaps are accepted only as blank, review-gated residuals; this does not authorize a metadata fill.
- `core_exclusion_candidate`: review official evidence before adding drop/scope overrides.
- Validator gates fail unresolved, stale, duplicate, or non-review-gated decision rows.
