# Coverage Report

## Global

| Metric | Value |
|---|---|
| tickers | 66185 |
| core_listings | 64461 |
| aliases | 131204 |
| stocks | 48788 |
| etfs | 17397 |
| isin_coverage | 64771 |
| sector_coverage | 65527 |
| stock_sector_coverage | 48260 |
| etf_category_coverage | 17267 |
| cik_coverage | 7896 |
| figi_coverage | 64322 |
| lei_coverage | 17499 |
| listing_status_rows | 116576 |
| listing_status_intervals | 116576 |
| listing_events | 108789 |
| listing_keys | 99809 |
| instrument_scope_rows | 99809 |
| instrument_scope_core | 64461 |
| instrument_scope_extended | 35348 |
| instrument_scope_primary_listing | 63654 |
| instrument_scope_primary_listing_missing_isin | 807 |
| instrument_scope_otc_listing | 11751 |
| instrument_scope_secondary_cross_listing | 23597 |
| legacy_primary_ticker_collision_rows | 5133 |
| official_masterfile_symbols | 101172 |
| official_masterfile_matches | 72186 |
| official_masterfile_collisions | 11121 |
| official_masterfile_missing | 17865 |
| official_recall_denominator | 101172 |
| official_recall_matches | 72186 |
| official_recall_missing | 28986 |
| official_recall_pct | 71.35 |
| collision_adjusted_recall_denominator | 90051 |
| collision_adjusted_recall_missing | 17865 |
| collision_adjusted_recall_pct | 80.16 |
| collision_adjusted_recall_gap_rate | 19.84 |
| official_full_recall_target_exchanges | 50 |
| official_full_recall_passing_exchanges | 3 |
| official_full_recall_exception_exchanges | 47 |
| collision_adjusted_full_recall_passing_exchanges | 20 |
| collision_adjusted_full_recall_exception_exchanges | 30 |
| official_recall_decision_counts | {'fixed': 3, 'mostly_collision_hidden': 24, 'out_of_current_scope': 33, 'source_unavailable': 5, 'still_actionable': 23} |
| official_recall_exception_decision_counts | {'mostly_collision_hidden': 24, 'still_actionable': 23} |
| official_recall_unclassified_exception_exchanges | 0 |
| official_full_exchanges | 50 |
| official_partial_exchanges | 33 |
| manual_only_exchanges | 0 |
| missing_exchanges | 5 |
| stock_verification_items | 52232 |
| stock_verification_verified | 47042 |
| stock_verification_reference_gap | 4190 |
| stock_verification_missing_from_official | 125 |
| stock_verification_name_mismatch | 864 |
| stock_verification_cross_exchange_collision | 2 |
| etf_verification_items | 18860 |
| etf_verification_verified | 18288 |
| etf_verification_reference_gap | 521 |
| etf_verification_missing_from_official | 34 |
| etf_verification_name_mismatch | 7 |
| etf_verification_cross_exchange_collision | 0 |

## Freshness

| Metric | Value |
|---|---|
| tickers_built_at | 2026-12-22T15:53:01Z |
| tickers_age_hours | 0.03 |
| masterfiles_generated_at | 2026-12-18T13:16:36Z |
| masterfiles_age_hours | 98.64 |
| identifiers_generated_at | 2026-12-22T15:53:10Z |
| identifiers_age_hours | 0.03 |
| listing_history_observed_at | 2026-12-22T15:53:01Z |
| listing_history_age_hours | 0.03 |
| latest_verification_run | data/stock_verification/run-20260504-sgx-isin-refresh |
| latest_verification_generated_at | 2026-05-04T08:25:42Z |
| latest_verification_age_hours | 5575.49 |
| latest_stock_verification_run | data/stock_verification/run-20260504-sgx-isin-refresh |
| latest_stock_verification_generated_at | 2026-05-04T08:25:42Z |
| latest_stock_verification_age_hours | 5575.49 |
| latest_etf_verification_run | data/etf_verification/run-20260504-sgx-isin-refresh |
| latest_etf_verification_generated_at | 2026-05-04T08:25:46Z |
| latest_etf_verification_age_hours | 5575.49 |
| symbol_changes_generated_at | 2026-12-21T15:04:55Z |
| symbol_changes_age_hours | 24.84 |
| symbol_changes_review_rows | 434 |
| entry_quality_generated_at | 2026-12-22T15:53:42Z |
| entry_quality_age_hours | 0.02 |
| entry_quality_rows | 99809 |
| masterfile_collision_review_generated_at | 2026-06-02T19:18:19Z |
| masterfile_collision_review_age_hours | 4868.61 |
| masterfile_collision_review_rows | 11176 |
| ohlcv_plausibility_generated_at | 2026-08-01T16:53:59Z |
| ohlcv_plausibility_age_hours | 3431.02 |
| ohlcv_plausibility_rows | 143 |
| source_gap_classification_generated_at | 2026-12-22T15:53:50Z |
| source_gap_classification_age_hours | 0.02 |
| source_gap_classification_rows | 8153 |

## Freshness Review Summary

Freshness is visibility evidence only. It does not authorize identifiers, sectors, categories, names, or symbol changes.

| Signal | Generated At | Age Hours | Rows | Source Gate |
|---|---|---:|---:|---|
| Dataset build | 2026-12-22T15:53:01Z | 0.03 |  | dataset_age_visibility_no_data_change_authorized |
| Masterfiles | 2026-12-18T13:16:36Z | 98.64 |  | refresh_old_official_sources_before_identity_or_gap_work |
| Identifiers | 2026-12-22T15:53:10Z | 0.03 |  | identifier_age_visibility_no_identifier_backfill_authorized |
| Listing history | 2026-12-22T15:53:01Z | 0.03 |  | refresh_listing_history_before_fresh_listing_status_claims |
| Stock verification | 2026-05-04T08:25:42Z | 5575.49 |  | rerun_verification_before_closing_stock_source_gaps |
| ETF verification | 2026-05-04T08:25:46Z | 5575.49 |  | rerun_verification_before_closing_etf_source_gaps |
| Symbol changes | 2026-12-21T15:04:55Z | 24.84 | 434 | symbol_change_age_visibility_no_symbol_change_authorized |
| Entry quality | 2026-12-22T15:53:42Z | 0.02 | 99809 | entry_quality_age_visibility_no_quality_gate_override |
| Source gaps | 2026-12-22T15:53:50Z | 0.02 | 8153 | source_gap_age_visibility_no_gap_fill_authorized |
| Masterfile collisions | 2026-06-02T19:18:19Z | 4868.61 | 11176 | collision_review_age_visibility_no_symbol_only_match_authorized |
| OHLCV plausibility | 2026-08-01T16:53:59Z | 3431.02 | 143 | ohlcv_age_visibility_plausibility_only |

### Source Freshness Totals

| Metric | Value |
|---|---|
| freshness_status_totals | {"old": 135, "stale": 3} |
| source_age_bucket_totals | {"age_168_336h": 29, "age_48_168h": 3, "age_over_336h": 106} |
| refresh_priority_totals | {"P1": 39, "P2": 99} |
| refresh_queue_totals | {"refresh_official_exchange_directory_before_identity_or_collision_work": 27, "refresh_official_subset_before_gap_enrichment": 71, "restore_or_replace_unavailable_source_before_data_fill": 40} |

### Highest Priority Source Refresh Batches

| Queue | Scope | Mode | Priority | Sources | Rows | Max Age Hours | Source Gate |
|---|---|---|---|---:|---:|---:|---|
| refresh_official_exchange_directory_before_identity_or_collision_work | exchange_directory | network | P1 | 27 | 43261 | 355.25 | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| restore_or_replace_unavailable_source_before_data_fill | exchange_directory | unavailable | P1 | 12 | 39577 | 4868.27 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | network | P2 | 61 | 38307 | 1008.84 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | listed_companies_subset | unavailable | P2 | 25 | 22166 | 4868.27 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | security_lookup_subset | network | P2 | 4 | 1096 | 1008.84 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | exchange_directory | network | P2 | 3 | 23440 | 98.64 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_lookup_subset | unavailable | P2 | 2 | 64 | 4868.27 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_identifier_registry_subset | unavailable | P2 | 1 | 4040 | 2999.66 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | interlisted_subset | network | P2 | 1 | 268 | 493.88 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | corporate_action_daily_list | network | P2 | 1 | 4 | 576.51 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |

## Source Coverage

| Source | Provider | Scope | Mode | Rows | Generated At | Age Hours | Freshness | Refresh Priority | Refresh Queue | Action | Recommended next source | Source gate |
|---|---|---|---|---|---|---:|---|---|---|---|---|---|
| nasdaq_listed | Nasdaq Trader | exchange_directory | network | 5587 | 2026-12-18T13:16:36Z | 98.64 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_other_listed | Nasdaq Trader | exchange_directory | network | 7721 | 2026-12-18T13:16:36Z | 98.64 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_trading_system_adds_deletes | Nasdaq Trader | corporate_action_daily_list | network | 4 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope corporate_action_daily_list before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| lse_company_reports | LSE | listed_companies_subset | unavailable | 12707 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| lse_instrument_search | LSE | security_lookup_subset | unavailable | 0 | 2026-10-11T12:38:35Z | 1731.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| lse_instrument_directory | LSE | security_lookup_subset | unavailable | 64 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| lse_price_explorer | LSE | exchange_directory | unavailable | 11184 | 2026-10-08T15:08:41Z | 1800.77 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| asx_listed_companies | ASX | listed_companies_subset | unavailable | 1987 | 2026-07-19T09:54:21Z | 3750.01 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| cboe_canada_listing_directory | Cboe Canada | exchange_directory | network | 442 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| asx_investment_products | ASX | listed_companies_subset | network | 477 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| set_listed_companies | SET | listed_companies_subset | network | 929 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| set_stock_search | SET | exchange_directory | network | 942 | 2026-12-07T23:48:53Z | 352.1 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| set_etf_search | SET | listed_companies_subset | network | 13 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| set_dr_search | SET | listed_companies_subset | network | 612 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tmx_listed_issuers | TMX | listed_companies_subset | network | 3619 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tmx_etf_screener | TMX | listed_companies_subset | network | 1875 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tmx_interlisted_companies | TMX | interlisted_subset | network | 268 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope interlisted_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| euronext_equities | Euronext | exchange_directory | network | 3811 | 2026-12-08T18:06:08Z | 333.82 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| euronext_etfs | Euronext | listed_companies_subset | network | 4192 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| jpx_listed_issues | JPX | exchange_directory | unavailable | 4444 | 2026-08-25T08:23:53Z | 2863.52 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| jpx_tse_stock_detail | JPX | security_identifier_registry_subset | unavailable | 4040 | 2026-08-19T16:15:20Z | 2999.66 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_identifier_registry_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| deutsche_boerse_listed_companies | Deutsche Boerse | listed_companies_subset | network | 463 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| deutsche_boerse_etfs_etps | Deutsche Boerse | listed_companies_subset | network | 3797 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| deutsche_boerse_xetra_all_tradable_equities | Deutsche Boerse | exchange_directory | network | 5589 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| deutsche_boerse_frankfurt_all_tradable_equities | Deutsche Boerse | exchange_directory | network | 18260 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| six_equity_issuers | SIX | listed_companies_subset | network | 241 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| six_shares_explorer_full | SIX | listed_companies_subset | unavailable | 1 | 2026-08-19T14:30:55Z | 3001.4 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| six_etf_products | SIX | listed_companies_subset | network | 9343 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| six_etp_products | SIX | listed_companies_subset | network | 841 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| b3_instruments_equities | B3 | exchange_directory | unavailable | 2000 | 2026-12-06T20:48:28Z | 379.11 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| b3_listed_etfs | B3 | listed_companies_subset | network | 236 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| b3_bdr_etfs | B3 | listed_companies_subset | network | 321 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| jse_etf_list | JSE | listed_companies_subset | unavailable | 141 | 2026-08-25T08:23:53Z | 2863.52 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| jse_etn_list | JSE | listed_companies_subset | unavailable | 104 | 2026-08-25T08:23:53Z | 2863.52 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| jse_instrument_search | JSE | listed_companies_subset | cache | 0 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_listed_companies | BME | listed_companies_subset | network | 121 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_etf_list | BME | listed_companies_subset | network | 5 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_listed_values | BME | listed_companies_subset | unavailable | 0 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bme_security_prices_directory | BME | exchange_directory | network | 267 | 2026-12-08T18:06:08Z | 333.82 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| bme_growth_prices | BME Growth | listed_companies_subset | network | 0 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| athex_sector_classification | ATHEX | listed_companies_subset | network | 126 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bursa_equity_isin | Bursa Malaysia | listed_companies_subset | unavailable | 1142 | 2026-09-07T14:52:25Z | 2545.04 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bursa_closing_prices | Bursa Malaysia | listed_companies_subset | unavailable | 1281 | 2026-09-07T14:52:25Z | 2545.04 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bse_bw_listed_companies | BSE Botswana | listed_companies_subset | network | 27 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bse_hu_listed_companies | Budapest Stock Exchange | listed_companies_subset | network | 2 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| egx_listed_stocks | EGX | listed_companies_subset | network | 191 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bvl_issuers_directory | CAVALI | security_lookup_subset | network | 31 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| cse_ma_listed_companies | Casablanca Stock Exchange | exchange_directory | unavailable | 82 | 2026-07-27T10:06:05Z | 3557.82 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| cse_lk_all_security_code | CSE Sri Lanka | exchange_directory | network | 322 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| cse_lk_company_info_summary | CSE Sri Lanka | exchange_directory | network | 326 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| dse_tz_listed_companies | DSE Tanzania | listed_companies_subset | network | 17 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bvc_colombia_issuers | BVC | listed_companies_subset | unavailable | 3 | 2026-08-24T09:23:58Z | 2886.52 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| byma_equity_details | BYMA | security_lookup_subset | network | 92 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| mse_mw_listed_companies | MSE Malawi | listed_companies_subset | unavailable | 8 | 2026-07-07T09:07:40Z | 4038.79 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nse_ke_listed_companies | NSE Kenya | exchange_directory | network | 71 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| nse_india_securities_available | NSE India | exchange_directory | network | 3593 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| bse_india_scrips | BSE India | exchange_directory | unavailable | 5165 | 2026-09-21T12:40:24Z | 2211.24 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| hkex_securities_list | HKEX | exchange_directory | network | 3244 | 2026-12-08T18:06:08Z | 333.82 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| sgx_securities_prices | SGX | exchange_directory | network | 769 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| dfm_listed_securities | DFM | exchange_directory | network | 72 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| boursa_kuwait_stocks | Boursa Kuwait | exchange_directory | network | 140 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| bahrain_bourse_listed_companies | Bahrain Bourse | exchange_directory | network | 41 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| bist_kap_mkk_listed_securities | KAP/MKK | exchange_directory | network | 663 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| tadawul_main_market_watch | Saudi Exchange | exchange_directory | network | 414 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| adx_market_watch | ADX | exchange_directory | network | 128 | 2026-12-08T18:06:08Z | 333.82 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| qse_market_watch | QSE | exchange_directory | network | 57 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| muscat_securities_companies | MSX | exchange_directory | network | 108 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| rse_listed_companies | RSE | listed_companies_subset | unavailable | 1 | 2026-11-01T13:10:30Z | 1226.74 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| gse_listed_companies | GSE | listed_companies_subset | network | 18 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| luse_listed_companies | LuSE | listed_companies_subset | unavailable | 15 | 2026-09-28T18:10:57Z | 2037.74 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bolsa_santiago_instruments | Bolsa de Santiago | exchange_directory | network | 121 | 2026-12-08T18:06:08Z | 333.82 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| sem_isin | SEM | exchange_directory | unavailable | 48 | 2026-11-30T18:59:18Z | 524.93 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| use_ug_listed_companies | USE Uganda | listed_companies_subset | network | 7 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nzx_instruments | NZX | exchange_directory | network | 172 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| nasdaq_mutual_fund_quotes | Nasdaq | security_lookup_subset | network | 6 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| zse_zw_listed_companies | ZSE Zimbabwe | listed_companies_subset | network | 24 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bvb_shares_directory | BVB | exchange_directory | network | 88 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| bvb_fund_units_directory | BVB | listed_companies_subset | network | 11 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngx_equities_price_list | NGX | listed_companies_subset | network | 128 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngx_company_profile_directory | NGX | exchange_directory | unavailable | 130 | 2026-09-20T18:35:59Z | 2229.32 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_stock_search | BMV | listed_companies_subset | unavailable | 10 | 2026-08-02T08:35:09Z | 3415.33 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_capital_trust_search | BMV | listed_companies_subset | unavailable | 5 | 2026-08-02T08:35:09Z | 3415.33 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_etf_search | BMV | listed_companies_subset | unavailable | 1 | 2026-10-29T12:50:15Z | 1299.08 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_market_data_securities | BMV | listed_companies_subset | unavailable | 10 | 2026-08-02T08:35:09Z | 3415.33 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_issuer_directory | BMV | listed_companies_subset | unavailable | 76 | 2026-08-19T15:05:31Z | 3000.83 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_stockholm_shares | Nasdaq Nordic | listed_companies_subset | network | 738 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_stockholm_shares_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_helsinki_shares | Nasdaq Nordic | listed_companies_subset | network | 198 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_helsinki_shares_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_iceland_shares | Nasdaq Nordic | listed_companies_subset | network | 33 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| spotlight_companies_directory | Spotlight | listed_companies_subset | network | 135 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| spotlight_companies_search | Spotlight | listed_companies_subset | network | 0 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngm_companies_page | NGM | listed_companies_subset | network | 53 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngm_market_data_equities | NGM | listed_companies_subset | unavailable | 30 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_copenhagen_shares | Nasdaq Nordic | listed_companies_subset | network | 144 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_copenhagen_shares_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_stockholm_etfs | Nasdaq Nordic | listed_companies_subset | network | 36 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_helsinki_etfs | Nasdaq Nordic | listed_companies_subset | network | 2 | 2026-11-27T16:31:26Z | 599.39 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_copenhagen_etfs | Nasdaq Nordic | listed_companies_subset | network | 1 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_copenhagen_etf_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_stockholm_trackers | Nasdaq Nordic | listed_companies_subset | network | 6 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| twse_listed_companies | TWSE | exchange_directory | network | 1098 | 2026-12-09T21:12:25Z | 306.71 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| twse_etf_list | TWSE | listed_companies_subset | network | 283 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sse_a_share_list | SSE | listed_companies_subset | network | 2360 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sse_etf_list | SSE | listed_companies_subset | network | 965 | 2026-12-08T18:06:08Z | 333.82 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| szse_a_share_list | SZSE | listed_companies_subset | unavailable | 2893 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| szse_b_share_list | SZSE | listed_companies_subset | network | 36 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| szse_etf_list | SZSE | listed_companies_subset | network | 772 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tpex_mainboard_daily_quotes | TPEX | listed_companies_subset | unavailable | 896 | 2026-10-02T11:25:55Z | 1948.49 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| tpex_etf_filter | TPEX | listed_companies_subset | network | 118 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tpex_mainboard_basic_info | MOPS | listed_companies_subset | network | 900 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tpex_emerging_basic_info | MOPS | listed_companies_subset | network | 379 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| krx_listed_companies | KRX | exchange_directory | unavailable | 2758 | 2026-10-08T15:08:41Z | 1800.77 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| krx_etf_finder | KRX | exchange_directory | network | 1197 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| psx_listed_companies | PSX | listed_companies_subset | network | 571 | 2026-11-29T15:27:06Z | 552.47 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| psx_symbol_name_daily | PSX | listed_companies_subset | unavailable | 383 | 2026-08-19T14:11:11Z | 3001.73 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| psx_dps_symbols | PSX | exchange_directory | unavailable | 724 | 2026-09-20T18:35:59Z | 2229.32 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| pse_listed_company_directory | PSE | exchange_directory | network | 384 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| pse_cz_shares_directory | Prague Stock Exchange | listed_companies_subset | network | 63 | 2026-11-29T15:27:06Z | 552.47 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| idx_listed_companies | IDX | listed_companies_subset | network | 962 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| idx_company_profiles | IDX | exchange_directory | network | 942 | 2026-12-07T20:40:00Z | 355.25 | old | P1 | refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| wse_listed_companies | GPW | listed_companies_subset | unavailable | 403 | 2026-08-19T14:53:11Z | 3001.03 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| newconnect_listed_companies | NewConnect | listed_companies_subset | network | 347 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| wse_etf_list | GPW | listed_companies_subset | unavailable | 38 | 2026-08-19T14:53:11Z | 3001.03 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| tase_securities_marketdata | TASE | listed_companies_subset | network | 530 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tase_etf_marketdata | TASE | listed_companies_subset | network | 471 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tase_foreign_etf_search | TASE | listed_companies_subset | unavailable | 15 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| tase_participating_unit_search | TASE | listed_companies_subset | unavailable | 16 | 2026-06-02T19:38:59Z | 4868.27 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| hose_listed_stocks | HOSE | listed_companies_subset | network | 408 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| hose_etf_list | HOSE | listed_companies_subset | network | 21 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| hose_fund_certificate_list | HOSE | listed_companies_subset | network | 3 | 2026-11-10T15:04:29Z | 1008.84 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| hnx_listed_securities | HNX | exchange_directory | unavailable | 299 | 2026-10-30T13:03:52Z | 1274.85 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| upcom_registered_securities | HNX | exchange_directory | unavailable | 818 | 2026-09-08T06:43:05Z | 2529.2 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| vienna_listed_companies | Wiener Boerse | listed_companies_subset | network | 65 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| zagreb_securities_directory | ZSE Croatia | listed_companies_subset | network | 71 | 2026-12-02T02:02:14Z | 493.88 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sec_company_tickers_exchange | SEC | exchange_directory | network | 10132 | 2026-12-18T13:16:36Z | 98.64 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| otc_markets_security_profile | OTC Markets | security_lookup_subset | network | 967 | 2026-11-28T15:24:41Z | 576.51 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| otc_markets_stock_screener | OTC Markets | exchange_directory | unavailable | 11925 | 2026-06-02T19:38:59Z | 4868.27 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |

## Source Refresh Priority

| Priority | Sources |
|---|---:|
| P1 | 39 |
| P2 | 99 |

## Source Refresh Queues

| Queue | Sources |
|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | 27 |
| refresh_official_subset_before_gap_enrichment | 71 |
| restore_or_replace_unavailable_source_before_data_fill | 40 |

## Source Refresh Queue By Scope

| Queue | Scope | Sources |
|---|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | exchange_directory | 27 |
| refresh_official_subset_before_gap_enrichment | corporate_action_daily_list | 1 |
| refresh_official_subset_before_gap_enrichment | exchange_directory | 3 |
| refresh_official_subset_before_gap_enrichment | interlisted_subset | 1 |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | 62 |
| refresh_official_subset_before_gap_enrichment | security_lookup_subset | 4 |
| restore_or_replace_unavailable_source_before_data_fill | exchange_directory | 12 |
| restore_or_replace_unavailable_source_before_data_fill | listed_companies_subset | 25 |
| restore_or_replace_unavailable_source_before_data_fill | security_identifier_registry_subset | 1 |
| restore_or_replace_unavailable_source_before_data_fill | security_lookup_subset | 2 |

## Source Refresh Queue By Mode

| Queue | Mode | Sources |
|---|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | network | 27 |
| refresh_official_subset_before_gap_enrichment | cache | 1 |
| refresh_official_subset_before_gap_enrichment | network | 70 |
| restore_or_replace_unavailable_source_before_data_fill | unavailable | 40 |

## Source Refresh Queue By Priority

| Queue | Priority | Sources |
|---|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | P1 | 27 |
| refresh_official_subset_before_gap_enrichment | P2 | 71 |
| restore_or_replace_unavailable_source_before_data_fill | P1 | 12 |
| restore_or_replace_unavailable_source_before_data_fill | P2 | 28 |

## Source Age Buckets

| Age bucket | Sources |
|---|---:|
| age_168_336h | 29 |
| age_48_168h | 3 |
| age_over_336h | 106 |

## Source Refresh Queue By Age Bucket

| Queue | Age bucket | Sources |
|---|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | age_168_336h | 19 |
| refresh_official_exchange_directory_before_identity_or_collision_work | age_over_336h | 8 |
| refresh_official_subset_before_gap_enrichment | age_168_336h | 10 |
| refresh_official_subset_before_gap_enrichment | age_48_168h | 3 |
| refresh_official_subset_before_gap_enrichment | age_over_336h | 58 |
| restore_or_replace_unavailable_source_before_data_fill | age_over_336h | 40 |

## Source Refresh Strategies

| Queue | Strategy | Sources |
|---|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | refresh_official_exchange_directory_before_identity_or_collision_work | 27 |
| refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | 71 |
| restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | 40 |

## Source Refresh Evidence

| Queue | Evidence required | Sources |
|---|---|---:|
| refresh_official_exchange_directory_before_identity_or_collision_work | official_exchange_directory_refresh_artifact_with_generated_at_and_row_count | 27 |
| refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | 71 |
| restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | 40 |

## Top Source Refresh Batches

| Queue | Scope | Mode | Priority | Sources | Rows | Max age hours | Strategy | Evidence required | Recommended next source | Source gate |
|---|---|---|---|---:|---:|---:|---|---|---|---|
| refresh_official_exchange_directory_before_identity_or_collision_work | exchange_directory | network | P1 | 27 | 43261 | 355.25 | refresh_official_exchange_directory_before_identity_or_collision_work | official_exchange_directory_refresh_artifact_with_generated_at_and_row_count | Refresh the official exchange-directory source for scope exchange_directory using mode network. | Do not perform identity, collision, or listing-add work until the official exchange directory is freshly regenerated. |
| restore_or_replace_unavailable_source_before_data_fill | exchange_directory | unavailable | P1 | 12 | 39577 | 4868.27 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | network | P2 | 61 | 38307 | 1008.84 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | listed_companies_subset | unavailable | P2 | 25 | 22166 | 4868.27 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | security_lookup_subset | network | P2 | 4 | 1096 | 1008.84 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | exchange_directory | network | P2 | 3 | 23440 | 98.64 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_lookup_subset | unavailable | P2 | 2 | 64 | 4868.27 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_identifier_registry_subset | unavailable | P2 | 1 | 4040 | 2999.66 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope security_identifier_registry_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | interlisted_subset | network | P2 | 1 | 268 | 493.88 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope interlisted_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | corporate_action_daily_list | network | P2 | 1 | 4 | 576.51 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope corporate_action_daily_list before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | cache | P2 | 1 | 0 | 4868.27 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |

## Exchange Coverage

| Exchange | Venue Status | Tickers | ISIN | Sector | CIK | FIGI | LEI | Masterfile Symbols | Matches | Collisions | Missing | Recall % | Recall Gap % | Collision-Adjusted Recall % | Collision-Adjusted Missing | Recall Decision | Recall Exception | Verified on Covered |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---:|
| ADX | official_full | 99 | 99 | 99 | 0 | 85 | 7 | 128 | 97 | 31 | 0 | 75.78 | 24.22 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=31;symbol_collisions=31 | 100.0 |
| AMS | official_full | 800 | 799 | 799 | 0 | 319 | 153 | 614 | 578 | 32 | 4 | 94.14 | 5.86 | 99.31 | 4 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=36;symbol_collisions=32 | 100.0 |
| ASX | official_partial | 2259 | 2161 | 2253 | 30 | 1141 | 99 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| ATHEX | official_partial | 162 | 162 | 162 | 0 | 126 | 124 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| B3 | official_full | 1604 | 1592 | 1592 | 0 | 1250 | 0 | 2000 | 1512 | 0 | 488 | 75.6 | 24.4 | 75.6 | 488 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=488;symbol_collisions=0 | 100.0 |
| BATS | official_full | 1565 | 1323 | 1504 | 0 | 949 | 226 | 1709 | 1543 | 38 | 128 | 90.29 | 9.71 | 92.34 | 128 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=166;symbol_collisions=38 | 100.0 |
| BCBA | official_partial | 92 | 92 | 91 | 0 | 60 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BHB | official_full | 31 | 31 | 31 | 0 | 26 | 7 | 41 | 31 | 9 | 1 | 75.61 | 24.39 | 96.88 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10;symbol_collisions=9 | 100.0 |
| BIST | official_full | 643 | 643 | 640 | 0 | 613 | 549 | 663 | 641 | 22 | 0 | 96.68 | 3.32 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=22;symbol_collisions=22 | 100.0 |
| BK | official_full | 117 | 117 | 115 | 0 | 104 | 0 | 140 | 112 | 27 | 1 | 80.0 | 20.0 | 99.12 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=28;symbol_collisions=27 | 100.0 |
| BME | official_full | 276 | 276 | 276 | 3 | 219 | 212 | 267 | 242 | 0 | 25 | 90.64 | 9.36 | 90.64 | 25 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=25;symbol_collisions=0 | 100.0 |
| BMV | official_partial | 344 | 341 | 344 | 0 | 158 | 47 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BSE_BW | official_partial | 39 | 38 | 36 | 0 | 36 | 5 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BSE_HU | official_partial | 50 | 50 | 50 | 0 | 38 | 5 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BSE_IN | official_full | 5051 | 5051 | 5035 | 0 | 2565 | 0 | 5165 | 5012 | 120 | 33 | 97.04 | 2.96 | 99.35 | 33 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=153;symbol_collisions=120 | 100.0 |
| BVB | official_full | 247 | 247 | 232 | 0 | 80 | 76 | 88 | 50 | 38 | 0 | 56.82 | 43.18 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=38;symbol_collisions=38 | 100.0 |
| BVC | official_partial | 3 | 3 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BVL | official_partial | 33 | 33 | 33 | 0 | 31 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| Borsa Italiana | official_full | 952 | 952 | 952 | 0 | 275 | 274 | 2976 | 899 | 1604 | 473 | 30.21 | 69.79 | 65.52 | 473 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=2077;symbol_collisions=1604 |  |
| Bursa | official_partial | 1039 | 1039 | 1039 | 0 | 935 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| CPH | official_partial | 153 | 153 | 151 | 0 | 144 | 138 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| CSE_LK | official_full | 328 | 328 | 309 | 0 | 305 | 0 | 326 | 323 | 0 | 3 | 99.08 | 0.92 | 99.08 | 3 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3;symbol_collisions=0 | 100.0 |
| CSE_MA | official_full | 83 | 83 | 81 | 0 | 61 | 0 | 82 | 18 | 64 | 0 | 21.95 | 78.05 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=64;symbol_collisions=64 | 92.42 |
| DFM | official_full | 54 | 54 | 54 | 0 | 45 | 2 | 72 | 54 | 17 | 1 | 75.0 | 25.0 | 98.18 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=18;symbol_collisions=17 | 100.0 |
| DSE_TZ | official_partial | 17 | 17 | 17 | 0 | 15 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| EGX | official_partial | 223 | 223 | 223 | 0 | 195 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| Euronext | official_full | 1632 | 1632 | 1631 | 7 | 1062 | 836 | 2020 | 1458 | 297 | 265 | 72.18 | 27.82 | 84.62 | 265 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=562;symbol_collisions=297 | 100.0 |
| FSX | official_full | 8143 | 8141 | 7807 | 0 | 0 | 0 | 18260 | 7754 | 4484 | 6022 | 42.46 | 57.54 | 56.29 | 6022 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10506;symbol_collisions=4484 |  |
| GSE | official_partial | 19 | 19 | 19 | 0 | 18 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| HEL | official_partial | 199 | 199 | 199 | 1 | 192 | 5 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| HKEX | official_full | 3274 | 3274 | 3221 | 0 | 2970 | 265 | 3244 | 3175 | 68 | 1 | 97.87 | 2.13 | 99.97 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=69;symbol_collisions=68 | 100.0 |
| HNX | official_full | 137 | 137 | 127 | 0 | 105 | 0 | 299 | 136 | 163 | 0 | 45.48 | 54.52 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=163;symbol_collisions=163 | 100.0 |
| HOSE | official_partial | 153 | 153 | 153 | 2 | 153 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| ICE_IS | official_partial | 18 | 18 | 18 | 1 | 18 | 18 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| IDX | official_full | 756 | 752 | 756 | 0 | 572 | 0 | 942 | 743 | 183 | 16 | 78.87 | 21.13 | 97.89 | 16 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=199;symbol_collisions=183 | 100.0 |
| ISE | official_full | 14 | 14 | 14 | 0 | 12 | 9 | 15 | 8 | 7 | 0 | 53.33 | 46.67 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=7;symbol_collisions=7 | 100.0 |
| JSE | official_partial | 212 | 212 | 212 | 2 | 165 | 131 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| KOSDAQ | official_full | 1605 | 1605 | 1605 | 0 | 1578 | 0 | 1820 | 1587 | 3 | 230 | 87.2 | 12.8 | 87.34 | 230 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=233;symbol_collisions=3 | 99.62 |
| KRX | official_full | 1991 | 1990 | 1991 | 0 | 1793 | 0 | 2135 | 1940 | 14 | 181 | 90.87 | 9.13 | 91.47 | 181 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=195;symbol_collisions=14 | 99.76 |
| LSE | official_full | 7387 | 7383 | 7381 | 16 | 6464 | 4326 | 11184 | 7175 | 746 | 3263 | 64.15 | 35.85 | 68.74 | 3263 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=4009;symbol_collisions=746 | 99.32 |
| LUSE | official_partial | 22 | 22 | 22 | 0 | 21 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| MSE_MW | official_partial | 8 | 8 | 8 | 0 | 7 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| MSX | official_full | 95 | 92 | 95 | 0 | 0 | 0 | 108 | 93 | 13 | 2 | 86.11 | 13.89 | 97.89 | 2 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=15;symbol_collisions=13 | 100.0 |
| Munich | missing | 223 | 223 | 214 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| NASDAQ | official_full | 4800 | 4706 | 4734 | 3526 | 3175 | 1324 | 5611 | 4601 | 56 | 954 | 82.0 | 18.0 | 82.83 | 954 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=1010;symbol_collisions=56 | 99.56 |
| NEO | official_full | 371 | 329 | 369 | 0 | 143 | 1 | 442 | 331 | 31 | 80 | 74.89 | 25.11 | 80.54 | 80 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=111;symbol_collisions=31 | 100.0 |
| NGX | official_full | 145 | 145 | 145 | 0 | 133 | 76 | 130 | 130 | 0 | 0 | 100.0 | 0.0 | 100.0 | 0 | fixed |  | 100.0 |
| NMFQS | official_partial | 6 | 6 | 6 | 0 | 6 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  |  |
| NSE_IN | official_full | 3566 | 3565 | 3395 | 0 | 2472 | 0 | 3593 | 3521 | 72 | 0 | 98.0 | 2.0 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=72;symbol_collisions=72 | 100.0 |
| NSE_KE | official_full | 82 | 82 | 81 | 0 | 42 | 1 | 71 | 47 | 24 | 0 | 66.2 | 33.8 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=24;symbol_collisions=24 | 100.0 |
| NYSE | official_full | 2018 | 1999 | 2009 | 1940 | 1394 | 964 | 3786 | 1932 | 570 | 1284 | 51.03 | 48.97 | 60.07 | 1284 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=1854;symbol_collisions=570 | 100.0 |
| NYSE ARCA | official_full | 2714 | 2607 | 2673 | 107 | 1949 | 327 | 2800 | 2691 | 25 | 84 | 96.11 | 3.89 | 96.97 | 84 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=109;symbol_collisions=25 | 100.0 |
| NYSE MKT | official_full | 229 | 226 | 227 | 120 | 121 | 41 | 307 | 223 | 34 | 50 | 72.64 | 27.36 | 81.68 | 50 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=84;symbol_collisions=34 | 100.0 |
| NZX | official_full | 85 | 85 | 85 | 0 | 45 | 1 | 172 | 85 | 86 | 1 | 49.42 | 50.58 | 98.84 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=87;symbol_collisions=86 | 100.0 |
| OSL | official_full | 318 | 318 | 316 | 2 | 258 | 243 | 294 | 285 | 8 | 1 | 96.94 | 3.06 | 99.65 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=9;symbol_collisions=8 | 100.0 |
| OTC | official_full | 11751 | 11066 | 11654 | 2087 | 8677 | 2788 | 11925 | 8266 | 26 | 3633 | 69.32 | 30.68 | 69.47 | 3633 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3659;symbol_collisions=26 | 88.97 |
| PSE | official_full | 174 | 174 | 162 | 1 | 87 | 16 | 384 | 169 | 121 | 94 | 44.01 | 55.99 | 64.26 | 94 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=215;symbol_collisions=121 | 100.0 |
| PSE_CZ | official_partial | 27 | 27 | 27 | 0 | 23 | 21 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| PSX | official_full | 390 | 384 | 390 | 3 | 260 | 0 | 724 | 390 | 143 | 191 | 53.87 | 46.13 | 67.13 | 191 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=334;symbol_collisions=143 | 99.73 |
| QSE | official_full | 55 | 55 | 55 | 0 | 0 | 0 | 57 | 55 | 2 | 0 | 96.49 | 3.51 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=2;symbol_collisions=2 | 100.0 |
| RSE | official_partial | 2 | 2 | 2 | 0 | 2 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SEM | official_full | 52 | 52 | 52 | 0 | 49 | 2 | 48 | 48 | 0 | 0 | 100.0 | 0.0 | 100.0 | 0 | fixed |  | 90.2 |
| SET | official_full | 779 | 769 | 779 | 4 | 319 | 0 | 942 | 769 | 134 | 39 | 81.63 | 18.37 | 95.17 | 39 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=173;symbol_collisions=134 | 100.0 |
| SGX | official_full | 647 | 647 | 640 | 0 | 8 | 18 | 769 | 638 | 131 | 0 | 82.96 | 17.04 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=131;symbol_collisions=131 | 99.63 |
| SIX | official_partial | 1452 | 1452 | 1452 | 2 | 752 | 348 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SSE | official_partial | 2795 | 2769 | 2795 | 0 | 2174 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SSE_CL | official_full | 129 | 110 | 128 | 0 | 85 | 1 | 121 | 121 | 0 | 0 | 100.0 | 0.0 | 100.0 | 0 | fixed |  | 98.97 |
| STO | official_partial | 876 | 876 | 875 | 2 | 810 | 791 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SZSE | official_partial | 3150 | 3139 | 3150 | 0 | 2593 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| TADAWUL | official_full | 205 | 205 | 204 | 0 | 191 | 0 | 414 | 203 | 211 | 0 | 49.03 | 50.97 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=211;symbol_collisions=211 | 100.0 |
| TASE | official_partial | 801 | 801 | 800 | 0 | 670 | 14 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| TPEX | official_partial | 1119 | 1119 | 1119 | 0 | 917 | 2 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| TSE | official_full | 4137 | 4137 | 4137 | 0 | 4060 | 485 | 4444 | 4103 | 340 | 1 | 92.33 | 7.67 | 99.98 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=341;symbol_collisions=340 | 100.0 |
| TSX | official_full | 2579 | 2530 | 2568 | 12 | 1571 | 27 | 785 | 590 | 189 | 6 | 75.16 | 24.84 | 98.99 | 6 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=195;symbol_collisions=189 | 99.32 |
| TSXV | official_full | 1422 | 1375 | 1421 | 13 | 823 | 4 | 1518 | 1322 | 193 | 3 | 87.09 | 12.91 | 99.77 | 3 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=196;symbol_collisions=193 | 92.78 |
| TWSE | official_full | 1288 | 1288 | 1286 | 0 | 1165 | 3 | 1098 | 1063 | 35 | 0 | 96.81 | 3.19 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=35;symbol_collisions=35 | 100.0 |
| TXSE | official_full | 0 | 0 | 0 | 0 | 0 | 0 | 32 | 0 | 21 | 11 | 0.0 | 100.0 | 0.0 | 11 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=32;symbol_collisions=21 |  |
| UPCOM | official_full | 2 | 2 | 2 | 0 | 2 | 0 | 818 | 2 | 523 | 293 | 0.24 | 99.76 | 0.68 | 293 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=816;symbol_collisions=523 | 100.0 |
| USE_UG | official_partial | 7 | 7 | 7 | 0 | 7 | 7 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| VSE | official_partial | 88 | 87 | 86 | 0 | 53 | 50 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| WSE | official_partial | 582 | 582 | 582 | 7 | 540 | 521 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| XDUS | missing | 199 | 199 | 194 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| XETRA | official_full | 5700 | 5699 | 5595 | 8 | 3794 | 1909 | 5589 | 5420 | 166 | 3 | 96.98 | 3.02 | 99.94 | 3 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=169;symbol_collisions=166 | 99.88 |
| XHAM | missing | 12 | 12 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| XHAN | missing | 80 | 80 | 79 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| XSTU | missing | 2773 | 2773 | 2633 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| ZSE | official_partial | 23 | 23 | 23 | 0 | 23 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| ZSE_ZW | official_partial | 27 | 27 | 27 | 0 | 24 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |

## Per-Exchange Recall Exceptions

| Exchange | Recall % | Collision-Adjusted Recall % | Official Rows | Missing Or Collision-Hidden | True Missing Excluding Collisions | Collision-Hidden | Decision | Next Action | Exception |
|---|---:|---:|---:|---:|---:|---:|---|---|---|
| TXSE | 0.0 | 0.0 | 32 | 32 | 11 | 21 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=32;symbol_collisions=21 |
| UPCOM | 0.24 | 0.68 | 818 | 816 | 293 | 523 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=816;symbol_collisions=523 |
| CSE_MA | 21.95 | 100.0 | 82 | 64 | 0 | 64 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=64;symbol_collisions=64 |
| Borsa Italiana | 30.21 | 65.52 | 2976 | 2077 | 473 | 1604 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=2077;symbol_collisions=1604 |
| FSX | 42.46 | 56.29 | 18260 | 10506 | 6022 | 4484 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10506;symbol_collisions=4484 |
| PSE | 44.01 | 64.26 | 384 | 215 | 94 | 121 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=215;symbol_collisions=121 |
| HNX | 45.48 | 100.0 | 299 | 163 | 0 | 163 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=163;symbol_collisions=163 |
| TADAWUL | 49.03 | 100.0 | 414 | 211 | 0 | 211 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=211;symbol_collisions=211 |
| NZX | 49.42 | 98.84 | 172 | 87 | 1 | 86 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=87;symbol_collisions=86 |
| NYSE | 51.03 | 60.07 | 3786 | 1854 | 1284 | 570 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=1854;symbol_collisions=570 |
| ISE | 53.33 | 100.0 | 15 | 7 | 0 | 7 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=7;symbol_collisions=7 |
| PSX | 53.87 | 67.13 | 724 | 334 | 191 | 143 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=334;symbol_collisions=143 |
| BVB | 56.82 | 100.0 | 88 | 38 | 0 | 38 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=38;symbol_collisions=38 |
| LSE | 64.15 | 68.74 | 11184 | 4009 | 3263 | 746 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=4009;symbol_collisions=746 |
| NSE_KE | 66.2 | 100.0 | 71 | 24 | 0 | 24 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=24;symbol_collisions=24 |
| OTC | 69.32 | 69.47 | 11925 | 3659 | 3633 | 26 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3659;symbol_collisions=26 |
| Euronext | 72.18 | 84.62 | 2020 | 562 | 265 | 297 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=562;symbol_collisions=297 |
| NYSE MKT | 72.64 | 81.68 | 307 | 84 | 50 | 34 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=84;symbol_collisions=34 |
| NEO | 74.89 | 80.54 | 442 | 111 | 80 | 31 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=111;symbol_collisions=31 |
| DFM | 75.0 | 98.18 | 72 | 18 | 1 | 17 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=18;symbol_collisions=17 |
| TSX | 75.16 | 98.99 | 785 | 195 | 6 | 189 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=195;symbol_collisions=189 |
| B3 | 75.6 | 75.6 | 2000 | 488 | 488 | 0 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=488;symbol_collisions=0 |
| BHB | 75.61 | 96.88 | 41 | 10 | 1 | 9 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10;symbol_collisions=9 |
| ADX | 75.78 | 100.0 | 128 | 31 | 0 | 31 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=31;symbol_collisions=31 |
| IDX | 78.87 | 97.89 | 942 | 199 | 16 | 183 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=199;symbol_collisions=183 |
| BK | 80.0 | 99.12 | 140 | 28 | 1 | 27 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=28;symbol_collisions=27 |
| SET | 81.63 | 95.17 | 942 | 173 | 39 | 134 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=173;symbol_collisions=134 |
| NASDAQ | 82.0 | 82.83 | 5611 | 1010 | 954 | 56 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=1010;symbol_collisions=56 |
| SGX | 82.96 | 100.0 | 769 | 131 | 0 | 131 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=131;symbol_collisions=131 |
| MSX | 86.11 | 97.89 | 108 | 15 | 2 | 13 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=15;symbol_collisions=13 |
| TSXV | 87.09 | 99.77 | 1518 | 196 | 3 | 193 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=196;symbol_collisions=193 |
| KOSDAQ | 87.2 | 87.34 | 1820 | 233 | 230 | 3 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=233;symbol_collisions=3 |
| BATS | 90.29 | 92.34 | 1709 | 166 | 128 | 38 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=166;symbol_collisions=38 |
| BME | 90.64 | 90.64 | 267 | 25 | 25 | 0 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=25;symbol_collisions=0 |
| KRX | 90.87 | 91.47 | 2135 | 195 | 181 | 14 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=195;symbol_collisions=14 |
| TSE | 92.33 | 99.98 | 4444 | 341 | 1 | 340 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=341;symbol_collisions=340 |
| AMS | 94.14 | 99.31 | 614 | 36 | 4 | 32 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=36;symbol_collisions=32 |
| NYSE ARCA | 96.11 | 96.97 | 2800 | 109 | 84 | 25 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=109;symbol_collisions=25 |
| QSE | 96.49 | 100.0 | 57 | 2 | 0 | 2 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=2;symbol_collisions=2 |
| BIST | 96.68 | 100.0 | 663 | 22 | 0 | 22 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=22;symbol_collisions=22 |
| TWSE | 96.81 | 100.0 | 1098 | 35 | 0 | 35 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=35;symbol_collisions=35 |
| OSL | 96.94 | 99.65 | 294 | 9 | 1 | 8 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=9;symbol_collisions=8 |
| XETRA | 96.98 | 99.94 | 5589 | 169 | 3 | 166 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=169;symbol_collisions=166 |
| BSE_IN | 97.04 | 99.35 | 5165 | 153 | 33 | 120 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=153;symbol_collisions=120 |
| HKEX | 97.87 | 99.97 | 3244 | 69 | 1 | 68 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=69;symbol_collisions=68 |
| NSE_IN | 98.0 | 100.0 | 3593 | 72 | 0 | 72 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=72;symbol_collisions=72 |
| CSE_LK | 99.08 | 99.08 | 326 | 3 | 3 | 0 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3;symbol_collisions=0 |

## Country Coverage

| Country | Tickers | ISIN | Sector | CIK | FIGI | LEI |
|---|---|---|---|---|---|---|
| Argentina | 62 | 62 | 62 | 0 | 56 | 0 |
| Australia | 1500 | 1398 | 1494 | 54 | 1172 | 113 |
| Austria | 50 | 50 | 50 | 1 | 41 | 39 |
| Bahamas | 5 | 5 | 5 | 2 | 5 | 0 |
| Bahrain | 32 | 32 | 32 | 0 | 27 | 7 |
| Belgium | 127 | 127 | 127 | 6 | 113 | 108 |
| Bermuda | 548 | 548 | 537 | 58 | 472 | 122 |
| Botswana | 24 | 24 | 24 | 0 | 24 | 0 |
| Brazil | 1619 | 1609 | 1607 | 14 | 1259 | 2 |
| British Virgin Islands | 161 | 161 | 161 | 104 | 86 | 21 |
| Bulgaria | 12 | 12 | 11 | 1 | 11 | 0 |
| Canada | 4583 | 4446 | 4438 | 268 | 3069 | 27 |
| Cayman Islands | 2368 | 2360 | 2325 | 609 | 1801 | 238 |
| Chile | 115 | 96 | 115 | 3 | 84 | 2 |
| China | 6480 | 6438 | 6467 | 3 | 5244 | 10 |
| Colombia | 4 | 4 | 4 | 0 | 0 | 0 |
| Croatia | 23 | 23 | 23 | 0 | 23 | 0 |
| Cyprus | 18 | 18 | 18 | 1 | 11 | 0 |
| Czech Republic | 24 | 24 | 24 | 0 | 23 | 20 |
| Denmark | 151 | 151 | 148 | 3 | 142 | 135 |
| Egypt | 225 | 225 | 225 | 0 | 197 | 0 |
| Estonia | 5 | 5 | 5 | 0 | 4 | 3 |
| Faroe Islands | 3 | 3 | 3 | 0 | 2 | 2 |
| Finland | 201 | 201 | 201 | 2 | 193 | 3 |
| France | 704 | 701 | 704 | 15 | 649 | 633 |
| Gabon | 1 | 1 | 1 | 0 | 1 | 1 |
| Germany | 877 | 871 | 861 | 10 | 747 | 682 |
| Ghana | 18 | 18 | 18 | 0 | 17 | 0 |
| Gibraltar | 3 | 3 | 3 | 1 | 3 | 2 |
| Greece | 141 | 141 | 141 | 1 | 121 | 118 |
| Guernsey | 68 | 68 | 68 | 4 | 54 | 54 |
| Hong Kong | 509 | 508 | 507 | 0 | 454 | 5 |
| Hungary | 37 | 36 | 37 | 0 | 27 | 0 |
| Iceland | 19 | 19 | 19 | 1 | 19 | 19 |
| India | 5789 | 5789 | 5740 | 0 | 3304 | 4 |
| Indonesia | 719 | 713 | 712 | 0 | 575 | 0 |
| Ireland | 2944 | 2886 | 2943 | 40 | 2298 | 801 |
| Isle of Man | 13 | 13 | 13 | 1 | 13 | 11 |
| Israel | 750 | 750 | 750 | 73 | 701 | 2 |
| Italy | 287 | 287 | 287 | 1 | 220 | 215 |
| Japan | 3454 | 3448 | 3443 | 21 | 3322 | 444 |
| Jersey | 172 | 172 | 171 | 13 | 156 | 155 |
| Kazakhstan | 1 | 1 | 1 | 0 | 1 | 0 |
| Kenya | 58 | 58 | 57 | 0 | 30 | 0 |
| Kuwait | 109 | 109 | 108 | 0 | 101 | 0 |
| Latvia | 1 | 1 | 1 | 0 | 0 | 0 |
| Liberia | 1 | 1 | 1 | 1 | 0 | 0 |
| Liechtenstein | 3 | 3 | 3 | 0 | 3 | 3 |
| Lithuania | 9 | 9 | 8 | 0 | 2 | 2 |
| Luxembourg | 1143 | 1143 | 1142 | 14 | 969 | 2 |
| Malawi | 8 | 8 | 8 | 0 | 7 | 0 |
| Malaysia | 974 | 974 | 974 | 0 | 933 | 1 |
| Malta | 7 | 7 | 7 | 0 | 6 | 6 |
| Marshall Islands | 43 | 43 | 42 | 36 | 26 | 20 |
| Mauritius | 57 | 57 | 57 | 1 | 51 | 0 |
| Mexico | 132 | 129 | 132 | 4 | 107 | 1 |
| Monaco | 2 | 2 | 2 | 0 | 2 | 0 |
| Morocco | 69 | 69 | 67 | 0 | 54 | 0 |
| Netherlands | 205 | 205 | 204 | 26 | 166 | 122 |
| New Zealand | 74 | 74 | 74 | 0 | 62 | 0 |
| Nigeria | 143 | 143 | 143 | 0 | 131 | 75 |
| Norway | 220 | 220 | 220 | 4 | 205 | 207 |
| Oman | 94 | 91 | 94 | 0 | 0 | 0 |
| Pakistan | 370 | 366 | 370 | 3 | 261 | 0 |
| Panama | 5 | 5 | 4 | 3 | 3 | 0 |
| Papua New Guinea | 1 | 1 | 1 | 0 | 1 | 0 |
| Peru | 32 | 32 | 32 | 1 | 29 | 0 |
| Philippines | 120 | 120 | 117 | 1 | 91 | 16 |
| Poland | 368 | 368 | 368 | 8 | 358 | 356 |
| Portugal | 38 | 38 | 38 | 0 | 38 | 36 |
| Puerto Rico | 6 | 6 | 6 | 5 | 6 | 4 |
| Qatar | 55 | 55 | 55 | 0 | 0 | 0 |
| Romania | 223 | 223 | 209 | 0 | 80 | 77 |
| Russia | 1 | 1 | 1 | 0 | 1 | 0 |
| Rwanda | 2 | 2 | 2 | 0 | 2 | 0 |
| Saudi Arabia | 197 | 197 | 196 | 0 | 191 | 0 |
| Singapore | 581 | 578 | 572 | 15 | 39 | 3 |
| Slovenia | 8 | 8 | 7 | 0 | 1 | 1 |
| South Africa | 252 | 252 | 251 | 9 | 174 | 141 |
| South Korea | 3585 | 3583 | 3585 | 1 | 3362 | 0 |
| Spain | 226 | 226 | 226 | 8 | 210 | 207 |
| Sri Lanka | 328 | 328 | 309 | 0 | 305 | 0 |
| Sudan | 1 | 1 | 1 | 0 | 1 | 0 |
| Sweden | 817 | 810 | 807 | 5 | 756 | 749 |
| Switzerland | 377 | 377 | 376 | 24 | 340 | 292 |
| Taiwan | 2282 | 2281 | 2281 | 1 | 2056 | 1 |
| Tanzania | 14 | 14 | 14 | 0 | 12 | 0 |
| Thailand | 635 | 634 | 634 | 7 | 330 | 1 |
| Togo | 1 | 1 | 1 | 0 | 1 | 0 |
| Turkey | 648 | 648 | 645 | 0 | 618 | 552 |
| Uganda | 7 | 7 | 7 | 0 | 7 | 7 |
| United Arab Emirates | 126 | 126 | 126 | 0 | 121 | 0 |
| United Kingdom | 1302 | 1296 | 1293 | 50 | 1203 | 1015 |
| United States | 14973 | 14053 | 14731 | 5267 | 10349 | 3648 |
| Vietnam | 292 | 292 | 282 | 2 | 260 | 0 |
| Zambia | 22 | 22 | 22 | 0 | 21 | 0 |
| Zimbabwe | 27 | 27 | 27 | 0 | 24 | 0 |

## Unresolved Gaps

| Exchange | Venue Status | Findings | Reference Gap | Missing | Name Mismatch | Collision |
|---|---|---|---|---|---|---|
| OTC | official_full | 4001 | 3150 | 0 | 850 | 1 |
| B3 | official_full | 766 | 766 | 0 | 0 | 0 |
| BMV | official_partial | 150 | 150 | 0 | 0 | 0 |
| BME | official_full | 93 | 93 | 0 | 0 | 0 |
| TSXV | official_full | 84 | 8 | 76 | 0 | 0 |
| NASDAQ | official_full | 82 | 67 | 0 | 15 | 0 |
| JSE | official_partial | 79 | 76 | 0 | 3 | 0 |
| NYSE ARCA | official_full | 70 | 70 | 0 | 0 | 0 |
| Euronext | official_full | 61 | 61 | 0 | 0 | 0 |
| BATS | official_full | 53 | 52 | 0 | 1 | 0 |
| LSE | official_full | 37 | 7 | 29 | 0 | 1 |
| EGX | official_partial | 34 | 34 | 0 | 0 | 0 |
| ASX | official_partial | 30 | 30 | 0 | 0 | 0 |
| ATHEX | official_partial | 26 | 26 | 0 | 0 | 0 |
| NYSE | official_full | 23 | 23 | 0 | 0 | 0 |
| BSE_HU | official_partial | 17 | 17 | 0 | 0 | 0 |
| TWSE | official_full | 16 | 16 | 0 | 0 | 0 |
| VSE | official_partial | 14 | 14 | 0 | 0 | 0 |
| BSE_BW | official_partial | 12 | 12 | 0 | 0 | 0 |
| NGX | official_full | 12 | 0 | 12 | 0 | 0 |

## B3 Masterfile Diagnostics

| Metric | Value |
|---|---:|
| Dataset rows | 1604 |
| Active exchange-directory rows | 2000 |
| Matched dataset rows | 1512 |
| Missing dataset rows | 92 |
| Dataset match rate | 94.26 |
| Any official B3 source matched dataset rows | 1530 |
| Any official B3 source missing dataset rows | 74 |
| Any official B3 source match rate | 95.39 |
| Official active symbols not in dataset | 488 |

### B3 Missing Categories

| Category | Rows |
|---|---:|
| bdr_or_foreign_receipt | 4 |
| local_share_line | 41 |
| other | 2 |
| unit_or_fund_line | 45 |

### B3 Missing Examples

| Listing key | Category | Asset Type | Source Presence | Name |
|---|---|---|---|---|
| B3::ADMF3 | local_share_line | Stock | absent_from_all_b3_masterfile_sources | B100 S.A. |
| B3::ARND3 | local_share_line | Stock | absent_from_all_b3_masterfile_sources | ARANDU INVESTIMENTOS S.A. |
| B3::AXIA15 | local_share_line | Stock | absent_from_all_b3_masterfile_sources | AXIA ENERGIA S.A. |
| B3::AXIA5 | local_share_line | Stock | absent_from_all_b3_masterfile_sources | AXIA ENERGIA S.A. |
| B3::AXIA6 | local_share_line | Stock | absent_from_all_b3_masterfile_sources | AXIA ENERGIA S.A. |
| B3::AFOF11 | unit_or_fund_line | ETF | absent_from_all_b3_masterfile_sources | Alianza Fofii Fundo De Investimento Imobiliario |
| B3::AGCX11 | unit_or_fund_line | ETF | absent_from_all_b3_masterfile_sources | FDO INV IMOB RIO BRAVO RENDA VAREJO - FII |
| B3::APXM11 | unit_or_fund_line | ETF | absent_from_all_b3_masterfile_sources | APEX MALLS - FII RESP LIM |
| B3::AQLL11 | unit_or_fund_line | ETF | absent_from_all_b3_masterfile_sources | ÁQUILLA FDO INV IMOB - FII |
| B3::B5MB11 | unit_or_fund_line | ETF | present_only_in_non_exchange_directory_source | ETF Bradesco Ima-B5 Plus Fundo De Indice |
| B3::BBCN39 | bdr_or_foreign_receipt | ETF | absent_from_all_b3_masterfile_sources | JPMORGAN BETABUILDERS CANADA ETF |
| B3::BIAU39 | bdr_or_foreign_receipt | ETF | present_only_in_non_exchange_directory_source | Ishares Gold Trust |
| B3::BJQU39 | bdr_or_foreign_receipt | ETF | absent_from_all_b3_masterfile_sources | JPMORGAN US QUALITY FACTOR ETF |
| B3::BSLV39 | bdr_or_foreign_receipt | ETF | present_only_in_non_exchange_directory_source | Ishares Silver Trust |
| B3::CPTS11B | other | ETF | absent_from_all_b3_masterfile_sources | Capitania Securities II Fundo Investimento Imobiliario FII |
| B3::OULG11B | other | ETF | absent_from_all_b3_masterfile_sources | Pedra Dourada Fundo De Investimento Imobiliário - FII |
