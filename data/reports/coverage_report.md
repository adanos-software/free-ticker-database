# Coverage Report

## Global

| Metric | Value |
|---|---|
| tickers | 67037 |
| core_listings | 65723 |
| aliases | 134292 |
| stocks | 48785 |
| etfs | 18252 |
| isin_coverage | 65554 |
| sector_coverage | 66467 |
| stock_sector_coverage | 48283 |
| etf_category_coverage | 18184 |
| cik_coverage | 7894 |
| figi_coverage | 64079 |
| lei_coverage | 17454 |
| listing_status_rows | 120435 |
| listing_status_intervals | 120435 |
| listing_events | 114801 |
| listing_keys | 103463 |
| instrument_scope_rows | 103463 |
| instrument_scope_core | 65723 |
| instrument_scope_extended | 37740 |
| instrument_scope_primary_listing | 64762 |
| instrument_scope_primary_listing_missing_isin | 961 |
| instrument_scope_otc_listing | 11751 |
| instrument_scope_secondary_cross_listing | 25989 |
| legacy_primary_ticker_collision_rows | 5521 |
| official_masterfile_symbols | 101364 |
| official_masterfile_matches | 75137 |
| official_masterfile_collisions | 9456 |
| official_masterfile_missing | 16771 |
| official_recall_denominator | 101364 |
| official_recall_matches | 75137 |
| official_recall_missing | 26227 |
| official_recall_pct | 74.13 |
| collision_adjusted_recall_denominator | 91908 |
| collision_adjusted_recall_missing | 16771 |
| collision_adjusted_recall_pct | 81.75 |
| collision_adjusted_recall_gap_rate | 18.25 |
| official_full_recall_target_exchanges | 50 |
| official_full_recall_passing_exchanges | 5 |
| official_full_recall_exception_exchanges | 45 |
| collision_adjusted_full_recall_passing_exchanges | 23 |
| collision_adjusted_full_recall_exception_exchanges | 27 |
| official_recall_decision_counts | {'fixed': 5, 'mostly_collision_hidden': 24, 'out_of_current_scope': 33, 'source_unavailable': 5, 'still_actionable': 21} |
| official_recall_exception_decision_counts | {'mostly_collision_hidden': 24, 'still_actionable': 21} |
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
| tickers_built_at | 2026-12-28T16:01:12Z |
| tickers_age_hours | 0.06 |
| masterfiles_generated_at | 2026-12-27T13:00:52Z |
| masterfiles_age_hours | 27.07 |
| identifiers_generated_at | 2026-12-28T16:01:26Z |
| identifiers_age_hours | 0.06 |
| listing_history_observed_at | 2026-12-27T13:05:55Z |
| listing_history_age_hours | 26.98 |
| latest_verification_run | data/stock_verification/run-20260504-sgx-isin-refresh |
| latest_verification_generated_at | 2026-05-04T08:25:42Z |
| latest_verification_age_hours | 5719.65 |
| latest_stock_verification_run | data/stock_verification/run-20260504-sgx-isin-refresh |
| latest_stock_verification_generated_at | 2026-05-04T08:25:42Z |
| latest_stock_verification_age_hours | 5719.65 |
| latest_etf_verification_run | data/etf_verification/run-20260504-sgx-isin-refresh |
| latest_etf_verification_generated_at | 2026-05-04T08:25:46Z |
| latest_etf_verification_age_hours | 5719.65 |
| symbol_changes_generated_at | 2026-12-25T13:39:59Z |
| symbol_changes_age_hours | 74.42 |
| symbol_changes_review_rows | 439 |
| entry_quality_generated_at | 2026-12-28T16:04:51Z |
| entry_quality_age_hours | 0.0 |
| entry_quality_rows | 103463 |
| masterfile_collision_review_generated_at | 2026-06-02T19:18:19Z |
| masterfile_collision_review_age_hours | 5012.78 |
| masterfile_collision_review_rows | 11176 |
| ohlcv_plausibility_generated_at | 2026-08-01T16:53:59Z |
| ohlcv_plausibility_age_hours | 3575.18 |
| ohlcv_plausibility_rows | 143 |
| source_gap_classification_generated_at | 2026-12-28T16:02:18Z |
| source_gap_classification_age_hours | 0.04 |
| source_gap_classification_rows | 8306 |

## Freshness Review Summary

Freshness is visibility evidence only. It does not authorize identifiers, sectors, categories, names, or symbol changes.

| Signal | Generated At | Age Hours | Rows | Source Gate |
|---|---|---:|---:|---|
| Dataset build | 2026-12-28T16:01:12Z | 0.06 |  | dataset_age_visibility_no_data_change_authorized |
| Masterfiles | 2026-12-27T13:00:52Z | 27.07 |  | refresh_old_official_sources_before_identity_or_gap_work |
| Identifiers | 2026-12-28T16:01:26Z | 0.06 |  | identifier_age_visibility_no_identifier_backfill_authorized |
| Listing history | 2026-12-27T13:05:55Z | 26.98 |  | refresh_listing_history_before_fresh_listing_status_claims |
| Stock verification | 2026-05-04T08:25:42Z | 5719.65 |  | rerun_verification_before_closing_stock_source_gaps |
| ETF verification | 2026-05-04T08:25:46Z | 5719.65 |  | rerun_verification_before_closing_etf_source_gaps |
| Symbol changes | 2026-12-25T13:39:59Z | 74.42 | 439 | symbol_change_age_visibility_no_symbol_change_authorized |
| Entry quality | 2026-12-28T16:04:51Z | 0.0 | 103463 | entry_quality_age_visibility_no_quality_gate_override |
| Source gaps | 2026-12-28T16:02:18Z | 0.04 | 8306 | source_gap_age_visibility_no_gap_fill_authorized |
| Masterfile collisions | 2026-06-02T19:18:19Z | 5012.78 | 11176 | collision_review_age_visibility_no_symbol_only_match_authorized |
| OHLCV plausibility | 2026-08-01T16:53:59Z | 3575.18 | 143 | ohlcv_age_visibility_plausibility_only |

### Source Freshness Totals

| Metric | Value |
|---|---|
| freshness_status_totals | {"fresh": 10, "old": 95, "stale": 33} |
| source_age_bucket_totals | {"age_0_48h": 10, "age_48_168h": 33, "age_over_336h": 95} |
| refresh_priority_totals | {"P1": 14, "P2": 114, "P4": 10} |
| refresh_queue_totals | {"fresh_no_refresh_needed": 10, "refresh_official_subset_before_gap_enrichment": 76, "restore_or_replace_unavailable_source_before_data_fill": 52} |

### Highest Priority Source Refresh Batches

| Queue | Scope | Mode | Priority | Sources | Rows | Max Age Hours | Source Gate |
|---|---|---|---|---:|---:|---:|---|
| restore_or_replace_unavailable_source_before_data_fill | exchange_directory | unavailable | P1 | 14 | 40640 | 5012.43 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | network | P2 | 49 | 37349 | 720.67 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | listed_companies_subset | unavailable | P2 | 34 | 23527 | 5012.43 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | exchange_directory | network | P2 | 21 | 61856 | 71.41 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | security_lookup_subset | network | P2 | 3 | 1090 | 720.67 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_lookup_subset | unavailable | P2 | 3 | 70 | 5012.43 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_identifier_registry_subset | unavailable | P2 | 1 | 4040 | 3143.83 | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | interlisted_subset | network | P2 | 1 | 268 | 638.05 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | corporate_action_daily_list | network | P2 | 1 | 4 | 720.67 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | cache | P2 | 1 | 0 | 5012.43 | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |

## Source Coverage

| Source | Provider | Scope | Mode | Rows | Generated At | Age Hours | Freshness | Refresh Priority | Refresh Queue | Action | Recommended next source | Source gate |
|---|---|---|---|---|---|---:|---|---|---|---|---|---|
| nasdaq_listed | Nasdaq Trader | exchange_directory | network | 5586 | 2026-12-25T16:40:26Z | 71.41 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_other_listed | Nasdaq Trader | exchange_directory | network | 7718 | 2026-12-25T16:40:26Z | 71.41 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_trading_system_adds_deletes | Nasdaq Trader | corporate_action_daily_list | network | 4 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope corporate_action_daily_list before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| lse_company_reports | LSE | listed_companies_subset | unavailable | 12707 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| lse_instrument_search | LSE | security_lookup_subset | unavailable | 0 | 2026-10-11T12:38:35Z | 1875.44 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| lse_instrument_directory | LSE | security_lookup_subset | unavailable | 64 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| lse_price_explorer | LSE | exchange_directory | unavailable | 11184 | 2026-10-08T15:08:41Z | 1944.94 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| asx_listed_companies | ASX | listed_companies_subset | unavailable | 1987 | 2026-07-19T09:54:21Z | 3894.18 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| cboe_canada_listing_directory | Cboe Canada | exchange_directory | network | 444 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| asx_investment_products | ASX | listed_companies_subset | network | 477 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| set_listed_companies | SET | listed_companies_subset | network | 929 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| set_stock_search | SET | exchange_directory | unavailable | 942 | 2026-12-07T23:48:53Z | 496.27 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| set_etf_search | SET | listed_companies_subset | network | 13 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| set_dr_search | SET | listed_companies_subset | network | 612 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tmx_listed_issuers | TMX | listed_companies_subset | network | 3619 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tmx_etf_screener | TMX | listed_companies_subset | network | 1875 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tmx_interlisted_companies | TMX | interlisted_subset | network | 268 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope interlisted_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| euronext_equities | Euronext | exchange_directory | network | 3786 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| euronext_etfs | Euronext | listed_companies_subset | network | 4270 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| jpx_listed_issues | JPX | exchange_directory | unavailable | 4444 | 2026-08-25T08:23:53Z | 3007.68 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| jpx_tse_stock_detail | JPX | security_identifier_registry_subset | unavailable | 4040 | 2026-08-19T16:15:20Z | 3143.83 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_identifier_registry_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| deutsche_boerse_listed_companies | Deutsche Boerse | listed_companies_subset | network | 463 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| deutsche_boerse_etfs_etps | Deutsche Boerse | listed_companies_subset | network | 3797 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| deutsche_boerse_xetra_all_tradable_equities | Deutsche Boerse | exchange_directory | network | 5597 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| deutsche_boerse_frankfurt_all_tradable_equities | Deutsche Boerse | exchange_directory | network | 18349 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| six_equity_issuers | SIX | listed_companies_subset | network | 241 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| six_shares_explorer_full | SIX | listed_companies_subset | unavailable | 1 | 2026-08-19T14:30:55Z | 3145.57 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| six_etf_products | SIX | listed_companies_subset | network | 9343 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| six_etp_products | SIX | listed_companies_subset | network | 841 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| b3_instruments_equities | B3 | exchange_directory | unavailable | 2000 | 2026-12-06T20:48:28Z | 523.28 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| b3_listed_etfs | B3 | listed_companies_subset | network | 255 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| b3_bdr_etfs | B3 | listed_companies_subset | network | 321 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| jse_etf_list | JSE | listed_companies_subset | unavailable | 141 | 2026-08-25T08:23:53Z | 3007.68 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| jse_etn_list | JSE | listed_companies_subset | unavailable | 104 | 2026-08-25T08:23:53Z | 3007.68 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| jse_instrument_search | JSE | listed_companies_subset | cache | 0 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_listed_companies | BME | listed_companies_subset | network | 121 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_etf_list | BME | listed_companies_subset | network | 5 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_listed_values | BME | listed_companies_subset | unavailable | 0 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bme_security_prices_directory | BME | exchange_directory | network | 265 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bme_growth_prices | BME Growth | listed_companies_subset | network | 0 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| athex_sector_classification | ATHEX | listed_companies_subset | network | 126 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bursa_equity_isin | Bursa Malaysia | listed_companies_subset | unavailable | 1142 | 2026-09-07T14:52:25Z | 2689.21 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bursa_closing_prices | Bursa Malaysia | listed_companies_subset | unavailable | 1281 | 2026-09-07T14:52:25Z | 2689.21 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bse_bw_listed_companies | BSE Botswana | listed_companies_subset | network | 27 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bse_hu_listed_companies | Budapest Stock Exchange | listed_companies_subset | network | 2 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| egx_listed_stocks | EGX | listed_companies_subset | unavailable | 191 | 2026-11-10T15:04:29Z | 1153.01 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bvl_issuers_directory | CAVALI | security_lookup_subset | network | 31 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| cse_ma_listed_companies | Casablanca Stock Exchange | exchange_directory | unavailable | 82 | 2026-07-27T10:06:05Z | 3701.98 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| cse_lk_all_security_code | CSE Sri Lanka | exchange_directory | network | 324 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| cse_lk_company_info_summary | CSE Sri Lanka | exchange_directory | network | 327 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| dse_tz_listed_companies | DSE Tanzania | listed_companies_subset | network | 17 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bvc_colombia_issuers | BVC | listed_companies_subset | unavailable | 3 | 2026-08-24T09:23:58Z | 3030.68 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| byma_equity_details | BYMA | security_lookup_subset | network | 92 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| mse_mw_listed_companies | MSE Malawi | listed_companies_subset | unavailable | 8 | 2026-07-07T09:07:40Z | 4182.96 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nse_ke_listed_companies | NSE Kenya | exchange_directory | network | 71 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nse_india_securities_available | NSE India | exchange_directory | network | 3625 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bse_india_scrips | BSE India | exchange_directory | unavailable | 5165 | 2026-09-21T12:40:24Z | 2355.41 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| hkex_securities_list | HKEX | exchange_directory | network | 3253 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sgx_securities_prices | SGX | exchange_directory | network | 772 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| dfm_listed_securities | DFM | exchange_directory | network | 72 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| boursa_kuwait_stocks | Boursa Kuwait | exchange_directory | network | 140 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bahrain_bourse_listed_companies | Bahrain Bourse | exchange_directory | network | 41 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bist_kap_mkk_listed_securities | KAP/MKK | exchange_directory | network | 661 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tadawul_main_market_watch | Saudi Exchange | exchange_directory | network | 414 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| adx_market_watch | ADX | exchange_directory | network | 127 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| qse_market_watch | QSE | exchange_directory | network | 57 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| muscat_securities_companies | MSX | exchange_directory | network | 108 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| rse_listed_companies | RSE | listed_companies_subset | unavailable | 1 | 2026-11-01T13:10:30Z | 1370.91 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| gse_listed_companies | GSE | listed_companies_subset | unavailable | 18 | 2026-11-10T15:04:29Z | 1153.01 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| luse_listed_companies | LuSE | listed_companies_subset | unavailable | 15 | 2026-09-28T18:10:57Z | 2181.9 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bolsa_santiago_instruments | Bolsa de Santiago | exchange_directory | unavailable | 121 | 2026-12-08T18:06:08Z | 477.98 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| sem_isin | SEM | exchange_directory | unavailable | 48 | 2026-11-30T18:59:18Z | 669.09 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| use_ug_listed_companies | USE Uganda | listed_companies_subset | network | 7 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nzx_instruments | NZX | exchange_directory | network | 172 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_mutual_fund_quotes | Nasdaq | security_lookup_subset | unavailable | 6 | 2026-11-10T15:04:29Z | 1153.01 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| zse_zw_listed_companies | ZSE Zimbabwe | listed_companies_subset | network | 24 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bvb_shares_directory | BVB | exchange_directory | network | 88 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| bvb_fund_units_directory | BVB | listed_companies_subset | network | 11 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngx_equities_price_list | NGX | listed_companies_subset | network | 128 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngx_company_profile_directory | NGX | exchange_directory | unavailable | 130 | 2026-09-20T18:35:59Z | 2373.48 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_stock_search | BMV | listed_companies_subset | unavailable | 10 | 2026-08-02T08:35:09Z | 3559.5 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_capital_trust_search | BMV | listed_companies_subset | unavailable | 5 | 2026-08-02T08:35:09Z | 3559.5 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_etf_search | BMV | listed_companies_subset | unavailable | 1 | 2026-10-29T12:50:15Z | 1443.25 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_market_data_securities | BMV | listed_companies_subset | unavailable | 10 | 2026-08-02T08:35:09Z | 3559.5 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| bmv_issuer_directory | BMV | listed_companies_subset | unavailable | 76 | 2026-08-19T15:05:31Z | 3144.99 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_stockholm_shares | Nasdaq Nordic | listed_companies_subset | unavailable | 738 | 2026-11-27T16:31:26Z | 743.56 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_stockholm_shares_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope listed_companies_subset. | Freshness evidence is present; no data change is authorized by freshness alone. |
| nasdaq_nordic_helsinki_shares | Nasdaq Nordic | listed_companies_subset | unavailable | 198 | 2026-11-27T16:31:26Z | 743.56 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_helsinki_shares_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope listed_companies_subset. | Freshness evidence is present; no data change is authorized by freshness alone. |
| nasdaq_nordic_iceland_shares | Nasdaq Nordic | listed_companies_subset | unavailable | 33 | 2026-11-27T16:31:26Z | 743.56 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| spotlight_companies_directory | Spotlight | listed_companies_subset | network | 135 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| spotlight_companies_search | Spotlight | listed_companies_subset | network | 0 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngm_companies_page | NGM | listed_companies_subset | network | 53 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| ngm_market_data_equities | NGM | listed_companies_subset | unavailable | 30 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_copenhagen_shares | Nasdaq Nordic | listed_companies_subset | unavailable | 144 | 2026-11-10T15:04:29Z | 1153.01 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_copenhagen_shares_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope listed_companies_subset. | Freshness evidence is present; no data change is authorized by freshness alone. |
| nasdaq_nordic_stockholm_etfs | Nasdaq Nordic | listed_companies_subset | unavailable | 36 | 2026-11-27T16:31:26Z | 743.56 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_helsinki_etfs | Nasdaq Nordic | listed_companies_subset | unavailable | 2 | 2026-11-27T16:31:26Z | 743.56 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_copenhagen_etfs | Nasdaq Nordic | listed_companies_subset | unavailable | 1 | 2026-11-10T15:04:29Z | 1153.01 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| nasdaq_nordic_copenhagen_etf_search | Nasdaq Nordic | listed_companies_subset | network | 0 | 2026-12-26T12:50:37Z | 51.24 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| nasdaq_nordic_stockholm_trackers | Nasdaq Nordic | listed_companies_subset | network | 6 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| twse_listed_companies | TWSE | exchange_directory | network | 1102 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| twse_etf_list | TWSE | listed_companies_subset | network | 283 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sse_a_share_list | SSE | listed_companies_subset | network | 2360 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sse_etf_list | SSE | listed_companies_subset | network | 965 | 2026-12-08T18:06:08Z | 477.98 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| szse_a_share_list | SZSE | listed_companies_subset | unavailable | 2893 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| szse_b_share_list | SZSE | listed_companies_subset | network | 36 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| szse_etf_list | SZSE | listed_companies_subset | network | 786 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tpex_mainboard_daily_quotes | TPEX | listed_companies_subset | unavailable | 896 | 2026-10-02T11:25:55Z | 2092.65 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| tpex_etf_filter | TPEX | listed_companies_subset | network | 118 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tpex_mainboard_basic_info | MOPS | listed_companies_subset | network | 900 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tpex_emerging_basic_info | MOPS | listed_companies_subset | network | 379 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| krx_listed_companies | KRX | exchange_directory | unavailable | 2758 | 2026-10-08T15:08:41Z | 1944.94 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| krx_etf_finder | KRX | exchange_directory | network | 1206 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| psx_listed_companies | PSX | listed_companies_subset | network | 571 | 2026-11-29T15:27:06Z | 696.63 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| psx_symbol_name_daily | PSX | listed_companies_subset | unavailable | 383 | 2026-08-19T14:11:11Z | 3145.9 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| psx_dps_symbols | PSX | exchange_directory | unavailable | 724 | 2026-09-20T18:35:59Z | 2373.48 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| pse_listed_company_directory | PSE | exchange_directory | network | 384 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| pse_cz_shares_directory | Prague Stock Exchange | listed_companies_subset | network | 63 | 2026-11-29T15:27:06Z | 696.63 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| idx_listed_companies | IDX | listed_companies_subset | network | 945 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| idx_company_profiles | IDX | exchange_directory | network | 944 | 2026-12-27T13:00:52Z | 27.07 | fresh | P4 | fresh_no_refresh_needed | no_refresh_needed | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| wse_listed_companies | GPW | listed_companies_subset | unavailable | 403 | 2026-08-19T14:53:11Z | 3145.2 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| newconnect_listed_companies | NewConnect | listed_companies_subset | network | 347 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| wse_etf_list | GPW | listed_companies_subset | unavailable | 38 | 2026-08-19T14:53:11Z | 3145.2 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| tase_securities_marketdata | TASE | listed_companies_subset | network | 530 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tase_etf_marketdata | TASE | listed_companies_subset | network | 476 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| tase_foreign_etf_search | TASE | listed_companies_subset | unavailable | 15 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| tase_participating_unit_search | TASE | listed_companies_subset | unavailable | 16 | 2026-06-02T19:38:59Z | 5012.43 | old | P2 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| hose_listed_stocks | HOSE | listed_companies_subset | network | 711 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| hose_etf_list | HOSE | listed_companies_subset | network | 22 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| hose_fund_certificate_list | HOSE | listed_companies_subset | network | 3 | 2026-12-25T16:54:46Z | 71.17 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| hnx_listed_securities | HNX | exchange_directory | unavailable | 299 | 2026-10-30T13:03:52Z | 1419.02 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| upcom_registered_securities | HNX | exchange_directory | unavailable | 818 | 2026-09-08T06:43:05Z | 2673.36 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| vienna_listed_companies | Wiener Boerse | listed_companies_subset | network | 65 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| zagreb_securities_directory | ZSE Croatia | listed_companies_subset | network | 71 | 2026-12-02T02:02:14Z | 638.05 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| sec_company_tickers_exchange | SEC | exchange_directory | network | 10108 | 2026-12-25T16:40:26Z | 71.41 | stale | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| otc_markets_security_profile | OTC Markets | security_lookup_subset | network | 967 | 2026-11-28T15:24:41Z | 720.67 | old | P2 | refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| otc_markets_stock_screener | OTC Markets | exchange_directory | unavailable | 11925 | 2026-06-02T19:38:59Z | 5012.43 | old | P1 | restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |

## Source Refresh Priority

| Priority | Sources |
|---|---:|
| P1 | 14 |
| P2 | 114 |
| P4 | 10 |

## Source Refresh Queues

| Queue | Sources |
|---|---:|
| fresh_no_refresh_needed | 10 |
| refresh_official_subset_before_gap_enrichment | 76 |
| restore_or_replace_unavailable_source_before_data_fill | 52 |

## Source Refresh Queue By Scope

| Queue | Scope | Sources |
|---|---|---:|
| fresh_no_refresh_needed | exchange_directory | 7 |
| fresh_no_refresh_needed | listed_companies_subset | 3 |
| refresh_official_subset_before_gap_enrichment | corporate_action_daily_list | 1 |
| refresh_official_subset_before_gap_enrichment | exchange_directory | 21 |
| refresh_official_subset_before_gap_enrichment | interlisted_subset | 1 |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | 50 |
| refresh_official_subset_before_gap_enrichment | security_lookup_subset | 3 |
| restore_or_replace_unavailable_source_before_data_fill | exchange_directory | 14 |
| restore_or_replace_unavailable_source_before_data_fill | listed_companies_subset | 34 |
| restore_or_replace_unavailable_source_before_data_fill | security_identifier_registry_subset | 1 |
| restore_or_replace_unavailable_source_before_data_fill | security_lookup_subset | 3 |

## Source Refresh Queue By Mode

| Queue | Mode | Sources |
|---|---|---:|
| fresh_no_refresh_needed | network | 10 |
| refresh_official_subset_before_gap_enrichment | cache | 1 |
| refresh_official_subset_before_gap_enrichment | network | 75 |
| restore_or_replace_unavailable_source_before_data_fill | unavailable | 52 |

## Source Refresh Queue By Priority

| Queue | Priority | Sources |
|---|---|---:|
| fresh_no_refresh_needed | P4 | 10 |
| refresh_official_subset_before_gap_enrichment | P2 | 76 |
| restore_or_replace_unavailable_source_before_data_fill | P1 | 14 |
| restore_or_replace_unavailable_source_before_data_fill | P2 | 38 |

## Source Age Buckets

| Age bucket | Sources |
|---|---:|
| age_0_48h | 10 |
| age_48_168h | 33 |
| age_over_336h | 95 |

## Source Refresh Queue By Age Bucket

| Queue | Age bucket | Sources |
|---|---|---:|
| fresh_no_refresh_needed | age_0_48h | 10 |
| refresh_official_subset_before_gap_enrichment | age_48_168h | 33 |
| refresh_official_subset_before_gap_enrichment | age_over_336h | 43 |
| restore_or_replace_unavailable_source_before_data_fill | age_over_336h | 52 |

## Source Refresh Strategies

| Queue | Strategy | Sources |
|---|---|---:|
| fresh_no_refresh_needed | no_refresh_required | 10 |
| refresh_official_subset_before_gap_enrichment | refresh_official_subset_before_gap_enrichment | 76 |
| restore_or_replace_unavailable_source_before_data_fill | restore_or_replace_unavailable_source_before_data_fill | 52 |

## Source Refresh Evidence

| Queue | Evidence required | Sources |
|---|---|---:|
| fresh_no_refresh_needed | fresh_source_generated_at_with_age_under_48h | 10 |
| refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | 76 |
| restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | 52 |

## Top Source Refresh Batches

| Queue | Scope | Mode | Priority | Sources | Rows | Max age hours | Strategy | Evidence required | Recommended next source | Source gate |
|---|---|---|---|---:|---:|---:|---|---|---|---|
| restore_or_replace_unavailable_source_before_data_fill | exchange_directory | unavailable | P1 | 14 | 40640 | 5012.43 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope exchange_directory, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | network | P2 | 49 | 37349 | 720.67 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | listed_companies_subset | unavailable | P2 | 34 | 23527 | 5012.43 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope listed_companies_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | exchange_directory | network | P2 | 21 | 61856 | 71.41 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope exchange_directory before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | security_lookup_subset | network | P2 | 3 | 1090 | 720.67 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope security_lookup_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_lookup_subset | unavailable | P2 | 3 | 70 | 5012.43 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope security_lookup_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| restore_or_replace_unavailable_source_before_data_fill | security_identifier_registry_subset | unavailable | P2 | 1 | 4040 | 3143.83 | restore_or_replace_unavailable_source_before_data_fill | source_restored_or_replaced_with_official_or_documented_unavailable_decision | Restore the unavailable official source for scope security_identifier_registry_subset, or document an official replacement/unavailable decision. | Keep fields blank until the official source is restored or a documented official replacement/unavailable decision exists. |
| refresh_official_subset_before_gap_enrichment | interlisted_subset | network | P2 | 1 | 268 | 638.05 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope interlisted_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | corporate_action_daily_list | network | P2 | 1 | 4 | 720.67 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope corporate_action_daily_list before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| refresh_official_subset_before_gap_enrichment | listed_companies_subset | cache | P2 | 1 | 0 | 5012.43 | refresh_official_subset_before_gap_enrichment | official_subset_refresh_artifact_with_generated_at_scope_and_row_count | Refresh the official subset source for scope listed_companies_subset before identifier or metadata gap work. | Do not fill identifiers, sectors, or categories from stale subset data until a fresh scoped artifact exists. |
| fresh_no_refresh_needed | exchange_directory | network | P4 | 7 | 3885 | 27.07 | no_refresh_required | fresh_source_generated_at_with_age_under_48h | No refresh needed; retain current fresh source evidence for scope exchange_directory. | Freshness evidence is present; no data change is authorized by freshness alone. |
| fresh_no_refresh_needed | listed_companies_subset | network | P4 | 3 | 0 | 27.07 | no_refresh_required | fresh_source_generated_at_with_age_under_48h | No refresh needed; retain current fresh source evidence for scope listed_companies_subset. | Freshness evidence is present; no data change is authorized by freshness alone. |

## Exchange Coverage

| Exchange | Venue Status | Tickers | ISIN | Sector | CIK | FIGI | LEI | Masterfile Symbols | Matches | Collisions | Missing | Recall % | Recall Gap % | Collision-Adjusted Recall % | Collision-Adjusted Missing | Recall Decision | Recall Exception | Verified on Covered |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---:|
| ADX | official_full | 99 | 99 | 99 | 0 | 85 | 7 | 127 | 96 | 31 | 0 | 75.59 | 24.41 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=31;symbol_collisions=31 | 100.0 |
| AMS | official_full | 878 | 877 | 866 | 0 | 318 | 153 | 627 | 592 | 31 | 4 | 94.42 | 5.58 | 99.33 | 4 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=35;symbol_collisions=31 | 100.0 |
| ASX | official_partial | 2329 | 2231 | 2324 | 30 | 1138 | 99 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| ATHEX | official_partial | 162 | 162 | 162 | 0 | 126 | 124 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| B3 | official_full | 1604 | 1594 | 1592 | 0 | 1250 | 0 | 2000 | 1512 | 0 | 488 | 75.6 | 24.4 | 75.6 | 488 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=488;symbol_collisions=0 | 100.0 |
| BATS | official_full | 1710 | 1375 | 1706 | 0 | 935 | 226 | 1704 | 1700 | 3 | 1 | 99.77 | 0.23 | 99.94 | 1 | fixed |  | 100.0 |
| BCBA | official_partial | 92 | 92 | 91 | 0 | 60 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BHB | official_full | 31 | 31 | 31 | 0 | 26 | 7 | 41 | 31 | 9 | 1 | 75.61 | 24.39 | 96.88 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10;symbol_collisions=9 | 100.0 |
| BIST | official_full | 644 | 644 | 641 | 0 | 613 | 549 | 661 | 639 | 22 | 0 | 96.67 | 3.33 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=22;symbol_collisions=22 | 100.0 |
| BK | official_full | 118 | 118 | 116 | 0 | 104 | 0 | 140 | 113 | 27 | 0 | 80.71 | 19.29 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=27;symbol_collisions=27 | 100.0 |
| BME | official_full | 276 | 276 | 276 | 3 | 219 | 212 | 265 | 240 | 0 | 25 | 90.57 | 9.43 | 90.57 | 25 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=25;symbol_collisions=0 | 100.0 |
| BMV | official_partial | 344 | 341 | 344 | 0 | 158 | 47 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BSE_BW | official_partial | 39 | 38 | 36 | 0 | 36 | 5 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BSE_HU | official_partial | 50 | 50 | 50 | 0 | 38 | 5 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BSE_IN | official_full | 5051 | 5051 | 5035 | 0 | 2565 | 0 | 5165 | 5012 | 120 | 33 | 97.04 | 2.96 | 99.35 | 33 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=153;symbol_collisions=120 | 100.0 |
| BVB | official_full | 247 | 247 | 232 | 0 | 80 | 76 | 88 | 50 | 38 | 0 | 56.82 | 43.18 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=38;symbol_collisions=38 | 100.0 |
| BVC | official_partial | 3 | 3 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| BVL | official_partial | 33 | 33 | 33 | 0 | 31 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| Borsa Italiana | official_full | 2192 | 2192 | 2192 | 0 | 275 | 274 | 3006 | 2156 | 644 | 206 | 71.72 | 28.28 | 91.28 | 206 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=850;symbol_collisions=644 |  |
| Bursa | official_partial | 1039 | 1039 | 1039 | 0 | 935 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| CPH | official_partial | 153 | 153 | 151 | 0 | 144 | 138 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| CSE_LK | official_full | 329 | 329 | 309 | 0 | 305 | 0 | 327 | 324 | 0 | 3 | 99.08 | 0.92 | 99.08 | 3 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3;symbol_collisions=0 | 100.0 |
| CSE_MA | official_full | 83 | 83 | 81 | 0 | 61 | 0 | 82 | 18 | 64 | 0 | 21.95 | 78.05 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=64;symbol_collisions=64 | 92.42 |
| DFM | official_full | 54 | 54 | 54 | 0 | 45 | 2 | 72 | 54 | 17 | 1 | 75.0 | 25.0 | 98.18 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=18;symbol_collisions=17 | 100.0 |
| DSE_TZ | official_partial | 17 | 17 | 17 | 0 | 15 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| EGX | official_partial | 223 | 223 | 223 | 0 | 195 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| Euronext | official_full | 1917 | 1917 | 1916 | 7 | 1054 | 835 | 2040 | 1705 | 156 | 179 | 83.58 | 16.42 | 90.5 | 179 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=335;symbol_collisions=156 | 100.0 |
| FSX | official_full | 8143 | 8141 | 7860 | 0 | 0 | 0 | 18349 | 7726 | 4527 | 6096 | 42.11 | 57.89 | 55.9 | 6096 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10623;symbol_collisions=4527 |  |
| GSE | official_partial | 19 | 19 | 19 | 0 | 18 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| HEL | official_partial | 199 | 199 | 199 | 1 | 192 | 5 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| HKEX | official_full | 3292 | 3292 | 3231 | 0 | 2968 | 265 | 3253 | 3185 | 67 | 1 | 97.91 | 2.09 | 99.97 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=68;symbol_collisions=67 | 100.0 |
| HNX | official_full | 137 | 137 | 127 | 0 | 105 | 0 | 299 | 136 | 163 | 0 | 45.48 | 54.52 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=163;symbol_collisions=163 | 100.0 |
| HOSE | official_partial | 153 | 153 | 153 | 2 | 153 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| ICE_IS | official_partial | 18 | 18 | 18 | 1 | 18 | 18 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| IDX | official_full | 756 | 752 | 756 | 0 | 572 | 0 | 944 | 743 | 183 | 18 | 78.71 | 21.29 | 97.63 | 18 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=201;symbol_collisions=183 | 100.0 |
| ISE | official_full | 14 | 14 | 14 | 0 | 12 | 9 | 15 | 8 | 7 | 0 | 53.33 | 46.67 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=7;symbol_collisions=7 | 100.0 |
| JSE | official_partial | 212 | 212 | 212 | 2 | 165 | 131 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| KOSDAQ | official_full | 1605 | 1605 | 1605 | 0 | 1578 | 0 | 1820 | 1587 | 3 | 230 | 87.2 | 12.8 | 87.34 | 230 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=233;symbol_collisions=3 | 99.62 |
| KRX | official_full | 2140 | 2139 | 2140 | 0 | 1793 | 0 | 2144 | 2086 | 13 | 45 | 97.29 | 2.71 | 97.89 | 45 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=58;symbol_collisions=13 | 99.76 |
| LSE | official_full | 8135 | 8131 | 8129 | 16 | 6439 | 4319 | 11184 | 7920 | 415 | 2849 | 70.82 | 29.18 | 73.54 | 2849 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3264;symbol_collisions=415 | 99.32 |
| LUSE | official_partial | 22 | 22 | 22 | 0 | 21 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| MSE_MW | official_partial | 8 | 8 | 8 | 0 | 7 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| MSX | official_full | 95 | 92 | 95 | 0 | 0 | 0 | 108 | 93 | 13 | 2 | 86.11 | 13.89 | 97.89 | 2 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=15;symbol_collisions=13 | 100.0 |
| Munich | missing | 223 | 223 | 214 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| NASDAQ | official_full | 4842 | 4722 | 4797 | 3529 | 3108 | 1309 | 5606 | 4665 | 38 | 903 | 83.21 | 16.79 | 83.78 | 903 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=941;symbol_collisions=38 | 99.56 |
| NEO | official_full | 364 | 324 | 362 | 0 | 137 | 1 | 444 | 331 | 33 | 80 | 74.55 | 25.45 | 80.54 | 80 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=113;symbol_collisions=33 | 100.0 |
| NGX | official_full | 145 | 145 | 145 | 0 | 133 | 76 | 130 | 130 | 0 | 0 | 100.0 | 0.0 | 100.0 | 0 | fixed |  | 100.0 |
| NMFQS | official_partial | 6 | 6 | 6 | 0 | 6 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  |  |
| NSE_IN | official_full | 3604 | 3603 | 3471 | 0 | 2469 | 0 | 3625 | 3552 | 73 | 0 | 97.99 | 2.01 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=73;symbol_collisions=73 | 100.0 |
| NSE_KE | official_full | 82 | 82 | 81 | 0 | 42 | 1 | 71 | 47 | 24 | 0 | 66.2 | 33.8 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=24;symbol_collisions=24 | 100.0 |
| NYSE | official_full | 2019 | 2008 | 2014 | 1942 | 1387 | 961 | 3772 | 1932 | 563 | 1277 | 51.22 | 48.78 | 60.21 | 1277 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=1840;symbol_collisions=563 | 100.0 |
| NYSE ARCA | official_full | 2811 | 2669 | 2796 | 97 | 1938 | 327 | 2805 | 2801 | 1 | 3 | 99.86 | 0.14 | 99.89 | 3 | fixed |  | 100.0 |
| NYSE MKT | official_full | 229 | 226 | 227 | 120 | 121 | 41 | 307 | 223 | 34 | 50 | 72.64 | 27.36 | 81.68 | 50 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=84;symbol_collisions=34 | 100.0 |
| NZX | official_full | 85 | 85 | 85 | 0 | 45 | 1 | 172 | 85 | 86 | 1 | 49.42 | 50.58 | 98.84 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=87;symbol_collisions=86 | 100.0 |
| OSL | official_full | 319 | 319 | 316 | 2 | 258 | 243 | 288 | 279 | 8 | 1 | 96.88 | 3.12 | 99.64 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=9;symbol_collisions=8 | 100.0 |
| OTC | official_full | 11751 | 11077 | 11659 | 2090 | 8658 | 2783 | 11925 | 8266 | 27 | 3632 | 69.32 | 30.68 | 69.47 | 3632 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3659;symbol_collisions=27 | 88.97 |
| PSE | official_full | 174 | 174 | 162 | 1 | 87 | 16 | 384 | 169 | 121 | 94 | 44.01 | 55.99 | 64.26 | 94 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=215;symbol_collisions=121 | 100.0 |
| PSE_CZ | official_partial | 27 | 27 | 27 | 0 | 23 | 21 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| PSX | official_full | 390 | 384 | 390 | 3 | 260 | 0 | 724 | 390 | 143 | 191 | 53.87 | 46.13 | 67.13 | 191 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=334;symbol_collisions=143 | 99.73 |
| QSE | official_full | 55 | 55 | 55 | 0 | 0 | 0 | 57 | 55 | 2 | 0 | 96.49 | 3.51 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=2;symbol_collisions=2 | 100.0 |
| RSE | official_partial | 2 | 2 | 2 | 0 | 2 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SEM | official_full | 52 | 52 | 52 | 0 | 49 | 2 | 48 | 48 | 0 | 0 | 100.0 | 0.0 | 100.0 | 0 | fixed |  | 90.2 |
| SET | official_full | 779 | 769 | 779 | 4 | 319 | 0 | 942 | 769 | 134 | 39 | 81.63 | 18.37 | 95.17 | 39 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=173;symbol_collisions=134 | 100.0 |
| SGX | official_full | 701 | 701 | 692 | 0 | 8 | 18 | 772 | 691 | 81 | 0 | 89.51 | 10.49 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=81;symbol_collisions=81 | 99.63 |
| SIX | official_partial | 1934 | 1934 | 1934 | 2 | 733 | 343 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SSE | official_partial | 2795 | 2788 | 2795 | 0 | 2174 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SSE_CL | official_full | 129 | 112 | 128 | 0 | 85 | 1 | 121 | 121 | 0 | 0 | 100.0 | 0.0 | 100.0 | 0 | fixed |  | 98.97 |
| STO | official_partial | 876 | 876 | 875 | 2 | 810 | 791 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| SZSE | official_partial | 3150 | 3139 | 3150 | 0 | 2593 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| TADAWUL | official_full | 205 | 205 | 204 | 0 | 191 | 0 | 414 | 203 | 211 | 0 | 49.03 | 50.97 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=211;symbol_collisions=211 | 100.0 |
| TASE | official_partial | 801 | 801 | 800 | 0 | 670 | 14 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| TPEX | official_partial | 1119 | 1119 | 1119 | 0 | 917 | 2 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| TSE | official_full | 4284 | 4284 | 4284 | 0 | 4060 | 485 | 4444 | 4207 | 236 | 1 | 94.67 | 5.33 | 99.98 | 1 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=237;symbol_collisions=236 | 100.0 |
| TSX | official_full | 2581 | 2499 | 2575 | 12 | 1548 | 27 | 785 | 590 | 189 | 6 | 75.16 | 24.84 | 98.99 | 6 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=195;symbol_collisions=189 | 99.32 |
| TSXV | official_full | 1422 | 1375 | 1421 | 13 | 823 | 4 | 1518 | 1322 | 193 | 3 | 87.09 | 12.91 | 99.77 | 3 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=196;symbol_collisions=193 | 92.78 |
| TWSE | official_full | 1290 | 1290 | 1288 | 0 | 1165 | 3 | 1102 | 1064 | 38 | 0 | 96.55 | 3.45 | 100.0 | 0 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=38;symbol_collisions=38 | 100.0 |
| TXSE | official_full | 0 | 0 | 0 | 0 | 0 | 0 | 32 | 0 | 21 | 11 | 0.0 | 100.0 | 0.0 | 11 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=32;symbol_collisions=21 |  |
| UPCOM | official_full | 2 | 2 | 2 | 0 | 2 | 0 | 818 | 2 | 521 | 295 | 0.24 | 99.76 | 0.67 | 295 | still_actionable | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=816;symbol_collisions=521 | 100.0 |
| USE_UG | official_partial | 7 | 7 | 7 | 0 | 7 | 7 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| VSE | official_partial | 88 | 87 | 86 | 0 | 53 | 50 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| WSE | official_partial | 582 | 582 | 582 | 7 | 540 | 521 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| XDUS | missing | 199 | 199 | 194 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| XETRA | official_full | 5759 | 5758 | 5675 | 8 | 3759 | 1900 | 5597 | 5469 | 126 | 2 | 97.71 | 2.29 | 99.96 | 2 | mostly_collision_hidden | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=128;symbol_collisions=126 | 99.88 |
| XHAM | missing | 12 | 12 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| XHAN | missing | 80 | 80 | 79 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| XSTU | missing | 2773 | 2773 | 2700 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | source_unavailable |  |  |
| ZSE | official_partial | 23 | 23 | 23 | 0 | 23 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |
| ZSE_ZW | official_partial | 27 | 27 | 27 | 0 | 24 | 0 | 0 | 0 | 0 | 0 |  |  |  | 0 | out_of_current_scope |  | 100.0 |

## Per-Exchange Recall Exceptions

| Exchange | Recall % | Collision-Adjusted Recall % | Official Rows | Missing Or Collision-Hidden | True Missing Excluding Collisions | Collision-Hidden | Decision | Next Action | Exception |
|---|---:|---:|---:|---:|---:|---:|---|---|---|
| TXSE | 0.0 | 0.0 | 32 | 32 | 11 | 21 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=32;symbol_collisions=21 |
| UPCOM | 0.24 | 0.67 | 818 | 816 | 295 | 521 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=816;symbol_collisions=521 |
| CSE_MA | 21.95 | 100.0 | 82 | 64 | 0 | 64 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=64;symbol_collisions=64 |
| FSX | 42.11 | 55.9 | 18349 | 10623 | 6096 | 4527 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10623;symbol_collisions=4527 |
| PSE | 44.01 | 64.26 | 384 | 215 | 94 | 121 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=215;symbol_collisions=121 |
| HNX | 45.48 | 100.0 | 299 | 163 | 0 | 163 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=163;symbol_collisions=163 |
| TADAWUL | 49.03 | 100.0 | 414 | 211 | 0 | 211 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=211;symbol_collisions=211 |
| NZX | 49.42 | 98.84 | 172 | 87 | 1 | 86 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=87;symbol_collisions=86 |
| NYSE | 51.22 | 60.21 | 3772 | 1840 | 1277 | 563 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=1840;symbol_collisions=563 |
| ISE | 53.33 | 100.0 | 15 | 7 | 0 | 7 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=7;symbol_collisions=7 |
| PSX | 53.87 | 67.13 | 724 | 334 | 191 | 143 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=334;symbol_collisions=143 |
| BVB | 56.82 | 100.0 | 88 | 38 | 0 | 38 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=38;symbol_collisions=38 |
| NSE_KE | 66.2 | 100.0 | 71 | 24 | 0 | 24 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=24;symbol_collisions=24 |
| OTC | 69.32 | 69.47 | 11925 | 3659 | 3632 | 27 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3659;symbol_collisions=27 |
| LSE | 70.82 | 73.54 | 11184 | 3264 | 2849 | 415 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3264;symbol_collisions=415 |
| Borsa Italiana | 71.72 | 91.28 | 3006 | 850 | 206 | 644 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=850;symbol_collisions=644 |
| NYSE MKT | 72.64 | 81.68 | 307 | 84 | 50 | 34 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=84;symbol_collisions=34 |
| NEO | 74.55 | 80.54 | 444 | 113 | 80 | 33 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=113;symbol_collisions=33 |
| DFM | 75.0 | 98.18 | 72 | 18 | 1 | 17 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=18;symbol_collisions=17 |
| TSX | 75.16 | 98.99 | 785 | 195 | 6 | 189 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=195;symbol_collisions=189 |
| ADX | 75.59 | 100.0 | 127 | 31 | 0 | 31 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=31;symbol_collisions=31 |
| B3 | 75.6 | 75.6 | 2000 | 488 | 488 | 0 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=488;symbol_collisions=0 |
| BHB | 75.61 | 96.88 | 41 | 10 | 1 | 9 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=10;symbol_collisions=9 |
| IDX | 78.71 | 97.63 | 944 | 201 | 18 | 183 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=201;symbol_collisions=183 |
| BK | 80.71 | 100.0 | 140 | 27 | 0 | 27 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=27;symbol_collisions=27 |
| SET | 81.63 | 95.17 | 942 | 173 | 39 | 134 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=173;symbol_collisions=134 |
| NASDAQ | 83.21 | 83.78 | 5606 | 941 | 903 | 38 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=941;symbol_collisions=38 |
| Euronext | 83.58 | 90.5 | 2040 | 335 | 179 | 156 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=335;symbol_collisions=156 |
| MSX | 86.11 | 97.89 | 108 | 15 | 2 | 13 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=15;symbol_collisions=13 |
| TSXV | 87.09 | 99.77 | 1518 | 196 | 3 | 193 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=196;symbol_collisions=193 |
| KOSDAQ | 87.2 | 87.34 | 1820 | 233 | 230 | 3 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=233;symbol_collisions=3 |
| SGX | 89.51 | 100.0 | 772 | 81 | 0 | 81 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=81;symbol_collisions=81 |
| BME | 90.57 | 90.57 | 265 | 25 | 25 | 0 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=25;symbol_collisions=0 |
| AMS | 94.42 | 99.33 | 627 | 35 | 4 | 31 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=35;symbol_collisions=31 |
| TSE | 94.67 | 99.98 | 4444 | 237 | 1 | 236 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=237;symbol_collisions=236 |
| QSE | 96.49 | 100.0 | 57 | 2 | 0 | 2 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=2;symbol_collisions=2 |
| TWSE | 96.55 | 100.0 | 1102 | 38 | 0 | 38 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=38;symbol_collisions=38 |
| BIST | 96.67 | 100.0 | 661 | 22 | 0 | 22 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=22;symbol_collisions=22 |
| OSL | 96.88 | 99.64 | 288 | 9 | 1 | 8 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=9;symbol_collisions=8 |
| BSE_IN | 97.04 | 99.35 | 5165 | 153 | 33 | 120 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=153;symbol_collisions=120 |
| KRX | 97.29 | 97.89 | 2144 | 58 | 45 | 13 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=58;symbol_collisions=13 |
| XETRA | 97.71 | 99.96 | 5597 | 128 | 2 | 126 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=128;symbol_collisions=126 |
| HKEX | 97.91 | 99.97 | 3253 | 68 | 1 | 67 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=68;symbol_collisions=67 |
| NSE_IN | 97.99 | 100.0 | 3625 | 73 | 0 | 73 | mostly_collision_hidden | review collision-hidden rows separately and prioritize the remaining true missing symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=73;symbol_collisions=73 |
| CSE_LK | 99.08 | 99.08 | 327 | 3 | 3 | 0 | still_actionable | repair parser/source coverage or add reviewed official evidence for true missing active symbols. | below_99_5_active_official_masterfile_recall;missing_or_collision_hidden=3;symbol_collisions=0 |

## Country Coverage

| Country | Tickers | ISIN | Sector | CIK | FIGI | LEI |
|---|---|---|---|---|---|---|
| Argentina | 62 | 62 | 62 | 0 | 56 | 0 |
| Australia | 1525 | 1423 | 1520 | 55 | 1168 | 113 |
| Austria | 50 | 50 | 50 | 1 | 41 | 39 |
| Bahamas | 5 | 5 | 5 | 2 | 5 | 0 |
| Bahrain | 32 | 32 | 32 | 0 | 27 | 7 |
| Belgium | 127 | 127 | 127 | 6 | 113 | 108 |
| Bermuda | 547 | 547 | 537 | 58 | 470 | 122 |
| Botswana | 24 | 24 | 24 | 0 | 24 | 0 |
| Brazil | 1621 | 1611 | 1609 | 14 | 1259 | 2 |
| British Virgin Islands | 161 | 161 | 161 | 105 | 86 | 21 |
| Bulgaria | 12 | 12 | 11 | 1 | 11 | 0 |
| Canada | 4567 | 4430 | 4439 | 269 | 3040 | 27 |
| Cayman Islands | 2371 | 2363 | 2323 | 613 | 1801 | 238 |
| Chile | 115 | 98 | 115 | 3 | 84 | 2 |
| China | 6480 | 6457 | 6465 | 3 | 5244 | 10 |
| Colombia | 4 | 4 | 4 | 0 | 0 | 0 |
| Croatia | 23 | 23 | 23 | 0 | 23 | 0 |
| Curaçao | 1 | 1 | 1 | 1 | 0 | 0 |
| Cyprus | 18 | 18 | 18 | 1 | 11 | 0 |
| Czech Republic | 24 | 24 | 24 | 0 | 23 | 20 |
| Denmark | 151 | 151 | 148 | 3 | 142 | 135 |
| Egypt | 225 | 225 | 225 | 0 | 197 | 0 |
| Estonia | 8 | 8 | 8 | 0 | 4 | 3 |
| Faroe Islands | 3 | 3 | 3 | 0 | 2 | 2 |
| Finland | 201 | 201 | 201 | 2 | 193 | 3 |
| France | 704 | 704 | 704 | 14 | 644 | 628 |
| Gabon | 1 | 1 | 1 | 0 | 1 | 1 |
| Germany | 873 | 870 | 858 | 10 | 744 | 681 |
| Ghana | 18 | 18 | 18 | 0 | 17 | 0 |
| Gibraltar | 3 | 3 | 3 | 1 | 3 | 2 |
| Greece | 142 | 142 | 142 | 1 | 121 | 118 |
| Guernsey | 68 | 68 | 68 | 4 | 54 | 54 |
| Hong Kong | 513 | 512 | 511 | 0 | 453 | 5 |
| Hungary | 37 | 36 | 37 | 0 | 27 | 0 |
| Iceland | 19 | 19 | 19 | 1 | 19 | 19 |
| India | 5821 | 5821 | 5768 | 0 | 3302 | 4 |
| Indonesia | 718 | 715 | 717 | 0 | 575 | 0 |
| Ireland | 3199 | 3143 | 3164 | 39 | 2097 | 717 |
| Isle of Man | 13 | 13 | 13 | 1 | 13 | 11 |
| Israel | 750 | 750 | 750 | 73 | 701 | 2 |
| Italy | 358 | 358 | 358 | 1 | 220 | 215 |
| Japan | 3502 | 3496 | 3492 | 21 | 3322 | 444 |
| Jersey | 196 | 196 | 195 | 14 | 157 | 156 |
| Kazakhstan | 1 | 1 | 1 | 0 | 1 | 0 |
| Kenya | 58 | 58 | 57 | 0 | 30 | 0 |
| Kuwait | 110 | 110 | 109 | 0 | 101 | 0 |
| Latvia | 1 | 1 | 1 | 0 | 0 | 0 |
| Liberia | 1 | 1 | 1 | 1 | 0 | 0 |
| Liechtenstein | 3 | 3 | 3 | 0 | 3 | 3 |
| Lithuania | 9 | 9 | 8 | 0 | 2 | 2 |
| Luxembourg | 1201 | 1201 | 1199 | 15 | 888 | 4 |
| Malawi | 8 | 8 | 8 | 0 | 7 | 0 |
| Malaysia | 974 | 974 | 974 | 0 | 933 | 1 |
| Malta | 7 | 7 | 7 | 0 | 6 | 6 |
| Marshall Islands | 43 | 43 | 42 | 36 | 26 | 20 |
| Mauritius | 57 | 57 | 57 | 1 | 51 | 0 |
| Mexico | 132 | 129 | 132 | 4 | 107 | 1 |
| Monaco | 2 | 2 | 2 | 0 | 2 | 0 |
| Morocco | 69 | 69 | 67 | 0 | 54 | 0 |
| Netherlands | 206 | 206 | 204 | 26 | 165 | 122 |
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
| Singapore | 578 | 575 | 570 | 15 | 39 | 3 |
| Slovenia | 8 | 8 | 7 | 0 | 1 | 1 |
| South Africa | 252 | 252 | 251 | 9 | 174 | 141 |
| South Korea | 3734 | 3732 | 3734 | 1 | 3362 | 0 |
| Spain | 226 | 226 | 226 | 8 | 210 | 207 |
| Sri Lanka | 329 | 329 | 309 | 0 | 305 | 0 |
| Sudan | 1 | 1 | 1 | 0 | 1 | 0 |
| Sweden | 808 | 804 | 801 | 3 | 755 | 749 |
| Switzerland | 385 | 385 | 384 | 24 | 338 | 290 |
| Taiwan | 2284 | 2283 | 2283 | 1 | 2056 | 1 |
| Tanzania | 14 | 14 | 14 | 0 | 12 | 0 |
| Thailand | 636 | 635 | 636 | 7 | 330 | 1 |
| Togo | 1 | 1 | 1 | 0 | 1 | 0 |
| Turkey | 649 | 649 | 646 | 0 | 618 | 552 |
| Uganda | 7 | 7 | 7 | 0 | 7 | 7 |
| United Arab Emirates | 126 | 126 | 126 | 0 | 121 | 0 |
| United Kingdom | 1294 | 1289 | 1286 | 45 | 1193 | 1012 |
| United States | 15176 | 14151 | 15038 | 5253 | 10246 | 3624 |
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
| Any official B3 source matched dataset rows | 1529 |
| Any official B3 source missing dataset rows | 75 |
| Any official B3 source match rate | 95.32 |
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
