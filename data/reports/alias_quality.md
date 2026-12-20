# Alias Quality Report

Generated at: `2026-12-20T19:20:55Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 68,873 |
| accept | 61,877 |
| review | 484 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 68,871 |
| safe_natural_language | 61,877 |
| symbol_alias_only | 483 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 68,871 |
| accepted_name_alias | 61,877 |
| same_as_ticker | 477 |
| exchange_ticker_alias | 6 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
