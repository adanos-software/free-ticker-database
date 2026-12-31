# Alias Quality Report

Generated at: `2026-12-31T14:57:18Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,638 |
| accept | 64,398 |
| review | 489 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,636 |
| safe_natural_language | 64,398 |
| symbol_alias_only | 488 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,636 |
| accepted_name_alias | 64,398 |
| same_as_ticker | 481 |
| exchange_ticker_alias | 7 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
