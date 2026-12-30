# Alias Quality Report

Generated at: `2026-12-30T14:44:05Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,613 |
| accept | 64,331 |
| review | 488 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,611 |
| safe_natural_language | 64,331 |
| symbol_alias_only | 487 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,611 |
| accepted_name_alias | 64,331 |
| same_as_ticker | 481 |
| exchange_ticker_alias | 6 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
