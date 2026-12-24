# Alias Quality Report

Generated at: `2026-12-24T13:51:16Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,659 |
| accept | 63,841 |
| review | 488 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,657 |
| safe_natural_language | 63,841 |
| symbol_alias_only | 487 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,657 |
| accepted_name_alias | 63,841 |
| same_as_ticker | 481 |
| exchange_ticker_alias | 6 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
