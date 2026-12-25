# Alias Quality Report

Generated at: `2026-12-25T16:44:52Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,569 |
| accept | 63,853 |
| review | 484 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,567 |
| safe_natural_language | 63,853 |
| symbol_alias_only | 483 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,567 |
| accepted_name_alias | 63,853 |
| same_as_ticker | 477 |
| exchange_ticker_alias | 6 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
