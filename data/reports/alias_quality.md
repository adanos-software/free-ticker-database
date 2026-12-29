# Alias Quality Report

Generated at: `2026-12-29T16:55:58Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,616 |
| accept | 64,266 |
| review | 488 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,614 |
| safe_natural_language | 64,266 |
| symbol_alias_only | 487 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,614 |
| accepted_name_alias | 64,266 |
| same_as_ticker | 481 |
| exchange_ticker_alias | 6 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
