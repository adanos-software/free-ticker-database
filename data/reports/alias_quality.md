# Alias Quality Report

Generated at: `2027-01-01T15:01:04Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,654 |
| accept | 64,466 |
| review | 490 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,652 |
| safe_natural_language | 64,466 |
| symbol_alias_only | 489 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,652 |
| accepted_name_alias | 64,466 |
| same_as_ticker | 481 |
| exchange_ticker_alias | 8 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
