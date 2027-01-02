# Alias Quality Report

Generated at: `2027-01-02T13:42:35Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 69,662 |
| accept | 64,475 |
| review | 490 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 69,660 |
| safe_natural_language | 64,475 |
| symbol_alias_only | 489 |
| blocked | 2 |
| context_required | 1 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 69,660 |
| accepted_name_alias | 64,475 |
| same_as_ticker | 481 |
| exchange_ticker_alias | 8 |
| generic_fund_or_trust_wrapper | 2 |
| short_single_word_alias | 1 |
