# Alias Quality Report

Generated at: `2026-12-18T21:14:54Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 68,792 |
| accept | 61,146 |
| review | 481 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 68,792 |
| safe_natural_language | 61,146 |
| symbol_alias_only | 481 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 68,792 |
| accepted_name_alias | 61,146 |
| same_as_ticker | 477 |
| exchange_ticker_alias | 4 |
