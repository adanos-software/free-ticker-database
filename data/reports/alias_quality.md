# Alias Quality Report

Generated at: `2026-11-29T15:41:10Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 68,517 |
| accept | 60,489 |
| review | 480 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 68,517 |
| safe_natural_language | 60,489 |
| symbol_alias_only | 480 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 68,517 |
| accepted_name_alias | 60,489 |
| same_as_ticker | 477 |
| exchange_ticker_alias | 3 |
