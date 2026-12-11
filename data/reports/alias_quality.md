# Alias Quality Report

Generated at: `2026-12-11T00:08:55Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 68,593 |
| accept | 60,896 |
| review | 481 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 68,593 |
| safe_natural_language | 60,896 |
| symbol_alias_only | 481 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 68,593 |
| accepted_name_alias | 60,896 |
| same_as_ticker | 478 |
| exchange_ticker_alias | 3 |
