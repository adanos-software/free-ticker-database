# Alias Quality Report

Generated at: `2026-12-18T13:21:30Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 68,792 |
| accept | 61,147 |
| review | 482 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 68,792 |
| safe_natural_language | 61,147 |
| symbol_alias_only | 482 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 68,792 |
| accepted_name_alias | 61,147 |
| same_as_ticker | 478 |
| exchange_ticker_alias | 4 |
