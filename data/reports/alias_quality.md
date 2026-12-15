# Alias Quality Report

Generated at: `2026-12-15T12:26:40Z`

This report classifies `data/aliases.csv` for Natural-Language detection safety.
Identifier aliases remain useful for lookup, but are rejected for mention detection.

## Status Counts

| Status | Rows |
|---|---:|
| reject | 68,742 |
| accept | 61,009 |
| review | 481 |

## Detection Policies

| Policy | Rows |
|---|---:|
| identifier_only | 68,742 |
| safe_natural_language | 61,009 |
| symbol_alias_only | 481 |

## Top Reasons

| Reason | Rows |
|---|---:|
| identifier_alias | 68,742 |
| accepted_name_alias | 61,009 |
| same_as_ticker | 478 |
| exchange_ticker_alias | 3 |
