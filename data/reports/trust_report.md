# Core trust report

Generated at: `2026-12-22T15:03:36Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 64,455 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 63,648 | 64,455 | 98.75% | 807 | 163 | false |
| country | 64,414 | 64,455 | 99.94% | 41 | 0 | true |
| taxonomy | 63,812 | 64,455 | 99.00% | 643 | 0 | true |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 22 |
| official_name_mismatch | 13 |
| open_collision_groups | 21 |
| quarantine_unresolved | 1,229 |
| quarantine_proposed_clear | 290 |

## Checks

| Check | Status |
|---|---|
| `core_identity_known_bugs_zero` | **fail** |
| `core_isin_coverage_99` | **fail** |
| `core_taxonomy_coverage_99` | **pass** |
| `core_country_coverage_99` | **pass** |
| `core_official_name_hard_mismatches_zero` | **fail** |
| `core_equity_recall_99` | **fail** |
| `adanos_alias_safe` | **pass** |
| `stratified_audit_99` | **fail** |

This report never claims 99% correctness without `data/reports/trust_audit.json`.
