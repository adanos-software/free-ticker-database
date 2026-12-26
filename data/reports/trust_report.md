# Core trust report

Generated at: `2026-12-26T08:41:07Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 65,737 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 64,765 | 65,737 | 98.52% | 972 | 315 | false |
| country | 65,696 | 65,737 | 99.94% | 41 | 0 | true |
| taxonomy | 65,175 | 65,737 | 99.15% | 562 | 0 | true |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 25 |
| official_name_mismatch | 16 |
| open_collision_groups | 26 |
| quarantine_unresolved | 1,351 |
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
