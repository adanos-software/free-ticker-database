# Core trust report

Generated at: `2026-12-31T14:55:10Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 65,716 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 64,800 | 65,716 | 98.61% | 916 | 259 | false |
| country | 65,676 | 65,716 | 99.94% | 40 | 0 | true |
| taxonomy | 65,191 | 65,716 | 99.20% | 525 | 0 | true |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 27 |
| official_name_mismatch | 21 |
| open_collision_groups | 23 |
| quarantine_unresolved | 1,331 |
| quarantine_proposed_clear | 289 |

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
