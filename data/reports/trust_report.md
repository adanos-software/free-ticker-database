# Core trust report

Generated at: `2026-12-20T18:47:31Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 64,633 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 63,793 | 64,633 | 98.70% | 840 | 194 | false |
| country | 64,592 | 64,633 | 99.94% | 41 | 0 | true |
| taxonomy | 63,951 | 64,633 | 98.94% | 682 | 36 | false |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 23 |
| official_name_mismatch | 13 |
| open_collision_groups | 18 |
| quarantine_unresolved | 1,205 |
| quarantine_proposed_clear | 287 |

## Checks

| Check | Status |
|---|---|
| `core_identity_known_bugs_zero` | **fail** |
| `core_isin_coverage_99` | **fail** |
| `core_taxonomy_coverage_99` | **fail** |
| `core_country_coverage_99` | **pass** |
| `core_official_name_hard_mismatches_zero` | **fail** |
| `core_equity_recall_99` | **fail** |
| `adanos_alias_safe` | **pass** |
| `stratified_audit_99` | **fail** |

This report never claims 99% correctness without `data/reports/trust_audit.json`.
