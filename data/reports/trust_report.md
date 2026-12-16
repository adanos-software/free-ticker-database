# Core trust report

Generated at: `2026-12-16T18:49:06Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 64,147 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 63,429 | 64,147 | 98.88% | 718 | 77 | false |
| country | 64,105 | 64,147 | 99.93% | 42 | 0 | true |
| taxonomy | 63,389 | 64,147 | 98.82% | 758 | 117 | false |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 22 |
| official_name_mismatch | 12 |
| open_collision_groups | 18 |
| quarantine_unresolved | 1,206 |
| quarantine_proposed_clear | 286 |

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
