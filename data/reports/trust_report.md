# Core trust report

Generated at: `2026-12-04T09:02:32Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 63,615 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 62,979 | 63,615 | 99.00% | 636 | 0 | true |
| country | 63,573 | 63,615 | 99.93% | 42 | 0 | true |
| taxonomy | 62,958 | 63,615 | 98.97% | 657 | 21 | false |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 20 |
| official_name_mismatch | 11 |
| open_collision_groups | 15 |
| quarantine_unresolved | 1,220 |
| quarantine_proposed_clear | 285 |

## Checks

| Check | Status |
|---|---|
| `core_identity_known_bugs_zero` | **fail** |
| `core_isin_coverage_99` | **pass** |
| `core_taxonomy_coverage_99` | **fail** |
| `core_country_coverage_99` | **pass** |
| `core_official_name_hard_mismatches_zero` | **fail** |
| `core_equity_recall_99` | **fail** |
| `adanos_alias_safe` | **pass** |
| `stratified_audit_99` | **fail** |

This report never claims 99% correctness without `data/reports/trust_audit.json`.
