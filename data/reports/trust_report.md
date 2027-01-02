# Core trust report

Generated at: `2027-01-02T13:37:27Z`

Trust is measured on instrument_scope=core only. accepted_source_gap does not count as filled. Known identity bugs must be zero; 99% completeness is a fill rate, not a correctness claim. This report does not authorize inferred identifiers, sectors, categories, names, or symbol changes. A failing trust report is not a merge blocker.

Status: **FAIL**. Public 99% claim allowed: **no**.

Universe: `instrument_scope=core` — 65,718 rows.

## Completeness

| Field | Filled | n | Pct | Missing | Fills to 99% | Pass |
|---|---:|---:|---:|---:|---:|---|
| isin | 64,810 | 65,718 | 98.62% | 908 | 251 | false |
| country | 65,678 | 65,718 | 99.94% | 40 | 0 | true |
| taxonomy | 65,206 | 65,718 | 99.22% | 512 | 0 | true |

## Identity

| Metric | Count |
|---|---:|
| official_isin_mismatch | 27 |
| official_name_mismatch | 21 |
| open_collision_groups | 22 |
| quarantine_unresolved | 1,326 |
| quarantine_proposed_clear | 288 |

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
