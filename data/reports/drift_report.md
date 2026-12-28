# Drift / freshness report

Generated: 2026-12-28T17:58:58Z
Dataset built_at: 2026-12-28T17:17:39Z (0.0 days ago; threshold 45.0)
**drift_detected: True**

## Pending renames (feed-detected, not yet applied): 0
- Triage sources: {'symbol_changes_review': 25}

## Blocked/manual rename review rows: 25
- BRAG -> BRGGF (Bragg Gaming Group Inc, 2026-12-23): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: NASDAQ::BRAG|TSX::BRAG
- JATT -> TLWR (Talawar Tx Inc, 2026-12-09): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- SST -> SSTO (System1 Inc, 2026-12-04): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: ASX::SST|FSX::SST|NYSE::SST|SET::SST|XSTU::SST
- ACH -> ACCH (Accendra Health Inc, 2026-11-17): manual: source exchange scope is not mapped to a safe listing-keyed apply path
- TCBI -> TXCP (Texas Capital Bancshares Inc, 2026-11-09): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- INM -> MTRI (Mentari Therapeutics Inc, 2026-11-09): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- PAPL -> PTIV (Pineapple Financial Inc, 2026-10-26): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- GWH -> GWHT (Ess Tech Inc, 2026-10-06): manual: source exchange scope is not mapped to a safe listing-keyed apply path
- BGI -> BGICF (Birks Group Inc, 2026-08-27): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: TSX::BGI
- EQR -> VRMK (Vivmark Residential, 2026-08-18): manual: source exchange scope is not mapped to a safe listing-keyed apply path
- NCL -> NCLX (Northann Corp, 2026-08-13): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: FSX::NCL|NYSE::NCL|SET::NCL|WSE::NCL|XSTU::NCL
- GV -> GVHGF (Visionary Holdings Inc, 2026-07-31): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: NASDAQ::GV
- BTM -> BTMCQ (Bitcoin Depot Inc, 2026-05-22): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: ASX::BTM
- CIGL -> YOOV (Concorde International Group Ltd., 2026-04-13): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- CAPT -> CPTAF (Captivision Inc, 2026-04-08): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: NASDAQ::CAPT|TSXV::CAPT
- QH -> QHUOY (Quhuo Ltd., 2026-04-02): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: NASDAQ::QH|SET::QH
- KBFR -> LVROF (Lavoro Ltd., 2026-02-23): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: NYSE ARCA::KBFR
- ABP -> ABPO (Abpro Holdings Inc, 2026-02-20): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: Borsa Italiana::ABP
- OMI -> ACCH (Accendra Health Inc, 2026-01-02): manual: source exchange scope is not mapped to a safe listing-keyed apply path
- OPT -> OPTEY (Opthea Ltd., 2025-11-20): manual: source exchange scope is not mapped to a safe listing-keyed apply path
- EBR -> AXIAY (Axia Energia SA, 2025-11-10): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: ASX::EBR
- PARA -> PSKY (Paramount Skydance Corp, 2025-08-07): blocked: new symbol already has dataset listing(s), requiring duplicate/cross-listing review: NASDAQ::PSKY
- PET -> PETXQ (Wag! Group Co., 2025-07-29): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: ASX::PET|LSE::PET|TSX::PET
- SUP -> SSUP (Superior Industries International Inc, 2025-06-25): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: LSE::SUP
- WW -> WGHTQ (Ww International Inc, 2025-05-15): manual: source exchange scope is not mapped to a safe listing-keyed apply path

## Quality indicators (release-gate info counts)
- allowed_warn_rows: 77
- expected_missing_primary_isin: 961
- missing_etf_category: 74
- missing_stock_sector: 473
- source_gap_rows: 11292

## Quality regressions: 2
- source_gap_rows: 11066 -> 11292 (+226)
- expected_missing_primary_isin: 818 -> 961 (+143)

## Official recall regressions: 8
- FSX official_recall_missing: 10506 -> 10623 (+117)
- FSX collision_adjusted_recall_missing: 6022 -> 6096 (+74)
- IDX official_recall_missing: 199 -> 201 (+2)
- IDX collision_adjusted_recall_missing: 16 -> 18 (+2)
- NEO official_recall_missing: 111 -> 113 (+2)
- NSE_IN official_recall_missing: 72 -> 73 (+1)
- TWSE official_recall_missing: 35 -> 38 (+3)
- UPCOM collision_adjusted_recall_missing: 293 -> 295 (+2)

_Detection only. Triage renames via the symbol-change review feed; apply corrections through the verified override/verify pipeline._
