# Drift / freshness report

Generated: 2026-11-30T20:24:10Z
Dataset built_at: 2026-11-30T19:09:21Z (0.1 days ago; threshold 45.0)
**drift_detected: True**

## Pending renames (feed-detected, not yet applied): 0
- Triage sources: {'symbol_changes_review': 23}

## Blocked/manual rename review rows: 23
- PASG -> RMTX (Remix Therapeutics Inc, 2026-11-25): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- FNGR -> BFLR (Blueflare Inc, 2026-11-25): Do not rename until official listing-keyed evidence proves old inactive and new active for the same issuer.
- ACH -> ACCH (Accendra Health Inc, 2026-11-17): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: NYSE::ACH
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
- OMI -> ACCH (Accendra Health Inc, 2026-01-02): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: TSXV::OMI
- OPT -> OPTEY (Opthea Ltd., 2025-11-20): manual: source exchange scope is not mapped to a safe listing-keyed apply path
- EBR -> AXIAY (Axia Energia SA, 2025-11-10): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: ASX::EBR
- PET -> PETXQ (Wag! Group Co., 2025-07-29): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: ASX::PET|LSE::PET|TSX::PET
- SUP -> SSUP (Superior Industries International Inc, 2025-06-25): blocked: secondary feed scope is OTC, but old symbol matches dataset listing(s) outside that scope: LSE::SUP
- WW -> WGHTQ (Ww International Inc, 2025-05-15): manual: source exchange scope is not mapped to a safe listing-keyed apply path

## Quality indicators (release-gate info counts)
- allowed_warn_rows: 44
- expected_missing_primary_isin: 634
- missing_etf_category: 87
- missing_stock_sector: 558
- source_gap_rows: 10779

## Quality regressions: 1
- missing_etf_category: 66 -> 87 (+21)

## Official recall regressions: 14
- B3 official_recall_missing: 125 -> 487 (+362)
- B3 collision_adjusted_recall_missing: 125 -> 487 (+362)
- BIST official_recall_missing: 21 -> 22 (+1)
- FSX official_recall_missing: 10403 -> 10424 (+21)
- FSX collision_adjusted_recall_missing: 5945 -> 5960 (+15)
- KRX official_recall_missing: 185 -> 187 (+2)
- KRX collision_adjusted_recall_missing: 171 -> 173 (+2)
- NASDAQ collision_adjusted_recall_missing: 978 -> 979 (+1)
- NYSE official_recall_missing: 1877 -> 1879 (+2)
- NYSE collision_adjusted_recall_missing: 1309 -> 1311 (+2)
- NYSE MKT official_recall_missing: 83 -> 84 (+1)
- NYSE MKT collision_adjusted_recall_missing: 49 -> 50 (+1)
- TXSE official_recall_missing: 25 -> 26 (+1)
- XETRA official_recall_missing: 247 -> 250 (+3)

_Detection only. Triage renames via the symbol-change review feed; apply corrections through the verified override/verify pipeline._
