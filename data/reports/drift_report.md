# Drift / freshness report

Generated: 2026-12-07T18:20:26Z
Dataset built_at: 2026-12-07T08:25:54Z (0.4 days ago; threshold 45.0)
**drift_detected: True**

## Pending renames (feed-detected, not yet applied): 0
- Triage sources: {'symbol_changes_review': 22}

## Blocked/manual rename review rows: 22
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
- allowed_warn_rows: 46
- expected_missing_primary_isin: 661
- missing_etf_category: 154
- missing_stock_sector: 559
- source_gap_rows: 10818

## Quality regressions: 4
- source_gap_rows: 10779 -> 10818 (+39)
- expected_missing_primary_isin: 634 -> 661 (+27)
- missing_stock_sector: 558 -> 559 (+1)
- missing_etf_category: 87 -> 154 (+67)

## Official recall regressions: 10
- B3 official_recall_missing: 487 -> 488 (+1)
- B3 collision_adjusted_recall_missing: 487 -> 488 (+1)
- Euronext official_recall_missing: 711 -> 713 (+2)
- Euronext collision_adjusted_recall_missing: 339 -> 340 (+1)
- FSX official_recall_missing: 10424 -> 10469 (+45)
- FSX collision_adjusted_recall_missing: 5960 -> 5988 (+28)
- LSE collision_adjusted_recall_missing: 3500 -> 3501 (+1)
- TXSE official_recall_missing: 26 -> 27 (+1)
- TXSE collision_adjusted_recall_missing: 10 -> 11 (+1)
- XETRA official_recall_missing: 250 -> 252 (+2)

_Detection only. Triage renames via the symbol-change review feed; apply corrections through the verified override/verify pipeline._
