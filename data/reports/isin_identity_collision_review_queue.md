# ISIN Identity Collision Review Queue

Generated: `2026-12-25T23:21:14Z`

Policy: an ISIN identifies exactly one issuer. This report flags ISINs shared by distinct issuer names (a provable anomaly) and applies no ISIN, country, or name change without official listing-keyed evidence.

## Summary

| Metric | Value |
| --- | ---: |
| Collision groups | 114 |
| Listings involved | 334 |
| Ticker-collision groups | 28 |
| Open groups | 26 |
| Closed same-issuer reviewed | 88 |
| Direct identifier apply allowed rows | 0 |

## Decision Candidates

| Decision candidate | Groups |
| --- | ---: |
| isin_shared_by_distinct_issuers | 86 |
| ticker_collision_isin_misassignment_suspected | 28 |

## Next Review Batches

| Decision candidate | Registered country | Groups |
| --- | --- | ---: |
| isin_shared_by_distinct_issuers | United States | 26 |
| ticker_collision_isin_misassignment_suspected | United States | 10 |
| isin_shared_by_distinct_issuers | Singapore | 8 |
| isin_shared_by_distinct_issuers | Germany | 6 |
| isin_shared_by_distinct_issuers | Sweden | 6 |
| ticker_collision_isin_misassignment_suspected | Germany | 6 |
| isin_shared_by_distinct_issuers | Cayman Islands | 5 |
| isin_shared_by_distinct_issuers | India | 4 |
| isin_shared_by_distinct_issuers | Switzerland | 4 |
| isin_shared_by_distinct_issuers | Canada | 3 |
| isin_shared_by_distinct_issuers | China | 3 |
| isin_shared_by_distinct_issuers | France | 3 |
| ticker_collision_isin_misassignment_suspected | India | 3 |
| ticker_collision_isin_misassignment_suspected | Ireland | 3 |
| isin_shared_by_distinct_issuers | Australia | 2 |
| isin_shared_by_distinct_issuers | Bermuda | 2 |
| isin_shared_by_distinct_issuers | Ireland | 2 |
| isin_shared_by_distinct_issuers | Italy | 2 |
| isin_shared_by_distinct_issuers | Japan | 2 |
| isin_shared_by_distinct_issuers | Mexico | 2 |
| isin_shared_by_distinct_issuers | unknown | 2 |
| ticker_collision_isin_misassignment_suspected | Canada | 2 |
| ticker_collision_isin_misassignment_suspected | United Kingdom | 2 |
| isin_shared_by_distinct_issuers | Belgium | 1 |
| isin_shared_by_distinct_issuers | Denmark | 1 |

## Highest-Risk Groups

| ISIN | Registered country | Listings | Shared tickers | Names |
| --- | --- | ---: | --- | --- |
| GB00BNGDN821 | United Kingdom | 4 | 27M | MELR IN PLC LS-,001 \| Melrose Industries PLC |
| INE234A01025 | India | 3 | NOVARTIND | Evonile Pharma Limited \| Novartis India Limited |
| INE740X01023 | India | 3 | LAL | Lorenzini Apparels Ltd \| Monteil Limited |
| CA41752L1076 | Canada | 2 | HBIE | Hai Jia International Limited Company \| Harvest Balanced Income & Growth Enhanced ETF Class A |
| CA5910881096 | Canada | 2 | MERG | Merger Mines Corporation \| Metal Energy Corp |
| IE0006UGU3X3 | Ireland | 2 | 27IT | iSh iBds Dec27 Trm $ Trs Dst \| iShares iBonds Dec 2027 Term USD Treasury UCITS ETF USD (Dist) |
| IE00076HZIP3 | Ireland | 2 | 29IT | iSh iBds Dec29 Trm $ Trs Dst \| iShares iBonds Dec 2029 Term USD Treasury UCITS ETF USD (Dist) |
| IE0008HDOD58 | Ireland | 2 | WALL | WI.IC.-WT AW CO.S.I SYS.H \| WisdomTree All-Weather Commodities Strategy UCITS ETF - USD Acc |
| IE00BX7RRJ27 | Ireland | 6 | - | UBS (Irl) ETF plc - Factor MSCI USA Quality UCITS ETF (USD) A-dis \| UBSETF MS US QLUSDd |
| DE000A40ZVU2 | Germany | 5 | - | UMT UTD MOB.TECHN.AG \| WAYDEAR AG |
| US5049221055 | United States | 5 | - | Labcorp Holdings Inc. \| Laboratory Corp. of America Holdings |
| AN8068571086 | unknown | 4 | - | SLB Limited Common Shares \| Schlumberger Limited |
| SG1T75931496 | Singapore | 4 | - | Singapore Telecommunications Limited \| Singtel 10 |
| US47759T1007 | United States | 4 | - | Jinko Holdings Limited \| JinkoSolar Holding Co., Ltd. |
| CA00809Q1054 | Canada | 3 | - | Aetherion Technologies Inc. \| Westport Fuel Systems Inc. |
| FR001400NLM4 | France | 3 | - | EMEIS SA \| Orpea SA |
| GRS298343005 | Greece | 3 | - | HELLENiQ ENERGY Holdings S.A. \| Hellenic Petroleum S.A |
| INE288A01013 | India | 3 | - | Bajaj Nivesh Limited \| Maharashtra Scooters Limited |
| INE398B01018 | India | 3 | - | MRO-TEK Networks Limited \| UMIYA BUILDCON LIMITED |
| US1307881029 | United States | 3 | - | California Water Service Group \| Watermark Utilities |
| CA83179X1087 | Canada | 2 | - | Smart REIT \| SmartCentres Real Estate Investment Trust |
| DE000A12UPJ7 | Germany | 2 | - | SCP Standard Capital Partners AG \| VANEA AG INH O.N. |
| IE000VXXM2N0 | Ireland | 2 | - | ISH-GL.DEF.SE.A DLA \| iShares Global Defence & Security Active UCITS ETF USD (Acc) |
| INE01ZJ01015 | India | 2 | - | Singlon Limited \| Surani Steel Tubes Limited |
| INE534A01028 | India | 2 | - | Grand Foundry Ltd \| Tikona Communication Limited |
| KW0EQ0501357 | unknown | 2 | - | Equipment Holding \| ZEMAM CAPITAL HOLDING Co. (K.S.C.P) |

## Gate

- Do not change, blank, or reassign any ISIN, country, or name until official listing-keyed identifier evidence (national numbering agency / issuer / exchange security master) confirms which listing holds the ISIN.
- Recommended next source: Official national numbering agency (ISIN registry) or issuer/exchange security master keyed to the exact listing_key.
- Direct identifier apply allowed rows: `0`.
