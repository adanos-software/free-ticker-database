# ISIN identity validation (OpenFIGI)

Generated: 2026-12-28T18:27:26Z

**isin_issues_detected: True**

ISINs validated: 65554 | match=63899 mismatch=132 no_data=1523

Detection only. `mismatch` = OpenFIGI resolves the ISIN to a security whose ticker AND name differ from ours (likely wrong/stale ISIN) — verify before correcting via the override pipeline. `no_data` = OpenFIGI has no record (coverage gap, not an error).

## Residual triage

- Mismatch residuals: `132` (review_required_openfigi_resolves_different_security)
- OpenFIGI no-data residuals: `1523` (provider coverage gap)
- Remaining unclassified residuals: `0`

### Mismatch residuals by exchange

| Exchange | Rows |
|---|---:|
| NSE_IN | 42 |
| OTC | 27 |
| BSE_IN | 18 |
| Bursa | 6 |
| LSE | 4 |
| NASDAQ | 4 |
| SGX | 4 |
| CSE_LK | 3 |
| Euronext | 3 |
| B3 | 2 |
| FSX | 2 |
| NSE_KE | 2 |
| TADAWUL | 2 |
| TSXV | 2 |
| WSE | 2 |
| AMS | 1 |
| BIST | 1 |
| BMV | 1 |
| CSE_MA | 1 |
| JSE | 1 |
| NYSE | 1 |
| NYSE ARCA | 1 |
| SET | 1 |
| SIX | 1 |

### OpenFIGI no-data residuals by exchange

| Exchange | Rows |
|---|---:|
| OTC | 578 |
| B3 | 233 |
| TPEX | 177 |
| TSX | 75 |
| NASDAQ | 70 |
| NYSE ARCA | 64 |
| ASX | 36 |
| TSXV | 35 |
| BATS | 34 |
| EGX | 28 |
| BSE_IN | 26 |
| FSX | 24 |
| JSE | 12 |
| CSE_LK | 11 |
| NYSE | 11 |
| NGX | 9 |
| HKEX | 8 |
| LSE | 8 |
| SET | 8 |
| SZSE | 6 |
| NSE_KE | 4 |
| SGX | 4 |
| SSE | 4 |
| SSE_CL | 4 |
| ATHEX | 3 |
| BCBA | 3 |
| CSE_MA | 3 |
| KRX | 3 |
| OSL | 3 |
| PSX | 3 |

## Mismatch review queue

| ISIN | Our ticker | Our name | OpenFIGI ticker(s) | OpenFIGI name | Triage |
|---|---|---|---|---|---|
| AU000000PTM6 | PTMGF | L1 Group Limited | PTMAUD | PLATINUM ASSET MANAGEMENT | review_required_openfigi_resolves_different_security |
| BRPMSPCPA000 | PMSP11B | PREFEITURA MUNICIPAL DE SAO PA | PMSP11BL | CEPAC - AGUA ESPRAIADA | review_required_openfigi_resolves_different_security |
| BRPMSPCPA018 | PMSP12B | PREFEITURA MUNICIPAL DE SAO PA | PMSP12BL | CEPAC - FARIA LIMA | review_required_openfigi_resolves_different_security |
| CA04364G1063 | AOTVF | Cambria Gold Mines Inc. | AOT1EUR | ASCOT RESOURCES LTD | review_required_openfigi_resolves_different_security |
| CA30151G1081 | EXXBF | eXeBlock Technology Corporatio | BIDS,BIDS1EUR | AITENDERS TECHNOLOGIES INC | review_required_openfigi_resolves_different_security |
| CA30219M1059 | NFLDF | Epic Gold Corp. | NFLDGBP,NFLDUSD | EXPLOITS DISCOVERY CORP | review_required_openfigi_resolves_different_security |
| CA45168X1006 | ID | Secure Blockchain Development  | IDCAD,IDEUR,IDGBX | IDENTILLECT TECHNOLOGIES COR | review_required_openfigi_resolves_different_security |
| CA5545151063 | DVX.P | Drummond Ventures Corp. | MACK,MKGSF | MACKAY GOLD & SILVER CORP | review_required_openfigi_resolves_different_security |
| CA69002L1067 | OZBKF | Valkea Resources Corp. | OZCAD | OUTBACK GOLDFIELDS CORP | review_required_openfigi_resolves_different_security |
| CA78460T1057 | SNCAF | AtkinsRéalis Group Inc | SNCCAD,SNCEUR,SNCGBP | SNC-LAVALIN GROUP INC | review_required_openfigi_resolves_different_security |
| CA84841L4073 | DRK | DarkHorse Technologies Inc. -  | ANY1EUR,ANY1GBP,ANY1USD | SPHERE 3D CORP | review_required_openfigi_resolves_different_security |
| CA8765111064 | UDM | Trekor Metals Ltd | TKOCAD,TKOEUR,TKOGBP | TASEKO MINES LTD | review_required_openfigi_resolves_different_security |
| CH0304280636 | HSRN | HelveticStar Holding Ag | HELHCHF,HELHEUR,HSR | HELVETIC STAR AG | review_required_openfigi_resolves_different_security |
| FI0009013429 | CYJBY | Hiab Oyj | CGCBVGBP,CGCBVGBX,CGCBVUSD | CARGOTEC OYJ-B SHARE | review_required_openfigi_resolves_different_security |
| FR0010383877 | ALTTI | Travel Technology Interactive  | ALTTIEUR | TTI | review_required_openfigi_resolves_different_security |
| FR0010781377 | MLAAE | Compagnie Aérienne Inter Régio | MLAAEEUR | CAIRE | review_required_openfigi_resolves_different_security |
| FR00140050Q2 | ALMND | Montagne et Neige Développemen | ALMNDP,MND1EUR | MND | review_required_openfigi_resolves_different_security |
| GB0003775664 | 67GX | ZIGUP PLC 5% CUM PRF 50P | NTGLN 5 PERP | REDDE NORTHGATE PLC | review_required_openfigi_resolves_different_security |
| GB0007655250 | 46IE | S & U PLC 6% CUM PRF #1 | SUSLN 6 PERP | S & U STORES PLC | review_required_openfigi_resolves_different_security |
| GB0007655474 | 47IE | S&U plc | SUSLN 3.9375 PERP | S & U STORES PLC | review_required_openfigi_resolves_different_security |
| GB00BJ9MHH56 | CYK | Cykel AI PLC | MUSTGBX | MUSTANG ENERGY PLC | review_required_openfigi_resolves_different_security |
| INE030P01017 | ALSL | Alacrity Securities Ltd | ALSE | RNIT AI SOLUTIONS LTD | review_required_openfigi_resolves_different_security |
| INE058F01019 | ALUFLUOR | Alufluoride Ltd | ALFD | ALUFLOURIDE LTD | review_required_openfigi_resolves_different_security |
| INE110Q01023 | STCORP | S & T Corporation Ltd | STCL | S&T CORP LTD | review_required_openfigi_resolves_different_security |
| INE119R01014 | BALGOPAL | Dreamax Enterprises Ltd | BCOL | BALGOPAL COMMERCIAL LTD | review_required_openfigi_resolves_different_security |
| INE130N01010 | UNIJOLL | Unijolly Investments Company L | UJI | UNI JOLLY INVESTMENT CO LTD | review_required_openfigi_resolves_different_security |
| INE188A01015 | FACT | Fertilizers and Chemicals Trav | FCT | FERTILISERS & CHEM TRAVANCR | review_required_openfigi_resolves_different_security |
| INE312B01027 | SJCORP | S J Corporation Ltd | SJCL | SJ CORP LTD | review_required_openfigi_resolves_different_security |
| INE360C01024 | DPSCLTD | India Power Corporation Limite | DPSC | DPSC LTD | review_required_openfigi_resolves_different_security |
| INE524N01014 | JUPITERIN | Arix Energix Limited | JUIL | JUPITER INFOMEDIA LTD | review_required_openfigi_resolves_different_security |
| INE594R01018 | KUBERJI | Golden Ikon Mobility Limited | KUL | KUBER UDYOG LTD | review_required_openfigi_resolves_different_security |
| INE626H01019 | ZBINTXPP | Binayak Tex Processors Ltd | BYT | BINAYAKA TEXTILE PROC LTD | review_required_openfigi_resolves_different_security |
| INE644K01016 | BMBMUMG | BMB Music & Magnetics Ltd | BOKA | BOKADIA FILMS LTD | review_required_openfigi_resolves_different_security |
| INE695C01015 | SOURCEIND | Arka Defence & Locomotives Ltd | SOUL | SOURCE INDUSTRIES INDIA LTD | review_required_openfigi_resolves_different_security |
| INE902G01016 | KGPETRO | KG Petrochem Ltd | KGP | KG PETROLEUM CHEM LTD | review_required_openfigi_resolves_different_security |
| INF0R8F01257 | NXT100CASE | ZERODHAAMC - NXT100CASE | ZERDNDG | ZERODHA NIFTY NXT 100 ETF DG | review_required_openfigi_resolves_different_security |
| INF0R8F01265 | BANKCASE | ZERODHAAMC - BANKCASE | ZBTBEDG | ZERODHA BSE TOP 10 BANKS ETF | review_required_openfigi_resolves_different_security |
| INF109K1A153 | EVIETF | ICICI Prudential Nifty EV & Ne | ICPNERG | ICIC PRU NI EV NE AG ETF-RG | review_required_openfigi_resolves_different_security |
| INF109K1A344 | TOP15IETF | ICICI Prudential Nifty Top 15  | ICPNTRG | ICIC PRU NI TP 15 EQ ETF-RG | review_required_openfigi_resolves_different_security |
| INF109K1A716 | PHARMAIETF | ICICIPRAMC - PHARMAIETF | ICPNPRG | ICICI PRUD NIFTY PHAR ETF RG | review_required_openfigi_resolves_different_security |
| INF109K1A724 | POWERIETF | ICICIPRAMC - POWERIETF | ICPBSRG | ICICI PRUDNTL BSE PWR ETF RG | review_required_openfigi_resolves_different_security |
| INF109KC17C7 | MOM30IETF | ICICI Prudential Nifty 200 Mom | MOM30IET | IPRU NIFTY200 MOMENTUM30 ETF | review_required_openfigi_resolves_different_security |
| INF174KA1A94 | PVTBANK | KOTAKMAMC - PVTBANK | KTNPBRG | KOTAK NIFTY PVT BANK ETF RG | review_required_openfigi_resolves_different_security |
| INF179KC1LA2 | HFTSEINDIA | HDFCAMC - HFTSEINDIA | HDFCFTSE | HDFC FTSE INDIA ETY ETF RG | review_required_openfigi_resolves_different_security |
| INF200KA1JT1 | SBI10YGILT | SBIAMC-SBI10YGILT | SBI10YGI | SBI NF 10 YR BM G-SEC ETF-RG | review_required_openfigi_resolves_different_security |
| INF200KB1282 | SBIEQLWT50 | SBIAMC-SBIEQLWT50 | SBIEQLWT | SBI NIFTY50 EQUAL WEIGHT ETF | review_required_openfigi_resolves_different_security |
| INF200KB1AK8 | SBIMID150 | SBIAMC-SBIMID150 | SBIMID | SBI NIFTY MIDCAP 150 ETF-RG | review_required_openfigi_resolves_different_security |
| INF200KB1CJ6 | SBIDEFETF | SBIAMC - SBIDEFETF | SBIBSRG | SBI BSE INDIA DEFENCE ETF RG | review_required_openfigi_resolves_different_security |
| INF200KB1CQ1 | SBIMSCIETF | SBIAMC - SBIMSCIETF | SBIMSCIE | SBI MSCI INDIA ETF RG | review_required_openfigi_resolves_different_security |
| INF204KC1HS1 | FARBEES | NIPPONAMC - FARBEES | NICRFRG | NPN IN CRSL IBX FAR ETF RG | review_required_openfigi_resolves_different_security |
| INF204KC1IB5 | DEFENCBEES | NIPPONAMC - DEFENCBEES | DEFENCBE | NIPPON INDIA NFTY DEF ETF RG | review_required_openfigi_resolves_different_security |
| INF205KA1CB9 | IVZBANKNF | RELIGARAMC - IVZBANKNF | INIFBRG | INV IND NIF BK ETF RG | review_required_openfigi_resolves_different_security |
| INF205KA1CP9 | IVZSILVER | RELIGARAMC - IVZSILVER | ISETFRG | INVESCO INDIA SILVER ETFRG | review_required_openfigi_resolves_different_security |
| INF209KC1134 | ABGSEC | Aditya Birla Sun Life CRISIL B | ACBRGLT | AB CRSL BRD GLT ETF | review_required_openfigi_resolves_different_security |
| INF209KC1746 | BIRLATOTAL | BIRLASLAMC - BIRLATOTAL | ABSLTRG | ADITYA BIRLA SUN BSE ETF RG | review_required_openfigi_resolves_different_security |
| INF209KC1AB7 | BIRLALIQID | BIRLASLAMC - BIRLALIQID | BIRLALIQ | ADTYA BRL SL CRISL LO ETF RG | review_required_openfigi_resolves_different_security |
| INF247L01EV3 | MOCAPITAL | Motilal Oswal Nifty Capital Ma | MONCARG | MOTI OSW NIF CAP MAR ETF-RG | review_required_openfigi_resolves_different_security |
| INF247L01FC0 | MON50EQUAL | Motilal Oswal Nifty 50 Equal W | MONEWRG | MOT OSW NI 50 EQ WE ETF-RG | review_required_openfigi_resolves_different_security |
| INF247L01FK3 | MOMGF | Motilal Oswal Nifty India Manu | MONIMRG | MOT OSW NIF IND MAN ETF-RG | review_required_openfigi_resolves_different_security |
| INF247L01FP2 | MOTOUR | Motilal Oswal Nifty India Tour | MOSNTRG | MOTI OSW NIF IND TOU ETF-RG | review_required_openfigi_resolves_different_security |
| INF247L01FQ0 | MOMIDMTM | Motilal Oswal Nifty Midcap150  | MOMM5RG | MOTIL OS N MCP150 M50 ETF-RG | review_required_openfigi_resolves_different_security |
| INF247L01FR8 | MOALPHA50 | Motilal Oswal Nifty Alpha 50 E | MONA5RG | MOTI OSW NIF AI 50 ETF- RG | review_required_openfigi_resolves_different_security |
| INF247L01GJ3 | MOSERVICE | Motilal Oswal Nifty Services S | MONSSRG | MTIL OSWL NFTY SRVC SCTR ETF | review_required_openfigi_resolves_different_security |
| INF247L01HG7 | MOMETAL | MOTILALAMC - MOMETAL | MONMERG | MOTILAL OSWL NIF METL ETF RG | review_required_openfigi_resolves_different_security |
| INF247L01HH5 | MOOILGAS | MOTILALAMC - MOOILGAS | MONOGRG | MOTILAL OSWL NFY O&G ETF RG | review_required_openfigi_resolves_different_security |
| INF247L01HY0 | MO10YGSEC | MOTILALAMC - MO10YGSEC | MO10YGSE | MOTIOS NIF10 BEN SEC ETF RG | review_required_openfigi_resolves_different_security |
| INF247L01IA8 | MOPSUBANK | MOTILALAMC - MOPSUBANK | MOPSUBAN | MOTI OSW NIF PSU BAN ETF RG | review_required_openfigi_resolves_different_security |
| INF247L01IB6 | MOPVTBANK | MOTILALAMC - MOPVTBANK | MOPVTBAN | MOTILL OSW NFT PVT BK ETF-RG | review_required_openfigi_resolves_different_security |
| INF666M01OT5 | PVTBKGROWW | GROWWAMC - PVTBKGROWW | GNIPBRG | GROWW NIFTY PRIV BANK ETF-RG | review_required_openfigi_resolves_different_security |
| INF666M01PG9 | SMALLGROWW | GROWWAMC - SMALLGROWW | GNSMQRG | GRW NFT SC 250 MQ 100 ETF RG | review_required_openfigi_resolves_different_security |
| INF666M01PH7 | CEMNTGROWW | GROWWAMC - CEMNTGROWW | GRNCERG | GROWW NIFTY CEMENTS ETF-RG | review_required_openfigi_resolves_different_security |
| INF740KA1ZI7 | GSEC10ADD | DSPAMC - GSEC10ADD | DGSEC10 | DSP NIFTY 10 YR BM G-SEC | review_required_openfigi_resolves_different_security |
| INF740KA1ZR8 | INSURADD | DSPAMC - INSURADD | DINSURE | DSP BSE INSURANCE ETF RG | review_required_openfigi_resolves_different_security |
| INF754K01TF1 | EMULTIMQ | Edelweiss Nifty500 Multicap Mo | EDENM50 | EDEL NF500 MLT MOM QLT50 ETF | review_required_openfigi_resolves_different_security |
| INF754K01XG1 | EMETAL | EDELAMC - EMETAL | EDNMERG | EDELWEISS NIFTY METAL ETF RG | review_required_openfigi_resolves_different_security |
| INF754K01XZ1 | EENERGY | EDELAMC - EENERGY | ELNEERG | EDELWEISS NIFTY ENERGY ETF | review_required_openfigi_resolves_different_security |
| INF767K01SM1 | LICMFGOLD | LICMF LICGoldETF | LICMFGLD | LIC MF GOLD ETF | review_required_openfigi_resolves_different_security |
| INF769K01LJ8 | MIDSMALL | Mirae Asset Nifty Midsmallcap4 | MS400MQ | MA MS400 MOM QUAL | review_required_openfigi_resolves_different_security |
| INF769K01RJ5 | HYBRIDETF | MIRAEAMC - HYBRIDETF | MANMPRG | MIRAE AST N200 PLS 8-13 G 50 | review_required_openfigi_resolves_different_security |
| INF769K01SJ3 | CAPITALMKT | MIRAEAMC - CAPITALMKT | CAPITALM | MIR ASS MSC IND CAP MARK ETF | review_required_openfigi_resolves_different_security |
| INF789F1AG68 | LIQUIDBETA | UTIAMC - LIQUIDBETA | UTINLRG | UTI NIFTY 1D RATE LQD ETF-RG | review_required_openfigi_resolves_different_security |
| KE0000000240 | HFCK | HFCB Group Plc | HFCL | HF GROUP PLC | review_required_openfigi_resolves_different_security |
| KE0000000547 | KEGN | KenGen Ltd Ord. 2.50 | KEGC | KENYA ELECTRICITY GENERATING | review_required_openfigi_resolves_different_security |
| LK0036N00000 | CPRT.N0000 | KERNER HAUS GLOBAL SOLUTIONS P | CPRT | CEYLON PRINTERS PLC | review_required_openfigi_resolves_different_security |
| LK0113N00007 | LOLC.N0000 | L O L C HOLDINGS PLC | LOLC | LOLC HOLDINGS LTD | review_required_openfigi_resolves_different_security |
| LK0451N00001 | BPPL.N0000 | B P P L HOLDINGS PLC | BPPL | BPPL HOLDINGS LTD | review_required_openfigi_resolves_different_security |
| MA0000012247 | COSUMAR | Cosumar SA | CSR | COMPAGNIE SUCRERIE MAR RAFFI | review_required_openfigi_resolves_different_security |
| MXCFFI1H0008 | FIBRAHD15 | Fideicomiso Irrevocable No. F/ | FIBRHD15 | FIBRA HD SERVICIOS SC | review_required_openfigi_resolves_different_security |
| MYL2828OO001 | 2828 | CI Holdings Bhd | CIH | C.I. HOLDINGS BERHAD | review_required_openfigi_resolves_different_security |
| MYL4251OO004 | 4251 | I-Berhad | IBHD | I-BHD | review_required_openfigi_resolves_different_security |
| MYL5235SS008 | 5235SS | KLCC Property Holdings Bhd | KLCCSS | KLCCP STAPLED GROUP | review_required_openfigi_resolves_different_security |
| MYQ0245OO009 | 0245 | MN Holdings Berhad | MNHLDG | MN HOLDINGS BHD | review_required_openfigi_resolves_different_security |
| MYQ0296OO002 | 0296 | HE Group Berhad | HEGROUP | HE GROUP SDN BHD | review_required_openfigi_resolves_different_security |
| MYQ0327OO005 | 0327 | OB Holdings Berhad | OBHB | OB HOLDINGS BHD | review_required_openfigi_resolves_different_security |
| NL0015000H56 | BNJW | BANIJAY GROUP WARR | FLEW | FL ENTERTAINMENT N.V.-CW24 | review_required_openfigi_resolves_different_security |
| PLDRD2400010 | DRF | Dr.Finance SA | D24,D241PLN,D24PLN | DORADCY24 SA | review_required_openfigi_resolves_different_security |
| PLPZUGD00010 | ETFPZUGOLD | ETFPZUGOLD | ETFP2PLN,ETFPZUG | PZU ETF GOLD PORTFELOWY FIZ | review_required_openfigi_resolves_different_security |
| SA000A0B89Q3 | 2250 | SIIG | SIIG,SIIGSAR | SAUDI IND INVESTMENT GROUP | review_required_openfigi_resolves_different_security |
| SA76IG4JGIH1 | 7205 | DBS | ADDAR | DAR ALBALAD FOR BUSINESS SOL | review_required_openfigi_resolves_different_security |
| SG1B51001017 | C07 | JMSEA | CYC,JCNC,JCNCEUR | JARDINE MATHESON SOUTHEAST A | review_required_openfigi_resolves_different_security |
| SG1B56010922 | F13 | Fu Yu Corporation Ltd | FUYU,FUYVF | FU YU CORP LTD | review_required_openfigi_resolves_different_security |
| SG2B91959363 | 5RC | ES Group (Holdings) Limited | ESG | ES GROUP HOLDINGS LTD | review_required_openfigi_resolves_different_security |
| SGXE45420721 | 1Y1 | 9R Limited | 9R | 9R LTD | review_required_openfigi_resolves_different_security |
| TH0052B10Z09 | DV8 | DV8 Public Company Limited | ASTR,DVPCF | ASTRA ENTERPRISE PCL | review_required_openfigi_resolves_different_security |
| TREMEPT00012 | MEPET | MEPET METRO PETROL VE TESİSLER | MEPETTRY,MOLA,MOLAY | BREAK MOLA TURIZM YATIRIMLAR | review_required_openfigi_resolves_different_security |
| US06690B1153 | PNST | Pinstripes Holdings Inc | PNSWQ | BANYAN ACQUISITION CO -CW23 | review_required_openfigi_resolves_different_security |
| US20731J1025 | PRHI | Presurance Holdings, Inc. | CNFREUR,CNFRUSD | CONIFER HOLDINGS INC | review_required_openfigi_resolves_different_security |
| US2075972040 | CNLTL | The Connecticut Light and Powe | ES 1.9 PERP 1947 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075973030 | CNLTN | The Connecticut Light and Powe | ES 2 PERP 1947 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075974020 | CNPWP | The Connecticut Light and Powe | ES 2.04 PERP 1949 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075975019 | CNLPM | The Connecticut Light and Powe | ES 2.06 PERP 54E | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075976009 | CNLTP | The Connecticut Light and Powe | ES 2.2 PERP 1949 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075977098 | CNLPL | The Connecticut Light and Powe | ES 3.24 PERP 68G | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075977742 | CNTHP | The Connecticut Light and Powe | ES 6.56 PERP 1968 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075977908 | CNTHN | The Connecticut Light and Powe | ES 4.96 PERP 1958 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2075978245 | CNLHO | The Connecticut Light and Powe | ES 4.5 PERP 1956 | CONN LT & PWR | review_required_openfigi_resolves_different_security |
| US2668881061 | DUERF | Dürr Aktiengesellschaft | DUEB,DURYY,DURYYEUR | DUERR AG -UNSP ADR | review_required_openfigi_resolves_different_security |
| US3134006408 | FMCKI | Federal Hme 6.55 Pf | FMCC 6.55 PERP Y | FREDDIE MAC | review_required_openfigi_resolves_different_security |
| US3134006739 | FMCKM | Federal Home Ln Mtg | FMCC 5.57 PERP V | FREDDIE MAC | review_required_openfigi_resolves_different_security |
| US3134008222 | FREJP | Federal Home 5.30% | FMCC 5.3 PERP | FREDDIE MAC | review_required_openfigi_resolves_different_security |
| US3135866040 | FNMFM | Federal National Mortgage Asso | FNMA 5.1 PERP +E | FANNIE MAE | review_required_openfigi_resolves_different_security |
| US3135868103 | FNMFO | Federal National Mortgage Asso | FNMA 5.375 PERP | FANNIE MAE | review_required_openfigi_resolves_different_security |
| US44987J1034 | IOOFF | Insignia Financial Ltd | IOOFY | IOOF HOLDINGS LTD-SPON ADR | review_required_openfigi_resolves_different_security |
| US48135NTM82 | VYLD | Inverse VIX Short-Term Futures | JPM 5 08/28/28 MTn | JPMORGAN CHASE FINANCIAL | review_required_openfigi_resolves_different_security |
| US48837P1021 | KMGH | Kemiao Garment Holding Group | WGSK | WORLD GU SHAN KANG HOLDING G | review_required_openfigi_resolves_different_security |
| US6261881063 | MURGF | Münchener Rückversicherungs-Ge | MURGY,MURGYEUR,MURGYUSD | MUENCHENER RUECK-UNSPON ADR | review_required_openfigi_resolves_different_security |
| US6494451031 | QC1 | New York Community Bancorp Inc | FLG1,FLG1EUR | FLAGSTAR BANK NA | review_required_openfigi_resolves_different_security |
| US67073S3076 | CIMG | CIMG Inc | NUZEEUR,NUZEGBP | NUZEE INC | review_required_openfigi_resolves_different_security |
| US74933X6094 | VTAK | Catheter Precision Inc. | VJETGBP | FLYTE AVIATION INC | review_required_openfigi_resolves_different_security |
| US83548F2002 | SONM | DNA X, Inc. | SONMEUR,SONMGBP,SONMUSD | SONIM TECHNOLOGIES INC | review_required_openfigi_resolves_different_security |
| US91822T2006 | VGLS | SB Technology Holdings Inc. | BIOM | BIOMOLECULAR LIFE HOLDINGS I | review_required_openfigi_resolves_different_security |
| ZAE000261392 | UMMIEA | Absa re Momentum International | UBS 0 08/22/28 @ | UBS AG LONDON | review_required_openfigi_resolves_different_security |
