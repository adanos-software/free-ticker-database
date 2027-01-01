from __future__ import annotations

import csv
import json
import re
import unicodedata
import sqlite3
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    from scripts.alias_policy import (
        is_common_single_word_alias,
        is_generic_wrapper_alias,
        normalize_alias_text,
        should_drop_from_ticker_alias_column,
    )
    from scripts.enrich_global_identifiers import extended_identifiers_match_listing_isin
    from scripts.listing_keys import row_listing_key
    from scripts.lib.dataio import should_apply_metadata_field_override
    from scripts.lib.non_equity_guard import is_blocked_non_common_stock
except ModuleNotFoundError:  # pragma: no cover - script execution path
    from alias_policy import (
        is_common_single_word_alias,
        is_generic_wrapper_alias,
        normalize_alias_text,
        should_drop_from_ticker_alias_column,
    )
    from enrich_global_identifiers import extended_identifiers_match_listing_isin
    from listing_keys import row_listing_key
    from lib.dataio import should_apply_metadata_field_override
    from lib.non_equity_guard import is_blocked_non_common_stock


ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"

TICKERS_CSV = DATA_DIR / "tickers.csv"
LISTINGS_CSV = DATA_DIR / "listings.csv"
CORE_LISTINGS_CSV = DATA_DIR / "core_listings.csv"
ALIASES_CSV = DATA_DIR / "aliases.csv"
CORE_ALIASES_CSV = DATA_DIR / "core_aliases.csv"
IDENTIFIERS_CSV = DATA_DIR / "identifiers.csv"
IDENTIFIERS_EXTENDED_CSV = DATA_DIR / "identifiers_extended.csv"
INSTRUMENT_SCOPES_CSV = DATA_DIR / "instrument_scopes.csv"
TICKERS_JSON = DATA_DIR / "tickers.json"
CORE_LISTINGS_JSON = DATA_DIR / "core_listings.json"
TICKERS_DB = DATA_DIR / "tickers.db"
TICKERS_PARQUET = DATA_DIR / "tickers.parquet"
CORE_LISTINGS_PARQUET = DATA_DIR / "core_listings.parquet"
CROSS_LISTINGS_CSV = DATA_DIR / "cross_listings.csv"
MASTERFILE_SUPPLEMENT_CSV = DATA_DIR / "masterfiles" / "supplemental_listings.csv"
FINANCIALDATA_ISIN_SUPPLEMENT_CSV = DATA_DIR / "masterfiles" / "financialdata_isin_supplemental_listings.csv"
# Coverage-expansion listings: real venue listings whose ticker symbol is already the
# global primary for a different security. They enrich listings.csv / core_listings.csv
# (collision-safe, keyed by listing_key) but must NEVER win a global ticker-symbol
# collision in tickers.csv, so they never displace an existing primary.
COVERAGE_EXPANSION_CSV = DATA_DIR / "coverage_expansion_listings.csv"
MASTERFILE_REFERENCE_CSV = DATA_DIR / "masterfiles" / "reference.csv"
REVIEW_OVERRIDES_DIR = DATA_DIR / "review_overrides"
REVIEW_REMOVE_ALIASES_CSV = REVIEW_OVERRIDES_DIR / "remove_aliases.csv"
REVIEW_METADATA_UPDATES_CSV = REVIEW_OVERRIDES_DIR / "metadata_updates.csv"
REVIEW_DROP_ENTRIES_CSV = REVIEW_OVERRIDES_DIR / "drop_entries.csv"
REVIEW_LISTING_TRANSITIONS_CSV = REVIEW_OVERRIDES_DIR / "listing_transitions.csv"
PRIMARY_LISTING_OVERRIDES_CSV = REVIEW_OVERRIDES_DIR / "primary_listing_overrides.csv"
# (ticker, exchange) pairs that are exchange-listed preferreds/notes or common-stock
# names that the non-common-stock name filters would otherwise drop as false positives
# (e.g. "Preferred Bank"). Reviewed and admitted per the preferred/notes scope policy.
PREFERRED_ALLOWLIST_CSV = REVIEW_OVERRIDES_DIR / "preferred_allowlist.csv"
MANUAL_ISIN_CORRECTIONS = {
    "AAPL": "US0378331005",
    # Keep NASDAQ BMR ungrouped; same-ticker ASX/TSXV listings have caused recurring identifier collisions.
    "BMR": "",
    "MSFT": "US5949181045",
    "TSLA": "US88160R1014",
}
PRIMARY_LISTING_MISSING_ISIN_SCOPE_REASON = "primary_listing_missing_isin"

BAD_COMMON_ALIASES = {
    "american",
    "agent",
    "angle",
    "azure",
    "circus",
    "coke",
    "colorado",
    "delta",
    "east",
    "elon",
    "energy",
    "flow",
    "focus",
    "frequency",
    "general",
    "geo",
    "global",
    "grains",
    "green",
    "growth",
    "guru",
    "loads",
    "lottery",
    "media",
    "musk",
    "national",
    "north",
    "opportunities",
    "pandora",
    "popular",
    "property",
    "reserved",
    "samsung",
    "science",
    "south",
    "target",
    "united",
    "west",
    "world",
}
BAD_CONTAMINATED_ALIASES = {
    "ama marine public",
    "arima real estate socimi",
    "asia green energy public",
    "botala energy",
    "brave",
    "btc health",
    "city steel public",
    "clover pakistan",
    "corton enhanced income",
    "cue energy resources",
    "delta djakarta",
    "delta electronics thailand public",
    "earth tech environment public",
    "eastern commercial leasing public",
    "equity metals",
    "euv",
    "evoke pharma",
    "evolve all-in-one ultrayield",
    "first abacus financial",
    "fox marble",
    "gamma resources",
    "geo exploration",
    "gpu",
    "helix resources",
    "jensen",
    "lithography",
    "principal shareholders yield",
    "quest patent research",
    "rani zim shopping centers",
    "rivernorth managed duration municipal income ii",
    "saigon general service",
    "savvylong 2x shopify",
    "srisawad capital 1969",
    "titan environmental solutions",
    "tridomain performance materials pt",
    "harvest canadian t-bill",
    "bank mega",
    "mega lifesciences public",
    "meeka metals",
    "mexican gold",
    "misr financial investments",
    "nestle nigeria",
    "pan asia footwear public",
    "premier african minerals",
    "premier air charter",
    "principal spectrum tactical allocation",
    "ps business parks preferred i",
    "puma energy zambia",
    "ninepoint bitcoin",
    "tmt motor jsc",
    "tmt steel public",
    "trematon capital investments",
    "tradr 2x short tsla",
    "betashares global uranium",
    "virtus stone harbor emerging markets income",
    "canadian universe bond",
    "vaneck global defence",
    "ubm development",
    "united bus service",
    "urbas grupo financiero",
}
BAD_WRAPPER_TOKENS = ("cdr", "drc", "cedear")
BAD_OBVIOUS_AMBIGUOUS_ALIASES = {
    "apes",
    "aws",
    "bezos",
    "bitcoin mining",
    "cash app",
    "chrysler",
    "cybertruck",
    "euv",
    "iphone",
    "jack dorsey",
    "jack ma",
    "jeep",
    "lithography",
    "model 3",
    "model y",
    "norton",
    "ram trucks",
    "satya",
    "tim cook",
    "xfinity",
    "windows",
    "avast",
}
GENERIC_FUND_WRAPPER_NAMES = {
    "ab active etfs",
    "ab active etfs, inc.",
    "advisor managed portfolios",
    "aim etf products trust",
    "allspring exchange-traded funds trust",
    "american century etf trust",
    "bank of montreal",
    "bitwise funds trust",
    "blackrock etf trust",
    "bondbloxx etf trust",
    "calamos etf trust",
    "capital group fixed income etf trust",
    "columbia etf trust i",
    "dimensional etf trust",
    "direxion shares etf trust",
    "ea series trust",
    "elevation series trust",
    "etf series solutions",
    "exchange listed funds trust",
    "exchange traded concepts trust",
    "federated hermes etf trust",
    "fidelity covington trust",
    "first trust exchange-traded fund",
    "first trust exchange-traded fund iv",
    "first trust exchange-traded fund viii",
    "franklin templeton etf trust",
    "global x funds",
    "goldman sachs etf trust",
    "harbor etf trust",
    "innovator etfs trust",
    "ishares trust",
    "j.p. morgan exchange-traded fund trust",
    "john hancock exchange-traded fund trust",
    "kraneshares trust",
    "listed funds trust",
    "matthews international funds",
    "morgan stanley etf trust",
    "neuberger berman etf trust",
    "northern funds",
    "precidian etfs trust",
    "proshares trust",
    "putnam etf trust",
    "select sector spdr trust",
    "simplify exchange traded funds",
    "spinnaker etf series",
    "t. rowe price exchange-traded funds",
    "t. rowe price exchange-traded funds, inc.",
    "tcw etf trust",
    "the 2023 etf series trust",
    "the 2023 etf series trust ii",
    "the advisors inner circle fund ii",
    "the advisors inner circle fund iii",
    "advisors inner circle fund ii",
    "advisors inner circle fund iii",
    "the advisorsâ inner circle fund ii",
    "tidal etf trust",
    "tidal trust ii",
    "tidal trust iii",
    "trust for professional managers",
    "us exchange listed funds trust",
    "virtus etf trust ii",
}
GENERIC_ETF_PLACEHOLDER_NAMES_EXACT = {
    "absolute shares trust",
    "grayscale funds trust",
    "investment managers series trust ii",
    "professionally managed portfolios",
    "series portfolios trust",
    "strategy shares",
    "the rbb fund trust",
    "tidal trust i",
}
BAD_GENERIC_FUND_ALIASES = GENERIC_FUND_WRAPPER_NAMES
US_EXCHANGES = {"NASDAQ", "NYSE", "NYSE ARCA", "NYSE MKT", "BATS"}
GENERIC_US_EXCHANGES = {"US"}
OTC_EXCHANGES = {"OTC", "OTCCE", "OTCMKTS"}
EXCHANGE_ALIASES = {"OTCCE": "OTC", "OTCMKTS": "OTC", "NYSEARCA": "NYSE ARCA"}
PRIMARY_VENUE_CORRECTION_EXCHANGES = US_EXCHANGES | GENERIC_US_EXCHANGES | OTC_EXCHANGES
KOREAN_STOCK_EXCHANGES = {"KRX", "KOSDAQ"}
SAME_EXCHANGE_TICKER_CORRECTION_EXCHANGES = {"NGX"}
# T7 mnemonic directory: refresh overlapping FSX keys, but do not treat share-class
# ISINs, ADR suffixes, or UNIT labels as identity/country/exclusion evidence.
FRANKFURT_T7_DIRECTORY_SOURCE_KEY = "deutsche_boerse_frankfurt_all_tradable_equities"
STRICT_NUMERIC_NAMESPACE_EXCHANGES = {"Bursa", "KOSDAQ", "KRX", "TPEX", "TWSE"}
EXCHANGE_TICKER_RE = re.compile(r"^[A-Z0-9-]+\.[A-Z]{1,6}$")
IDENTIFIER_RE = re.compile(r"^[A-Z0-9]{5,12}$")
NUMERIC_TICKER_RE = re.compile(r"^[0-9]{3,6}[A-Z]?$")
LEGAL_ALIAS_SUFFIX_PATTERNS = (
    re.compile(r"\b(?:class|cl)\s+[a-z]\s+common\s+stock\b", re.IGNORECASE),
    re.compile(r"\bclass\s+[a-z0-9-]+\b", re.IGNORECASE),
    re.compile(r"\bcommon\s+stock\b", re.IGNORECASE),
    re.compile(r"\bordinary\s+shares?\b", re.IGNORECASE),
    re.compile(r"\bregistered\s+shares?\b", re.IGNORECASE),
    re.compile(r"\bbearer\s+shares?\b", re.IGNORECASE),
    re.compile(r"\b(?:american\s+)?depositary\s+(?:shares?|receipts?)\b", re.IGNORECASE),
    re.compile(r"\b(?:adr|ads|gdr|144a|reg\s+s|repr|ord(?:\s+shs?)?|shs?|eqty\s+shs?)\b", re.IGNORECASE),
    re.compile(r"\b(?:incorporated|inc|corporation|corp|company|co|limited|ltd|plc|p\.l\.c\.?)\b\.?", re.IGNORECASE),
    re.compile(r"\b(?:s\.a\.b\.?\s+de\s+c\.v\.?|s\.a\.?|s/a|a\.s\.?|sa|se|ag|nv|n\.v\.|asa|ab|bhd|berhad|spa|sp\.a\.?|kgaa|k\.k\.?|kk|l\.p\.?|lp|publ)\b\.?", re.IGNORECASE),
    re.compile(r"\bspolka\s+akcyjna\b", re.IGNORECASE),
    re.compile(r"\b(?:vna|na|o\.n\.?|on)\b\.?", re.IGNORECASE),
)
STOCK_INDUSTRY_TAIL_PATTERNS = (
    re.compile(r"\b(?:electric|eletric)\s+power\b$", re.IGNORECASE),
    re.compile(r"\btechno\b$", re.IGNORECASE),
    re.compile(r"\bpharmaceutical(?:s)?\b$", re.IGNORECASE),
    re.compile(r"\bbiotherapeutics\b$", re.IGNORECASE),
)
ETF_PROVIDER_PREFIX_PATTERNS = (
    re.compile(r"^global\s+x\s+", re.IGNORECASE),
    re.compile(r"^leverage(?:\s+shares)?\s+", re.IGNORECASE),
    re.compile(r"^microsectors\s+", re.IGNORECASE),
    re.compile(r"^ishares\s+", re.IGNORECASE),
    re.compile(r"^first\s+trust\s+", re.IGNORECASE),
    re.compile(r"^proshares\s+", re.IGNORECASE),
    re.compile(r"^spdr\s+", re.IGNORECASE),
    re.compile(r"^lyxor\s+", re.IGNORECASE),
    re.compile(r"^flexshares\s+", re.IGNORECASE),
    re.compile(r"^wisdomtree\s+", re.IGNORECASE),
    re.compile(r"^bmo\s+", re.IGNORECASE),
    re.compile(r"^miraeasset\s+", re.IGNORECASE),
    re.compile(r"^nh-amundi\s+", re.IGNORECASE),
)
ETF_WRAPPER_TOKEN_RE = re.compile(
    r"\b(?:ucits|etf|etn|fund|trust|index|daily|shares?|series|portfolio|corporate\s+class|exchange\s+traded)\b",
    re.IGNORECASE,
)
ETF_SHARE_CLASS_TOKEN_RE = re.compile(
    r"\b(?:acc|dist|dis|hedged|unhedged|cad|usd|eur|gbp|chf|jpy|aud|h)\b",
    re.IGNORECASE,
)
ETF_SHELL_PREFIX_RE = re.compile(
    r"^(?:multi[- ]units\s+luxembourg|j\.?p\.?\s+morgan\s+exchange[- ]traded\s+fund\s+trust|(?:the\s+)?\d{4}\s+etf\s+series\s+trust(?:\s+ii)?|ea\s+series\s+trust|ishares\s+(?:i|ii|iii|iv|v|vi|vii|viii|ix|x)\s+plc)\s*[-:]\s*",
    re.IGNORECASE,
)
ETF_PUBLIC_COMPANY_SHELL_RE = re.compile(r"\bpublic\s*$", re.IGNORECASE)
BRAND_QUALIFIER_TOKENS = {
    "biotherapeutics",
    "biosciences",
    "healthtech",
    "pharma",
    "pharmaceutical",
    "pharmaceuticals",
    "therapeutics",
    "technology",
    "technologies",
}
B3_DEPOSITARY_TICKER_RE = re.compile(r".*(31|32|33|34|35|39)$")
B3_FRACTIONAL_TICKER_RE = re.compile(r".*F$")
B3_UNIT_TICKER_RE = re.compile(r".*11$")
PSX_CORPORATE_ACTION_TICKER_RE = re.compile(
    r"^[A-Z0-9]+-(?:CA|CM|CMA|CAP|CAPR|CMAR|CMAY)(?:N1?|)?$"
)
PSX_GOVERNMENT_SECURITY_TICKER_RE = re.compile(r"^P\d{2}(?:GIS|FRR)\d{4}$")
PSX_RIGHTS_TICKER_RE = re.compile(r"^[A-Z0-9]{3,10}R\d+$")
ASX_CAPITAL_NOTE_TICKER_RE = re.compile(r".*P[A-Z]$")
ASX_LOYALTY_TICKER_RE = re.compile(r".*LV$")
TAIWAN_ETF_TICKER_RE = re.compile(r"^00\d{2,4}[A-Z]?$")
TAIWAN_NON_COMMON_STOCK_TICKER_RE = re.compile(r"^\d{4}B$")
NEO_CDR_XDR_RE = re.compile(r"\b(?:cdr|xdr)\b", re.IGNORECASE)
TMX_OFFICIAL_SERIES_TICKER_RE = re.compile(r"^(?P<root>[A-Z0-9]+)\.(?P<suffix>[A-Z0-9]+)$")
TMX_WARRANT_TICKER_RE = re.compile(r"^[A-Z0-9]{1,8}-WT[A-Z]*$")
PREFERRED_TICKER_SUFFIX_RE = re.compile(r"^[A-Z]{1,8}-P[A-Z]$")
PREFERRED_PF_TICKER_RE = re.compile(r"^[A-Z]{1,8}-PF[A-Z]$")
PREFERRED_PR_TICKER_RE = re.compile(r"^[A-Z]{1,8}-PR-[A-Z]$")
PREFERRED_PREF_TICKER_RE = re.compile(r"^[A-Z]{1,8}-PREF$")
US_SERIES_PREFERRED_TICKER_RE = re.compile(r"^[A-Z]{1,8}-P$")
KRX_SECONDARY_LINE_TICKER_RE = re.compile(r"^\d{5}[579KL]$")
EUROPEAN_CERTIFICATE_PATTERN = re.compile(r"\bparticipated cert\b|\bcert\(", re.IGNORECASE)
ETP_NAME_PATTERNS = (
    re.compile(r"\betf\b", re.IGNORECASE),
    re.compile(r"\betn\b", re.IGNORECASE),
    re.compile(r"\betp\b", re.IGNORECASE),
    re.compile(r"\bexchange traded fund\b", re.IGNORECASE),
    re.compile(r"\bwisdomtree\b", re.IGNORECASE),
    re.compile(r"\bvaneck\b", re.IGNORECASE),
    re.compile(r"^ish\b", re.IGNORECASE),
    re.compile(r"\bishares?\b", re.IGNORECASE),
)
DATED_FUTURE_NAME_RE = re.compile(
    r"\bFuture\s+(?:Jan|Feb|Mar|Apr|May|Jun|June|Jul|Aug|Sep|Oct|Nov|Dec)\s+\d{2}\b",
    re.IGNORECASE,
)
NON_COMMON_PATTERNS = (
    re.compile(r"\brights?\b", re.IGNORECASE),
    re.compile(r"\bunits?\b", re.IGNORECASE),
    re.compile(r"\bwarrants?\b", re.IGNORECASE),
    re.compile(r"\bnotes\b", re.IGNORECASE),
    re.compile(r"\bpref(?:erence)?(?:\s+sh(?:ares?)?)?\b", re.IGNORECASE),
    re.compile(r"\bpfd\b", re.IGNORECASE),
)
PREFERRED_PATTERN = re.compile(r"\bpreferred\b", re.IGNORECASE)
DEPOSITARY_PATTERN = re.compile(
    r"\bdepositary (?:shares?|receipts?)\b",
    re.IGNORECASE,
)
OFFICIAL_DEPOSITARY_PATTERN = re.compile(
    r"(?:\bamerican depositary\b|\bdepositary (?:shares?|receipts?)\b|"
    r"\bnew york registry shares?\b|\s-\sADS(?:\s*,|\s*$))",
    re.IGNORECASE,
)
REVIEWED_DEPOSITARY_PATTERN = re.compile(
    rf"(?:{OFFICIAL_DEPOSITARY_PATTERN.pattern}|\b(?:ADR|ADS|DRS)\b)",
    re.IGNORECASE,
)
REVIEWED_DEPOSITARY_REASON_PATTERN = re.compile(
    r"\b(?:ADR|ADS|depositary)\b",
    re.IGNORECASE,
)
US_CORP_NAME_RE = re.compile(
    r"\b(inc|incorporated|corporation|corp|company|co)\b",
    re.IGNORECASE,
)
COMPANY_STOPWORDS = {
    "a",
    "ab",
    "ag",
    "akcyjna",
    "asa",
    "bank",
    "class",
    "co",
    "company",
    "corp",
    "corporation",
    "group",
    "holding",
    "holdings",
    "inc",
    "incorporated",
    "limited",
    "ltd",
    "n.v",
    "nv",
    "ordinary",
    "p.l.c",
    "p.l.c.",
    "plc",
    "s.a",
    "s.a.",
    "sa",
    "se",
    "shares",
    "spolka",
    "stock",
}
CORPORATE_ALIAS_MARKERS = {
    "bank",
    "biotech",
    "biosciences",
    "capital",
    "corp",
    "corporation",
    "energy",
    "etf",
    "financial",
    "fund",
    "group",
    "holding",
    "holdings",
    "inc",
    "limited",
    "ltd",
    "media",
    "metals",
    "pharmaceuticals",
    "plc",
    "resources",
    "sa",
    "technology",
    "technologies",
    "trust",
    "ventures",
}
TRUSTED_NON_LEXICAL_ALIASES: dict[str, set[str]] = {
    "alba": {"arkadian strategic metals"},
    "alba mineral resources": {"arkadian strategic metals"},
    "athleta": {"gap", "the gap"},
    "bmw": {"bayerische motoren werke", "bay.motoren werke ag st"},
    "citibank": {"citigroup", "citigroup inc."},
    "femsa": {"fomento economico mexicano", "fomento económico mexicano, s.a.b. de c.v."},
    "contraladora axel sab": {"controladora axtel, s.a.b. de c.v."},
    "daetwyl i": {"dätwyler holding ag"},
    "deutsche grundstücksauktionen ag": {"dt.grundst.aukt.ag", "dt grundst aukt ag"},
    "evolva holding sa": {"evonext holdings sa"},
    "itaúsa - investimentos itaú": {"itausa", "itausa s.a."},
    "industria de diseno textil, s.a.": {"inditex"},
    "industria de diseño textil, s.a.": {"inditex"},
    "jereissati participações": {"iguatemi", "iguatemi s.a."},
    "keybank": {"keycorp"},
    "leclanche sa": {"leclanché sa"},
    "maseca": {"gruma", "gruma s.a.b. de c.v.", "gruma sab de cv"},
    "munich re": {"muench.rueckversicherungs gesellschaft.vna o.n.", "muench. rueckvers. vna o.n."},
    "münchener rück": {"muench.rueckversicherungs gesellschaft.vna o.n.", "muench. rueckvers. vna o.n."},
    "nortonlifelock": {"gen digital"},
    "old navy": {"gap", "the gap"},
    "raytheon technologies corp": {"rtx corp", "rtx corporation", "rtx"},
    "randon s.a. implementos e participações": {"randoncorp", "randoncorp s.a."},
    "sartorius stedim biotech s.a.": {"sartor sted b", "sartor stedim biotech", "sartor.sted.b."},
    "sena j property pcl": {"sen x public company limited"},
    "shareholder value": {"sharehold.val.bet.na o.n.", "synthaverse"},
    "shareholder value beteiligungen": {"sharehold.val.bet.na o.n.", "synthaverse"},
    "smd100_saintmed": {"smd rise public company limited"},
    "starrag group holding ag": {"starragtornos group ag"},
    "synthaverse": {"sharehold.val.bet.na o.n.", "synthaverse"},
    "tdg gold": {"tdggf", "tdg gold corp"},
    "t. rowe price group inc": {"t.row.pr.grp", "t rowe price grp", "trowprgrp"},
    "tiger alpha": {"potentially ai"},
    "tiger brokers": {"up fintech", "up fintech holding ltd", "up fintech holding"},
    "tiger royalties and investments": {"potentially ai"},
    "tir": {"potentially ai"},
    "splg": {
        "state street",
        "spdr portfolio s&p 500",
        "spdr portfolio",
        "state street spdr portfolio s&p 500",
    },
    "nextcure": {"avere therapeutics"},
    "nxtc": {"avere therapeutics"},
    "calisa acquisition": {"goodvision ai holding"},
    "alis": {"goodvision ai holding"},
    "banque cantonale du valais": {"walliser kantonalbank"},
    "clup": {"savvylong geared crude oil"},
    "arkb": {"21shares bitcoin"},
}
REVIEWED_HISTORICAL_SYMBOL_ALIASES = {"alba", "alis", "arkb", "clup", "nxtc", "splg", "tir"}
ISIN_PREFIX_COUNTRIES = {
    "AI": "Anguilla",
    "AT": "Austria",
    "AU": "Australia",
    "BE": "Belgium",
    "BG": "Bulgaria",
    "BM": "Bermuda",
    "BR": "Brazil",
    "BS": "Bahamas",
    "CA": "Canada",
    "CH": "Switzerland",
    "CL": "Chile",
    "CN": "China",
    "CO": "Colombia",
    "CY": "Cyprus",
    "CZ": "Czech Republic",
    "DE": "Germany",
    "DK": "Denmark",
    "EG": "Egypt",
    "ES": "Spain",
    "FI": "Finland",
    "FO": "Faroe Islands",
    "FR": "France",
    "GA": "Gabon",
    "GB": "United Kingdom",
    "GG": "Guernsey",
    "GH": "Ghana",
    "GI": "Gibraltar",
    "GR": "Greece",
    "HK": "Hong Kong",
    "HU": "Hungary",
    "ID": "Indonesia",
    "IE": "Ireland",
    "IL": "Israel",
    "IM": "Isle of Man",
    "IN": "India",
    "IT": "Italy",
    "JE": "Jersey",
    "JP": "Japan",
    "KR": "South Korea",
    "KY": "Cayman Islands",
    "LI": "Liechtenstein",
    "LK": "Sri Lanka",
    "LU": "Luxembourg",
    "LT": "Lithuania",
    "MC": "Monaco",
    "MH": "Marshall Islands",
    "MT": "Malta",
    "MU": "Mauritius",
    "MX": "Mexico",
    "MY": "Malaysia",
    "NL": "Netherlands",
    "NG": "Nigeria",
    "NO": "Norway",
    "NZ": "New Zealand",
    "PA": "Panama",
    "PE": "Peru",
    "PG": "Papua New Guinea",
    "PH": "Philippines",
    "PK": "Pakistan",
    "PL": "Poland",
    "PT": "Portugal",
    "PR": "Puerto Rico",
    "QA": "Qatar",
    "RO": "Romania",
    "SE": "Sweden",
    "SG": "Singapore",
    "SI": "Slovenia",
    "TH": "Thailand",
    "TR": "Turkey",
    "TW": "Taiwan",
    "US": "United States",
    "VG": "British Virgin Islands",
    "VN": "Vietnam",
    "ZA": "South Africa",
    "ZW": "Zimbabwe",
}
MOJIBAKE_RE = re.compile(r"(?:Ã[\u0080-\u00BF]|Â[\u0080-\u00BF]|â[\u0080-\u00BF]{1,2}|�|\\x[0-9a-fA-F]{2})")
ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")

# ---------------------------------------------------------------------------
# Sector normalisation
# ---------------------------------------------------------------------------
# Maps variant names to canonical GICS sector names (for stocks) or
# canonical ETF category names.  Anything not listed here and longer than
# 50 characters is treated as garbage and cleared.

SECTOR_STOCK_MAP: dict[str, str] = {
    # GICS synonyms
    "Healthcare": "Health Care",
    "Technology": "Information Technology",
    "Basic Materials": "Materials",
    "Consumer Cyclical": "Consumer Discretionary",
    "Consumer Defensive": "Consumer Staples",
    "Financial Services": "Financials",
    "Banking": "Financials",
    "FINANCIAL SERVICES": "Financials",
    "Communications": "Communication Services",
    "ICT": "Communication Services",
    "Commercial Real Estate": "Real Estate",
    "Residential Real Estate": "Real Estate",
    "REITs": "Real Estate",
    "Property": "Real Estate",
    "CONSTRUCTION/REAL ESTATE": "Real Estate",
    "Agriculture": "Consumer Staples",
    "AGRICULTURE": "Consumer Staples",
    "CONSUMER GOODS": "Consumer Staples",
    "Mining": "Materials",
    "NATURAL RESOURCES": "Materials",
    "OIL AND GAS": "Energy",
    "HEALTHCARE": "Health Care",
    "INDUSTRIAL GOODS": "Industrials",
    "Retail & Wholesale": "Consumer Discretionary",
    "Security Services": "Industrials",
    "Tourism": "Consumer Discretionary",
}

# Canonical GICS sectors (for stocks)
VALID_STOCK_SECTORS: set[str] = {
    "Communication Services",
    "Consumer Discretionary",
    "Consumer Staples",
    "Energy",
    "Financials",
    "Health Care",
    "Industrials",
    "Information Technology",
    "Materials",
    "Real Estate",
    "Utilities",
}

# Canonical ETF categories. More specific provider names are folded into these
# buckets in ETF_CATEGORY_MAP to keep the public schema stable.
VALID_ETF_SECTORS: set[str] = {
    "Fixed Income",
    "Equity",
    "Commodity",
    "Real Estate",
    "Multi-Asset",
    "Currency",
    "Volatility",
    "Leveraged/Inverse",
    "Alternative",
    "Money Market",
    "Thematic",
    "Other",
}

ETF_CATEGORY_MAP: dict[str, str] = {
    "Blend": "Equity",
    "Bonds": "Fixed Income",
    "Cash": "Money Market",
    "Commodities Broad Basket": "Commodity",
    "Corporate Bonds": "Fixed Income",
    "Currencies": "Currency",
    "Derivatives": "Alternative",
    "Developed Markets": "Equity",
    "Emerging Markets": "Equity",
    "Equities": "Equity",
    "Factors": "Equity",
    "Frontier Markets": "Equity",
    "Government Bonds": "Fixed Income",
    "Growth": "Equity",
    "High Yield Bonds": "Fixed Income",
    "Inflation-Protected Securities": "Fixed Income",
    "Investment Grade Bonds": "Fixed Income",
    "Large Cap": "Equity",
    "Mid Cap": "Equity",
    "Micro Cap": "Equity",
    "Money Market Instruments": "Money Market",
    "Municipal Bonds": "Fixed Income",
    "Small Cap": "Equity",
    "Trading": "Other",
    "Treasury Bonds": "Fixed Income",
    "Value": "Equity",
    **{sector: "Equity" for sector in VALID_STOCK_SECTORS - {"Real Estate"}},
}


TICKER_EXPORT_FIELDNAMES = [
    "ticker",
    "name",
    "exchange",
    "asset_type",
    "stock_sector",
    "etf_category",
    "country",
    "country_code",
    "isin",
    "aliases",
]

LISTING_EXPORT_FIELDNAMES = [
    "listing_key",
    "ticker",
    "exchange",
    "name",
    "asset_type",
    "stock_sector",
    "etf_category",
    "country",
    "country_code",
    "isin",
    "aliases",
]

CORE_LISTING_EXPORT_FIELDNAMES = [
    "listing_key",
    "ticker",
    "exchange",
    "name",
    "asset_type",
    "stock_sector",
    "etf_category",
    "country",
    "country_code",
    "isin",
    "aliases",
    "instrument_group_key",
    "scope_reason",
]


def normalize_sector(sector: str, asset_type: str) -> str:
    """Return a canonical sector string, or '' if the value is garbage."""
    if not sector or len(sector) > 50:
        return ""
    mapped = SECTOR_STOCK_MAP.get(sector, sector)
    if asset_type == "ETF":
        mapped = ETF_CATEGORY_MAP.get(mapped, mapped)
        return mapped if mapped in VALID_ETF_SECTORS else ""
    if asset_type == "Stock":
        return mapped if mapped in VALID_STOCK_SECTORS else ""
    return ""


def with_sector_model_fields(row: dict[str, str]) -> dict[str, str]:
    """Derive typed metadata fields from legacy or typed sector inputs."""
    updated = dict(row)
    asset_type = updated.get("asset_type", "")
    legacy_sector = updated.get("sector", "")
    if asset_type == "Stock":
        stock_sector = normalize_sector(updated.get("stock_sector", ""), "Stock") or normalize_sector(legacy_sector, "Stock")
        updated["stock_sector"] = stock_sector
        updated["etf_category"] = ""
        updated["sector"] = stock_sector
        return updated
    if asset_type == "ETF":
        etf_category = normalize_sector(updated.get("etf_category", ""), "ETF") or normalize_sector(legacy_sector, "ETF")
        updated["stock_sector"] = ""
        updated["etf_category"] = etf_category
        updated["sector"] = etf_category
        return updated
    updated["stock_sector"] = ""
    updated["etf_category"] = ""
    updated["sector"] = normalize_sector(legacy_sector, asset_type)
    return updated


ISIN_FORMAT_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")


def is_valid_isin(isin: str) -> bool:
    """Validate ISIN format and Luhn check digit."""
    if not isin or not ISIN_FORMAT_RE.fullmatch(isin):
        return False
    digits = ""
    for char in isin[:-1]:
        if char.isdigit():
            digits += char
        else:
            digits += str(ord(char) - 55)
    total = 0
    for i, digit in enumerate(reversed(digits)):
        n = int(digit)
        if i % 2 == 0:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return (10 - (total % 10)) % 10 == int(isin[-1])

# Countries present in the dataset that are not covered by the ISIN prefix
# table and therefore need an explicit ISO 3166-1 alpha-2 mapping.
COUNTRY_TO_ISO_EXTRA: dict[str, str] = {
    "Argentina": "AR",
    "Bahrain": "BH",
    "Botswana": "BW",
    "Croatia": "HR",
    "Ghana": "GH",
    "Iceland": "IS",
    "Kazakhstan": "KZ",
    "Kenya": "KE",
    "Kuwait": "KW",
    "Malawi": "MW",
    "Mauritius": "MU",
    "Morocco": "MA",
    "Nigeria": "NG",
    "Oman": "OM",
    "Pakistan": "PK",
    "Panama": "PA",
    "Rwanda": "RW",
    "Saudi Arabia": "SA",
    "Slovenia": "SI",
    "Sri Lanka": "LK",
    "Tanzania": "TZ",
    "Uganda": "UG",
    "United Arab Emirates": "AE",
    "United States": "US",
    "Ukraine": "UA",
    "Vietnam": "VN",
    "Zambia": "ZM",
    "Zimbabwe": "ZW",
}

COUNTRY_TO_ISO: dict[str, str] = {
    country: code for code, country in ISIN_PREFIX_COUNTRIES.items()
} | COUNTRY_TO_ISO_EXTRA

def split_aliases(value: str | list[str]) -> list[str]:
    if not value:
        return []
    if isinstance(value, list):
        return [part.strip() for part in value if isinstance(part, str) and part.strip()]
    return [part.strip() for part in value.split("|") if part.strip()]


def dedupe_keep_order(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        if not value or value in seen:
            continue
        seen.add(value)
        result.append(value)
    return result


def clean_alias_spacing(value: str) -> str:
    value = re.sub(r"[(){}\[\],;:]+", " ", value)
    value = re.sub(r"[|_$#]+", " ", value)
    value = re.sub(r"\s*/\s*", "/", value)
    value = re.sub(r"\s*&\s*$", " ", value)
    value = re.sub(r"\s*\+\s*$", " ", value)
    value = re.sub(r"\s+", " ", value)
    return value.strip(" .-/+&").strip()


def strip_legal_alias_suffixes(value: str) -> str:
    cleaned = value
    previous = ""
    while cleaned != previous:
        previous = cleaned
        for pattern in LEGAL_ALIAS_SUFFIX_PATTERNS:
            cleaned = pattern.sub(" ", cleaned)
        cleaned = clean_alias_spacing(cleaned)
    return cleaned


def strip_stock_industry_tail(value: str) -> str:
    cleaned = value
    for pattern in STOCK_INDUSTRY_TAIL_PATTERNS:
        cleaned = pattern.sub(" ", cleaned)
    return clean_alias_spacing(cleaned)


def has_malformed_alias_punctuation(value: str) -> bool:
    return bool(
        not value
        or re.search(r"(?:[&+$#]|-\$)$", value)
        or re.search(r"(?:&#|;|_|\|)", value)
        or re.search(r"\b[a-z]$", value) and len(value.split()) > 1
    )


def has_partial_name_token_alias(alias: str, company_name: str) -> bool:
    alias_tokens = re.findall(r"[a-z0-9]+", normalize_alias_text(alias).lower())
    company_tokens = re.findall(r"[a-z0-9]+", normalize_alias_text(company_name).lower())
    for alias_token in alias_tokens:
        if len(alias_token) < 4:
            continue
        for token in company_tokens:
            if token != alias_token and token.startswith(alias_token):
                return True
    return False


def is_safe_single_word_brand(value: str) -> bool:
    return bool(
        value
        and re.fullmatch(r"[a-z0-9][a-z0-9-]{4,}", value)
        and not is_blocked_alias(value)
        and not is_common_single_word_alias(value)
    )


def stock_alias_candidates(alias: str) -> list[str]:
    base = strip_legal_alias_suffixes(alias)
    concise = strip_stock_industry_tail(base)
    if re.search(r"\b(?:(?:electric|eletric)\s+power|techno)\b$", base, re.IGNORECASE):
        candidates = [concise]
    else:
        candidates = [base, concise]
    tokens = concise.split()
    if len(tokens) == 2 and tokens[1] in BRAND_QUALIFIER_TOKENS and is_safe_single_word_brand(tokens[0]):
        candidates.append(tokens[0])
    return [candidate for candidate in dedupe_keep_order(candidates) if candidate]


def etf_alias_candidate(alias: str) -> str:
    cleaned = strip_legal_alias_suffixes(alias)
    cleaned = ETF_SHELL_PREFIX_RE.sub("", cleaned)
    if " - " in cleaned:
        left, right = cleaned.split(" - ", 1)
        if ETF_PUBLIC_COMPANY_SHELL_RE.search(left):
            # "<umbrella> Public Limited Company - <fund>": the umbrella prefix makes a junk alias
            # ("vii public - ishares core s&p 500"); drop it instead of promoting the fund part,
            # which other listings of the same fund already carry.
            return ""
        if is_generic_wrapper_alias(left) or re.search(r"\b(?:trust|fund|plc|multi[- ]units|series)\b", left, re.IGNORECASE):
            cleaned = right
    previous = ""
    while cleaned != previous:
        previous = cleaned
        for pattern in ETF_PROVIDER_PREFIX_PATTERNS:
            cleaned = pattern.sub("", cleaned)
        cleaned = re.sub(r"^(?:i|ii|iii|iv|v|vi|vii|viii|ix|x)\s*-\s*", "", cleaned, flags=re.IGNORECASE)
    cleaned = ETF_WRAPPER_TOKEN_RE.sub(" ", cleaned)
    cleaned = ETF_SHARE_CLASS_TOKEN_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\b(?:dr|de|december|january|february|march|april|may|june|july|august|september|october|november)\b", " ", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\bu\s+s\b", "us", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\$+", " ", cleaned)
    cleaned = clean_alias_spacing(cleaned)
    return cleaned


def alias_candidates_for_row(row: dict[str, str], alias: str) -> list[str]:
    normalized = normalize_alias_text(alias).lower()
    if not normalized:
        return []
    if row.get("asset_type") == "ETF":
        return [candidate for candidate in (etf_alias_candidate(normalized),) if candidate]
    return stock_alias_candidates(normalized)


def ascii_fold(value: str) -> str:
    value = value.translate(str.maketrans({"Ł": "L", "ł": "l"}))
    normalized = unicodedata.normalize("NFKD", value)
    return "".join(character for character in normalized if not unicodedata.combining(character))


@lru_cache(maxsize=None)
def normalize_tokens(value: str) -> set[str]:
    tokens = set(re.findall(r"[a-z0-9]+", ascii_fold(value).lower()))
    return {token for token in tokens if len(token) > 1 and token not in COMPANY_STOPWORDS}


@lru_cache(maxsize=None)
def semantic_name_tokens(value: str) -> set[str]:
    tokens = normalize_tokens(value)
    expanded = set(tokens)
    for token in tokens:
        if token.endswith("s") and len(token) > 4:
            expanded.add(token[:-1])
        if token == "airlines":
            expanded.update({"air", "line", "lines"})
        if token == "maxico":
            expanded.add("mexico")
        if token == "participaaaes":
            expanded.add("participacoes")
    return expanded


def looks_like_identifier(alias: str, wkns: set[str], isin: str) -> bool:
    if not alias:
        return False
    if alias == isin or alias in wkns:
        return True
    if EXCHANGE_TICKER_RE.match(alias):
        return True
    if IDENTIFIER_RE.fullmatch(alias) and any(char.isdigit() for char in alias):
        return True
    return False


def has_wrapper_term(value: str) -> bool:
    lowered = value.lower()
    return any(token in lowered for token in BAD_WRAPPER_TOKENS)


@lru_cache(maxsize=None)
def normalized_compact(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", ascii_fold(value).lower())


BLOCKED_ALIAS_KEYS = {
    normalized_compact(alias)
    for alias in BAD_COMMON_ALIASES
    | BAD_CONTAMINATED_ALIASES
    | BAD_OBVIOUS_AMBIGUOUS_ALIASES
    | BAD_GENERIC_FUND_ALIASES
}


def is_blocked_alias(alias: str) -> bool:
    lowered = alias.lower().strip()
    return lowered in (
        BAD_COMMON_ALIASES
        | BAD_CONTAMINATED_ALIASES
        | BAD_OBVIOUS_AMBIGUOUS_ALIASES
        | BAD_GENERIC_FUND_ALIASES
    ) or normalized_compact(alias) in BLOCKED_ALIAS_KEYS


def is_trusted_non_lexical_alias(alias: str, company_name: str) -> bool:
    trusted_companies = TRUSTED_NON_LEXICAL_ALIASES.get(alias.lower().strip())
    if not trusted_companies:
        alias_key = normalized_compact(alias)
        for candidate_key, candidate_companies in TRUSTED_NON_LEXICAL_ALIASES.items():
            if normalized_compact(candidate_key) == alias_key:
                trusted_companies = candidate_companies
                break
    if not trusted_companies:
        return False
    company_compact = normalized_compact(company_name)
    return any(normalized_compact(candidate) in company_compact for candidate in trusted_companies)


def is_reviewed_historical_symbol_alias(alias: str, company_name: str) -> bool:
    return (
        alias.lower().strip() in REVIEWED_HISTORICAL_SYMBOL_ALIASES
        and is_trusted_non_lexical_alias(alias, company_name)
    )


def is_company_style_alias(alias: str) -> bool:
    tokens = normalize_tokens(alias)
    lowered = alias.lower()
    return len(tokens) >= 1 and (
        bool(tokens & CORPORATE_ALIAS_MARKERS)
        or bool(
            re.search(
                r"\b(inc|corp|corporation|holdings?|group|plc|ltd|limited|sa|ag|nv|bank|trust|fund|etf)\b",
                lowered,
            )
        )
    )


def alias_matches_company(alias: str, company_name: str) -> bool:
    if (
        is_trusted_non_lexical_alias(alias, company_name)
        or is_trusted_non_lexical_alias(company_name, alias)
    ):
        return True
    alias_compact = normalized_compact(alias)
    company_compact = normalized_compact(company_name)
    if alias_compact and company_compact and (
        alias_compact in company_compact or company_compact in alias_compact
    ):
        return True
    alias_tokens = semantic_name_tokens(alias)
    company_tokens = semantic_name_tokens(company_name)
    if not alias_tokens or not company_tokens:
        return False
    shared_tokens = alias_tokens & company_tokens
    if len(shared_tokens) >= 2:
        return True
    if alias_tokens <= company_tokens or company_tokens <= alias_tokens:
        return True
    if len(shared_tokens) == 1 and len(alias_tokens) == 1:
        return True
    return False


def is_depositary_row(row: dict[str, str]) -> bool:
    lowered = row["name"].lower()
    return bool(
        "american depositary" in lowered
        or " adr" in lowered
        or DEPOSITARY_PATTERN.search(lowered)
    )


def is_numeric_exchange_alias(row: dict[str, str], alias: str, wkns: set[str], isin: str) -> bool:
    return bool(
        is_strict_numeric_namespace_row(row)
        and alias.isdigit()
        and alias not in wkns
        and alias != isin
    )


def is_strict_numeric_namespace_row(row: dict[str, str]) -> bool:
    return bool(
        row.get("exchange", "") in STRICT_NUMERIC_NAMESPACE_EXCHANGES
        and NUMERIC_TICKER_RE.fullmatch(row["ticker"])
    )


def is_namespace_collision_row(
    row: dict[str, str],
    aliases: list[str],
    wkns: set[str],
) -> bool:
    if not is_strict_numeric_namespace_row(row):
        return False

    isin = MANUAL_ISIN_CORRECTIONS.get(row["ticker"], row["isin"])
    if not isin:
        return False

    prefix = isin[:2]
    exchange = row["exchange"]
    ticker = row["ticker"]

    if exchange in {"KRX", "KOSDAQ"}:
        if ticker.startswith("9"):
            return False
        return prefix != "KR"

    if exchange in {"TWSE", "TPEX"} and row["asset_type"] == "ETF":
        return prefix != "TW"

    if exchange not in {"TWSE", "TPEX", "Bursa"}:
        return False

    expected_prefix = "MY" if exchange == "Bursa" else "TW"
    if prefix == expected_prefix:
        return False

    for alias in aliases:
        if looks_like_identifier(alias, wkns, isin):
            continue
        if not alias_matches_company(alias, row["name"]):
            return True
    return False


@lru_cache(maxsize=1)
def reviewed_legacy_alias_isins() -> dict[str, str]:
    path = REVIEW_OVERRIDES_DIR / "legacy_isin_primaries.csv"
    if not path.exists():
        return {}
    with path.open(newline="", encoding="utf-8") as handle:
        return {
            row["legacy_isin"].strip(): row["successor_isin"].strip()
            for row in csv.DictReader(handle)
            if row.get("legacy_isin", "").strip() and row.get("successor_isin", "").strip()
        }


def alias_identity_isin(isin: str) -> str:
    return reviewed_legacy_alias_isins().get(isin, isin)


def entity_key_for_row(row: dict[str, str]) -> str:
    if row.get("isin"):
        return f"isin:{row['isin']}"
    normalized_tokens = sorted(normalize_tokens(row["name"]))
    if normalized_tokens:
        return f"name:{'|'.join(normalized_tokens)}"
    return f"ticker:{row['ticker']}"


def row_name_fingerprint(row: dict[str, str]) -> str:
    return "|".join(sorted(normalize_tokens(row["name"])))


def build_stock_base_name_index(rows: Iterable[dict[str, str]]) -> dict[str, set[str]]:
    index: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        if row.get("asset_type") != "Stock":
            continue
        fingerprint = row_name_fingerprint(row)
        if not fingerprint:
            continue
        index[row["ticker"].upper()].add(fingerprint)
    return index


def build_stock_name_lookup(rows: Iterable[dict[str, str]]) -> dict[str, set[str]]:
    lookup: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        if row.get("asset_type") != "Stock":
            continue
        name = row.get("name", "").strip()
        if name:
            lookup[row["ticker"].upper()].add(name)
    return lookup


def has_matching_base_listing(
    row: dict[str, str],
    stock_base_name_index: dict[str, set[str]] | None,
) -> bool:
    if not stock_base_name_index:
        return False
    ticker = row["ticker"].upper()
    if "-" not in ticker:
        return False
    base_ticker = ticker.split("-", 1)[0]
    fingerprint = row_name_fingerprint(row)
    if not fingerprint:
        return False
    return fingerprint in stock_base_name_index.get(base_ticker, set())


def has_matching_krx_base_listing(
    row: dict[str, str],
    stock_name_lookup: dict[str, set[str]] | None,
) -> bool:
    if not stock_name_lookup:
        return False
    if row.get("exchange") != "KRX":
        return False
    ticker = row["ticker"].upper()
    if not KRX_SECONDARY_LINE_TICKER_RE.fullmatch(ticker):
        return False
    base_ticker = f"{ticker[:5]}0"
    if base_ticker == ticker:
        return False
    base_names = stock_name_lookup.get(base_ticker, set())
    if not base_names:
        return False
    return any(alias_matches_company(row["name"], base_name) for base_name in base_names)


def should_exclude_stock_row(
    row: dict[str, str],
    stock_base_name_index: dict[str, set[str]] | None = None,
    stock_name_lookup: dict[str, set[str]] | None = None,
) -> bool:
    if row["asset_type"] != "Stock":
        return False
    ticker = row["ticker"].upper()
    name = row["name"].lower()
    if row.get("exchange") == "B3":
        if B3_FRACTIONAL_TICKER_RE.fullmatch(ticker):
            return True
        if B3_DEPOSITARY_TICKER_RE.fullmatch(ticker):
            return True
        if B3_UNIT_TICKER_RE.fullmatch(ticker):
            return True
    if row.get("exchange") == "BSE_IN":
        if "fund" in name and (
            "segregated portfolio" in name
            or "dividend plan" in name
            or "growth plan" in name
            or "bonus plan" in name
            or "monthly dividend" in name
            or "quarterly dividend" in name
        ):
            return True
    if row.get("exchange") == "PSX":
        if PSX_CORPORATE_ACTION_TICKER_RE.fullmatch(ticker):
            return True
        if PSX_GOVERNMENT_SECURITY_TICKER_RE.fullmatch(ticker):
            return True
        if PSX_RIGHTS_TICKER_RE.fullmatch(ticker) and ("(r)" in name or " rights" in name):
            return True
    if row.get("exchange") == "KRX":
        aliases = split_aliases(row.get("aliases", ""))
        if (
            ticker.isdigit()
            and normalized_compact(row.get("name", "")) == normalized_compact(ticker)
            and not row.get("isin")
            and not row.get("sector")
            and (not aliases or {normalized_compact(alias) for alias in aliases} <= {normalized_compact(ticker)})
        ):
            return True
        if "strangle" in name:
            return True
    if has_matching_krx_base_listing(row, stock_name_lookup):
        return True
    if row.get("exchange") == "ASX":
        if ASX_CAPITAL_NOTE_TICKER_RE.fullmatch(ticker):
            return True
        if ASX_LOYALTY_TICKER_RE.fullmatch(ticker):
            return True
        if "deferred settlement" in name or name.endswith("deferred"):
            return True
    if row.get("exchange") in {"TWSE", "TPEX"} and TAIWAN_NON_COMMON_STOCK_TICKER_RE.fullmatch(ticker):
        return True
    if row.get("exchange") in {"AMS", "Euronext"} and EUROPEAN_CERTIFICATE_PATTERN.search(name):
        return True
    if row.get("exchange") == "US" and DATED_FUTURE_NAME_RE.search(name):
        return True
    if row.get("exchange") in {"TSX", "TSXV"} and TMX_WARRANT_TICKER_RE.fullmatch(ticker):
        return True
    if row["ticker"].count("-P-"):
        return True
    if PREFERRED_PF_TICKER_RE.fullmatch(ticker):
        return True
    if PREFERRED_PR_TICKER_RE.fullmatch(ticker):
        return True
    if PREFERRED_PREF_TICKER_RE.fullmatch(ticker):
        return True
    if PREFERRED_TICKER_SUFFIX_RE.fullmatch(ticker):
        return True
    if row.get("exchange") in US_EXCHANGES and US_SERIES_PREFERRED_TICKER_RE.fullmatch(ticker):
        if has_matching_base_listing(row, stock_base_name_index):
            return True
    if PREFERRED_PATTERN.search(name):
        return True
    return any(pattern.search(name) for pattern in NON_COMMON_PATTERNS)


@lru_cache(maxsize=None)
def load_active_official_set_stock_reference_names() -> dict[str, str]:
    if not MASTERFILE_REFERENCE_CSV.exists():
        return {}

    names: dict[str, str] = {}
    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("official") != "true":
                continue
            if row.get("listing_status") != "active":
                continue
            if row.get("exchange") != "SET":
                continue
            if row.get("asset_type") != "Stock":
                continue
            if row.get("source_key") != "set_listed_companies":
                continue
            ticker = row.get("ticker", "").strip().upper()
            name = row.get("name", "").strip()
            if ticker and name:
                names[ticker] = name
    return names


@lru_cache(maxsize=None)
def load_active_official_set_dr_tickers() -> frozenset[str]:
    if not MASTERFILE_REFERENCE_CSV.exists():
        return frozenset()

    tickers: set[str] = set()
    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("official") != "true":
                continue
            if row.get("listing_status") != "active":
                continue
            if row.get("exchange") != "SET":
                continue
            if row.get("source_key") != "set_dr_search":
                continue
            ticker = row.get("ticker", "").strip().upper()
            if ticker:
                tickers.add(ticker)
    return frozenset(tickers)


def has_matching_set_base_reference(row: dict[str, str]) -> bool:
    if row.get("exchange") != "SET" or row.get("asset_type") != "Stock":
        return False

    ticker = row.get("ticker", "").strip().upper()
    if not ticker.endswith("-R"):
        return False

    base_name = load_active_official_set_stock_reference_names().get(ticker[:-2])
    if not base_name:
        return False

    current_name = row.get("name", "")
    return alias_matches_company(current_name, base_name) or alias_matches_company(base_name, current_name)


@lru_cache(maxsize=None)
def load_preferred_allowlist() -> frozenset[tuple[str, str]]:
    """(ticker, exchange) pairs admitted past the non-common-stock name filters."""
    if not PREFERRED_ALLOWLIST_CSV.exists():
        return frozenset()
    pairs: set[tuple[str, str]] = set()
    with PREFERRED_ALLOWLIST_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            ticker = row.get("ticker", "").strip()
            exchange = row.get("exchange", "").strip()
            if ticker and exchange:
                pairs.add((ticker, exchange))
    return frozenset(pairs)


def should_exclude_row(
    row: dict[str, str],
    stock_base_name_index: dict[str, set[str]] | None = None,
    stock_name_lookup: dict[str, set[str]] | None = None,
) -> bool:
    exchange = row.get("exchange")
    ticker = row.get("ticker", "").strip().upper()
    asset_type = row.get("asset_type")
    name = row.get("name", "").lower()

    if (row.get("ticker", "").strip(), row.get("exchange", "").strip()) in load_preferred_allowlist():
        return False

    if asset_type == "Stock" and is_blocked_non_common_stock(
        official_reference_evidence_for_row(row)
    ):
        return True

    if exchange == "SET":
        if ticker.startswith("^"):
            return True
        if ticker in load_active_official_set_dr_tickers():
            return True
        if has_matching_set_base_reference(row):
            return True

    if asset_type == "Stock" and exchange == "SSE" and ticker.startswith("508"):
        return True

    if asset_type == "Stock" and exchange == "SZSE" and ticker.startswith("180"):
        return True

    if asset_type == "ETF" and exchange in {"SSE", "SZSE"} and "lof" in name:
        return True

    if ticker.endswith("-PFD"):
        return True

    return should_exclude_stock_row(row, stock_base_name_index, stock_name_lookup)


def normalize_input_row(row: dict[str, str]) -> dict[str, str]:
    normalized = dict(row)
    exchange = normalized.get("exchange", "")
    ticker = normalized.get("ticker", "").strip().upper()
    name = repair_mojibake_text(normalized.get("name", "")).strip()
    normalized["name"] = name
    if exchange in EXCHANGE_ALIASES:
        normalized["exchange"] = EXCHANGE_ALIASES[exchange]
        exchange = normalized["exchange"]
    if normalized.get("asset_type") == "Stock" and exchange == "US" and generic_fund_wrapper_match(name):
        normalized["asset_type"] = "ETF"
    if normalized.get("asset_type") == "ETF" and exchange == "NEO" and NEO_CDR_XDR_RE.search(name):
        normalized["asset_type"] = "Stock"
        return normalized
    if (
        normalized.get("asset_type") == "Stock"
        and any(pattern.search(name) for pattern in ETP_NAME_PATTERNS)
    ):
        normalized["asset_type"] = "ETF"
    if normalized.get("asset_type") == "Stock" and exchange in {"TWSE", "TPEX"}:
        lowered_name = name.lower()
        if (
            TAIWAN_ETF_TICKER_RE.fullmatch(ticker)
            or "reit" in lowered_name
            or "real estate investment trust" in lowered_name
        ):
            normalized["asset_type"] = "ETF"
    return normalized


def repair_mojibake_text(value: str) -> str:
    if not value or not MOJIBAKE_RE.search(value):
        return value

    best = value
    best_score = len(MOJIBAKE_RE.findall(value))
    for encoding in ("cp1252", "latin1"):
        try:
            candidate = value.encode(encoding).decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            continue
        candidate = ZERO_WIDTH_RE.sub("", unicodedata.normalize("NFKC", candidate))
        score = len(MOJIBAKE_RE.findall(candidate))
        if score < best_score:
            best = candidate
            best_score = score
        if score == 0:
            break
    return best


def is_code_like_name(name: str, ticker: str) -> bool:
    return normalized_compact(name) == normalized_compact(ticker)


def generic_fund_wrapper_match(name: str) -> str | None:
    lowered = " ".join(name.lower().split())
    if lowered in GENERIC_ETF_PLACEHOLDER_NAMES_EXACT:
        return "exact"
    for wrapper in GENERIC_FUND_WRAPPER_NAMES:
        if lowered == wrapper:
            return "exact"
        if (
            lowered.startswith(f"{wrapper} ")
            or lowered.startswith(f"{wrapper} -")
            or lowered.startswith(f"{wrapper}:")
        ):
            return "prefixed"
    return None


@lru_cache(maxsize=None)
def load_active_official_reference_rows() -> dict[tuple[str, str], tuple[dict[str, str], ...]]:
    grouped: dict[tuple[str, str], list[dict[str, str]]] = defaultdict(list)
    if not MASTERFILE_REFERENCE_CSV.exists():
        return {}

    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("official") != "true":
                continue
            if row.get("listing_status") != "active":
                continue
            if row.get("reference_scope") in {"", "manual"}:
                continue
            grouped[(row["ticker"], row["asset_type"])].append(row)

    return {
        key: tuple(
            sorted(
                rows,
                key=lambda candidate: (
                    int(candidate.get("reference_scope") == "exchange_directory"),
                    len(candidate.get("name", "")),
                    candidate.get("source_key", ""),
                ),
                reverse=True,
            )
        )
        for key, rows in grouped.items()
    }


@lru_cache(maxsize=None)
def load_active_official_reference_evidence_rows() -> dict[
    tuple[str, str, str], tuple[dict[str, str], ...]
]:
    """Keep source-file order for exact listing-key evidence selection.

    The M3 non-equity campaign uses the first active official row for a
    ticker/exchange/asset-type key.  Preserve that order here so the rebuild and
    the review campaign make the same decision when a generic issuer feed and a
    venue-specific security directory disagree.
    """

    grouped: dict[tuple[str, str, str], list[dict[str, str]]] = defaultdict(list)
    if not MASTERFILE_REFERENCE_CSV.exists():
        return {}

    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for reference in csv.DictReader(handle):
            if reference.get("official") != "true" or reference.get("listing_status") != "active":
                continue
            key = (
                reference.get("ticker", ""),
                reference.get("exchange", ""),
                reference.get("asset_type", ""),
            )
            grouped[key].append(reference)

    return {key: tuple(rows) for key, rows in grouped.items()}


def official_reference_evidence_for_row(row: dict[str, str]) -> dict[str, str]:
    """Overlay the best active same-venue official reference onto a listing.

    Some source layers keep a generic issuer name in the canonical listing while
    the exchange directory identifies the exact line as a warrant, unit, note,
    right, or preferred.  The non-equity guard must see that listing-keyed
    evidence before the row is admitted to the stock/ETF exports.
    """

    if row.get("asset_type") != "Stock":
        return row

    references = load_active_official_reference_evidence_rows().get(
        (
            row.get("ticker", ""),
            row.get("exchange", ""),
            row.get("asset_type", ""),
        ),
        (),
    )
    if not references:
        return row

    evidence = dict(row)
    evidence.update(
        {
            key: value
            for key, value in references[0].items()
            if value
        }
    )
    return evidence


@lru_cache(maxsize=None)
def load_active_official_isin_fallbacks() -> dict[tuple[str, str, str], str]:
    grouped: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    if not MASTERFILE_REFERENCE_CSV.exists():
        return {}

    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("official") != "true":
                continue
            if row.get("listing_status") != "active":
                continue
            if row.get("reference_scope") in {"", "manual"}:
                continue
            if row.get("source_key") == FRANKFURT_T7_DIRECTORY_SOURCE_KEY:
                continue
            isin = row.get("isin", "").strip().upper()
            if not is_valid_isin(isin):
                continue
            grouped[(row["ticker"], row["exchange"], row["asset_type"])].add(isin)

    return {
        key: next(iter(isins))
        for key, isins in grouped.items()
        if len(isins) == 1
    }


@lru_cache(maxsize=None)
def load_active_official_sector_fallbacks() -> dict[tuple[str, str, str], str]:
    grouped: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    if not MASTERFILE_REFERENCE_CSV.exists():
        return {}

    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("official") != "true":
                continue
            if row.get("listing_status") != "active":
                continue
            if row.get("reference_scope") in {"", "manual"}:
                continue
            sector = normalize_sector(row.get("sector", "").strip(), row.get("asset_type", ""))
            if not sector:
                continue
            grouped[(row["ticker"], row["exchange"], row["asset_type"])].add(sector)

    return {
        key: next(iter(sectors))
        for key, sectors in grouped.items()
        if len(sectors) == 1
    }


def active_official_depositary_listing_keys(
    rows: Iterable[dict[str, str]],
    depositary_pattern: re.Pattern[str] = OFFICIAL_DEPOSITARY_PATTERN,
) -> set[tuple[str, str]]:
    listing_keys: set[tuple[str, str]] = set()
    for row in rows:
        if row.get("official") != "true" or row.get("listing_status") != "active":
            continue
        if row.get("source_key") == FRANKFURT_T7_DIRECTORY_SOURCE_KEY:
            continue
        if row.get("asset_type") != "Stock" or not depositary_pattern.search(row.get("name", "")):
            continue
        ticker = row.get("ticker", "").strip().upper()
        exchange = EXCHANGE_ALIASES.get(row.get("exchange", "").strip(), row.get("exchange", "").strip())
        if ticker and exchange:
            listing_keys.add((ticker, exchange))
    return listing_keys


@lru_cache(maxsize=None)
def load_active_official_depositary_listing_keys() -> set[tuple[str, str]]:
    if not MASTERFILE_REFERENCE_CSV.exists():
        return set()

    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        return active_official_depositary_listing_keys(
            csv.DictReader(handle),
            REVIEWED_DEPOSITARY_PATTERN,
        )


@lru_cache(maxsize=None)
def load_active_jpx_listed_issue_asset_types() -> dict[tuple[str, str], str]:
    grouped: dict[tuple[str, str], set[str]] = defaultdict(set)
    if not MASTERFILE_REFERENCE_CSV.exists():
        return {}

    with MASTERFILE_REFERENCE_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("official") != "true":
                continue
            if row.get("listing_status") != "active":
                continue
            if row.get("source_key") != "jpx_listed_issues":
                continue
            asset_type = row.get("asset_type", "")
            if asset_type not in {"Stock", "ETF"}:
                continue
            ticker = row.get("ticker", "").strip().upper()
            exchange = row.get("exchange", "").strip()
            if ticker and exchange:
                grouped[(ticker, exchange)].add(asset_type)

    return {key: next(iter(asset_types)) for key, asset_types in grouped.items() if len(asset_types) == 1}


def apply_official_listing_asset_type(row: dict[str, str], metadata_overrides: dict[str, str]) -> dict[str, str]:
    if "asset_type" in metadata_overrides:
        return row

    official_asset_type = load_active_jpx_listed_issue_asset_types().get(
        (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
    )
    if not official_asset_type or official_asset_type == row.get("asset_type"):
        return row

    corrected = dict(row)
    corrected["asset_type"] = official_asset_type
    if official_asset_type == "Stock":
        corrected["etf_category"] = ""
    elif official_asset_type == "ETF":
        corrected["stock_sector"] = ""
    return corrected


def build_unique_name_isin_fallbacks(rows: list[dict[str, str]]) -> dict[tuple[str, str], str]:
    grouped: dict[tuple[str, str], set[str]] = defaultdict(set)
    for row in rows:
        if row.get("exchange") in OTC_EXCHANGES:
            continue
        isin = row.get("isin", "").strip().upper()
        if not is_valid_isin(isin):
            continue
        name = row.get("name", "").strip()
        ticker = row.get("ticker", "").strip()
        if not name or not ticker or is_code_like_name(name, ticker):
            continue
        key = normalized_compact(name)
        if not key:
            continue
        grouped[(key, row["asset_type"])].add(isin)

    return {
        key: next(iter(isins))
        for key, isins in grouped.items()
        if len(isins) == 1
    }


def same_ticker_name_isins(rows: list[dict[str, str]]) -> dict[tuple[str, str, str], set[str]]:
    """Map (compact name, asset type, ticker) to ISINs already carried by that ticker."""

    grouped: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for row in rows:
        if row.get("exchange") in OTC_EXCHANGES:
            continue
        isin = row.get("isin", "").strip().upper()
        if not is_valid_isin(isin):
            continue
        name_key = normalized_compact(row.get("name", ""))
        ticker = row.get("ticker", "").strip().upper()
        if not name_key or not ticker:
            continue
        grouped[(name_key, row.get("asset_type", ""), ticker)].add(isin)
    return grouped


def is_same_exchange_share_class_listing(
    row: dict[str, str],
    *,
    name_key: str,
    asset_type: str,
    fallback_isin: str,
    source_rows: Iterable[dict[str, str]],
) -> bool:
    """Return True when row is a distinct share-class line on the same venue as the ISIN donor.

    TMX and other venues expose separate listings for currency/unit suffixes (.U, .V, ...).
    Those lines need listing-keyed identifier evidence; unique-name ISIN copies must not
    bridge them from a sibling ticker on the same exchange, whether the donor is the
    unsuffixed base ticker or another suffixed line of the same base.
    """

    exchange = row.get("exchange", "")
    ticker = row.get("ticker", "").strip().upper()
    if not exchange or not name_key or not ticker:
        return False
    for source in source_rows:
        if source.get("exchange") != exchange or source.get("asset_type") != asset_type:
            continue
        if normalized_compact(source.get("name", "")) != name_key:
            continue
        source_isin = source.get("isin", "").strip().upper()
        if source_isin != fallback_isin or not is_valid_isin(source_isin):
            continue
        source_ticker = source.get("ticker", "").strip().upper()
        if not source_ticker or source_ticker == ticker:
            continue
        if ticker.startswith(f"{source_ticker}.") or source_ticker.startswith(f"{ticker}."):
            return True
        # Two suffixed lines of the same base (DPAY.U / DPAY.V) are siblings as
        # well, even when the unsuffixed base line is not in the dataset.
        if "." in ticker and "." in source_ticker and (
            ticker.split(".", 1)[0] == source_ticker.split(".", 1)[0]
        ):
            return True
    return False


def unique_name_isin_for_row(
    row: dict[str, str],
    unique_name_fallbacks: dict[tuple[str, str], str],
    ticker_name_isins: dict[tuple[str, str, str], set[str]],
    *,
    unique_name_source_rows: Iterable[dict[str, str]] = (),
) -> str:
    """Copy a unique issuer ISIN, but not a same-ticker dual listing."""

    name_key = normalized_compact(row.get("name", ""))
    asset_type = row.get("asset_type", "")
    fallback = unique_name_fallbacks.get((name_key, asset_type), "")
    if not fallback:
        return ""
    ticker = row.get("ticker", "").strip().upper()
    if fallback in ticker_name_isins.get((name_key, asset_type, ticker), set()):
        return ""
    if is_same_exchange_share_class_listing(
        row,
        name_key=name_key,
        asset_type=asset_type,
        fallback_isin=fallback,
        source_rows=unique_name_source_rows,
    ):
        return ""
    return fallback


def choose_preferred_official_reference_row(
    rows: tuple[dict[str, str], ...],
    current_name: str,
) -> dict[str, str]:
    matching = [
        row
        for row in rows
        if alias_matches_company(row.get("name", ""), current_name)
        or alias_matches_company(current_name, row.get("name", ""))
    ]
    return matching[0] if matching else rows[0]


def is_vietnam_official_exchange_correction(
    row: dict[str, str],
    official_row: dict[str, str],
) -> bool:
    return bool(
        row["asset_type"] == "Stock"
        and row["exchange"] == "HOSE"
        and official_row["exchange"] in {"HNX", "UPCOM"}
        and official_row.get("source_key") == "hnx_listed_securities"
    )


US_VENUE_DIRECTORY_SOURCES = frozenset({"nasdaq_listed", "nasdaq_other_listed"})
SEC_COMPANY_TICKERS_SOURCE = "sec_company_tickers_exchange"


def without_unconfirmed_sec_us_venue_tags(
    row: dict[str, str],
    candidates: tuple[dict[str, str], ...],
) -> tuple[dict[str, str], ...]:
    """Drop a stale SEC venue tag when it would relocate an OTC listing.

    ``company_tickers_exchange.json`` keeps the pre-delisting exchange after a
    voluntary Nasdaq exit. ANEB is still tagged Nasdaq there, and the OTC Markets
    screener name is abbreviated, so a unique name match would move OTC::ANEB
    onto NASDAQ. The reviewed drop of that stale Nasdaq line then deletes the
    listing. A Nasdaq Trader directory row for the same venue still confirms it.
    """

    if row.get("exchange") == "NYSE MKT":
        # SEC company_tickers_exchange.json has no "NYSE American" label; it
        # tags NYSE American issuers (e.g. MYND) as "NYSE". That tag alone must
        # not move a NYSE MKT row to NYSE. Only a Nasdaq Trader directory row
        # (otherlisted.txt exchange code N) can confirm such a move.
        confirmed_nyse = any(
            candidate.get("source_key") in US_VENUE_DIRECTORY_SOURCES
            and candidate.get("exchange") == "NYSE"
            for candidate in candidates
        )
        if confirmed_nyse:
            return candidates
        return tuple(
            candidate
            for candidate in candidates
            if not (
                candidate.get("source_key") == SEC_COMPANY_TICKERS_SOURCE
                and candidate.get("exchange") == "NYSE"
            )
        )
    if row.get("exchange") not in OTC_EXCHANGES:
        return candidates
    confirmed_exchanges = {
        candidate.get("exchange")
        for candidate in candidates
        if candidate.get("source_key") in US_VENUE_DIRECTORY_SOURCES
        and candidate.get("exchange") in US_EXCHANGES
    }
    return tuple(
        candidate
        for candidate in candidates
        if not (
            candidate.get("source_key") == SEC_COMPANY_TICKERS_SOURCE
            and candidate.get("exchange") in US_EXCHANGES
            and candidate.get("exchange") not in confirmed_exchanges
        )
    )


def choose_official_exchange_correction_candidate(
    row: dict[str, str],
    candidates: tuple[dict[str, str], ...],
) -> dict[str, str] | None:
    candidates = without_unconfirmed_sec_us_venue_tags(row, candidates)
    if not candidates:
        return None
    target_exchanges = {candidate["exchange"] for candidate in candidates}
    current_isin = row.get("isin", "").strip().upper()

    if current_isin:
        same_isin_candidates = tuple(
            candidate
            for candidate in candidates
            if candidate.get("isin", "").strip().upper() == current_isin
        )
        same_isin_target_exchanges = {candidate["exchange"] for candidate in same_isin_candidates}
        if len(same_isin_target_exchanges) == 1 and same_isin_candidates:
            return choose_preferred_official_reference_row(same_isin_candidates, row["name"])

    matching_candidates = tuple(
        candidate
        for candidate in candidates
        if alias_matches_company(row["name"], candidate["name"])
        or alias_matches_company(candidate["name"], row["name"])
    )
    if row["exchange"] == "US":
        preferred_us_candidates = tuple(
            candidate
            for candidate in matching_candidates
            if candidate["exchange"] in US_EXCHANGES
            and candidate.get("source_key") in {"nasdaq_listed", "nasdaq_other_listed"}
        )
        preferred_us_target_exchanges = {candidate["exchange"] for candidate in preferred_us_candidates}
        if len(preferred_us_target_exchanges) == 1 and preferred_us_candidates:
            return choose_preferred_official_reference_row(preferred_us_candidates, row["name"])

    matching_target_exchanges = {candidate["exchange"] for candidate in matching_candidates}
    if len(matching_target_exchanges) == 1 and matching_candidates:
        return choose_preferred_official_reference_row(matching_candidates, row["name"])

    if len(target_exchanges) == 1:
        return choose_preferred_official_reference_row(candidates, row["name"])

    vietnam_candidates = tuple(
        candidate
        for candidate in candidates
        if is_vietnam_official_exchange_correction(row, candidate)
    )
    vietnam_target_exchanges = {candidate["exchange"] for candidate in vietnam_candidates}
    if len(vietnam_target_exchanges) == 1 and vietnam_candidates:
        return choose_preferred_official_reference_row(vietnam_candidates, row["name"])

    return None


def should_correct_to_official_exchange(
    row: dict[str, str],
    official_row: dict[str, str],
) -> bool:
    current_exchange = row["exchange"]
    target_exchange = official_row["exchange"]
    if current_exchange == target_exchange:
        return False

    safe_name_match = (
        alias_matches_company(row["name"], official_row["name"])
        or alias_matches_company(official_row["name"], row["name"])
    )
    same_isin = (
        bool(row.get("isin", "").strip())
        and row.get("isin", "").strip().upper() == official_row.get("isin", "").strip().upper()
    )
    code_like_name = is_code_like_name(row["name"], row["ticker"])
    wrapper_match = generic_fund_wrapper_match(row["name"])

    if (
        row["asset_type"] == "ETF"
        and current_exchange == "SIX"
        and target_exchange == "Euronext"
        and (safe_name_match or row["ticker"] == official_row["ticker"])
    ):
        return True

    if row["asset_type"] == "ETF":
        return bool(
            current_exchange in PRIMARY_VENUE_CORRECTION_EXCHANGES
            and target_exchange in US_EXCHANGES
            and (safe_name_match or code_like_name or wrapper_match)
        )

    if {current_exchange, target_exchange} <= KOREAN_STOCK_EXCHANGES:
        return bool(
            row["asset_type"] == "Stock"
            and official_row.get("source_key") == "krx_listed_companies"
        )

    if {current_exchange, target_exchange} <= {"TSX", "TSXV"}:
        return bool(
            row["asset_type"] == "Stock"
            and official_row.get("source_key") == "tmx_listed_issuers"
            and safe_name_match
        )

    if is_vietnam_official_exchange_correction(row, official_row):
        return bool(
            safe_name_match
            or same_isin
            or code_like_name
            or not row.get("isin")
            or not row.get("isin", "").strip().upper().startswith("VN")
        )

    if target_exchange in US_EXCHANGES:
        return bool(
            current_exchange in PRIMARY_VENUE_CORRECTION_EXCHANGES
            and (safe_name_match or code_like_name)
        )

    if target_exchange in {"TSX", "TSXV"}:
        return bool(
            current_exchange in US_EXCHANGES
            and row.get("isin", "").startswith("CA")
            and safe_name_match
        )

    return False


def active_official_rows_by_exchange_asset(
    reference_rows: dict[tuple[str, str], tuple[dict[str, str], ...]],
) -> dict[tuple[str, str], tuple[dict[str, str], ...]]:
    grouped: dict[tuple[str, str], list[dict[str, str]]] = defaultdict(list)
    for rows in reference_rows.values():
        for row in rows:
            grouped[(row.get("exchange", ""), row.get("asset_type", ""))].append(row)
    return {key: tuple(rows) for key, rows in grouped.items()}


def choose_same_exchange_ticker_correction_candidate(
    row: dict[str, str],
    candidates: tuple[dict[str, str], ...],
) -> dict[str, str] | None:
    if row.get("exchange") not in SAME_EXCHANGE_TICKER_CORRECTION_EXCHANGES:
        return None

    ticker = row.get("ticker", "")
    matches = [
        candidate
        for candidate in candidates
        if candidate.get("ticker") != ticker
        and candidate.get("ticker", "").startswith(ticker)
        and 0 < len(candidate.get("ticker", "")) - len(ticker) <= 2
        and (
            alias_matches_company(row.get("name", ""), candidate.get("name", ""))
            or alias_matches_company(candidate.get("name", ""), row.get("name", ""))
        )
    ]
    if len(matches) != 1:
        return None
    return matches[0]


def maybe_correct_same_exchange_ticker(
    row: dict[str, str],
    candidates: tuple[dict[str, str], ...],
    *,
    occupied_listing_keys: set[str],
) -> dict[str, str] | None:
    official_row = choose_same_exchange_ticker_correction_candidate(row, candidates)
    if official_row is None:
        return None

    corrected = dict(row)
    corrected["ticker"] = official_row["ticker"]
    if official_row.get("name"):
        corrected["name"] = official_row["name"]
    if is_valid_isin(official_row.get("isin", "").strip().upper()):
        corrected["isin"] = official_row["isin"].strip().upper()

    aliases = dedupe_keep_order([*split_aliases(row.get("aliases", [])), row["ticker"]])
    corrected["aliases"] = "|".join(aliases)

    old_listing_key = row_listing_key(row)
    new_listing_key = row_listing_key(corrected)
    if new_listing_key in occupied_listing_keys and new_listing_key != old_listing_key:
        return None

    occupied_listing_keys.discard(old_listing_key)
    occupied_listing_keys.add(new_listing_key)
    return corrected


def apply_official_exchange_corrections(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    reference_rows = load_active_official_reference_rows()
    if not reference_rows:
        return rows

    same_exchange_reference_rows = active_official_rows_by_exchange_asset(reference_rows)
    occupied_listing_keys = {row_listing_key(row) for row in rows}
    corrected_rows: list[dict[str, str]] = []

    for row in rows:
        same_exchange_correction = maybe_correct_same_exchange_ticker(
            row,
            same_exchange_reference_rows.get((row["exchange"], row["asset_type"]), ()),
            occupied_listing_keys=occupied_listing_keys,
        )
        if same_exchange_correction is not None:
            corrected_rows.append(same_exchange_correction)
            continue

        key = (row["ticker"], row["asset_type"])
        candidates = reference_rows.get(key, ())
        if not candidates:
            corrected_rows.append(row)
            continue

        same_exchange_candidates = tuple(
            candidate
            for candidate in candidates
            if candidate["exchange"] == row["exchange"]
            and candidate.get("source_key") != FRANKFURT_T7_DIRECTORY_SOURCE_KEY
        )
        wrapper_match = generic_fund_wrapper_match(row["name"])
        if same_exchange_candidates and (is_code_like_name(row["name"], row["ticker"]) or wrapper_match):
            preferred_same_exchange = choose_preferred_official_reference_row(same_exchange_candidates, row["name"])
            corrected = dict(row)
            corrected["name"] = preferred_same_exchange["name"]
            if should_exclude_stock_row(corrected):
                corrected_rows.append(row)
            else:
                corrected_rows.append(corrected)
            continue

        official_row = choose_official_exchange_correction_candidate(row, candidates)
        if not official_row and row["asset_type"] == "ETF":
            us_candidates = [candidate for candidate in candidates if candidate["exchange"] in US_EXCHANGES]
            if row["exchange"] in OTC_EXCHANGES:
                preferred_us_candidates = [
                    candidate
                    for candidate in us_candidates
                    if candidate.get("source_key") in {"nasdaq_listed", "nasdaq_other_listed"}
                ]
                if preferred_us_candidates:
                    us_candidates = preferred_us_candidates
            us_target_exchanges = {candidate["exchange"] for candidate in us_candidates}
            if len(us_target_exchanges) == 1:
                official_row = choose_preferred_official_reference_row(tuple(us_candidates), row["name"])

        if not official_row:
            corrected_rows.append(row)
            continue

        if not should_correct_to_official_exchange(row, official_row):
            corrected_rows.append(row)
            continue

        corrected = dict(row)
        corrected["exchange"] = official_row["exchange"]
        if is_vietnam_official_exchange_correction(row, official_row) and is_valid_isin(
            official_row.get("isin", "").strip().upper()
        ):
            corrected_isin = official_row["isin"].strip().upper()
            corrected["isin"] = corrected_isin
            inferred_country = country_from_isin(corrected_isin)
            if inferred_country:
                corrected["country"] = inferred_country
                corrected["country_code"] = COUNTRY_TO_ISO.get(inferred_country, "")
        if (
            is_code_like_name(row["name"], row["ticker"])
            or wrapper_match
        ):
            corrected["name"] = official_row["name"]

        old_listing_key = row_listing_key(row)
        new_listing_key = row_listing_key(corrected)
        if new_listing_key in occupied_listing_keys and new_listing_key != old_listing_key:
            if row["asset_type"] == "Stock":
                # The official stock listing is already present. Keeping the stale
                # venue row would make a second rebuild reintroduce a duplicate for
                # the same security (for example an OTC row corrected to NASDAQ).
                occupied_listing_keys.discard(old_listing_key)
                continue
            corrected_rows.append(row)
            continue

        occupied_listing_keys.discard(old_listing_key)
        occupied_listing_keys.add(new_listing_key)
        corrected_rows.append(corrected)

    return corrected_rows


def is_suspicious_us_primary(row: dict[str, str], aliases: list[str]) -> bool:
    if row["exchange"] not in US_EXCHANGES:
        return False
    if row["country"] != "United States":
        return False
    isin = row["isin"]
    if not isin or isin.startswith("US"):
        return False
    if not US_CORP_NAME_RE.search(row["name"]):
        return False
    if any(has_wrapper_term(alias) for alias in aliases):
        return True
    return any(alias.lower() in BAD_OBVIOUS_AMBIGUOUS_ALIASES for alias in aliases)


def looks_like_external_symbol_alias(alias: str) -> bool:
    compact = re.sub(r"[^A-Z0-9]+", "", alias.upper())
    if EXCHANGE_TICKER_RE.fullmatch(alias.upper()):
        return True
    return bool(
        compact
        and re.fullmatch(r"[A-Z]{4,5}", compact)
        and compact.endswith(("F", "R", "U", "W", "Y"))
    )


def alias_context_entity_key(row: dict[str, str]) -> str:
    if row.get("isin"):
        return f"isin:{alias_identity_isin(row['isin'])}"
    return entity_key_for_row(row)


def build_alias_context(
    rows: list[dict[str, str]],
    identifier_lookup: dict[tuple[str, str], dict[str, str]],
) -> dict[str, dict[str, set[str]]]:
    entity_tickers: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        entity_tickers[alias_context_entity_key(row)].add(row["ticker"].upper())

    alias_context: dict[str, dict[str, set[str]]] = defaultdict(
        lambda: {
            "entities": set(),
            "matching_entities": set(),
            "ticker_owner_entities": set(),
        }
    )

    for row in rows:
        entity_key = alias_context_entity_key(row)
        identifier = identifier_lookup.get((row["ticker"], row["exchange"]), {"wkn": ""})
        wkns = {identifier["wkn"]} if identifier.get("wkn") else set()
        current_isin = MANUAL_ISIN_CORRECTIONS.get(row["ticker"], row.get("isin", ""))

        for alias in dedupe_keep_order(row["aliases"]):
            if looks_like_identifier(alias, wkns, current_isin):
                continue

            alias_key = alias.lower()
            alias_context[alias_key]["entities"].add(entity_key)
            if alias_matches_company(alias, row["name"]):
                alias_context[alias_key]["matching_entities"].add(entity_key)
            if alias.upper() in entity_tickers[entity_key]:
                alias_context[alias_key]["ticker_owner_entities"].add(entity_key)

    return dict(alias_context)


def should_drop_contextual_alias(
    row: dict[str, str],
    alias: str,
    alias_context: dict[str, dict[str, set[str]]] | None,
) -> bool:
    if is_reviewed_historical_symbol_alias(alias, row["name"]):
        return False
    if not alias_context:
        return False

    context = alias_context.get(alias.lower())
    if not context or len(context["entities"]) < 2:
        return False

    if alias_matches_company(alias, row["name"]):
        return False

    entity_key = alias_context_entity_key(row)
    if context["matching_entities"]:
        return entity_key not in context["matching_entities"]
    if context["ticker_owner_entities"]:
        return entity_key not in context["ticker_owner_entities"]
    if is_blocked_alias(alias) or looks_like_external_symbol_alias(alias):
        return True
    if not is_trusted_non_lexical_alias(alias, row["name"]):
        return True
    return False


def clean_aliases(
    row: dict[str, str],
    aliases: list[str],
    wkns: set[str],
    alias_context: dict[str, dict[str, set[str]]] | None = None,
) -> tuple[str, list[str]]:
    suspicious_us_primary = is_suspicious_us_primary(row, aliases)
    strict_alias_filter = (
        suspicious_us_primary
        or is_depositary_row(row)
        or is_strict_numeric_namespace_row(row)
    )
    cleaned_isin = MANUAL_ISIN_CORRECTIONS.get(row["ticker"], row["isin"])
    cleaned_aliases: list[str] = []

    for source_alias in aliases:
        for alias in alias_candidates_for_row(row, source_alias):
            lowered = alias.lower()
            if has_malformed_alias_punctuation(alias):
                continue
            if has_partial_name_token_alias(alias, row["name"]):
                continue
            if (
                should_drop_from_ticker_alias_column(alias=alias, isin=cleaned_isin, wkns=wkns)
                and not is_reviewed_historical_symbol_alias(alias, row["name"])
            ):
                continue
            if is_blocked_alias(alias):
                continue
            if has_wrapper_term(alias) or is_generic_wrapper_alias(alias):
                continue
            if should_drop_contextual_alias(row, alias, alias_context):
                continue
            if lowered.startswith("1x "):
                continue
            # Skip very short name aliases (<=2 chars) -- too ambiguous
            if len(alias) <= 2 and not looks_like_identifier(alias, wkns, cleaned_isin):
                continue
            # Numeric namespace tickers are already the row ticker. Keeping them
            # as aliases creates ambiguous numeric lookup triggers.
            if is_numeric_exchange_alias(row, alias, wkns, cleaned_isin):
                continue
            # Skip pure-numeric aliases that aren't identifiers (WKN/ISIN)
            if alias.isdigit() and alias not in wkns and alias != cleaned_isin:
                continue
            if (
                looks_like_external_symbol_alias(alias)
                and not looks_like_identifier(alias, wkns, cleaned_isin)
                and not alias_matches_company(alias, row["name"])
            ):
                continue
            if not looks_like_identifier(alias, wkns, cleaned_isin) and not alias_matches_company(alias, row["name"]):
                continue
            if strict_alias_filter and not looks_like_identifier(alias, wkns, cleaned_isin):
                if not alias_matches_company(alias, row["name"]):
                    continue
            cleaned_aliases.append(alias)

    if suspicious_us_primary:
        cleaned_isin = MANUAL_ISIN_CORRECTIONS.get(row["ticker"], "")

    if cleaned_isin and not is_valid_isin(cleaned_isin):
        cleaned_isin = ""

    return cleaned_isin, dedupe_keep_order(cleaned_aliases)


def country_from_isin(isin: str) -> str | None:
    if len(isin) < 2:
        return None
    prefix = isin[:2]
    return ISIN_PREFIX_COUNTRIES.get(prefix)


def isin_matches_listing_country(isin: str, country: str) -> bool:
    """True when listing country is blank or matches the ISIN prefix country."""
    listing_country = country.strip()
    if not listing_country:
        return True
    inferred_country = country_from_isin(isin)
    if not inferred_country:
        return False
    return inferred_country == listing_country


def is_probable_foreign_depositary_listing(
    row: dict[str, str],
    official_depositary_listing_keys: set[tuple[str, str]],
) -> bool:
    listing_key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
    if listing_key in official_depositary_listing_keys or is_depositary_row(row):
        return True
    return bool(
        row.get("exchange") in OTC_EXCHANGES
        and row.get("ticker", "").upper().endswith(("F", "Y"))
    )


def build_unique_foreign_issuer_country_lookup(rows: list[dict[str, str]]) -> dict[str, str]:
    countries_by_name: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        if row.get("asset_type") != "Stock" or row.get("exchange") in US_EXCHANGES | GENERIC_US_EXCHANGES:
            continue
        isin = row.get("isin", "").strip().upper()
        inferred_country = country_from_isin(isin)
        if (
            not is_valid_isin(isin)
            or not inferred_country
            or inferred_country == "United States"
            or row.get("country") != inferred_country
        ):
            continue
        name_key = normalized_compact(row.get("name", ""))
        if name_key:
            countries_by_name[name_key].add(inferred_country)

    return {
        name_key: next(iter(countries))
        for name_key, countries in countries_by_name.items()
        if len(countries) == 1
    }


def reviewed_depositary_country_isin_listing_keys(
    rows: Iterable[dict[str, str]],
    metadata_updates: Iterable[dict[str, str]],
    official_depositary_listing_keys: set[tuple[str, str]],
) -> set[tuple[str, str, str, str]]:
    """Return identifier-bound reviewed US depositary listing tuples.

    Country review and depositary status alone do not validate an identifier.
    Both the current country and current ISIN must have listing-keyed review
    evidence, and the listing must independently be identified as a depositary.
    """
    country_overrides = {
        (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip()): row
        for row in metadata_updates
        if row.get("field") == "country"
        and row.get("decision") == "update"
        and row.get("proposed_value", "").strip()
        and row.get("reason", "").strip()
    }
    isin_overrides = {
        (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip()): row
        for row in metadata_updates
        if row.get("field") == "isin"
        and row.get("decision") == "update"
        and row.get("proposed_value", "").strip()
        and row.get("reason", "").strip()
    }
    reviewed_keys: set[tuple[str, str, str, str]] = set()
    for row in rows:
        key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        country_override = country_overrides.get(key)
        isin_override = isin_overrides.get(key)
        isin = row.get("isin", "").strip().upper()
        country = row.get("country", "").strip()
        if (
            not country_override
            or not isin_override
            or country_override.get("proposed_value", "").strip() != country
            or isin_override.get("proposed_value", "").strip().upper() != isin
            or row.get("asset_type") != "Stock"
            or country_from_isin(isin) != "United States"
            or country == "United States"
        ):
            continue
        reason_identifies_depositary = bool(
            REVIEWED_DEPOSITARY_REASON_PATTERN.search(country_override.get("reason", ""))
            or REVIEWED_DEPOSITARY_REASON_PATTERN.search(isin_override.get("reason", ""))
        )
        if key in official_depositary_listing_keys or reason_identifies_depositary:
            reviewed_keys.add((*key, isin, country))
    return reviewed_keys


GERMAN_LISTING_VENUE_EXCHANGES = frozenset(
    {"FSX", "Munich", "XETRA", "XHAN", "XSTU", "XDUS"}
)


def should_preserve_depositary_domicile(
    row_key: tuple[str, str],
    *,
    country: str,
    inferred_country: str | None,
    exchange: str,
    official_depositary_listing_keys: set[tuple[str, str]],
) -> bool:
    """Keep a foreign issuer country on depositary lines, not venue-default domicile."""
    if not country or country == "United States" or not inferred_country:
        return False
    if row_key in official_depositary_listing_keys:
        return True
    if exchange in OTC_EXCHANGES and inferred_country == "United States":
        return True
    if inferred_country != "United States":
        return False
    # German segment listings often inherit venue country=Germany even when the
    # official ISIN is foreign; do not treat that default as issuer evidence.
    if country == "Germany" and exchange in GERMAN_LISTING_VENUE_EXCHANGES:
        return False
    return True


def reviewed_country_isin_override_listing_keys(
    rows: Iterable[dict[str, str]],
    metadata_updates: Iterable[dict[str, str]],
) -> set[tuple[str, str, str, str]]:
    """Return listing tuples whose current country and ISIN were both reviewed."""
    overrides: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
    for update in metadata_updates:
        if (
            update.get("field") in {"country", "isin"}
            and update.get("decision") == "update"
            and update.get("proposed_value", "").strip()
            and update.get("reason", "").strip()
        ):
            key = (update.get("ticker", "").strip().upper(), update.get("exchange", "").strip())
            overrides[key][update["field"]] = update.get("proposed_value", "").strip()

    reviewed: set[tuple[str, str, str, str]] = set()
    for row in rows:
        key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        evidence = overrides.get(key, {})
        isin = row.get("isin", "").strip().upper()
        country = row.get("country", "").strip()
        if evidence.get("country") == country and evidence.get("isin", "").upper() == isin:
            reviewed.add((*key, isin, country))
    return reviewed


def reconcile_depositary_issuer_countries(
    rows: list[dict[str, str]],
    official_depositary_listing_keys: set[tuple[str, str]],
    protected_listing_keys: set[tuple[str, str]] | None = None,
) -> list[dict[str, str]]:
    """Replace a depositary receipt's listing country with its issuer country.

    The match is intentionally conservative: the target must be identifiable as a
    depositary/foreign OTC line, and an exact normalized issuer name must resolve to
    one foreign country across valid non-US ISIN peers. Explicit review overrides win.
    """
    protected_listing_keys = protected_listing_keys or set()
    country_by_name = build_unique_foreign_issuer_country_lookup(rows)
    reconciled: list[dict[str, str]] = []
    corrected_countries_by_isin: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        listing_key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        country = country_by_name.get(normalized_compact(row.get("name", "")))
        if (
            listing_key not in protected_listing_keys
            and row.get("asset_type") == "Stock"
            and row.get("country") == "United States"
            and row.get("isin", "").startswith("US")
            and country
            and is_probable_foreign_depositary_listing(row, official_depositary_listing_keys)
        ):
            corrected = dict(row)
            corrected["country"] = country
            corrected["country_code"] = COUNTRY_TO_ISO.get(country, "")
            reconciled.append(corrected)
            isin = corrected.get("isin", "").strip().upper()
            if is_valid_isin(isin):
                corrected_countries_by_isin[isin].add(country)
        else:
            reconciled.append(row)

    unique_corrected_countries = {
        isin: next(iter(countries))
        for isin, countries in corrected_countries_by_isin.items()
        if len(countries) == 1
    }
    consistent_rows: list[dict[str, str]] = []
    for row in reconciled:
        listing_key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        country = unique_corrected_countries.get(row.get("isin", "").strip().upper())
        if (
            listing_key not in protected_listing_keys
            and row.get("asset_type") == "Stock"
            and country
            and row.get("country") != country
        ):
            corrected = dict(row)
            corrected["country"] = country
            corrected["country_code"] = COUNTRY_TO_ISO.get(country, "")
            consistent_rows.append(corrected)
        else:
            consistent_rows.append(row)
    return consistent_rows


def load_data():
    source_path = LISTINGS_CSV if LISTINGS_CSV.exists() else TICKERS_CSV
    with source_path.open(newline="") as handle:
        ticker_rows = list(csv.DictReader(handle))
    core_row_keys = {(row["ticker"], row["exchange"]) for row in ticker_rows}

    with ALIASES_CSV.open(newline="") as handle:
        alias_rows = list(csv.DictReader(handle))

    identifier_path = IDENTIFIERS_EXTENDED_CSV if IDENTIFIERS_EXTENDED_CSV.exists() else IDENTIFIERS_CSV
    with identifier_path.open(newline="") as handle:
        identifier_rows = list(csv.DictReader(handle))

    alias_type_lookup: dict[tuple[str, str], str] = {}
    extra_aliases: dict[str, list[str]] = defaultdict(list)
    for row in alias_rows:
        key = (row["ticker"], row["alias"])
        alias_type_lookup.setdefault(key, row["alias_type"])
        if row["alias_type"] == "exchange_ticker":
            extra_aliases[row["ticker"]].append(row["alias"])

    identifier_lookup: dict[tuple[str, str], dict[str, str]] = {}
    for row in identifier_rows:
        key = (row["ticker"], row.get("exchange", ""))
        identifier_lookup[key] = {"isin": row.get("isin", ""), "wkn": row.get("wkn", "")}

    ticker_rows = merge_supplemental_ticker_rows(ticker_rows)

    # Coverage-expansion listings flow through the full pipeline (so they appear in
    # listings.csv / core_listings.csv) but are demoted in the tickers.csv collision step.
    existing_keys = {(row["ticker"], row["exchange"]) for row in ticker_rows}
    for row in load_coverage_expansion_rows():
        if (row["ticker"], row["exchange"]) not in existing_keys:
            ticker_rows.append(row)
            existing_keys.add((row["ticker"], row["exchange"]))

    return ticker_rows, alias_type_lookup, extra_aliases, identifier_lookup, core_row_keys


def load_supplemental_ticker_rows() -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for path in (MASTERFILE_SUPPLEMENT_CSV, FINANCIALDATA_ISIN_SUPPLEMENT_CSV):
        if not path.exists():
            continue
        with path.open(newline="", encoding="utf-8") as handle:
            rows.extend(csv.DictReader(handle))
    return rows


def load_coverage_expansion_rows() -> list[dict[str, str]]:
    if not COVERAGE_EXPANSION_CSV.exists():
        return []
    with COVERAGE_EXPANSION_CSV.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


@lru_cache(maxsize=None)
def load_non_primary_listing_keys() -> frozenset[str]:
    """listing_keys (EXCHANGE::TICKER) of coverage-expansion rows that must never win a
    global ticker-symbol collision in the tickers.csv export."""
    return frozenset(
        f"{row['exchange']}::{row['ticker']}" for row in load_coverage_expansion_rows()
    )


def merge_ticker_row(base_row: dict[str, str], supplement_row: dict[str, str]) -> dict[str, str]:
    merged = dict(base_row)
    for field in ("name", "asset_type", "country", "country_code"):
        if not merged.get(field) and supplement_row.get(field):
            merged[field] = supplement_row[field]
    for field in ("sector", "isin"):
        if not merged.get(field) and supplement_row.get(field):
            merged[field] = supplement_row[field]
    merged_aliases = dedupe_keep_order(
        split_aliases(base_row.get("aliases", "")) + split_aliases(supplement_row.get("aliases", ""))
    )
    merged["aliases"] = "|".join(merged_aliases)
    return merged


def merge_supplemental_ticker_rows(base_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    supplemental_rows = load_supplemental_ticker_rows()
    tmx_official_aliases: dict[tuple[str, str, str], dict[str, str]] = {}
    for row in supplemental_rows:
        if row["exchange"] not in {"TSX", "TSXV"}:
            continue
        match = TMX_OFFICIAL_SERIES_TICKER_RE.fullmatch(row["ticker"])
        if not match:
            continue
        hyphenated_ticker = f"{match.group('root')}-{match.group('suffix')}"
        tmx_official_aliases[(hyphenated_ticker, row["exchange"], row["asset_type"])] = row

    merged_rows: dict[tuple[str, str], dict[str, str]] = {}
    for row in base_rows:
        candidate = dict(row)
        official_alias = tmx_official_aliases.get((candidate["ticker"], candidate["exchange"], candidate["asset_type"]))
        if official_alias and (
            not candidate.get("name")
            or not official_alias.get("name")
            or alias_matches_company(candidate["name"], official_alias["name"])
            or alias_matches_company(official_alias["name"], candidate["name"])
        ):
            candidate["ticker"] = official_alias["ticker"]
            if "listing_key" in candidate:
                candidate["listing_key"] = row_listing_key(candidate)
        key = (candidate["ticker"], candidate["exchange"])
        if key in merged_rows:
            merged_rows[key] = merge_ticker_row(merged_rows[key], candidate)
        else:
            merged_rows[key] = candidate

    for row in supplemental_rows:
        key = (row["ticker"], row["exchange"])
        if key in merged_rows:
            refresh = dict(row)
            refresh["country"] = ""
            refresh["country_code"] = ""
            merged_rows[key] = merge_ticker_row(merged_rows[key], refresh)
        else:
            merged_rows[key] = {
                "ticker": row["ticker"],
                "name": row["name"],
                "exchange": row["exchange"],
                "asset_type": row["asset_type"],
                "sector": row.get("sector", ""),
                "country": row.get("country", ""),
                "country_code": row.get("country_code", ""),
                "isin": row.get("isin", ""),
                "aliases": row.get("aliases", ""),
            }
    return list(merged_rows.values())


def load_review_overrides():
    remove_aliases: dict[tuple[str, str], set[str]] = defaultdict(set)
    metadata_updates: dict[tuple[str, str], dict[str, dict[str, str]]] = defaultdict(dict)
    drop_entries: set[tuple[str, str]] = set()

    if REVIEW_REMOVE_ALIASES_CSV.exists():
        with REVIEW_REMOVE_ALIASES_CSV.open(newline="") as handle:
            for row in csv.DictReader(handle):
                remove_aliases[(row["ticker"], row["exchange"])].add(row["alias"])

    if REVIEW_METADATA_UPDATES_CSV.exists():
        with REVIEW_METADATA_UPDATES_CSV.open(newline="") as handle:
            for row in csv.DictReader(handle):
                metadata_updates[(row["ticker"], row["exchange"])][row["field"]] = {
                    "decision": row["decision"],
                    "proposed_value": row.get("proposed_value", ""),
                }

    if REVIEW_DROP_ENTRIES_CSV.exists():
        with REVIEW_DROP_ENTRIES_CSV.open(newline="") as handle:
            for row in csv.DictReader(handle):
                drop_entries.add((row["ticker"], row["exchange"]))

    return remove_aliases, metadata_updates, drop_entries


def load_reviewed_transition_replacements() -> dict[tuple[str, str], tuple[str, str]]:
    """Map reviewed predecessor rows to the replacement that must already exist.

    A transition-specific drop stays dormant until its replacement reaches the
    rebuild inputs. This keeps ordinary rebuilds deterministic and prevents a
    reviewed future transition from creating a temporary coverage gap.
    """
    replacements: dict[tuple[str, str], tuple[str, str]] = {}
    if not REVIEW_LISTING_TRANSITIONS_CSV.exists():
        return replacements
    with REVIEW_LISTING_TRANSITIONS_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            old_exchange, separator, old_ticker = row.get("old_listing_key", "").partition("::")
            new_exchange, new_separator, new_ticker = row.get("new_listing_key", "").partition("::")
            if separator and new_separator and all((old_ticker, old_exchange, new_ticker, new_exchange)):
                replacements[(old_ticker, old_exchange)] = (new_ticker, new_exchange)
    return replacements


def load_reviewed_delisted_listing_keys() -> set[tuple[str, str]]:
    """Return listing keys with a reviewed ``delisted`` transition (no successor)."""

    delisted: set[tuple[str, str]] = set()
    if not REVIEW_LISTING_TRANSITIONS_CSV.exists():
        return delisted
    with REVIEW_LISTING_TRANSITIONS_CSV.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            old_exchange, separator, old_ticker = row.get("old_listing_key", "").partition("::")
            if (
                separator
                and old_ticker
                and old_exchange
                and row.get("event_type", "").strip() == "delisted"
                and not row.get("new_listing_key", "").strip()
            ):
                delisted.add((old_ticker, old_exchange))
    return delisted


def active_review_transition_drops(
    drop_entries: set[tuple[str, str]],
    cleaned_rows: list[dict[str, str]],
) -> set[tuple[str, str]]:
    """Activate transition drops only when the replacement survived cleaning.

    A replacement can itself be retired later by a reviewed ``delisted``
    transition (CMII -> IPXG, then IPXG delisted after the Elroy Air de-SPAC).
    The earlier predecessor must then stay dropped as well; otherwise the
    stale row comes back from coverage expansion once the replacement is gone.
    """
    replacements = load_reviewed_transition_replacements()
    surviving = {(row.get("ticker", ""), row.get("exchange", "")) for row in cleaned_rows}
    retired_replacements = (
        load_reviewed_delisted_listing_keys() & drop_entries
    ) - surviving
    return {
        key
        for key in drop_entries
        if key in replacements
        and (
            (
                replacements[key] in surviving
                and replacements[key] not in drop_entries
            )
            or replacements[key] in retired_replacements
        )
    }


def apply_input_metadata_overrides(
    row: dict[str, str],
    field_overrides: dict[str, dict[str, str]],
) -> dict[str, str]:
    updated = dict(row)
    for field, override in field_overrides.items():
        if field == "country_code":
            continue
        if field == "aliases":
            if override["decision"] == "clear":
                updated["aliases"] = []
            elif override["decision"] == "update":
                updated["aliases"] = split_aliases(override.get("proposed_value", ""))
            continue
        if field not in updated:
            continue
        if not should_apply_metadata_field_override(
            field,
            updated.get(field, ""),
            override.get("decision", ""),
            asset_type=updated.get("asset_type", ""),
        ):
            continue
        if override["decision"] == "clear":
            updated[field] = ""
        elif override["decision"] in {"update", "overwrite"}:
            updated[field] = override.get("proposed_value", "")
    return updated


def apply_output_metadata_overrides(
    row: dict[str, str],
    field_overrides: dict[str, dict[str, str]],
) -> dict[str, str]:
    updated = dict(row)
    for field, override in field_overrides.items():
        if field == "country_code":
            if override["decision"] == "clear":
                updated["country_code"] = ""
            elif override["decision"] == "update":
                updated["country_code"] = override.get("proposed_value", "")
            continue
        if field == "aliases":
            if override["decision"] == "clear":
                updated["aliases"] = []
            elif override["decision"] == "update":
                updated["aliases"] = split_aliases(override.get("proposed_value", ""))
            continue
        if field not in updated:
            continue
        if not should_apply_metadata_field_override(
            field,
            updated.get(field, ""),
            override.get("decision", ""),
            asset_type=updated.get("asset_type", ""),
        ):
            continue
        if override["decision"] == "clear":
            updated[field] = ""
        elif override["decision"] in {"update", "overwrite"}:
            updated[field] = override.get("proposed_value", "")

    inferred_country = country_from_isin(updated.get("isin", ""))
    if inferred_country and (not updated.get("country") or not updated.get("country_code")):
        updated["country"] = inferred_country
        updated["country_code"] = COUNTRY_TO_ISO.get(inferred_country, "")
    elif "country" in field_overrides and "country_code" not in field_overrides:
        updated["country_code"] = COUNTRY_TO_ISO.get(updated["country"], "")
    return updated


def apply_review_alias_removals(aliases: list[str], removals: set[str]) -> list[str]:
    if not removals:
        return aliases
    return [alias for alias in aliases if alias not in removals]


def reviewed_metadata_alias_overrides(
    field_overrides: dict[str, dict[str, str]],
) -> list[str]:
    override = field_overrides.get("aliases", {})
    if override.get("decision") != "update":
        return []
    return split_aliases(override.get("proposed_value", ""))


def merge_reviewed_metadata_aliases(
    aliases: list[str],
    field_overrides: dict[str, dict[str, str]],
) -> list[str]:
    protected = reviewed_metadata_alias_overrides(field_overrides)
    if not protected:
        return aliases
    merged = dedupe_keep_order([*aliases, *protected])
    return merged


def apply_listing_wkn_from_extended_identifier(
    row: dict[str, str],
    identifier: dict[str, str] | None,
) -> dict[str, str]:
    """Copy a WKN onto a listing only when it still belongs to that listing's ISIN.

    Compatibility exports read identifiers_extended before enrich_global_identifiers
    applies its stale-ISIN guard. Copying the WKN unconditionally leaves it in
    identifiers.csv and the alias files for one rebuild after the listing ISIN
    changes. The next rebuild, reading the cleared extended row, then deletes it.
    """

    identifier = identifier or {}
    wkn = identifier.get("wkn", "")
    if wkn and not extended_identifiers_match_listing_isin(row.get("isin", ""), identifier.get("isin", "")):
        row["aliases"] = [alias for alias in row.get("aliases", []) if alias != wkn]
        wkn = ""
    row["wkn"] = wkn
    return row


def cleaned_rows():
    ticker_rows, alias_type_lookup, extra_aliases, identifier_lookup, core_row_keys = load_data()
    review_alias_removals, review_metadata_updates, review_drop_entries = load_review_overrides()
    transition_predecessors = set(load_reviewed_transition_replacements())
    unconditional_review_drops = review_drop_entries - transition_predecessors
    official_isin_fallbacks = load_active_official_isin_fallbacks()
    official_sector_fallbacks = load_active_official_sector_fallbacks()
    official_depositary_listing_keys = load_active_official_depositary_listing_keys()

    prepared_rows: list[dict[str, str]] = []
    for row in ticker_rows:
        row_key = (row["ticker"], row["exchange"])
        if row_key in unconditional_review_drops:
            continue
        metadata_overrides = review_metadata_updates.get(row_key, {})
        merged = normalize_input_row(row)
        merged = apply_input_metadata_overrides(merged, metadata_overrides)
        merged = apply_official_listing_asset_type(merged, metadata_overrides)
        prepared_rows.append(merged)

    prepared_rows = apply_official_exchange_corrections(prepared_rows)
    # A reviewed drop can target the corrected canonical venue while the stored
    # input still carries a stale venue (for example NYSE MKT -> NYSE). Enforce
    # unconditional drops again after official venue correction so the
    # correction cannot resurrect an explicitly removed listing.
    prepared_rows = [
        row
        for row in prepared_rows
        if (row["ticker"], row["exchange"]) not in unconditional_review_drops
    ]
    prepared_rows = drop_stale_tmx_etf_duplicates(prepared_rows)
    stock_base_name_index = build_stock_base_name_index(prepared_rows)
    stock_name_lookup = build_stock_name_lookup(prepared_rows)
    # Include reviewed metadata and official corrections so unique-name ISIN copies are
    # stable across consecutive rebuilds (fixed point for automation backfill PRs).
    unique_name_source_rows = [normalize_input_row(dict(row)) for row in prepared_rows]
    unique_name_isin_fallbacks = build_unique_name_isin_fallbacks(unique_name_source_rows)
    ticker_name_isins = same_ticker_name_isins(unique_name_source_rows)

    base_rows: list[dict[str, str]] = []
    for row in prepared_rows:
        row_key = (row["ticker"], row["exchange"])
        if should_exclude_row(row, stock_base_name_index, stock_name_lookup):
            continue
        merged_aliases = split_aliases(row["aliases"])
        identifier = None
        if row_key in core_row_keys:
            merged_aliases.extend(extra_aliases.get(row["ticker"], []))
            identifier = identifier_lookup.get(row_key) or identifier_lookup.get((row["ticker"], ""))
        alias_removals = review_alias_removals.get(row_key, set())
        if identifier and identifier["wkn"]:
            merged_aliases.append(identifier["wkn"])
        if alias_removals:
            merged_aliases = apply_review_alias_removals(merged_aliases, alias_removals)
        merged = dict(row)
        if "isin" not in review_metadata_updates.get(row_key, {}):
            official_isin = official_isin_fallbacks.get((row["ticker"], row["exchange"], row["asset_type"]), "")
            inferred_country = country_from_isin(official_isin)
            unreviewed_foreign_otc_us_isin = bool(
                row.get("exchange") == "OTC"
                and inferred_country == "United States"
                and merged.get("country")
                and merged.get("country") != "United States"
            )
            if unreviewed_foreign_otc_us_isin:
                official_isin = ""
            # A current directory snapshot may expose a corporate action, ticker
            # reuse, or a new security line. Only fill a missing identifier here;
            # replacements of an existing ISIN require the reviewed metadata path.
            if official_isin and not merged.get("isin"):
                merged["isin"] = official_isin
                inferred_country = country_from_isin(official_isin)
                preserve_depositary_domicile = should_preserve_depositary_domicile(
                    row_key,
                    country=merged.get("country", ""),
                    inferred_country=inferred_country,
                    exchange=row.get("exchange", ""),
                    official_depositary_listing_keys=official_depositary_listing_keys,
                )
                if inferred_country and not preserve_depositary_domicile:
                    merged["country"] = inferred_country
                    merged["country_code"] = COUNTRY_TO_ISO.get(inferred_country, "")
        if not merged.get("isin") and "isin" not in review_metadata_updates.get(row_key, {}):
            merged["isin"] = unique_name_isin_for_row(
                row,
                unique_name_isin_fallbacks,
                ticker_name_isins,
                unique_name_source_rows=unique_name_source_rows,
            )
        sector_overridden = any(
            field in review_metadata_updates.get(row_key, {})
            for field in ("sector", "stock_sector", "etf_category")
        )
        if (
            not sector_overridden
            and not (merged.get("sector") or merged.get("stock_sector") or merged.get("etf_category"))
        ):
            merged["sector"] = official_sector_fallbacks.get(
                (row["ticker"], row["exchange"], row["asset_type"]),
                "",
            )
        merged["aliases"] = merged_aliases
        base_rows.append(merged)

    base_rows = cleanse_conflicting_isin_rows(base_rows)

    alias_context = build_alias_context(base_rows, identifier_lookup)

    output_rows: list[dict[str, str]] = []
    for row in base_rows:
        row_key = (row["ticker"], row["exchange"])
        aliases = dedupe_keep_order([row["name"], *row["aliases"]])
        identifier = identifier_lookup.get(row_key) or identifier_lookup.get((row["ticker"], ""), {"wkn": ""})
        wkns = {identifier["wkn"]} if identifier.get("wkn") else set()
        if is_namespace_collision_row(row, aliases, wkns):
            continue
        isin, aliases = clean_aliases(row, aliases, wkns, alias_context)
        country = row["country"]
        inferred_country = country_from_isin(isin) if isin else None
        preserve_depositary_domicile = should_preserve_depositary_domicile(
            row_key,
            country=country,
            inferred_country=inferred_country,
            exchange=row.get("exchange", ""),
            official_depositary_listing_keys=official_depositary_listing_keys,
        )
        if inferred_country and not preserve_depositary_domicile:
            country = inferred_country

        output_row = {
            "ticker": row["ticker"],
            "name": repair_mojibake_text(row["name"]).strip(),
            "exchange": row["exchange"],
            "asset_type": row["asset_type"],
            "sector": normalize_sector(row.get("sector", ""), row["asset_type"]),
            "stock_sector": normalize_sector(row.get("stock_sector", ""), "Stock"),
            "etf_category": normalize_sector(row.get("etf_category", ""), "ETF"),
            "country": country,
            "country_code": COUNTRY_TO_ISO.get(country, ""),
            "isin": isin,
            "aliases": aliases,
            "wkn": identifier.get("wkn", ""),
        }
        metadata_overrides = review_metadata_updates.get((row["ticker"], row["exchange"]), {})
        output_row = apply_output_metadata_overrides(
            output_row,
            metadata_overrides,
        )
        _, output_aliases = clean_aliases(output_row, output_row.get("aliases", []), wkns, alias_context)
        output_aliases = merge_reviewed_metadata_aliases(output_aliases, metadata_overrides)
        output_aliases = apply_review_alias_removals(output_aliases, review_alias_removals.get(row_key, set()))
        output_row["aliases"] = output_aliases
        output_row = apply_listing_wkn_from_extended_identifier(output_row, identifier)
        output_rows.append(
            with_sector_model_fields(
                output_row
            )
        )

    protected_country_listing_keys = {
        row_key
        for row_key, overrides in review_metadata_updates.items()
        if "country" in overrides or "country_code" in overrides
    }
    output_rows = reconcile_depositary_issuer_countries(
        output_rows,
        load_active_official_depositary_listing_keys(),
        protected_country_listing_keys,
    )
    active_transition_drops = active_review_transition_drops(review_drop_entries, output_rows)
    output_rows = [
        row
        for row in output_rows
        if (row.get("ticker", ""), row.get("exchange", "")) not in active_transition_drops
    ]
    # Drop reviewed transition predecessors before alias dedup so tied cross-entity
    # collisions (e.g. US vs UCITS VPN) do not strip name aliases from survivors.
    output_rows = drop_duplicate_ticker_aliases(output_rows)
    return sorted(output_rows, key=lambda row: row["ticker"]), alias_type_lookup


def duplicate_alias_owner_score(row: dict[str, str], alias: str) -> int:
    score = 0
    if row.get("exchange") in OTC_EXCHANGES:
        score -= 30
    else:
        score += 10
    if row.get("asset_type") == "Stock":
        score += 5
    if normalize_alias_text(row.get("name", "")).lower() == alias:
        score += 40
    if strip_legal_alias_suffixes(normalize_alias_text(row.get("name", "")).lower()) == alias:
        score += 30
    if row.get("exchange") in {
        "XETRA",
        "LSE",
        "Euronext",
        "SIX",
        "NYSE",
        "NASDAQ",
        "NYSE ARCA",
        "BATS",
        "TSX",
        "TSE",
    }:
        score += 3
    return score


def allowed_duplicate_alias_rows(entries: list[tuple[int, dict[str, str]]], alias: str) -> set[int]:
    def entity_key(row: dict[str, str]) -> str:
        return f"isin:{alias_identity_isin(row['isin'])}" if row.get("isin") else f"ticker:{row['ticker']}"

    entity_keys = {entity_key(row) for _, row in entries}
    if len(entity_keys) <= 1:
        return {index for index, _ in entries}

    # Keep the legacy path for stocks and mixed ETF/stock aliases. Those require a separate
    # Validator-reviewed change; this curation workstream owns ETF rows only.
    if any(row.get("asset_type") != "ETF" for _, row in entries):
        scored_rows = [(duplicate_alias_owner_score(row, alias), index) for index, row in entries]
        scored_rows.sort(reverse=True)
        if len(scored_rows) < 2 or scored_rows[0][0] <= scored_rows[1][0]:
            return set()
        return {scored_rows[0][1]}

    # ETF entities compete, not rows: two listings of the same fund (same ISIN) with equal
    # scores must not tie each other out when no other entity scores as high.
    scored = [(duplicate_alias_owner_score(row, alias), index, entity_key(row)) for index, row in entries]
    best_by_entity: dict[str, int] = {}
    for score, _, entity in scored:
        best_by_entity[entity] = max(score, best_by_entity.get(entity, score))
    ranked = sorted(best_by_entity.values(), reverse=True)
    if ranked[0] <= ranked[1]:
        return set()
    top = ranked[0]
    return {index for score, index, _ in scored if score == top}


def drop_duplicate_ticker_aliases(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    alias_to_entries: dict[str, list[tuple[int, dict[str, str]]]] = defaultdict(list)
    for index, row in enumerate(rows):
        for alias in row.get("aliases", []):
            normalized = normalize_alias_text(alias).lower()
            if normalized:
                alias_to_entries[normalized].append((index, row))

    allowed_by_alias = {
        alias: allowed_duplicate_alias_rows(entries, alias)
        for alias, entries in alias_to_entries.items()
        if len({index for index, _ in entries}) > 1
    }
    if not allowed_by_alias:
        return rows

    cleaned_rows: list[dict[str, str]] = []
    for index, row in enumerate(rows):
        cleaned = dict(row)
        cleaned["aliases"] = [
            alias
            for alias in row.get("aliases", [])
            if index in allowed_by_alias.get(normalize_alias_text(alias).lower(), {index})
        ]
        cleaned_rows.append(cleaned)
    return cleaned_rows


def cleanse_conflicting_isin_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    rows_by_isin: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        if row.get("isin"):
            rows_by_isin[row["isin"]].append(row)

    for isin, peers in rows_by_isin.items():
        issuer_families = {
            tuple(sorted(normalize_tokens(peer["name"]))) or (normalized_compact(peer["name"]),)
            for peer in peers
        }
        if len(peers) < 2 or len(issuer_families) < 2:
            continue

        inferred_country = country_from_isin(isin)
        for row in peers:
            cleaned_aliases: list[str] = []
            contaminated = False
            aliases_changed = False
            for alias in row["aliases"]:
                matches_own = alias_matches_company(alias, row["name"])
                matches_peer = any(
                    alias_matches_company(alias, peer["name"]) for peer in peers if peer is not row
                )
                if (
                    not matches_own
                    and not matches_peer
                    and not is_trusted_non_lexical_alias(alias, row["name"])
                    and not looks_like_identifier(alias, set(), isin)
                ):
                    aliases_changed = True
                    continue
                if matches_peer and not matches_own:
                    contaminated = True
                    aliases_changed = True
                    continue
                cleaned_aliases.append(alias)

            if aliases_changed:
                row["aliases"] = cleaned_aliases

            if not contaminated:
                continue

            row["isin"] = ""
            if inferred_country and row.get("country") == inferred_country:
                row["country"] = ""
                row["country_code"] = ""

    return rows


def has_exact_same_exchange_official_reference(
    row: dict[str, str],
    reference_rows: dict[tuple[str, str], tuple[dict[str, str], ...]],
) -> bool:
    candidates = reference_rows.get((row["ticker"], row["asset_type"]), ())
    return any(candidate.get("exchange") == row["exchange"] for candidate in candidates)


def drop_stale_tmx_etf_duplicates(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    reference_rows = load_active_official_reference_rows()
    if not reference_rows:
        return rows

    grouped: dict[tuple[str, str], list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        if row.get("asset_type") != "ETF" or row.get("exchange") not in {"TSX", "TSXV"}:
            continue
        fingerprint = row_name_fingerprint(row) or normalized_compact(row.get("name", ""))
        if not fingerprint:
            continue
        grouped[(row["exchange"], fingerprint)].append(row)

    stale_listing_keys: set[str] = set()
    for peers in grouped.values():
        if len(peers) < 2:
            continue
        exact_official_peers = [
            row for row in peers if has_exact_same_exchange_official_reference(row, reference_rows)
        ]
        if not exact_official_peers:
            continue
        official_tickers = {row["ticker"] for row in exact_official_peers}
        for row in peers:
            if row in exact_official_peers:
                continue
            ticker = row.get("ticker", "")
            # Share-class suffixes (.B, .U, .V, ...) are distinct listings, not
            # stale ticker reuse. Vanished TMX classes stay until evidenced.
            if any(ticker.startswith(f"{official}.") for official in official_tickers):
                continue
            stale_listing_keys.add(row_listing_key(row))

    return [row for row in rows if row_listing_key(row) not in stale_listing_keys]


def build_alias_rows(rows: list[dict[str, str]], alias_type_lookup: dict[tuple[str, str], str]):
    alias_rows: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        wkns = {row["wkn"]} if row["wkn"] else set()
        all_aliases = []
        if row["isin"]:
            all_aliases.append((row["isin"], "isin"))
        if row["wkn"]:
            all_aliases.append((row["wkn"], "wkn"))
        for alias in row["aliases"]:
            if is_reviewed_historical_symbol_alias(alias, row.get("name", "")):
                alias_type = "exchange_ticker"
            elif is_numeric_exchange_alias(row, alias, wkns, row["isin"]):
                alias_type = "exchange_ticker"
            elif (row["ticker"], alias) in alias_type_lookup:
                alias_type = alias_type_lookup[(row["ticker"], alias)]
            elif alias in wkns:
                alias_type = "wkn"
            elif EXCHANGE_TICKER_RE.match(alias):
                alias_type = "exchange_ticker"
            else:
                alias_type = "name"
            all_aliases.append((alias, alias_type))

        for alias, alias_type in all_aliases:
            key = (row["ticker"], alias)
            if key in seen:
                continue
            seen.add(key)
            alias_rows.append({"ticker": row["ticker"], "alias": alias, "alias_type": alias_type})
    return alias_rows


def build_core_alias_rows(rows: list[dict[str, str]], alias_type_lookup: dict[tuple[str, str], str]) -> list[dict[str, str]]:
    alias_rows: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        listing_key = row_listing_key(row)
        wkns = {row["wkn"]} if row["wkn"] else set()
        all_aliases = []
        if row["isin"]:
            all_aliases.append((row["isin"], "isin"))
        if row["wkn"]:
            all_aliases.append((row["wkn"], "wkn"))
        for alias in row["aliases"]:
            if is_reviewed_historical_symbol_alias(alias, row.get("name", "")):
                alias_type = "exchange_ticker"
            elif is_numeric_exchange_alias(row, alias, wkns, row["isin"]):
                alias_type = "exchange_ticker"
            elif (row["ticker"], alias) in alias_type_lookup:
                alias_type = alias_type_lookup[(row["ticker"], alias)]
            elif alias in wkns:
                alias_type = "wkn"
            elif EXCHANGE_TICKER_RE.match(alias):
                alias_type = "exchange_ticker"
            else:
                alias_type = "name"
            all_aliases.append((alias, alias_type))

        for alias, alias_type in all_aliases:
            key = (listing_key, alias)
            if key in seen:
                continue
            seen.add(key)
            alias_rows.append(
                {
                    "listing_key": listing_key,
                    "ticker": row["ticker"],
                    "exchange": row["exchange"],
                    "alias": alias,
                    "alias_type": alias_type,
                }
            )
    return alias_rows


def build_identifier_rows(rows: list[dict[str, str]]):
    return [{"ticker": row["ticker"], "isin": row["isin"], "wkn": row["wkn"]} for row in rows]


def write_csv(path: Path, fieldnames: list[str], rows: Iterable[dict[str, str]]):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


VERSION_FILE = ROOT / "VERSION"


@lru_cache(maxsize=None)
def get_version() -> str:
    return VERSION_FILE.read_text(encoding="utf-8").strip()


def export_built_at(path: Path, payload_key: str, payload: list[dict[str, Any]], total_key: str, total: int) -> str:
    fallback = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if not path.exists():
        return fallback
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return fallback

    meta = existing.get("_meta", {})
    if (
        meta.get("version") == get_version()
        and meta.get(total_key) == total
        and existing.get(payload_key) == payload
        and meta.get("built_at")
    ):
        return str(meta["built_at"])
    return fallback


def write_json(rows: list[dict[str, str]]):
    payload = [
        {
            "ticker": row["ticker"],
            "name": row["name"],
            "exchange": row["exchange"],
            "asset_type": row["asset_type"],
            "stock_sector": row["stock_sector"],
            "etf_category": row["etf_category"],
            "country": row["country"],
            "country_code": row["country_code"],
            "isin": row["isin"],
            "aliases": row["aliases"],
        }
        for row in rows
    ]
    meta = {
        "version": get_version(),
        "built_at": export_built_at(TICKERS_JSON, "tickers", payload, "total_tickers", len(rows)),
        "total_tickers": len(rows),
    }
    envelope = {"_meta": meta, "tickers": payload}
    TICKERS_JSON.write_text(
        json.dumps(envelope, separators=(",", ":")),
        encoding="utf-8",
    )


def write_core_listings_json(rows: list[dict[str, str]]):
    meta = {
        "version": get_version(),
        "built_at": export_built_at(CORE_LISTINGS_JSON, "core_listings", rows, "total_core_listings", len(rows)),
        "total_core_listings": len(rows),
    }
    envelope = {"_meta": meta, "core_listings": rows}
    CORE_LISTINGS_JSON.write_text(
        json.dumps(envelope, separators=(",", ":")),
        encoding="utf-8",
    )


def build_listing_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    return [
        {
            "listing_key": row_listing_key(row),
            "ticker": row["ticker"],
            "exchange": row["exchange"],
            "name": row["name"],
            "asset_type": row["asset_type"],
            "stock_sector": row["stock_sector"],
            "etf_category": row["etf_category"],
            "country": row["country"],
            "country_code": row["country_code"],
            "isin": row["isin"],
            "aliases": "|".join(row["aliases"]),
        }
        for row in rows
    ]


def build_core_listing_export_rows(
    core_rows: list[dict[str, str]],
    instrument_scope_rows: list[dict[str, str]],
) -> list[dict[str, str]]:
    scope_by_key = {row["listing_key"]: row for row in instrument_scope_rows}
    result: list[dict[str, str]] = []
    for row in core_rows:
        listing_key = row_listing_key(row)
        scope = scope_by_key.get(listing_key, {})
        result.append(
            {
                "listing_key": listing_key,
                "ticker": row["ticker"],
                "exchange": row["exchange"],
                "name": row["name"],
                "asset_type": row["asset_type"],
                "stock_sector": row["stock_sector"],
                "etf_category": row["etf_category"],
                "country": row["country"],
                "country_code": row["country_code"],
                "isin": row["isin"],
                "aliases": "|".join(row["aliases"]),
                "instrument_group_key": scope.get("instrument_group_key", row.get("isin", "") or listing_key),
                "scope_reason": scope.get("scope_reason", PRIMARY_LISTING_MISSING_ISIN_SCOPE_REASON if not row.get("isin") else "primary_listing"),
            }
        )
    return result


def write_db(
    rows: list[dict[str, str]],
    listing_rows: list[dict[str, str]],
    alias_rows: list[dict[str, str]],
    core_listing_rows: list[dict[str, str]] | None = None,
    core_alias_rows: list[dict[str, str]] | None = None,
    cross_listing_rows: list[dict[str, str]] | None = None,
    instrument_scope_rows: list[dict[str, str]] | None = None,
):
    if TICKERS_DB.exists():
        TICKERS_DB.unlink()
    conn = sqlite3.connect(TICKERS_DB)
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.executescript(
            """
            CREATE TABLE tickers (
                ticker TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                exchange TEXT NOT NULL,
                asset_type TEXT NOT NULL,
                stock_sector TEXT DEFAULT '',
                etf_category TEXT DEFAULT '',
                country TEXT DEFAULT '',
                country_code TEXT DEFAULT '',
                isin TEXT DEFAULT ''
            );

            CREATE TABLE listings (
                listing_key TEXT PRIMARY KEY,
                ticker TEXT NOT NULL,
                exchange TEXT NOT NULL,
                name TEXT NOT NULL,
                asset_type TEXT NOT NULL,
                stock_sector TEXT DEFAULT '',
                etf_category TEXT DEFAULT '',
                country TEXT DEFAULT '',
                country_code TEXT DEFAULT '',
                isin TEXT DEFAULT '',
                aliases TEXT DEFAULT ''
            );

            CREATE TABLE core_listings (
                listing_key TEXT PRIMARY KEY,
                ticker TEXT NOT NULL,
                exchange TEXT NOT NULL,
                name TEXT NOT NULL,
                asset_type TEXT NOT NULL,
                stock_sector TEXT DEFAULT '',
                etf_category TEXT DEFAULT '',
                country TEXT DEFAULT '',
                country_code TEXT DEFAULT '',
                isin TEXT DEFAULT '',
                aliases TEXT DEFAULT '',
                instrument_group_key TEXT NOT NULL,
                scope_reason TEXT NOT NULL
            );

            CREATE TABLE aliases (
                ticker TEXT NOT NULL,
                alias TEXT NOT NULL,
                alias_type TEXT NOT NULL,
                PRIMARY KEY (ticker, alias),
                FOREIGN KEY (ticker) REFERENCES tickers(ticker) ON DELETE CASCADE
            );

            CREATE TABLE core_aliases (
                listing_key TEXT NOT NULL,
                ticker TEXT NOT NULL,
                exchange TEXT NOT NULL,
                alias TEXT NOT NULL,
                alias_type TEXT NOT NULL,
                PRIMARY KEY (listing_key, alias),
                FOREIGN KEY (listing_key) REFERENCES core_listings(listing_key) ON DELETE CASCADE
            );

            CREATE TABLE cross_listings (
                isin TEXT NOT NULL,
                listing_key TEXT NOT NULL,
                ticker TEXT NOT NULL,
                exchange TEXT NOT NULL,
                is_primary INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (isin, listing_key),
                FOREIGN KEY (listing_key) REFERENCES listings(listing_key) ON DELETE CASCADE
            );

            CREATE TABLE instrument_scopes (
                listing_key TEXT PRIMARY KEY,
                ticker TEXT NOT NULL,
                exchange TEXT NOT NULL,
                asset_type TEXT NOT NULL,
                isin TEXT DEFAULT '',
                instrument_group_key TEXT NOT NULL,
                instrument_scope TEXT NOT NULL,
                scope_reason TEXT NOT NULL,
                primary_listing_key TEXT NOT NULL,
                FOREIGN KEY (listing_key) REFERENCES listings(listing_key) ON DELETE CASCADE
            );

            CREATE INDEX idx_aliases_alias ON aliases(alias);
            CREATE INDEX idx_core_aliases_alias ON core_aliases(alias);
            CREATE INDEX idx_listings_ticker ON listings(ticker);
            CREATE INDEX idx_listings_exchange ON listings(exchange);
            CREATE INDEX idx_listings_isin ON listings(isin);
            CREATE INDEX idx_listings_stock_sector ON listings(stock_sector);
            CREATE INDEX idx_listings_etf_category ON listings(etf_category);
            CREATE INDEX idx_core_listings_ticker ON core_listings(ticker);
            CREATE INDEX idx_core_listings_exchange ON core_listings(exchange);
            CREATE INDEX idx_core_listings_isin ON core_listings(isin);
            CREATE INDEX idx_core_listings_group_key ON core_listings(instrument_group_key);
            CREATE INDEX idx_tickers_exchange ON tickers(exchange);
            CREATE INDEX idx_tickers_isin ON tickers(isin);
            CREATE INDEX idx_tickers_stock_sector ON tickers(stock_sector);
            CREATE INDEX idx_tickers_etf_category ON tickers(etf_category);
            CREATE INDEX idx_cross_listings_isin ON cross_listings(isin);
            CREATE INDEX idx_instrument_scopes_scope ON instrument_scopes(instrument_scope);
            CREATE INDEX idx_instrument_scopes_group_key ON instrument_scopes(instrument_group_key);
            """
        )
        conn.executemany(
            """
            INSERT INTO tickers (
                ticker, name, exchange, asset_type, stock_sector, etf_category,
                country, country_code, isin
            )
            VALUES (
                :ticker, :name, :exchange, :asset_type, :stock_sector, :etf_category,
                :country, :country_code, :isin
            )
            """,
            rows,
        )
        conn.executemany(
            """
            INSERT INTO listings (
                listing_key, ticker, exchange, name, asset_type, stock_sector, etf_category,
                country, country_code, isin, aliases
            )
            VALUES (
                :listing_key, :ticker, :exchange, :name, :asset_type, :stock_sector, :etf_category,
                :country, :country_code, :isin, :aliases
            )
            """,
            listing_rows,
        )
        conn.executemany(
            """
            INSERT INTO aliases (ticker, alias, alias_type)
            VALUES (:ticker, :alias, :alias_type)
            """,
            alias_rows,
        )
        if core_listing_rows:
            conn.executemany(
                """
                INSERT INTO core_listings (
                    listing_key, ticker, exchange, name, asset_type, stock_sector, etf_category,
                    country, country_code, isin, aliases, instrument_group_key, scope_reason
                )
                VALUES (
                    :listing_key, :ticker, :exchange, :name, :asset_type, :stock_sector, :etf_category,
                    :country, :country_code, :isin, :aliases, :instrument_group_key, :scope_reason
                )
                """,
                core_listing_rows,
            )
        if core_alias_rows:
            conn.executemany(
                """
                INSERT INTO core_aliases (listing_key, ticker, exchange, alias, alias_type)
                VALUES (:listing_key, :ticker, :exchange, :alias, :alias_type)
                """,
                core_alias_rows,
            )
        if cross_listing_rows:
            conn.executemany(
                """
                INSERT INTO cross_listings (isin, listing_key, ticker, exchange, is_primary)
                VALUES (:isin, :listing_key, :ticker, :exchange, :is_primary)
                """,
                cross_listing_rows,
            )
        if instrument_scope_rows:
            conn.executemany(
                """
                INSERT INTO instrument_scopes (
                    listing_key, ticker, exchange, asset_type, isin, instrument_group_key,
                    instrument_scope, scope_reason, primary_listing_key
                )
                VALUES (
                    :listing_key, :ticker, :exchange, :asset_type, :isin, :instrument_group_key,
                    :instrument_scope, :scope_reason, :primary_listing_key
                )
                """,
                instrument_scope_rows,
            )
        conn.commit()
    finally:
        conn.close()


def write_parquet(rows: list[dict[str, str]]):
    frame = pd.DataFrame(
        [
            {
                "ticker": row["ticker"],
                "name": row["name"],
                "exchange": row["exchange"],
                "asset_type": row["asset_type"],
                "stock_sector": row["stock_sector"],
                "etf_category": row["etf_category"],
                "country": row["country"],
                "country_code": row["country_code"],
                "isin": row["isin"],
                "aliases": row["aliases"],
            }
            for row in rows
        ]
    )
    schema = pa.schema(
        [
            ("ticker", pa.large_string()),
            ("name", pa.large_string()),
            ("exchange", pa.large_string()),
            ("asset_type", pa.large_string()),
            ("stock_sector", pa.large_string()),
            ("etf_category", pa.large_string()),
            ("country", pa.large_string()),
            ("country_code", pa.large_string()),
            ("isin", pa.large_string()),
            ("aliases", pa.list_(pa.string())),
        ]
    )
    table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    pq.write_table(table, TICKERS_PARQUET)


def write_core_listings_parquet(rows: list[dict[str, str]]):
    frame = pd.DataFrame(rows)
    schema = pa.schema(
        [
            ("listing_key", pa.large_string()),
            ("ticker", pa.large_string()),
            ("exchange", pa.large_string()),
            ("name", pa.large_string()),
            ("asset_type", pa.large_string()),
            ("stock_sector", pa.large_string()),
            ("etf_category", pa.large_string()),
            ("country", pa.large_string()),
            ("country_code", pa.large_string()),
            ("isin", pa.large_string()),
            ("aliases", pa.large_string()),
            ("instrument_group_key", pa.large_string()),
            ("scope_reason", pa.large_string()),
        ]
    )
    table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    pq.write_table(table, CORE_LISTINGS_PARQUET)


# ---------------------------------------------------------------------------
# Cross-listings
# ---------------------------------------------------------------------------
# Exchange-to-ISIN-prefix mapping for detecting "home" exchange.
EXCHANGE_ISIN_PREFIX: dict[str, str] = {
    "AMS": "NL", "ASX": "AU", "ATHEX": "GR", "B3": "BR", "BCBA": "AR",
    "BME": "ES", "BMV": "MX", "Borsa Italiana": "IT", "BSE_BW": "BW", "BSE_HU": "HU", "BVB": "RO",
    "BVC": "CO", "BVL": "PT", "Bursa": "MY", "CPH": "DK", "CSE_LK": "LK", "CSE_MA": "MA",
    "DSE_TZ": "TZ", "EGX": "EG", "Euronext": "FR", "GSE": "GH", "HEL": "FI",
    "HNX": "VN", "HOSE": "VN", "ICE_IS": "IS", "IDX": "ID", "ISE": "IE", "JSE": "ZA",
    "KOSDAQ": "KR", "KRX": "KR", "LSE": "GB", "LUSE": "ZM", "MSE_MW": "MW",
    "NASDAQ": "US", "NEO": "CA", "NGX": "NG", "NSE_KE": "KE",
    "NYSE": "US", "NYSE ARCA": "US", "NYSE MKT": "US", "NYSEARCH": "US",
    "OSL": "NO", "PSE": "PH", "PSE_CZ": "CZ", "PSX": "PK", "RSE": "RW",
    "SEM": "MU", "SET": "TH", "SIX": "CH", "SSE": "CN", "SSE_CL": "CL",
    "STO": "SE", "SZSE": "CN", "TASE": "IL", "TPEX": "TW", "TSX": "CA",
    "TSXV": "CA", "TWSE": "TW", "UPCOM": "VN", "USE_UG": "UG", "VSE": "AT", "WSE": "PL",
    "XETRA": "DE", "ZSE": "HR", "ZSE_ZW": "ZW",
}
# Preference order: home exchange first, then major exchanges, then rest.
EXCHANGE_RANK: dict[str, int] = {
    "NYSE": 1, "NASDAQ": 2, "NYSE ARCA": 3, "LSE": 4, "XETRA": 5,
    "Euronext Paris": 6, "Euronext Amsterdam": 7, "TSX": 8, "ASX": 9,
    "HKEX": 10, "TSE": 11, "KRX": 12, "SSE": 13, "SZSE": 14, "B3": 15,
}


@lru_cache(maxsize=None)
def load_primary_listing_overrides() -> dict[str, str]:
    if not PRIMARY_LISTING_OVERRIDES_CSV.exists():
        return {}
    with PRIMARY_LISTING_OVERRIDES_CSV.open(newline="", encoding="utf-8") as handle:
        return {
            row["isin"].strip().upper(): row["listing_key"].strip()
            for row in csv.DictReader(handle)
            if row.get("isin", "").strip() and row.get("listing_key", "").strip()
        }


def cross_listing_sort_key(isin: str, row: dict[str, str]) -> tuple[int, int, int, str, str]:
    exchange = row["exchange"]
    is_reviewed_primary = 1 if load_primary_listing_overrides().get(isin) == row_listing_key(row) else 0
    is_home = 1 if EXCHANGE_ISIN_PREFIX.get(exchange) == isin[:2] else 0
    rank = EXCHANGE_RANK.get(exchange, 99)
    return (-is_reviewed_primary, -is_home, rank, row["ticker"], exchange)


def primary_ticker_collision_sort_key(row: dict[str, str]) -> tuple[int, int, int, str, str]:
    isin = row.get("isin", "")
    exchange = row["exchange"]
    is_home = 1 if isin and EXCHANGE_ISIN_PREFIX.get(exchange) == isin[:2] else 0
    has_isin = 1 if isin else 0
    rank = EXCHANGE_RANK.get(exchange, 99)
    return (-is_home, -has_isin, rank, exchange, row["name"])


def build_core_security_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    """Return one core row per security, keyed by primary listing rather than global ticker."""
    primary_listing_key_by_isin = build_primary_listing_key_by_isin(rows)
    core_rows: list[dict[str, str]] = []
    for row in rows:
        if row["exchange"] in OTC_EXCHANGES:
            continue
        isin = row["isin"]
        if not isin:
            core_rows.append(row)
            continue
        if row_listing_key(row) == primary_listing_key_by_isin[isin]:
            core_rows.append(row)

    return sorted(core_rows, key=lambda row: row_listing_key(row))


def build_primary_ticker_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    """Build the legacy global-ticker export used by tickers.csv."""
    primary_listing_key_by_isin = build_primary_listing_key_by_isin(rows)
    primary_rows: list[dict[str, str]] = []
    for row in rows:
        isin = row["isin"]
        if not isin:
            primary_rows.append(row)
            continue
        if row_listing_key(row) == primary_listing_key_by_isin[isin]:
            primary_rows.append(row)

    primary_listing_key_by_ticker: dict[str, str] = {}
    ticker_groups: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in primary_rows:
        ticker_groups[row["ticker"]].append(row)
    non_primary_keys = load_non_primary_listing_keys()
    for ticker, group in ticker_groups.items():
        preferred = sorted(
            group,
            key=lambda candidate: (
                1 if row_listing_key(candidate) in non_primary_keys else 0,
                *primary_ticker_collision_sort_key(candidate),
            ),
        )[0]
        primary_listing_key_by_ticker[ticker] = row_listing_key(preferred)
    return [
        row
        for row in primary_rows
        if row_listing_key(row) == primary_listing_key_by_ticker[row["ticker"]]
    ]


def build_cross_listings(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    """Build cross-listing groups for ISINs shared by multiple tickers."""
    primary_listing_key_by_isin = build_primary_listing_key_by_isin(rows)
    isin_groups: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        if row["isin"]:
            isin_groups[row["isin"]].append(row)

    result: list[dict[str, str]] = []
    for isin, group in sorted(isin_groups.items()):
        if len(group) < 2:
            continue

        group_sorted = sorted(group, key=lambda candidate: cross_listing_sort_key(isin, candidate))
        primary_listing_key = primary_listing_key_by_isin[isin]
        for row in group_sorted:
            result.append({
                "isin": isin,
                "listing_key": row_listing_key(row),
                "ticker": row["ticker"],
                "exchange": row["exchange"],
                "is_primary": "1" if row_listing_key(row) == primary_listing_key else "0",
            })

    return result


def build_primary_listing_key_by_isin(rows: list[dict[str, str]]) -> dict[str, str]:
    isin_groups: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        if row["isin"]:
            isin_groups[row["isin"]].append(row)

    result = {
        isin: row_listing_key(sorted(group, key=lambda candidate: cross_listing_sort_key(isin, candidate))[0])
        for isin, group in isin_groups.items()
    }
    legacy_path = REVIEW_OVERRIDES_DIR / "legacy_isin_primaries.csv"
    if legacy_path.exists():
        with legacy_path.open(newline="", encoding="utf-8") as handle:
            legacy_rows = list(csv.DictReader(handle))
        for legacy in legacy_rows:
            old_isin = legacy["legacy_isin"].strip()
            if old_isin not in result:
                continue
            target = legacy["primary_listing_key"].strip()
            successor = legacy["successor_isin"].strip()
            if successor in isin_groups and result.get(successor) == target:
                result[old_isin] = target
    return result


def build_instrument_scope_rows(
    rows: list[dict[str, str]],
    primary_rows: list[dict[str, str]],
) -> list[dict[str, str]]:
    """Classify listing-level rows into the core or extended instrument universe."""
    core_listing_keys = {row_listing_key(row) for row in primary_rows}
    primary_listing_key_by_isin = build_primary_listing_key_by_isin(rows)
    result: list[dict[str, str]] = []

    for row in rows:
        listing_key = row_listing_key(row)
        isin = row.get("isin", "")
        primary_listing_key = primary_listing_key_by_isin.get(isin, listing_key) if isin else listing_key
        if row["exchange"] in OTC_EXCHANGES:
            instrument_scope = "extended"
            scope_reason = "otc_listing"
        elif listing_key in core_listing_keys:
            instrument_scope = "core"
            scope_reason = "primary_listing" if isin else PRIMARY_LISTING_MISSING_ISIN_SCOPE_REASON
        else:
            instrument_scope = "extended"
            scope_reason = (
                "secondary_cross_listing"
                if primary_listing_key != listing_key
                else "global_ticker_collision"
            )

        result.append(
            {
                "listing_key": listing_key,
                "ticker": row["ticker"],
                "exchange": row["exchange"],
                "asset_type": row["asset_type"],
                "isin": isin,
                "instrument_group_key": isin or listing_key,
                "instrument_scope": instrument_scope,
                "scope_reason": scope_reason,
                "primary_listing_key": primary_listing_key,
            }
        )
    return sorted(result, key=lambda row: row["listing_key"])


def rebuild():
    rows, alias_type_lookup = cleaned_rows()
    listing_rows = build_listing_rows(rows)
    core_rows = build_core_security_rows(rows)
    primary_rows = build_primary_ticker_rows(rows)
    instrument_scope_rows = build_instrument_scope_rows(rows, core_rows)
    core_listing_rows = build_core_listing_export_rows(core_rows, instrument_scope_rows)
    alias_rows = build_alias_rows(primary_rows, alias_type_lookup)
    core_alias_rows = build_core_alias_rows(core_rows, alias_type_lookup)
    identifier_rows = build_identifier_rows(primary_rows)
    cross_listing_rows = build_cross_listings(rows)

    write_csv(
        TICKERS_CSV,
        TICKER_EXPORT_FIELDNAMES,
        (
            {
                "ticker": row["ticker"],
                "name": row["name"],
                "exchange": row["exchange"],
                "asset_type": row["asset_type"],
                "stock_sector": row["stock_sector"],
                "etf_category": row["etf_category"],
                "country": row["country"],
                "country_code": row["country_code"],
                "isin": row["isin"],
                "aliases": "|".join(row["aliases"]),
            }
            for row in primary_rows
        ),
    )
    write_csv(
        LISTINGS_CSV,
        LISTING_EXPORT_FIELDNAMES,
        listing_rows,
    )
    write_csv(
        CORE_LISTINGS_CSV,
        CORE_LISTING_EXPORT_FIELDNAMES,
        core_listing_rows,
    )
    write_csv(ALIASES_CSV, ["ticker", "alias", "alias_type"], alias_rows)
    write_csv(
        CORE_ALIASES_CSV,
        ["listing_key", "ticker", "exchange", "alias", "alias_type"],
        core_alias_rows,
    )
    write_json(primary_rows)
    write_core_listings_json(core_listing_rows)
    write_csv(IDENTIFIERS_CSV, ["ticker", "isin", "wkn"], identifier_rows)
    write_csv(
        CROSS_LISTINGS_CSV,
        ["isin", "listing_key", "ticker", "exchange", "is_primary"],
        cross_listing_rows,
    )
    write_csv(
        INSTRUMENT_SCOPES_CSV,
        [
            "listing_key",
            "ticker",
            "exchange",
            "asset_type",
            "isin",
            "instrument_group_key",
            "instrument_scope",
            "scope_reason",
            "primary_listing_key",
        ],
        instrument_scope_rows,
    )
    write_db(
        primary_rows,
        listing_rows,
        alias_rows,
        core_listing_rows,
        core_alias_rows,
        cross_listing_rows,
        instrument_scope_rows,
    )
    write_parquet(primary_rows)
    write_core_listings_parquet(core_listing_rows)

    stats = {
        "tickers": len(primary_rows),
        "core_listings": len(core_rows),
        "stocks": sum(1 for row in primary_rows if row["asset_type"] == "Stock"),
        "etfs": sum(1 for row in primary_rows if row["asset_type"] == "ETF"),
        "exchanges": len({row["exchange"] for row in primary_rows if row["exchange"]}),
        "countries": len({row["country"] for row in primary_rows if row["country"]}),
        "isin_coverage": sum(1 for row in primary_rows if row["isin"]),
        "sector_coverage": sum(1 for row in primary_rows if row["stock_sector"] or row["etf_category"]),
        "stock_sector_coverage": sum(1 for row in primary_rows if row["stock_sector"]),
        "etf_category_coverage": sum(1 for row in primary_rows if row["etf_category"]),
        "aliases": len(alias_rows),
    }
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    try:
        from scripts.rebuild_canonical import rebuild as canonical_rebuild
    except ModuleNotFoundError:  # pragma: no cover - script execution path
        from rebuild_canonical import rebuild as canonical_rebuild
    canonical_rebuild()
