from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.rebuild_dataset import (
    active_official_depositary_listing_keys,
    CORE_LISTINGS_CSV,
    COUNTRY_TO_ISO,
    EXCHANGE_TICKER_RE,
    FRANKFURT_T7_DIRECTORY_SOURCE_KEY,
    IDENTIFIERS_EXTENDED_CSV,
    LISTINGS_CSV,
    MASTERFILE_REFERENCE_CSV,
    REVIEWED_DEPOSITARY_PATTERN,
    REVIEW_METADATA_UPDATES_CSV,
    VALID_ETF_SECTORS,
    VALID_STOCK_SECTORS,
    alias_identity_isin,
    alias_matches_company,
    build_unique_foreign_issuer_country_lookup,
    country_from_isin,
    has_wrapper_term,
    is_blocked_alias,
    is_valid_isin,
    looks_like_identifier,
    normalize_tokens,
    normalized_compact,
    reviewed_country_isin_override_listing_keys,
    reviewed_depositary_country_isin_listing_keys,
    split_aliases,
)

REPORTS_DIR = ROOT / "data" / "reports"
OTC_REVIEW_DECISIONS_CSV = ROOT / "data" / "review_overrides" / "otc_review_decisions.csv"
INSTRUMENT_SCOPES_CSV = ROOT / "data" / "instrument_scopes.csv"
COVERAGE_REPORT_JSON = REPORTS_DIR / "coverage_report.json"
DEFAULT_CSV_OUT = REPORTS_DIR / "entry_quality.csv"
DEFAULT_JSON_OUT = REPORTS_DIR / "entry_quality.json"
DEFAULT_MD_OUT = REPORTS_DIR / "entry_quality.md"

VALID_ASSET_TYPES = {"Stock", "ETF"}
# Frankfurt T7 mnemonics are official presence evidence, but not listing-keyed
# identity: the same ticker can name a dual-listed wrapper, unit, or ADR.
IDENTITY_UNRELIABLE_OFFICIAL_SOURCE_KEYS = {FRANKFURT_T7_DIRECTORY_SOURCE_KEY}
ISSUE_PENALTIES = {
    "critical": 100,
    "high": 60,
    "medium": 35,
    "low": 15,
    "source_gap": 10,
}


@dataclass(frozen=True)
class EntryIssue:
    issue_type: str
    severity: str
    field: str
    value: str
    message: str

    @property
    def penalty(self) -> int:
        return ISSUE_PENALTIES[self.severity]


@dataclass(frozen=True)
class EntryQualityRow:
    listing_key: str
    ticker: str
    exchange: str
    asset_type: str
    name: str
    country: str
    country_code: str
    isin: str
    instrument_scope: str
    scope_reason: str
    primary_listing_key: str
    venue_status: str
    evidence_level: str
    evidence_sources: list[str]
    quality_status: str
    quality_score: int
    issues: list[EntryIssue]
    recommended_action: str


def utc_now() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def load_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def listing_key_for(row: dict[str, str]) -> str:
    return f"{row.get('exchange', '')}::{row.get('ticker', '')}"


def build_scope_lookup(scope_rows: Iterable[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["listing_key"]: row for row in scope_rows}


def build_identifier_lookup(identifier_rows: Iterable[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["listing_key"]: row for row in identifier_rows if row.get("listing_key")}


def build_venue_lookup(coverage_report: dict[str, Any]) -> dict[str, str]:
    return {
        row["exchange"]: row.get("venue_status", "")
        for row in coverage_report.get("by_exchange", [])
    }


def build_official_reference_lookup(
    masterfile_rows: Iterable[dict[str, str]],
) -> dict[tuple[str, str, str], list[dict[str, str]]]:
    lookup: dict[tuple[str, str, str], list[dict[str, str]]] = defaultdict(list)
    for row in masterfile_rows:
        if row.get("official") != "true":
            continue
        if row.get("listing_status") != "active":
            continue
        key = (row.get("ticker", ""), row.get("exchange", ""), row.get("asset_type", ""))
        lookup[key].append(row)
    return dict(lookup)


def build_same_isin_listing_lookup(
    listings: Iterable[dict[str, str]],
) -> dict[str, list[dict[str, str]]]:
    lookup: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in listings:
        isin = row.get("isin", "")
        if isin:
            lookup[isin].append(row)
    return dict(lookup)


def alias_entity_key(row: dict[str, str]) -> str:
    isin = row.get("isin", "")
    if isin and is_valid_isin(isin):
        return f"isin:{alias_identity_isin(isin)}"

    name_tokens = "-".join(sorted(normalize_tokens(row.get("name", ""))))
    if name_tokens:
        return f"name:{row.get('asset_type', '')}:{name_tokens}"
    return f"listing:{row.get('listing_key', '')}"


def build_alias_context(
    listings: Iterable[dict[str, str]],
) -> dict[str, set[str]]:
    context: dict[str, set[str]] = defaultdict(set)
    for row in listings:
        for alias in split_aliases(row.get("aliases", "")):
            if alias:
                context[alias.lower()].add(alias_entity_key(row))
    return dict(context)


def build_reviewed_name_override_lookup(
    metadata_updates: Iterable[dict[str, str]],
) -> dict[tuple[str, str], str]:
    lookup: dict[tuple[str, str], str] = {}
    for row in metadata_updates:
        if row.get("exchange") != "OTC":
            continue
        if row.get("field") != "name":
            continue
        if row.get("decision") != "update":
            continue
        proposed_value = row.get("proposed_value", "").strip()
        if not proposed_value:
            continue
        lookup[(row.get("ticker", ""), row.get("exchange", ""))] = proposed_value
    return lookup


def build_otc_review_decision_lookup(
    otc_review_decisions: Iterable[dict[str, str]],
) -> dict[tuple[str, str], dict[str, str]]:
    lookup: dict[tuple[str, str], dict[str, str]] = {}
    for row in otc_review_decisions:
        ticker = row.get("ticker", "").strip()
        exchange = row.get("exchange", "").strip()
        decision = row.get("decision", "").strip()
        if not ticker or not exchange or not decision:
            continue
        lookup[(ticker, exchange)] = {
            "decision": decision,
            "confidence": row.get("confidence", "").strip(),
            "reason": row.get("reason", "").strip(),
        }
    return lookup


def add_issue(
    issues: list[EntryIssue],
    issue_type: str,
    severity: str,
    field: str,
    value: str,
    message: str,
) -> None:
    issues.append(
        EntryIssue(
            issue_type=issue_type,
            severity=severity,
            field=field,
            value=value,
            message=message,
        )
    )


def looks_like_symbol_alias(alias: str) -> bool:
    if EXCHANGE_TICKER_RE.match(alias):
        return True
    compact = "".join(character for character in alias.upper() if character.isalnum())
    return bool(compact and compact == alias.upper() and len(compact) >= 3)


def is_company_style_alias(alias: str, company_name: str) -> bool:
    if alias_matches_company(alias, company_name):
        return True
    return bool(normalize_tokens(alias) & normalize_tokens(company_name))


def has_latin_letter(value: str) -> bool:
    return any(("a" <= character <= "z") or ("A" <= character <= "Z") for character in value)


def has_non_latin_alnum(value: str) -> bool:
    return any(character.isalnum() and not character.isascii() for character in value)


def meaningful_latin_tokens(value: str) -> set[str]:
    ignored = {
        "adr",
        "beneficial",
        "class",
        "common",
        "etf",
        "fund",
        "interest",
        "issuer",
        "ky",
        "ord",
        "shares",
        "shs",
        "stock",
        "trust",
    }
    return {
        token.lower()
        for token in re.findall(r"[A-Za-z]{3,}", value)
        if token.lower() not in ignored
    }


def names_are_comparable(left: str, right: str) -> bool:
    left_tokens = meaningful_latin_tokens(left)
    right_tokens = meaningful_latin_tokens(right)
    if left_tokens or right_tokens:
        return bool(left_tokens and right_tokens)
    return has_latin_letter(left) == has_latin_letter(right)


def official_name_for_comparison(name: str, exchange: str) -> str:
    """Remove exchange trading markers that are not part of an issuer name."""
    if exchange == "HKEX":
        return re.sub(r"(?:-|\s)+NEW$", "", name, flags=re.IGNORECASE).strip()
    return name


def unicode_compact(value: str) -> str:
    normalized = unicodedata.normalize("NFKC", value).casefold()
    return "".join(character for character in normalized if character.isalnum())


def ascii_compact(value: str) -> str:
    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii").casefold()
    return "".join(character for character in normalized if character.isalnum())


def company_compact_key(value: str) -> str:
    compact = unicode_compact(value)
    suffixes = (
        "commonstock",
        "corporation",
        "incorporated",
        "limited",
        "company",
        "corp",
        "inc",
        "ltd",
        "plc",
        "ord",
        "shs",
        "classa",
        "classb",
        "sa",
        "se",
        "ag",
        "ab",
        "nv",
    )
    changed = True
    while changed:
        changed = False
        for suffix in suffixes:
            if compact.endswith(suffix) and len(compact) > len(suffix) + 3:
                compact = compact[: -len(suffix)]
                changed = True
    return compact


def ascii_company_compact_key(value: str) -> str:
    compact = ascii_compact(value)
    suffixes = (
        "commonstock",
        "corporation",
        "incorporated",
        "aktiengesellschaft",
        "societeanonyme",
        "limited",
        "company",
        "holdings",
        "holding",
        "publ",
        "oyjabp",
        "oyj",
        "corp",
        "inc",
        "ltd",
        "plc",
        "ord",
        "shs",
        "classa",
        "classb",
        "seriesa",
        "seriesb",
        "sera",
        "serb",
        "sa",
        "se",
        "ag",
        "ab",
        "nv",
        "spa",
        "cva",
    )
    changed = True
    while changed:
        changed = False
        for suffix in suffixes:
            if compact.endswith(suffix) and len(compact) > len(suffix) + 3:
                compact = compact[: -len(suffix)]
                changed = True
    return compact


def security_line_markers(value: str) -> set[str]:
    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii").casefold()
    markers = set(re.findall(r"\b(?:class|series|ser|pref|preferred|ordinary|ord|gds|gdr|nvdr)\b", normalized))
    if re.search(r"\bseries\s+[a-z0-9]+\b", normalized):
        markers.add("series_line")
    if re.search(r"\bclass\s+[a-z0-9]+\b", normalized):
        markers.add("class_line")
    return markers


OTC_NAME_NOISE_TOKENS = {
    "ab",
    "adr",
    "ag",
    "as",
    "aktiengesellschaft",
    "b",
    "cda",
    "cl",
    "co",
    "corp",
    "corporation",
    "company",
    "comm",
    "cv",
    "de",
    "spns",
    "inc",
    "issuer",
    "ltd",
    "limited",
    "new",
    "nv",
    "per",
    "ord",
    "pa",
    "pk",
    "plc",
    "publ",
    "s",
    "sa",
    "societa",
    "se",
    "shs",
    "spa",
    "unsadr",
    "unsp",
    "uns",
    "va",
    "azioni",
    "of",
    "ak",
    "sub",
    "vtg",
}

OTC_TOKEN_NORMALIZATION = {
    "amr": "amro",
    "bhd": "berhad",
    "bk": "bank",
    "bncrp": "bancorp",
    "bncrptn": "bancorporation",
    "bncshs": "bancshares",
    "citzns": "citizens",
    "coml": "commercial",
    "corpn": "corporation",
    "dev": "development",
    "ed": "education",
    "finl": "financial",
    "fncl": "financial",
    "frmrs": "farmers",
    "glbl": "global",
    "grp": "group",
    "hldgs": "holdings",
    "hldg": "holding",
    "intl": "international",
    "ges": "gesellschaft",
    "mgmt": "management",
    "mng": "mining",
    "mtls": "metals",
    "natl": "national",
    "pharmctl": "pharmaceutical",
    "ppty": "property",
    "pptys": "properties",
    "res": "resources",
    "pwr": "power",
    "ruekvr": "ruckversicherungs",
    "svcs": "services",
    "tel": "telephone",
    "techs": "technologies",
    "cmntys": "communities",
    "cap": "capital",
    "lobalaw": "loblaw",
    "sig": "signal",
    "stk": "stock",
    "tr": "trust",
    "transcontl": "transcontinental",
    "yds": "yards",
}

OTC_STALE_NAME_SOURCE_KEYS = {
    "otc_markets_security_profile",
    "otc_markets_stock_screener",
}

OTC_WRAPPER_MARKERS = (
    "adr",
    "ord",
    "spns",
    "spns/adr",
    "unsp",
    "s/adr",
    "unsp/adr",
    "u/adr",
    "s adr",
    "unsadr",
)


def ascii_tokens(value: str) -> list[str]:
    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    return [token.lower() for token in re.findall(r"[A-Za-z0-9]+", normalized)]


def informative_name_tokens(value: str) -> list[str]:
    return [
        OTC_TOKEN_NORMALIZATION.get(token, token)
        for token in ascii_tokens(value)
        if token not in OTC_NAME_NOISE_TOKENS and len(token) > 1
    ]


def otc_wrapper_style_name_matches(left: str, right: str) -> bool:
    lowered = right.lower()
    if not any(marker in lowered for marker in OTC_WRAPPER_MARKERS):
        return False

    left_tokens = set(informative_name_tokens(left))
    right_tokens = set(informative_name_tokens(right))
    if not left_tokens or not right_tokens:
        return False

    # OTC official references often abbreviate issuer names and add ADR/ORD wrappers;
    # if the normalized wrapper-side token set is fully contained in the current name,
    # treat it as equivalent rather than a rename.
    return len(right_tokens) >= 2 and right_tokens <= left_tokens


def consonant_skeleton(token: str) -> str:
    return "".join(character for character in token if character not in "aeiouy")


def abbreviation_token_matches(left: str, right: str) -> bool:
    if left == right:
        return True
    if len(left) >= 4 and len(right) >= 4 and left[:3] == right[:3]:
        return True
    if len(left) >= 4 and len(right) >= 4 and (left.startswith(right[:4]) or right.startswith(left[:4])):
        return True

    left_skeleton = consonant_skeleton(left)
    right_skeleton = consonant_skeleton(right)
    return bool(
        len(left_skeleton) >= 3
        and len(right_skeleton) >= 3
        and (left_skeleton.startswith(right_skeleton) or right_skeleton.startswith(left_skeleton))
    )


def abbreviated_official_name_matches(left: str, right: str) -> bool:
    left_tokens = informative_name_tokens(left)
    right_tokens = informative_name_tokens(right)
    if not left_tokens or not right_tokens:
        return False

    left_matches = sum(any(abbreviation_token_matches(left_token, right_token) for right_token in right_tokens) for left_token in left_tokens)
    right_matches = sum(any(abbreviation_token_matches(right_token, left_token) for left_token in left_tokens) for right_token in right_tokens)
    if left_matches / len(left_tokens) < 0.6:
        return False
    if right_matches / len(right_tokens) >= 0.6:
        return True
    return left_matches == len(left_tokens) and len(right_tokens) - right_matches <= 2


def names_match(left: str, right: str) -> bool:
    if alias_matches_company(left, right):
        return True
    if abbreviated_official_name_matches(left, right):
        return True
    left_compact = company_compact_key(left)
    right_compact = company_compact_key(right)
    return bool(
        left_compact
        and right_compact
        and (left_compact in right_compact or right_compact in left_compact)
    )


def strong_company_name_corroboration(left: str, right: str) -> bool:
    if not names_are_comparable(left, right):
        return False

    left_markers = security_line_markers(left)
    right_markers = security_line_markers(right)
    if left_markers ^ right_markers:
        return False

    left_compact = ascii_company_compact_key(left)
    right_compact = ascii_company_compact_key(right)
    if left_compact and right_compact and left_compact == right_compact:
        return True

    left_tokens = set(informative_name_tokens(left))
    right_tokens = set(informative_name_tokens(right))
    if not left_tokens or not right_tokens:
        return False

    overlap = left_tokens & right_tokens
    return (
        len(overlap) >= 2
        and len(overlap) / len(left_tokens) >= 0.75
        and len(overlap) / len(right_tokens) >= 0.75
    )


def official_name_is_informative(name: str, ticker: str) -> bool:
    compact = unicode_compact(name)
    ticker_compact = unicode_compact(ticker)
    if compact and ticker_compact and compact == ticker_compact:
        return False

    tokens = meaningful_latin_tokens(name)
    if tokens:
        if has_non_latin_alnum(name) and len(tokens) <= 1:
            return False
        if len(tokens) == 1 and ticker_compact and next(iter(tokens)) in ticker_compact:
            return False
        return True
    return not has_latin_letter(name)


def assess_aliases(
    row: dict[str, str],
    identifier: dict[str, str],
    alias_context: dict[str, set[str]],
    issues: list[EntryIssue],
) -> None:
    isin = row.get("isin", "")
    wkns = {identifier.get("wkn", "")} - {""}
    row_aliases = split_aliases(row.get("aliases", ""))

    for alias in row_aliases:
        if is_blocked_alias(alias):
            add_issue(
                issues,
                "blocked_alias_present",
                "critical",
                "aliases",
                alias,
                "Alias matches a blocked common-word, contaminated, generic fund-wrapper, or obviously ambiguous term.",
            )
        if has_wrapper_term(alias):
            add_issue(
                issues,
                "wrapper_alias_present",
                "high",
                "aliases",
                alias,
                "Alias contains wrapper terminology such as CDR, DRC, or CEDEAR.",
            )
        if len(alias) <= 2 and not looks_like_identifier(alias, wkns, isin):
            add_issue(
                issues,
                "short_name_alias",
                "high",
                "aliases",
                alias,
                "Very short name alias is too ambiguous for high-quality lookup.",
            )
        if alias.isdigit() and not looks_like_identifier(alias, wkns, isin):
            add_issue(
                issues,
                "numeric_name_alias",
                "high",
                "aliases",
                alias,
                "Pure numeric alias should be stored only as a validated identifier.",
            )
        if (
            alias
            and not looks_like_identifier(alias, wkns, isin)
            and not looks_like_symbol_alias(alias)
            and not is_company_style_alias(alias, row.get("name", ""))
        ):
            add_issue(
                issues,
                "low_company_name_overlap",
                "low",
                "aliases",
                alias,
                "Alias has weak lexical overlap with the company or fund name.",
            )

        alias_peer_count = len(alias_context.get(alias.lower(), set()))
        if alias_peer_count > 1 and not looks_like_identifier(alias, wkns, isin):
            add_issue(
                issues,
                "shared_name_alias",
                "low",
                "aliases",
                alias,
                f"Alias is shared by {alias_peer_count} entity keys; verify it is not a false-positive trigger.",
            )


def identity_official_refs(official_refs: list[dict[str, str]]) -> list[dict[str, str]]:
    return [
        ref
        for ref in official_refs
        if ref.get("source_key") not in IDENTITY_UNRELIABLE_OFFICIAL_SOURCE_KEYS
    ]


def assess_reference_match(
    row: dict[str, str],
    official_refs: list[dict[str, str]],
    same_isin_peers: list[dict[str, str]],
    official_lookup: dict[tuple[str, str, str], list[dict[str, str]]],
    reviewed_name_override: str,
    otc_review_decision: dict[str, str],
    issues: list[EntryIssue],
) -> None:
    if not official_refs:
        return
    identity_refs = identity_official_refs(official_refs)
    if not identity_refs:
        return

    row_isin = row.get("isin", "")
    official_isins = {ref.get("isin", "") for ref in identity_refs if ref.get("isin")}
    if row_isin and official_isins and row_isin not in official_isins:
        add_issue(
            issues,
            "official_isin_mismatch",
            "high",
            "isin",
            row_isin,
            f"Listing ISIN disagrees with official active reference ISIN(s): {'|'.join(sorted(official_isins))}.",
        )
    if row_isin and row_isin in official_isins:
        return

    official_names = [
        official_name_for_comparison(ref.get("name", ""), row.get("exchange", ""))
        for ref in identity_refs
        if official_name_is_informative(ref.get("name", ""), row.get("ticker", ""))
    ]
    comparable_names = [name for name in official_names if names_are_comparable(row.get("name", ""), name)]
    corroborating_peer_names: list[str] = []
    if row.get("exchange") == "OTC" and row.get("isin"):
        for peer in same_isin_peers:
            if (
                peer.get("listing_key") == row.get("listing_key")
                or peer.get("exchange") == "OTC"
                or peer.get("asset_type") != row.get("asset_type")
            ):
                continue

            peer_official_refs = identity_official_refs(
                official_lookup.get(
                    (peer.get("ticker", ""), peer.get("exchange", ""), peer.get("asset_type", "")),
                    [],
                )
            )
            if not peer_official_refs:
                continue
            if not any(names_match(peer.get("name", ""), ref.get("name", "")) for ref in peer_official_refs):
                continue
            if strong_company_name_corroboration(row.get("name", ""), peer.get("name", "")):
                corroborating_peer_names.append(peer.get("name", ""))

    if comparable_names and not any(
        names_match(row.get("name", ""), name)
        or (row.get("exchange") == "OTC" and otc_wrapper_style_name_matches(row.get("name", ""), name))
        for name in comparable_names
    ) and not corroborating_peer_names:
        if row.get("exchange") == "OTC" and otc_review_decision.get("decision") == "keep_current_reviewed":
            return
        source_keys = {ref.get("source_key", "") for ref in identity_refs if ref.get("source_key")}
        if (
            row.get("exchange") == "OTC"
            and reviewed_name_override
            and row.get("name", "") == reviewed_name_override
            and source_keys
            and source_keys <= OTC_STALE_NAME_SOURCE_KEYS
        ):
            return
        add_issue(
            issues,
            "official_name_mismatch",
            "medium",
            "name",
            row.get("name", ""),
            "Listing name has weak overlap with official active reference name(s).",
        )


def build_evidence(
    row: dict[str, str],
    scope: dict[str, str],
    identifier: dict[str, str],
    official_refs: list[dict[str, str]],
) -> tuple[str, list[str]]:
    sources: list[str] = []
    if official_refs:
        for ref in official_refs[:3]:
            sources.append(f"official:{ref.get('provider', '')}:{ref.get('source_key', '')}")
        return "official_reference", sorted(set(sources))

    for field, label in (("figi", "OpenFIGI"), ("cik", "SEC"), ("lei", "GLEIF")):
        if identifier.get(field):
            sources.append(f"{label}:{field}")

    if identifier.get("wkn"):
        sources.append("identifier:wkn")
    if row.get("isin"):
        sources.append("identifier:valid_isin" if is_valid_isin(row["isin"]) else "identifier:invalid_isin")

    if scope:
        sources.append(f"scope:{scope.get('instrument_scope', '')}:{scope.get('scope_reason', '')}")

    if identifier.get("figi") or identifier.get("cik") or identifier.get("lei"):
        return "identifier_enriched", sorted(set(sources))
    if row.get("isin") and is_valid_isin(row["isin"]):
        return "valid_isin", sorted(set(sources))
    if scope:
        return "scoped_source_gap", sorted(set(sources))
    return "dataset_only", sorted(set(sources))


def status_for_issues(issues: list[EntryIssue]) -> str:
    severities = {issue.severity for issue in issues}
    if "critical" in severities:
        return "quarantine"
    if severities & {"high", "medium"}:
        return "warn"
    if "low" in severities:
        return "notice"
    if "source_gap" in severities:
        return "source_gap"
    return "pass"


def score_for_issues(issues: list[EntryIssue]) -> int:
    return max(0, 100 - min(100, sum(issue.penalty for issue in issues)))


def action_for_status(status: str) -> str:
    return {
        "pass": "none",
        "notice": "review_when_tuning_aliases",
        "source_gap": "find_source_or_keep_scoped_gap",
        "warn": "review_or_backfill",
        "quarantine": "fix_before_release_or_quarantine",
    }[status]


def assess_entry(
    row: dict[str, str],
    *,
    duplicate_listing_keys: set[str],
    listing_keys: set[str],
    primary_listing_keys: set[str],
    scope: dict[str, str],
    identifier: dict[str, str],
    official_refs: list[dict[str, str]],
    same_isin_peers: list[dict[str, str]],
    official_lookup: dict[tuple[str, str, str], list[dict[str, str]]],
    reviewed_name_override: str,
    otc_review_decision: dict[str, str],
    venue_status: str,
    alias_context: dict[str, set[str]],
    reviewed_depositary_listing_keys: set[tuple[str, str, str, str]],
    confirmed_depositary_listing_tuples: set[tuple[str, str, str, str]],
) -> EntryQualityRow:
    issues: list[EntryIssue] = []
    listing_key = row.get("listing_key", "")

    for field in ("listing_key", "ticker", "exchange", "name", "asset_type"):
        if not row.get(field, "").strip():
            add_issue(
                issues,
                "missing_required_field",
                "critical",
                field,
                "",
                f"{field} is required for a usable listing row.",
            )

    expected_listing_key = listing_key_for(row)
    if listing_key and expected_listing_key != listing_key:
        add_issue(
            issues,
            "listing_key_mismatch",
            "critical",
            "listing_key",
            listing_key,
            f"listing_key should be {expected_listing_key}.",
        )

    if listing_key in duplicate_listing_keys:
        add_issue(
            issues,
            "duplicate_listing_key",
            "critical",
            "listing_key",
            listing_key,
            "listing_key appears more than once in data/listings.csv.",
        )

    if row.get("asset_type") not in VALID_ASSET_TYPES:
        add_issue(
            issues,
            "invalid_asset_type",
            "critical",
            "asset_type",
            row.get("asset_type", ""),
            "asset_type must be Stock or ETF.",
        )

    if not scope:
        add_issue(
            issues,
            "missing_instrument_scope",
            "high",
            "listing_key",
            listing_key,
            "Listing row has no matching instrument_scopes.csv row.",
        )
    else:
        primary_key = scope.get("primary_listing_key", "")
        if scope.get("instrument_scope") == "core" and not primary_key:
            add_issue(
                issues,
                "missing_primary_listing_key",
                "high",
                "primary_listing_key",
                "",
                "Core scope row should point at its primary listing key.",
            )
        if primary_key and primary_key not in listing_keys:
            add_issue(
                issues,
                "primary_listing_key_missing_from_listings",
                "high",
                "primary_listing_key",
                primary_key,
                "primary_listing_key does not exist in data/listings.csv.",
            )
        if scope.get("scope_reason") == "secondary_cross_listing" and primary_key == listing_key:
            add_issue(
                issues,
                "secondary_listing_points_to_self",
                "high",
                "primary_listing_key",
                primary_key,
                "Secondary cross-listing should point to a different primary listing.",
            )
        if scope.get("scope_reason") in {"primary_listing", "primary_listing_missing_isin"} and listing_key not in primary_listing_keys:
            add_issue(
                issues,
                "primary_scope_missing_from_primary_export",
                "medium",
                "listing_key",
                listing_key,
                "Primary listing scope is absent from data/tickers.csv.",
            )

    isin = row.get("isin", "")
    if isin and not is_valid_isin(isin):
        add_issue(
            issues,
            "invalid_isin",
            "critical",
            "isin",
            isin,
            "ISIN fails format or Luhn checksum validation.",
        )
    if not isin and scope.get("scope_reason") == "primary_listing_missing_isin":
        add_issue(
            issues,
            "expected_missing_primary_isin",
            "source_gap",
            "isin",
            "",
            "Core primary listing is explicitly scoped as missing ISIN.",
        )
    inferred_country = country_from_isin(isin) if isin else None
    reviewed_listing_tuple = (
        row.get("ticker", "").strip().upper(),
        row.get("exchange", "").strip(),
        isin.strip().upper(),
        row.get("country", "").strip(),
    )
    if (
        inferred_country
        and row.get("country")
        and inferred_country != row["country"]
        and reviewed_listing_tuple not in reviewed_depositary_listing_keys
        and reviewed_listing_tuple not in confirmed_depositary_listing_tuples
    ):
        add_issue(
            issues,
            "country_isin_mismatch",
            "high",
            "country",
            row.get("country", ""),
            f"Country disagrees with ISIN prefix country {inferred_country}.",
        )

    country = row.get("country", "")
    country_code = row.get("country_code", "")
    if country and not country_code:
        add_issue(
            issues,
            "missing_country_code",
            "high",
            "country_code",
            "",
            "Country is present but ISO country_code is missing.",
        )
    expected_country_code = COUNTRY_TO_ISO.get(country)
    if expected_country_code and country_code and country_code != expected_country_code:
        add_issue(
            issues,
            "country_code_mismatch",
            "high",
            "country_code",
            country_code,
            f"country_code should be {expected_country_code} for {country}.",
        )

    asset_type = row.get("asset_type", "")
    stock_sector = row.get("stock_sector", "")
    etf_category = row.get("etf_category", "")
    if asset_type == "Stock":
        if etf_category:
            add_issue(
                issues,
                "stock_has_etf_category",
                "high",
                "etf_category",
                etf_category,
                "Stock rows must not carry ETF category metadata.",
            )
        if stock_sector and stock_sector not in VALID_STOCK_SECTORS:
            add_issue(
                issues,
                "invalid_stock_sector",
                "high",
                "stock_sector",
                stock_sector,
                "stock_sector is not a canonical stock sector.",
            )
        if not stock_sector and scope.get("instrument_scope") == "core":
            add_issue(
                issues,
                "missing_stock_sector",
                "source_gap",
                "stock_sector",
                "",
                "Core stock listing has no stock_sector.",
            )
    if asset_type == "ETF":
        if stock_sector:
            add_issue(
                issues,
                "etf_has_stock_sector",
                "high",
                "stock_sector",
                stock_sector,
                "ETF rows must not carry stock sector metadata.",
            )
        if etf_category and etf_category not in VALID_ETF_SECTORS:
            add_issue(
                issues,
                "invalid_etf_category",
                "high",
                "etf_category",
                etf_category,
                "etf_category is not a standardized ETF category.",
            )
        if not etf_category and scope.get("instrument_scope") == "core":
            add_issue(
                issues,
                "missing_etf_category",
                "source_gap",
                "etf_category",
                "",
                "Core ETF listing has no etf_category.",
            )

    if not official_refs:
        if venue_status in {"official_full", "official_partial"}:
            add_issue(
                issues,
                "official_reference_gap",
                "source_gap",
                "exchange",
                row.get("exchange", ""),
                "Venue has official source coverage, but this row lacks an active official reference match.",
            )
        elif venue_status == "missing":
            add_issue(
                issues,
                "venue_missing_official_source",
                "source_gap",
                "exchange",
                row.get("exchange", ""),
                "Venue has no official source coverage in the current masterfile layer.",
            )

    assess_reference_match(
        row,
        official_refs,
        same_isin_peers,
        official_lookup,
        reviewed_name_override,
        otc_review_decision,
        issues,
    )
    assess_aliases(row, identifier, alias_context, issues)

    evidence_level, evidence_sources = build_evidence(row, scope, identifier, official_refs)
    quality_status = status_for_issues(issues)
    return EntryQualityRow(
        listing_key=listing_key,
        ticker=row.get("ticker", ""),
        exchange=row.get("exchange", ""),
        asset_type=asset_type,
        name=row.get("name", ""),
        country=country,
        country_code=country_code,
        isin=isin,
        instrument_scope=scope.get("instrument_scope", ""),
        scope_reason=scope.get("scope_reason", ""),
        primary_listing_key=scope.get("primary_listing_key", ""),
        venue_status=venue_status,
        evidence_level=evidence_level,
        evidence_sources=evidence_sources,
        quality_status=quality_status,
        quality_score=score_for_issues(issues),
        issues=sorted(issues, key=lambda issue: (-issue.penalty, issue.issue_type, issue.field)),
        recommended_action=action_for_status(quality_status),
    )


def build_confirmed_depositary_listing_tuples(
    listings: list[dict[str, str]],
    *,
    scopes: list[dict[str, str]],
    identifiers: list[dict[str, str]],
    masterfiles: list[dict[str, str]],
    metadata_updates: list[dict[str, str]] | None = None,
) -> set[tuple[str, str, str, str]]:
    """Build affirmative, listing- and identifier-bound depositary evidence.

    OTC ordinary F-share lines that keep the issuer country and share a US
    CINS with a confirmed ADR, or that uniquely resolve to that issuer country
    via local-ISIN peers, are accepted duals, not United States recodes.
    Unconfirmed same-ISIN peers on other venues stay visible.
    Differently named ticker-collision primaries whose unique issuer countries
    disagree do not inherit confirmation.
    """
    scope_lookup = build_scope_lookup(scopes)
    identifier_lookup = build_identifier_lookup(identifiers)
    official_lookup = build_official_reference_lookup(masterfiles)
    official_depositary_listing_keys = active_official_depositary_listing_keys(
        masterfiles,
        REVIEWED_DEPOSITARY_PATTERN,
    )
    confirmed = reviewed_depositary_country_isin_listing_keys(
        listings,
        metadata_updates or [],
        official_depositary_listing_keys,
    )
    confirmed |= reviewed_country_isin_override_listing_keys(
        listings,
        metadata_updates or [],
    )
    reviewed_country_overrides = {
        (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip()): row.get(
            "proposed_value", ""
        ).strip()
        for row in metadata_updates or []
        if row.get("field") == "country"
        and row.get("decision") == "update"
        and row.get("proposed_value", "").strip()
        and row.get("reason", "").strip()
    }
    foreign_country_by_name = build_unique_foreign_issuer_country_lookup(listings)
    listings_by_key = {row.get("listing_key", ""): row for row in listings}

    def unique_issuer_countries_conflict(left_name: str, right_name: str) -> bool:
        left = foreign_country_by_name.get(normalized_compact(left_name))
        right = foreign_country_by_name.get(normalized_compact(right_name))
        return bool(left and right and left != right)

    for row in listings:
        isin = row.get("isin", "")
        country = row.get("country", "")
        key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        listing_tuple = (*key, isin.strip().upper(), country.strip())
        is_foreign_us_security = bool(
            country
            and country != "United States"
            and country_from_isin(isin) == "United States"
        )
        is_depositary_candidate = key in official_depositary_listing_keys or (
            row.get("exchange") == "OTC" and row.get("ticker", "").endswith("Y")
        )
        is_cins_identifier = bool(isin.startswith("US") and len(isin) > 2 and isin[2].isalpha())
        has_country_evidence = bool(
            reviewed_country_overrides.get(key) == country
            or foreign_country_by_name.get(normalized_compact(row.get("name", ""))) == country
        )
        identifier_isin = identifier_lookup.get(row.get("listing_key", ""), {}).get("isin", "")
        official_isins = {
            candidate.get("isin", "").strip().upper()
            for candidate in official_lookup.get((*key, row.get("asset_type", "")), [])
            if candidate.get("isin", "").strip()
        }
        has_listing_bound_identifier = bool(
            isin
            and (
                identifier_isin.strip().upper() == isin.strip().upper()
                or isin.strip().upper() in official_isins
            )
        )
        is_otc_foreign_ordinary = bool(
            row.get("exchange") == "OTC" and row.get("ticker", "").endswith("F")
        )
        if (
            is_foreign_us_security
            and (is_depositary_candidate or is_cins_identifier or is_otc_foreign_ordinary)
            and has_listing_bound_identifier
            and has_country_evidence
        ):
            confirmed.add(listing_tuple)
    for row in listings:
        key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        row_tuple = (*key, row.get("isin", "").strip().upper(), row.get("country", "").strip())
        if row_tuple not in confirmed:
            continue
        scope = scope_lookup.get(row.get("listing_key", ""), {})
        primary = listings_by_key.get(scope.get("primary_listing_key", ""), {})
        primary_key = (
            primary.get("ticker", "").strip().upper(),
            primary.get("exchange", "").strip(),
        )
        if (
            primary
            and row.get("isin") == primary.get("isin")
            and row.get("country") == primary.get("country")
            and not unique_issuer_countries_conflict(row.get("name", ""), primary.get("name", ""))
        ):
            confirmed.add(
                (*primary_key, primary.get("isin", "").strip().upper(), primary.get("country", "").strip())
            )
    for row in listings:
        key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
        scope = scope_lookup.get(row.get("listing_key", ""), {})
        primary = listings_by_key.get(scope.get("primary_listing_key", ""), {})
        primary_tuple = (
            primary.get("ticker", "").strip().upper(),
            primary.get("exchange", "").strip(),
            primary.get("isin", "").strip().upper(),
            primary.get("country", "").strip(),
        )
        if (
            scope.get("scope_reason") == "secondary_cross_listing"
            and primary_tuple in confirmed
            and row.get("isin") == primary.get("isin")
            and row.get("country") == primary.get("country")
            and not unique_issuer_countries_conflict(row.get("name", ""), primary.get("name", ""))
        ):
            confirmed.add((*key, row.get("isin", "").strip().upper(), row.get("country", "").strip()))
    confirmed_issuer_keys = {
        (isin, country) for _ticker, _exchange, isin, country in confirmed if isin and country
    }
    for row in listings:
        if row.get("exchange") != "OTC" or not row.get("ticker", "").endswith(("F", "Y")):
            continue
        isin = row.get("isin", "").strip().upper()
        country = row.get("country", "").strip()
        if (isin, country) in confirmed_issuer_keys:
            key = (row.get("ticker", "").strip().upper(), row.get("exchange", "").strip())
            confirmed.add((*key, isin, country))
    return confirmed


def assess_entries(
    listings: list[dict[str, str]],
    *,
    tickers: list[dict[str, str]] | None = None,
    core_listings: list[dict[str, str]] | None = None,
    scopes: list[dict[str, str]],
    identifiers: list[dict[str, str]],
    masterfiles: list[dict[str, str]],
    metadata_updates: list[dict[str, str]] | None = None,
    otc_review_decisions: list[dict[str, str]] | None = None,
    aliases: list[dict[str, str]],
    coverage_report: dict[str, Any],
) -> list[EntryQualityRow]:
    listing_key_counts = Counter(row.get("listing_key", "") for row in listings)
    duplicate_listing_keys = {key for key, count in listing_key_counts.items() if key and count > 1}
    listing_keys = {row["listing_key"] for row in listings}
    primary_source_rows = core_listings or tickers or []
    primary_listing_keys = {row.get("listing_key", "") or listing_key_for(row) for row in primary_source_rows}
    scope_lookup = build_scope_lookup(scopes)
    identifier_lookup = build_identifier_lookup(identifiers)
    official_lookup = build_official_reference_lookup(masterfiles)
    confirmed_depositary_listing_tuples = build_confirmed_depositary_listing_tuples(
        listings,
        scopes=scopes,
        identifiers=identifiers,
        masterfiles=masterfiles,
        metadata_updates=metadata_updates,
    )
    reviewed_depositary_listing_keys = confirmed_depositary_listing_tuples
    same_isin_lookup = build_same_isin_listing_lookup(listings)
    alias_context = build_alias_context(listings)
    reviewed_name_overrides = build_reviewed_name_override_lookup(metadata_updates or [])
    otc_review_decision_lookup = build_otc_review_decision_lookup(otc_review_decisions or [])
    venue_lookup = build_venue_lookup(coverage_report)

    rows: list[EntryQualityRow] = []
    for row in listings:
        key = (row.get("ticker", ""), row.get("exchange", ""), row.get("asset_type", ""))
        rows.append(
            assess_entry(
                row,
                duplicate_listing_keys=duplicate_listing_keys,
                listing_keys=listing_keys,
                primary_listing_keys=primary_listing_keys,
                scope=scope_lookup.get(row.get("listing_key", ""), {}),
                identifier=identifier_lookup.get(row.get("listing_key", ""), {}),
                official_refs=official_lookup.get(key, []),
                same_isin_peers=same_isin_lookup.get(row.get("isin", ""), []),
                official_lookup=official_lookup,
                reviewed_name_override=reviewed_name_overrides.get((row.get("ticker", ""), row.get("exchange", "")), ""),
                otc_review_decision=otc_review_decision_lookup.get((row.get("ticker", ""), row.get("exchange", "")), {}),
                venue_status=venue_lookup.get(row.get("exchange", ""), ""),
                alias_context=alias_context,
                reviewed_depositary_listing_keys=reviewed_depositary_listing_keys,
                confirmed_depositary_listing_tuples=confirmed_depositary_listing_tuples,
            )
        )
    return rows


def display_path(path: Path) -> str:
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def summarize(rows: list[EntryQualityRow], generated_at: str, csv_out: Path) -> dict[str, Any]:
    issue_counts = Counter(issue.issue_type for row in rows for issue in row.issues)
    severity_counts = Counter(issue.severity for row in rows for issue in row.issues)
    status_counts = Counter(row.quality_status for row in rows)
    evidence_counts = Counter(row.evidence_level for row in rows)
    exchange_status_counts: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        exchange_status_counts[row.exchange][row.quality_status] += 1

    flagged = [row for row in rows if row.quality_status != "pass"]
    return {
        "_meta": {
            "generated_at": generated_at,
            "rows": len(rows),
            "csv_out": display_path(csv_out),
            "source_files": {
                "listings_csv": str(LISTINGS_CSV.relative_to(ROOT)),
                "core_listings_csv": str(CORE_LISTINGS_CSV.relative_to(ROOT)),
                "instrument_scopes_csv": str(INSTRUMENT_SCOPES_CSV.relative_to(ROOT)),
                "identifiers_extended_csv": str(IDENTIFIERS_EXTENDED_CSV.relative_to(ROOT)),
                "masterfile_reference_csv": str(MASTERFILE_REFERENCE_CSV.relative_to(ROOT)),
                "coverage_report_json": str(COVERAGE_REPORT_JSON.relative_to(ROOT)),
            },
        },
        "summary": {
            "status_counts": dict(sorted(status_counts.items())),
            "evidence_level_counts": dict(sorted(evidence_counts.items())),
            "severity_counts": dict(sorted(severity_counts.items())),
            "issue_counts": dict(issue_counts.most_common()),
            "top_flagged_exchanges": [
                {"exchange": exchange, **dict(counts)}
                for exchange, counts in sorted(
                    exchange_status_counts.items(),
                    key=lambda item: -(item[1]["quarantine"] + item[1]["warn"] + item[1]["source_gap"]),
                )[:20]
            ],
        },
        "flagged_items": [
            {
                "listing_key": row.listing_key,
                "ticker": row.ticker,
                "exchange": row.exchange,
                "asset_type": row.asset_type,
                "quality_status": row.quality_status,
                "quality_score": row.quality_score,
                "recommended_action": row.recommended_action,
                "issues": [asdict(issue) for issue in row.issues],
            }
            for row in flagged[:1000]
        ],
    }


def write_csv(path: Path, rows: list[EntryQualityRow]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "listing_key",
        "ticker",
        "exchange",
        "asset_type",
        "name",
        "country",
        "country_code",
        "isin",
        "instrument_scope",
        "scope_reason",
        "primary_listing_key",
        "venue_status",
        "evidence_level",
        "evidence_sources",
        "quality_status",
        "quality_score",
        "issue_count",
        "issue_types",
        "issues",
        "recommended_action",
    ]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    "listing_key": row.listing_key,
                    "ticker": row.ticker,
                    "exchange": row.exchange,
                    "asset_type": row.asset_type,
                    "name": row.name,
                    "country": row.country,
                    "country_code": row.country_code,
                    "isin": row.isin,
                    "instrument_scope": row.instrument_scope,
                    "scope_reason": row.scope_reason,
                    "primary_listing_key": row.primary_listing_key,
                    "venue_status": row.venue_status,
                    "evidence_level": row.evidence_level,
                    "evidence_sources": "|".join(row.evidence_sources),
                    "quality_status": row.quality_status,
                    "quality_score": row.quality_score,
                    "issue_count": len(row.issues),
                    "issue_types": "|".join(issue.issue_type for issue in row.issues),
                    "issues": json.dumps([asdict(issue) for issue in row.issues], ensure_ascii=False, separators=(",", ":")),
                    "recommended_action": row.recommended_action,
                }
            )


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def write_markdown(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    summary = payload["summary"]
    lines = [
        "# Entry Quality Report",
        "",
        f"Generated at: `{payload['_meta']['generated_at']}`",
        "",
        "## Status Counts",
        "",
        "| Status | Rows |",
        "|---|---:|",
    ]
    for status, count in summary["status_counts"].items():
        lines.append(f"| {status} | {count:,} |")

    lines.extend(["", "## Issue Counts", "", "| Issue | Rows |", "|---|---:|"])
    for issue, count in list(summary["issue_counts"].items())[:30]:
        lines.append(f"| {issue} | {count:,} |")

    lines.extend(["", "## Top Flagged Exchanges", "", "| Exchange | Pass | Notice | Source Gap | Warn | Quarantine |", "|---|---:|---:|---:|---:|---:|"])
    for row in summary["top_flagged_exchanges"][:20]:
        lines.append(
            f"| {row['exchange']} | {row.get('pass', 0):,} | {row.get('notice', 0):,} | {row.get('source_gap', 0):,} | {row.get('warn', 0):,} | {row.get('quarantine', 0):,} |"
        )

    lines.extend(
        [
            "",
            "## Notes",
            "",
            "- `entry_quality.csv` contains one row per `listing_key` and is the complete per-entry report.",
            "- `notice` marks soft alias-review hints; it is not a structural row warning.",
            "- `source_gap` means the row is structurally valid but lacks stronger source or metadata coverage.",
            "- `quarantine` means deterministic checks found a hard contradiction that should be fixed before treating the row as high quality.",
        ]
    )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build a listing-keyed quality report for every ticker database entry.")
    parser.add_argument("--listings-csv", type=Path, default=LISTINGS_CSV)
    parser.add_argument("--core-listings-csv", type=Path, default=CORE_LISTINGS_CSV)
    parser.add_argument("--instrument-scopes-csv", type=Path, default=INSTRUMENT_SCOPES_CSV)
    parser.add_argument("--identifiers-extended-csv", type=Path, default=IDENTIFIERS_EXTENDED_CSV)
    parser.add_argument("--masterfile-reference-csv", type=Path, default=MASTERFILE_REFERENCE_CSV)
    parser.add_argument("--coverage-report-json", type=Path, default=COVERAGE_REPORT_JSON)
    parser.add_argument("--csv-out", type=Path, default=DEFAULT_CSV_OUT)
    parser.add_argument("--json-out", type=Path, default=DEFAULT_JSON_OUT)
    parser.add_argument("--md-out", type=Path, default=DEFAULT_MD_OUT)
    return parser.parse_args(argv)


def build_report(args: argparse.Namespace) -> tuple[list[EntryQualityRow], dict[str, Any]]:
    rows = assess_entries(
        load_csv(args.listings_csv),
        core_listings=load_csv(args.core_listings_csv),
        scopes=load_csv(args.instrument_scopes_csv),
        identifiers=load_csv(args.identifiers_extended_csv),
        masterfiles=load_csv(args.masterfile_reference_csv),
        metadata_updates=load_csv(REVIEW_METADATA_UPDATES_CSV),
        otc_review_decisions=load_csv(OTC_REVIEW_DECISIONS_CSV) if OTC_REVIEW_DECISIONS_CSV.exists() else [],
        aliases=load_csv(ROOT / "data" / "aliases.csv"),
        coverage_report=load_json(args.coverage_report_json),
    )
    return rows, summarize(rows, utc_now(), args.csv_out)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    rows, payload = build_report(args)
    write_csv(args.csv_out, rows)
    write_json(args.json_out, payload)
    write_markdown(args.md_out, payload)
    from scripts.check_entry_quality_gate import (
        WARN_ALLOWLIST_CSV,
        allowed_warn_keys,
        check_entry_quality_gate,
        write_json_report,
    )

    write_json_report(
        args.csv_out.with_name("entry_quality_gate.json"),
        check_entry_quality_gate(load_csv(args.csv_out), allowed_warn_keys(WARN_ALLOWLIST_CSV)),
        entry_quality_csv=args.csv_out,
        warn_allowlist_csv=WARN_ALLOWLIST_CSV,
    )
    print(
        json.dumps(
            {
                "rows": len(rows),
                "csv_out": display_path(args.csv_out),
                "json_out": display_path(args.json_out),
                "md_out": display_path(args.md_out),
                **payload["summary"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
