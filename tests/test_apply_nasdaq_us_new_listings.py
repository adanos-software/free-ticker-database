from __future__ import annotations

import csv
import json
from pathlib import Path

from scripts.apply_nasdaq_us_new_listings import (
    apply_new_listings,
    resolved_listing_metadata,
    reviewed_transition_identity_peers,
)


REFERENCE_FIELDS = [
    "source_key",
    "provider",
    "source_url",
    "ticker",
    "name",
    "exchange",
    "asset_type",
    "listing_status",
    "reference_scope",
    "official",
    "isin",
    "sector",
]
LISTING_FIELDS = [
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
SUPPLEMENT_FIELDS = [
    "ticker",
    "name",
    "exchange",
    "asset_type",
    "sector",
    "country",
    "country_code",
    "isin",
    "aliases",
    "source_key",
    "source_url",
    "reference_scope",
]
TRANSITION_FIELDS = [
    "old_listing_key",
    "new_listing_key",
    "event_type",
    "identity_type",
    "identity_value",
    "confidence",
    "source_key",
    "source_url",
    "reason",
]


def write_rows(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def reference_row(
    ticker: str,
    name: str,
    exchange: str = "NYSE",
    asset_type: str = "Stock",
    status: str = "active",
    source_key: str = "nasdaq_other_listed",
) -> dict[str, str]:
    return {
        "source_key": source_key,
        "provider": "Nasdaq Trader",
        "source_url": "https://example.com/source.txt",
        "ticker": ticker,
        "name": name,
        "exchange": exchange,
        "asset_type": asset_type,
        "listing_status": status,
        "reference_scope": "exchange_directory",
        "official": "true",
        "isin": "",
        "sector": "",
    }


def listing_row(ticker: str, exchange: str = "NASDAQ") -> dict[str, str]:
    return {
        "listing_key": f"{exchange}::{ticker}",
        "ticker": ticker,
        "exchange": exchange,
        "name": "Existing Inc.",
        "asset_type": "Stock",
        "stock_sector": "",
        "etf_category": "",
        "country": "United States",
        "country_code": "US",
        "isin": "",
        "aliases": "",
    }


def test_apply_new_listings_accepts_new_common_stock(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    report_json = tmp_path / "report.json"
    report_md = tmp_path / "report.md"

    write_rows(previous_reference, REFERENCE_FIELDS, [reference_row("OLD", "Old Co Common Stock")])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [
            reference_row("OLD", "Old Co Common Stock"),
            reference_row("MBGL", "Mobility Global Inc. Common Stock"),
        ],
    )
    write_rows(listings, LISTING_FIELDS, [listing_row("OLD")])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=report_json,
        report_md=report_md,
    )

    assert report["summary"]["accepted_rows"] == 1
    assert report["accepted"][0]["ticker"] == "MBGL"
    with supplements.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows == [
        {
            "ticker": "MBGL",
            "name": "Mobility Global Inc. Common Stock",
            "exchange": "NYSE",
            "asset_type": "Stock",
            "sector": "",
            "country": "United States",
            "country_code": "US",
            "isin": "",
            "aliases": "",
            "source_key": "nasdaq_other_listed",
            "source_url": "https://example.com/source.txt",
            "reference_scope": "exchange_directory",
        }
    ]
    assert json.loads(report_json.read_text(encoding="utf-8"))["summary"]["accepted_rows"] == 1
    assert "MBGL" in report_md.read_text(encoding="utf-8")


def test_apply_new_listings_skips_backlog_and_non_common_rows(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(
        previous_reference,
        REFERENCE_FIELDS,
        [
            reference_row("BACKLOG", "Backlog Co Common Stock"),
            reference_row("UNIT", "Unit Acquisition Corp Unit"),
        ],
    )
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [
            reference_row("BACKLOG", "Backlog Co Common Stock"),
            reference_row("UNIT", "Unit Acquisition Corp Unit"),
            reference_row("NEWU", "New Acquisition Corp Unit"),
            reference_row("MIDDV", "Middleby Corp. - Common Stock Ex-Distribution When Issued"),
            reference_row("DSC", "DSC Holdings Ltd. - American Depositary Shares"),
            reference_row("NEW", "New Corp Common Stock"),
        ],
    )
    write_rows(listings, LISTING_FIELDS, [listing_row("BACKLOG")])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert [row["ticker"] for row in report["accepted"]] == ["NEW"]
    assert report["summary"]["skipped_by_reason"] == {
        "excluded_non_common_stock": 1,
        "not_stock_like_name": 1,
        "temporary_when_issued_line": 1,
    }


def test_apply_new_listings_routes_distinct_ticker_collisions_to_coverage(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(current_reference, REFERENCE_FIELDS, [reference_row("ABC", "ABC Inc. Common Stock")])
    write_rows(listings, LISTING_FIELDS, [listing_row("ABC", exchange="ASX")])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"coverage_expansion": 1}
    assert report["skipped"] == []
    with coverage.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows == [
        {
            "listing_key": "NYSE::ABC",
            "ticker": "ABC",
            "exchange": "NYSE",
            "name": "ABC Inc. Common Stock",
            "asset_type": "Stock",
            "stock_sector": "",
            "etf_category": "",
            "country": "United States",
            "country_code": "US",
            "isin": "",
            "aliases": "",
        }
    ]


def test_apply_new_listings_accepts_new_us_etf_by_default(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(current_reference, REFERENCE_FIELDS, [reference_row("ETFZ", "Example ETF", asset_type="ETF")])
    write_rows(listings, LISTING_FIELDS, [])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["supported_asset_types"] == ["ETF", "Stock"]
    assert [row["ticker"] for row in report["accepted"]] == ["ETFZ"]


def test_apply_new_listings_routes_same_security_new_venue_to_supplement(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    previous_sec = reference_row(
        "QNBC",
        "QNB CORP.",
        "OTC",
        source_key="sec_company_tickers_exchange",
    )
    current_sec = reference_row(
        "QNBC",
        "QNB CORP.",
        "NASDAQ",
        source_key="sec_company_tickers_exchange",
    )
    write_rows(previous_reference, REFERENCE_FIELDS, [previous_sec])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("QNBC", "QNB Corp. - Common Stock", "NASDAQ"), current_sec],
    )
    existing = listing_row("QNBC", exchange="OTC")
    existing.update({"name": "QNB Corp", "stock_sector": "Financials", "isin": "US74726N1072"})
    write_rows(listings, LISTING_FIELDS, [existing])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"supplement": 1}
    with supplements.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["ticker"] == "QNBC"
    assert rows[0]["exchange"] == "NASDAQ"
    assert rows[0]["sector"] == "Financials"
    assert rows[0]["isin"] == "US74726N1072"
    assert list(csv.DictReader(coverage.open(newline="", encoding="utf-8"))) == []


def test_apply_new_listings_carries_metadata_across_exact_name_ticker_rename(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("SEPQ", "STF Tactical Growth & Income ETF", "NASDAQ", asset_type="ETF")],
    )
    renamed = listing_row("TUGN", exchange="NASDAQ")
    renamed.update(
        {
            "name": "STF Tactical Growth & Income ETF",
            "asset_type": "ETF",
            "stock_sector": "",
            "etf_category": "Equity",
            "isin": "US53656F1690",
        }
    )
    write_rows(listings, LISTING_FIELDS, [renamed])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])

    apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "missing-transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    with supplements.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["ticker"] == "SEPQ"
    assert rows[0]["sector"] == "Equity"
    assert rows[0]["isin"] == ""


def test_apply_new_listings_preserves_metadata_for_reviewed_same_isin_symbol_change(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("BTLN", "Brightline Interactive, Inc. - Common Stock", "NASDAQ")],
    )
    predecessor = listing_row("GGRP", exchange="NASDAQ")
    predecessor.update(
        {
            "name": "The Glimpse Group, Inc.",
            "stock_sector": "Information Technology",
            "isin": "US37892C1062",
            "aliases": "the glimpse group",
        }
    )
    write_rows(listings, LISTING_FIELDS, [predecessor])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        transitions,
        TRANSITION_FIELDS,
        [
            {
                "old_listing_key": "NASDAQ::GGRP",
                "new_listing_key": "NASDAQ::BTLN",
                "event_type": "symbol_changed",
                "identity_type": "same_isin",
                "identity_value": "US37892C1062",
                "confidence": "0.99",
                "source_key": "sec_8k_name_symbol_change",
                "source_url": "https://www.sec.gov/example",
                "reason": "CUSIP unchanged",
            }
        ],
    )

    apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["ticker"] == "BTLN"
    assert row["sector"] == "Information Technology"
    assert row["isin"] == "US37892C1062"
    assert row["aliases"] == "the glimpse group"


def test_apply_new_listings_preserves_metadata_for_btog_to_sgrx_rename(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("SGRX", "SANGRIX INC. - Class A Ordinary Shares", "NASDAQ", source_key="nasdaq_listed")],
    )
    predecessor = listing_row("BTOG", exchange="NASDAQ")
    predecessor.update(
        {
            "name": "Bit Origin Ltd",
            "country": "Cayman Islands",
            "country_code": "KY",
            "isin": "KYG216211345",
            "aliases": "bit origin",
        }
    )
    write_rows(listings, LISTING_FIELDS, [predecessor])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        transitions,
        TRANSITION_FIELDS,
        [
            {
                "old_listing_key": "NASDAQ::BTOG",
                "new_listing_key": "NASDAQ::SGRX",
                "event_type": "symbol_changed",
                "identity_type": "same_isin",
                "identity_value": "KYG216211345",
                "confidence": "0.99",
                "source_key": "sec_6k_name_symbol_change",
                "source_url": "https://www.sec.gov/example",
                "reason": "CUSIP unchanged",
            }
        ],
    )

    apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["ticker"] == "SGRX"
    assert row["isin"] == "KYG216211345"
    assert row["country"] == "Cayman Islands"
    assert row["country_code"] == "KY"
    assert row["aliases"] == "bit origin"


def test_apply_new_listings_detects_official_directory_ticker_change(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    review_dir = tmp_path / "review_overrides"
    transitions = review_dir / "listing_transitions.csv"
    drops = review_dir / "drop_entries.csv"
    reviewed = review_dir / "foreign_isin_reviewed.csv"
    metadata = review_dir / "metadata_updates.csv"

    write_rows(
        previous_reference,
        REFERENCE_FIELDS,
        [reference_row("BTOG", "Bit Origin Limited - Class A Ordinary Shares", "NASDAQ", source_key="nasdaq_listed")],
    )
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [
            reference_row("SGRX", "SANGRIX INC. - Class A Ordinary Shares", "NASDAQ", source_key="nasdaq_listed"),
            reference_row("BTOG", "SANGRIX INC.", "NASDAQ", source_key="sec_company_tickers_exchange"),
        ],
    )
    predecessor = listing_row("BTOG", exchange="NASDAQ")
    predecessor.update(
        {
            "name": "Bit Origin Ltd",
            "country": "Cayman Islands",
            "country_code": "KY",
            "isin": "KYG216211345",
        }
    )
    write_rows(listings, LISTING_FIELDS, [predecessor])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(transitions, TRANSITION_FIELDS, [])
    write_rows(drops, ["ticker", "exchange", "confidence", "reason"], [])
    write_rows(
        reviewed,
        ["ticker", "exchange", "isin", "note"],
        [
            {"ticker": "BTOG", "exchange": "NASDAQ", "isin": "KYG216211345", "note": "reviewed predecessor"},
            {"ticker": "BTOG", "exchange": "TSX", "isin": "KYG216211345", "note": "different venue"},
            {"ticker": "KEEP", "exchange": "NASDAQ", "isin": "IL0000000000", "note": "unrelated"},
        ],
    )
    write_rows(
        metadata,
        ["ticker", "exchange", "field", "decision", "proposed_value", "confidence", "reason"],
        [
            {
                "ticker": "BTOG",
                "exchange": "NASDAQ",
                "field": "stock_sector",
                "decision": "update",
                "proposed_value": "Financials",
                "confidence": "high",
                "reason": "reviewed sector",
            }
        ],
    )

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=drops,
        review_overrides_dir=review_dir,
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["detected_symbol_changes"] == 1
    assert report["summary"]["review_override_files_rekeyed"] == [
        "foreign_isin_reviewed.csv",
        "metadata_updates.csv",
    ]
    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["ticker"] == "SGRX"
    assert row["isin"] == "KYG216211345"
    with transitions.open(newline="", encoding="utf-8") as handle:
        transition = next(csv.DictReader(handle))
    assert transition["old_listing_key"] == "NASDAQ::BTOG"
    assert transition["new_listing_key"] == "NASDAQ::SGRX"
    assert transition["identity_value"] == "KYG216211345"
    with drops.open(newline="", encoding="utf-8") as handle:
        drop = next(csv.DictReader(handle))
    assert drop["ticker"] == "BTOG"
    assert drop["exchange"] == "NASDAQ"
    with reviewed.open(newline="", encoding="utf-8") as handle:
        reviewed_rows = list(csv.DictReader(handle))
    assert [(row["ticker"], row["exchange"], row["isin"]) for row in reviewed_rows] == [
        ("SGRX", "NASDAQ", "KYG216211345"),
        ("BTOG", "TSX", "KYG216211345"),
        ("KEEP", "NASDAQ", "IL0000000000"),
    ]
    with metadata.open(newline="", encoding="utf-8") as handle:
        metadata_rows = list(csv.DictReader(handle))
    assert [(row["ticker"], row["exchange"], row["field"]) for row in metadata_rows] == [
        ("SGRX", "NASDAQ", "stock_sector"),
    ]


def test_apply_new_listings_does_not_rekey_reviews_for_unrelated_new_listing(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    review_dir = tmp_path / "review_overrides"
    reviewed = review_dir / "foreign_isin_reviewed.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("NEW", "Brand New Inc. - Common Stock", "NASDAQ", source_key="nasdaq_listed")],
    )
    write_rows(listings, LISTING_FIELDS, [])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        review_dir / "listing_transitions.csv",
        TRANSITION_FIELDS,
        [],
    )
    write_rows(review_dir / "drop_entries.csv", ["ticker", "exchange", "confidence", "reason"], [])
    write_rows(
        reviewed,
        ["ticker", "exchange", "isin", "note"],
        [{"ticker": "OLD", "exchange": "NASDAQ", "isin": "IL0004960188", "note": "unrelated reviewed issuer"}],
    )

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=review_dir / "listing_transitions.csv",
        drop_entries_csv=review_dir / "drop_entries.csv",
        review_overrides_dir=review_dir,
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["detected_symbol_changes"] == 0
    assert report["summary"]["review_override_files_rekeyed"] == []
    with reviewed.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["ticker"] == "OLD"
    assert row["isin"] == "IL0004960188"
    with supplements.open(newline="", encoding="utf-8") as handle:
        supplement = next(csv.DictReader(handle))
    assert supplement["ticker"] == "NEW"
    assert supplement["isin"] == ""


def test_apply_new_listings_preserves_identity_for_reviewed_venue_change(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("OPAD", "Offerpad Solutions Inc. - Class A Common Stock", "NASDAQ")],
    )
    predecessor = listing_row("OPAD", exchange="NYSE")
    predecessor.update(
        {
            "name": "Offerpad Solutions Inc",
            "stock_sector": "Real Estate",
            "country": "United States",
            "country_code": "US",
            "isin": "US67623L5057",
        }
    )
    write_rows(listings, LISTING_FIELDS, [predecessor])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        transitions,
        TRANSITION_FIELDS,
        [
            {
                "old_listing_key": "NYSE::OPAD",
                "new_listing_key": "NASDAQ::OPAD",
                "event_type": "venue_changed",
                "identity_type": "same_isin",
                "identity_value": "US67623L5057",
                "confidence": "0.99",
                "source_key": "nasdaq_transfer_notice",
                "source_url": "https://www.nasdaqtrader.com/TraderNews.aspx?id=DTN2026-18",
                "reason": "Same ticker and CUSIP move from NYSE to Nasdaq",
            }
        ],
    )

    apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["ticker"] == "OPAD"
    assert row["exchange"] == "NASDAQ"
    assert row["sector"] == "Real Estate"
    assert row["country_code"] == "US"
    assert row["isin"] == "US67623L5057"


def test_reviewed_listing_change_can_preserve_identity_across_symbol_and_venue() -> None:
    predecessor = listing_row("SBEV", exchange="NYSE")
    predecessor["isin"] = "US84862C3025"
    candidate = {"ticker": "EDVA", "exchange": "NYSE MKT", "asset_type": "Stock"}
    transitions = [
        {
            "old_listing_key": "NYSE::SBEV",
            "new_listing_key": "NYSE MKT::EDVA",
            "event_type": "listing_changed",
            "identity_type": "same_isin",
            "identity_value": "US84862C3025",
        }
    ]

    assert reviewed_transition_identity_peers(candidate, [predecessor], transitions) == [
        predecessor
    ]


def test_apply_new_listings_does_not_trust_issuer_only_transition_for_isin(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(current_reference, REFERENCE_FIELDS, [reference_row("NEW", "Renamed Inc Common Stock")])
    predecessor = listing_row("OLD", exchange="NYSE")
    predecessor["isin"] = "US0000000001"
    write_rows(listings, LISTING_FIELDS, [predecessor])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        transitions,
        TRANSITION_FIELDS,
        [
            {
                "old_listing_key": "NYSE::OLD",
                "new_listing_key": "NYSE::NEW",
                "event_type": "symbol_changed",
                "identity_type": "same_cik",
                "identity_value": "0000000001",
                "confidence": "0.99",
                "source_key": "issuer_notice",
                "source_url": "https://www.sec.gov/example",
                "reason": "Issuer identity only",
            }
        ],
    )

    apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["isin"] == ""


def test_apply_new_listings_does_not_assume_us_domicile_for_foreign_share_wording(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("FOREIGN", "Foreign Holdings - Class A Ordinary Shares", "NASDAQ")],
    )
    write_rows(listings, LISTING_FIELDS, [])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])

    apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["country"] == ""
    assert row["country_code"] == ""


def test_apply_new_listings_does_not_let_old_ticker_identity_bypass_current_ticker_collision(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(current_reference, REFERENCE_FIELDS, [reference_row("ABC", "Beta Corp Common Stock")])
    current_occupant = listing_row("ABC", exchange="ASX")
    current_occupant["name"] = "Alpha Corp"
    old_identity = listing_row("OLD", exchange="NASDAQ")
    old_identity["name"] = "Beta Corp Common Stock"
    write_rows(listings, LISTING_FIELDS, [current_occupant, old_identity])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"coverage_expansion": 1}
    with coverage.open(newline="", encoding="utf-8") as handle:
        assert next(csv.DictReader(handle))["listing_key"] == "NYSE::ABC"


def test_resolved_listing_metadata_keeps_country_pairs_coherent():
    row = reference_row("ABC", "ABC Corp Common Stock")

    assert resolved_listing_metadata(
        row,
        [{"country": "", "country_code": "CA", "asset_type": "Stock"}],
    )[1:3] == ("Canada", "CA")
    assert resolved_listing_metadata(
        row,
        [
            {"country": "Canada", "country_code": "", "asset_type": "Stock"},
            {"country": "", "country_code": "US", "asset_type": "Stock"},
        ],
    )[1:3] == ("", "")


def test_apply_new_listings_requires_security_evidence_for_same_ticker_name_match(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(current_reference, REFERENCE_FIELDS, [reference_row("ABC", "ABC Corp Common Stock")])
    occupant = listing_row("ABC", exchange="OTC")
    occupant["name"] = "ABC Corp Common Stock"
    write_rows(listings, LISTING_FIELDS, [occupant])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"coverage_expansion": 1}


def test_apply_new_listings_skips_keys_already_in_coverage(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(current_reference, REFERENCE_FIELDS, [reference_row("ABC", "ABC Corp Common Stock")])
    write_rows(listings, LISTING_FIELDS, [])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    existing = listing_row("ABC", exchange="NYSE")
    existing["name"] = "Existing ABC Corp"
    write_rows(coverage, LISTING_FIELDS, [existing])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["accepted"] == []
    assert report["summary"]["skipped_by_reason"] == {"already_in_coverage": 1}
    with coverage.open(newline="", encoding="utf-8") as handle:
        assert len(list(csv.DictReader(handle))) == 1


def test_apply_new_listings_skips_canonical_drop_for_nyse_mkt_source_row(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    drops = tmp_path / "drop_entries.csv"

    write_rows(previous_reference, REFERENCE_FIELDS, [])
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [reference_row("BGI", "Birks Group Inc. Common Stock", exchange="NYSE MKT")],
    )
    write_rows(listings, LISTING_FIELDS, [])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        drops,
        ["ticker", "exchange", "confidence", "reason"],
        [{"ticker": "BGI", "exchange": "NYSE", "confidence": "0.99", "reason": "official delisting"}],
    )

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        drop_entries_csv=drops,
        listing_transitions_csv=tmp_path / "listing_transitions.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["accepted"] == []
    assert report["summary"]["skipped_by_reason"] == {"reviewed_drop_entry": 1}


def _gm_predecessor() -> dict[str, str]:
    predecessor = listing_row("GM", exchange="NYSE")
    predecessor.update(
        {
            "name": "General Motors Company",
            "stock_sector": "Consumer Discretionary",
            "country": "United States",
            "country_code": "US",
            "isin": "US37045V1008",
            "aliases": "general motors",
        }
    )
    return predecessor


def test_apply_new_listings_detects_same_ticker_venue_move_when_sec_venue_lags(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    review_dir = tmp_path / "review_overrides"
    transitions = review_dir / "listing_transitions.csv"
    drops = review_dir / "drop_entries.csv"
    removals = review_dir / "remove_aliases.csv"

    previous_directory = reference_row("GM", "General Motors Company Common Stock", "NYSE")
    lagging_sec = reference_row(
        "GM",
        "General Motors Co",
        "NYSE",
        source_key="sec_company_tickers_exchange",
    )
    current_directory = reference_row(
        "GM",
        "General Motors Company - Common Stock",
        "NASDAQ",
        source_key="nasdaq_listed",
    )
    write_rows(previous_reference, REFERENCE_FIELDS, [previous_directory, lagging_sec])
    write_rows(current_reference, REFERENCE_FIELDS, [current_directory, lagging_sec])
    peer = listing_row("0R0E", exchange="LSE")
    peer.update({"name": "General Motors Co.", "isin": "US37045V1008", "aliases": "general motors"})
    write_rows(listings, LISTING_FIELDS, [_gm_predecessor(), peer])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(transitions, TRANSITION_FIELDS, [])
    write_rows(drops, ["ticker", "exchange", "confidence", "reason"], [])
    write_rows(
        removals,
        ["ticker", "exchange", "alias", "reason", "confidence"],
        [
            {
                "ticker": "GM",
                "exchange": "NYSE",
                "alias": "chevy",
                "reason": "brand nickname",
                "confidence": "0.9",
            }
        ],
    )

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=drops,
        review_overrides_dir=review_dir,
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"supplement": 1}
    assert report["summary"]["detected_venue_changes"] == 1
    assert report["summary"]["detected_symbol_changes"] == 0
    assert report["summary"]["review_override_files_rekeyed"] == ["remove_aliases.csv"]
    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["ticker"] == "GM"
    assert row["exchange"] == "NASDAQ"
    assert row["sector"] == "Consumer Discretionary"
    assert row["country_code"] == "US"
    assert row["isin"] == "US37045V1008"
    assert row["aliases"] == "general motors"
    assert list(csv.DictReader(coverage.open(newline="", encoding="utf-8"))) == []
    with transitions.open(newline="", encoding="utf-8") as handle:
        transition = next(csv.DictReader(handle))
    assert transition["old_listing_key"] == "NYSE::GM"
    assert transition["new_listing_key"] == "NASDAQ::GM"
    assert transition["event_type"] == "venue_changed"
    assert transition["identity_type"] == "same_isin"
    assert transition["identity_value"] == "US37045V1008"
    with drops.open(newline="", encoding="utf-8") as handle:
        drop = next(csv.DictReader(handle))
    assert drop["ticker"] == "GM"
    assert drop["exchange"] == "NYSE"
    assert "NASDAQ::GM" in drop["reason"]
    with removals.open(newline="", encoding="utf-8") as handle:
        removal = next(csv.DictReader(handle))
    assert removal["ticker"] == "GM"
    assert removal["exchange"] == "NASDAQ"
    assert removal["alias"] == "chevy"


def test_apply_new_listings_keeps_distinct_security_while_old_venue_stays_listed(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"
    drops = tmp_path / "drop_entries.csv"

    previous_directory = reference_row("GM", "General Motors Company Common Stock", "NYSE")
    current_directory = reference_row(
        "GM",
        "General Motors Company - Common Stock",
        "NASDAQ",
        source_key="nasdaq_listed",
    )
    write_rows(previous_reference, REFERENCE_FIELDS, [previous_directory])
    write_rows(current_reference, REFERENCE_FIELDS, [previous_directory, current_directory])
    write_rows(listings, LISTING_FIELDS, [_gm_predecessor()])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(transitions, TRANSITION_FIELDS, [])
    write_rows(drops, ["ticker", "exchange", "confidence", "reason"], [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=drops,
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"coverage_expansion": 1}
    assert report["summary"]["detected_venue_changes"] == 0
    with coverage.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["listing_key"] == "NASDAQ::GM"
    assert row["isin"] == ""
    assert list(csv.DictReader(transitions.open(newline="", encoding="utf-8"))) == []
    assert list(csv.DictReader(drops.open(newline="", encoding="utf-8"))) == []


def test_apply_new_listings_does_not_inherit_vanished_ticker_when_name_differs(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"

    write_rows(
        previous_reference,
        REFERENCE_FIELDS,
        [reference_row("GM", "Totally Different Corp Common Stock", "NYSE")],
    )
    write_rows(
        current_reference,
        REFERENCE_FIELDS,
        [
            reference_row(
                "GM",
                "General Motors Company - Common Stock",
                "NASDAQ",
                source_key="nasdaq_listed",
            )
        ],
    )
    predecessor = listing_row("GM", exchange="NYSE")
    predecessor.update({"name": "Totally Different Corp", "isin": "US0000000001"})
    write_rows(listings, LISTING_FIELDS, [predecessor])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(transitions, TRANSITION_FIELDS, [])

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=tmp_path / "drop_entries.csv",
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["accepted_by_target"] == {"coverage_expansion": 1}
    assert report["summary"]["detected_venue_changes"] == 0
    with coverage.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["isin"] == ""
    assert list(csv.DictReader(transitions.open(newline="", encoding="utf-8"))) == []


def test_apply_new_listings_does_not_overwrite_reviewed_venue_transition(tmp_path):
    previous_reference = tmp_path / "previous.csv"
    current_reference = tmp_path / "current.csv"
    listings = tmp_path / "listings.csv"
    supplements = tmp_path / "supplements.csv"
    coverage = tmp_path / "coverage.csv"
    transitions = tmp_path / "listing_transitions.csv"
    drops = tmp_path / "drop_entries.csv"
    reviewed_reason = "Reviewed SEC Form 8-A12B and DTN2026-27 transfer."

    previous_directory = reference_row("GM", "General Motors Company Common Stock", "NYSE")
    current_directory = reference_row(
        "GM",
        "General Motors Company - Common Stock",
        "NASDAQ",
        source_key="nasdaq_listed",
    )
    write_rows(previous_reference, REFERENCE_FIELDS, [previous_directory])
    write_rows(current_reference, REFERENCE_FIELDS, [current_directory])
    write_rows(listings, LISTING_FIELDS, [_gm_predecessor()])
    write_rows(supplements, SUPPLEMENT_FIELDS, [])
    write_rows(coverage, LISTING_FIELDS, [])
    write_rows(
        transitions,
        TRANSITION_FIELDS,
        [
            {
                "old_listing_key": "NYSE::GM",
                "new_listing_key": "NASDAQ::GM",
                "event_type": "venue_changed",
                "identity_type": "same_isin",
                "identity_value": "US37045V1008",
                "confidence": "0.99",
                "source_key": "sec_8a12b_listing_transfer",
                "source_url": "https://www.sec.gov/Archives/edgar/data/1467858/000119312526463457/d159065d8a12b.htm",
                "reason": reviewed_reason,
            }
        ],
    )
    write_rows(
        drops,
        ["ticker", "exchange", "confidence", "reason"],
        [
            {
                "ticker": "GM",
                "exchange": "NYSE",
                "confidence": "0.99",
                "reason": "Reviewed issuer venue transition NYSE::GM to NASDAQ::GM.",
            }
        ],
    )

    report = apply_new_listings(
        previous_reference_csv=previous_reference,
        current_reference_csv=current_reference,
        listings_csv=listings,
        supplement_csv=supplements,
        coverage_expansion_csv=coverage,
        listing_transitions_csv=transitions,
        drop_entries_csv=drops,
        report_json=tmp_path / "report.json",
        report_md=tmp_path / "report.md",
    )

    assert report["summary"]["detected_venue_changes"] == 1
    assert report["summary"]["accepted_by_target"] == {"supplement": 1}
    with supplements.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["isin"] == "US37045V1008"
    assert row["aliases"] == "general motors"
    with transitions.open(newline="", encoding="utf-8") as handle:
        stored = list(csv.DictReader(handle))
    assert len(stored) == 1
    assert stored[0]["reason"] == reviewed_reason
    assert stored[0]["source_key"] == "sec_8a12b_listing_transfer"
    with drops.open(newline="", encoding="utf-8") as handle:
        drop = next(csv.DictReader(handle))
    assert drop["reason"] == "Reviewed issuer venue transition NYSE::GM to NASDAQ::GM."
