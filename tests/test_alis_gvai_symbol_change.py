"""Calisa Acquisition Corp completed its business combination and now trades as GVAI.

The combination closed 2026-12-10. Calisa changed its name to Goodvision AI
Holding Limited, and the Class A ordinary shares began trading as GVAI on
2026-12-11 while ALIS ceased trading. The SEC registrant CIK stayed 0002026767.
The CUSIP changed, so the stored predecessor ISIN KYG1771C1015 is not copied
onto GVAI.
"""

from __future__ import annotations

from pathlib import Path

from scripts.lib.dataio import load_csv


ROOT = Path(__file__).resolve().parents[1]
OLD_ISIN = "KYG1771C1015"
NEW_ISIN = "KYG4001H1065"


def test_alis_to_gvai_is_a_same_cik_symbol_change() -> None:
    rows = [
        row
        for row in load_csv(ROOT / "data/review_overrides/listing_transitions.csv")
        if row.get("old_listing_key") == "NASDAQ::ALIS"
    ]
    assert len(rows) == 1
    row = rows[0]
    assert row["new_listing_key"] == "NASDAQ::GVAI"
    assert row["event_type"] == "symbol_changed"
    assert row["identity_type"] == "same_cik"
    assert row["identity_value"] == "0002026767"
    assert row["source_url"].startswith("https://www.sec.gov/")
    assert "goodvision.ai/news/" in row["reason"]


def test_alis_predecessor_is_dropped_and_gvai_keeps_reviewed_successor_metadata() -> None:
    drops = [
        row
        for row in load_csv(ROOT / "data/review_overrides/drop_entries.csv")
        if row.get("ticker") == "ALIS" and row.get("exchange") == "NASDAQ"
    ]
    assert len(drops) == 1
    assert "NASDAQ::GVAI" in drops[0]["reason"]

    tickers = {
        row["ticker"]: row
        for row in load_csv(ROOT / "data/tickers.csv")
        if row.get("exchange") == "NASDAQ" and row.get("ticker") in {"ALIS", "GVAI"}
    }
    assert list(tickers) == ["GVAI"]
    successor = tickers["GVAI"]
    assert successor["isin"] == NEW_ISIN
    assert successor["isin"] != OLD_ISIN
    assert successor["stock_sector"] == "Information Technology"
    assert successor["country_code"] == "KY"
    assert "Goodvision AI Holding" in successor["name"]
    aliases = set(successor["aliases"].split("|"))
    assert {"calisa acquisition", "alis", "goodvision ai holding"} <= aliases
