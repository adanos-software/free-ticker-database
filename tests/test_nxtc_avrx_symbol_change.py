"""NextCure, Inc. became Avere Therapeutics, Inc. and changed Nasdaq symbol NXTC to AVRX.

The reverse merger closed 2026-12-11. Each three NXTC shares converted into one
share, and the common stock began trading as AVRX on 2026-12-14. The SEC
registrant CIK stayed 0001661059. The CUSIP changed, so the stored predecessor
ISIN US65343E1082 is not copied onto AVRX.
"""

from __future__ import annotations

from pathlib import Path

from scripts.lib.dataio import load_csv


ROOT = Path(__file__).resolve().parents[1]
OLD_ISIN = "US65343E1082"
NEW_ISIN = "US65343E3062"


def test_nxtc_to_avrx_is_a_same_cik_symbol_change() -> None:
    rows = [
        row
        for row in load_csv(ROOT / "data/review_overrides/listing_transitions.csv")
        if row.get("old_listing_key") == "NASDAQ::NXTC"
    ]
    assert len(rows) == 1
    row = rows[0]
    assert row["new_listing_key"] == "NASDAQ::AVRX"
    assert row["event_type"] == "symbol_changed"
    assert row["identity_type"] == "same_cik"
    assert row["identity_value"] == "0001661059"
    assert row["source_url"].startswith("https://www.sec.gov/")


def test_nxtc_predecessor_is_dropped_and_avrx_keeps_reviewed_successor_metadata() -> None:
    drops = [
        row
        for row in load_csv(ROOT / "data/review_overrides/drop_entries.csv")
        if row.get("ticker") == "NXTC" and row.get("exchange") == "NASDAQ"
    ]
    assert len(drops) == 1
    assert "NASDAQ::AVRX" in drops[0]["reason"]

    tickers = {
        row["ticker"]: row
        for row in load_csv(ROOT / "data/tickers.csv")
        if row.get("exchange") == "NASDAQ" and row.get("ticker") in {"NXTC", "AVRX"}
    }
    assert list(tickers) == ["AVRX"]
    successor = tickers["AVRX"]
    assert successor["isin"] == NEW_ISIN
    assert successor["isin"] != OLD_ISIN
    assert successor["stock_sector"] == "Health Care"
    assert "Avere Therapeutics" in successor["name"]
    aliases = set(successor["aliases"].split("|"))
    assert {"nextcure", "nxtc", "avere therapeutics"} <= aliases
