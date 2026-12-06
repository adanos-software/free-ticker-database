from __future__ import annotations

from pathlib import Path

from scripts.lib.dataio import load_csv


ROOT = Path(__file__).resolve().parents[1]
PRE_CONSOLIDATION_ISIN = "KYG136931097"
POST_CONSOLIDATION_ISIN = "KYG136931170"


def test_bright_future_post_consolidation_isin_is_applied() -> None:
    # HKEX::01351 completed a 5-for-1 consolidation; parallel trading via
    # counter 02956 ended 2026-12-04. Only durable invariants are pinned here,
    # never transient upstream names from the HKEX securities list.
    listings = [
        row
        for row in load_csv(ROOT / "data/listings.csv")
        if row.get("listing_key") == "HKEX::01351"
    ]
    assert len(listings) == 1
    stored_isin = listings[0]["isin"]
    assert stored_isin == POST_CONSOLIDATION_ISIN
    assert stored_isin != PRE_CONSOLIDATION_ISIN

    isin_updates = [
        row
        for row in load_csv(ROOT / "data/review_overrides/metadata_updates.csv")
        if row.get("ticker") == "01351"
        and row.get("exchange") == "HKEX"
        and row.get("field") == "isin"
        and row.get("decision") == "update"
    ]
    assert len(isin_updates) == 1
    assert isin_updates[0]["proposed_value"] == POST_CONSOLIDATION_ISIN

    allowlist = [
        row
        for row in load_csv(ROOT / "data/reports/entry_quality_warn_allowlist.csv")
        if row.get("listing_key") == "HKEX::01351"
    ]
    assert allowlist == []

    reference = [
        row
        for row in load_csv(ROOT / "data/masterfiles/reference.csv")
        if row.get("source_key") == "hkex_securities_list"
        and row.get("exchange") == "HKEX"
        and row.get("ticker") == "01351"
    ]
    for row in reference:
        if row.get("isin"):
            assert row["isin"] == stored_isin
