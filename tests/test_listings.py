import csv
from datetime import date
from decimal import Decimal

import pytest

from airbnb_delta.listings import clean_listings, read_listings_csv, write_snapshot

RAW_ROW = {
    "id": "1710933572119600327",
    "scrape_id": "20260619061251",
    "last_scraped": "2026-06-20",
    "source": "city scrape",
    "name": "Flat near the park",
    "host_id": "42",
    "neighbourhood_cleansed": "Camden",
    "property_type": "Entire rental unit",
    "room_type": "Entire home/apt",
    "accommodates": "2",
    "minimum_nights": "3",
    "price": "$95.00",
}


@pytest.fixture
def load(spark, tmp_path):
    """Write rows to a real CSV file and run them through the read and clean steps."""

    def _load(*changes):
        path = tmp_path / "listings.csv"
        with path.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=RAW_ROW)
            writer.writeheader()
            writer.writerows(RAW_ROW | change for change in changes)
        return clean_listings(read_listings_csv(spark, str(path)))

    return _load


def test_clean_listings_parses_price_and_types(load):
    rows = load(
        {"id": "1", "price": "$1,234.00", "name": 'Line one\nline "two", end'},
        {"id": "2", "price": ""},
        {},
    ).collect()
    by_id = {row.listing_id: row for row in rows}

    assert by_id[1].price == Decimal("1234.00")
    assert by_id[1].name == 'Line one\nline "two", end'
    assert by_id[2].price is None
    assert by_id[1710933572119600327].snapshot_date == date(2026, 6, 19)


def test_row_hash_ignores_scrape_metadata(load):
    june, september, new_price = (
        load(change).first().row_hash
        for change in (
            {},
            {"scrape_id": "20260917015706", "last_scraped": "2026-09-18", "source": ""},
            {"price": "$96.00"},
        )
    )
    assert june == september
    assert june != new_price


def test_write_snapshot_twice_does_not_duplicate(spark, load):
    june = [{"id": "1"}, {"id": "2"}]
    september = [{"id": i, "scrape_id": "20260917015706"} for i in ("2", "3")]

    for snapshot in (june, september, june):
        write_snapshot(spark, load(*snapshot), "snapshots_rerun")

    rows = spark.table("snapshots_rerun").orderBy("snapshot_date", "listing_id").collect()
    assert [(str(r.snapshot_date), r.listing_id) for r in rows] == [
        ("2026-06-19", 1),
        ("2026-06-19", 2),
        ("2026-09-17", 2),
        ("2026-09-17", 3),
    ]


def test_write_snapshot_rejects_duplicate_ids(spark, load):
    with pytest.raises(ValueError, match="unique"):
        write_snapshot(spark, load({"id": "1"}, {"id": "1"}), "snapshots_rejected")
