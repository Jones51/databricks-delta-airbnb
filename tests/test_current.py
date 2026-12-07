import pytest

from airbnb_delta.current import merge_current
from airbnb_delta.listings import write_snapshot

JUNE = {"scrape_id": "20260619061251"}
JULY = {"scrape_id": "20260715000000"}
SEPTEMBER = {"scrape_id": "20260917015706"}


@pytest.fixture
def run_load(spark, load):
    """Run a full load: store the snapshot in the history and merge it into the current table."""
    for table in ("snapshots", "current_listings"):
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    def _run_load(month, prices):
        rows = [month | {"id": listing_id, "price": price} for listing_id, price in prices.items()]
        write_snapshot(spark, load(*rows), "snapshots")
        result = merge_current(spark, "snapshots", "current_listings")
        return result.num_updated_rows, result.num_inserted_rows

    return _run_load


def current_prices(spark):
    return {row.listing_id: float(row.price) for row in spark.table("current_listings").collect()}


def test_merge_updates_only_changed_and_inserts_new(spark, run_load):
    assert run_load(JUNE, {"1": "$100.00", "2": "$200.00", "3": "$300.00"}) == (0, 3)

    # 1 changed, 2 is the same, 3 is not in the new file, 4 is new
    assert run_load(SEPTEMBER, {"1": "$110.00", "2": "$200.00", "4": "$400.00"}) == (1, 1)
    assert current_prices(spark) == {1: 110, 2: 200, 3: 300, 4: 400}


def test_same_load_twice_changes_nothing(spark, run_load):
    run_load(JUNE, {"1": "$100.00"})
    september = {"1": "$110.00", "2": "$200.00"}
    run_load(SEPTEMBER, september)

    assert run_load(SEPTEMBER, september) == (0, 0)
    assert current_prices(spark) == {1: 110, 2: 200}


def test_late_snapshot_does_not_overwrite_newer_data(spark, run_load):
    run_load(JUNE, {"1": "$100.00"})
    run_load(SEPTEMBER, {"1": "$100.00"})

    # July arrives after September, with a price that is no longer valid
    run_load(JULY, {"1": "$150.00"})
    assert current_prices(spark) == {1: 100}
