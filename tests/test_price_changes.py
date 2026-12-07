from airbnb_delta.listings import write_snapshot
from airbnb_delta.price_changes import build_price_changes


def test_price_change_between_snapshots(spark, load):
    june = {"1": "$100.00", "2": "$200.00", "3": "$300.00", "4": "", "5": "$500.00", "7": "$700.00", "8": "$0.00"}
    september = {"1": "$125.00", "2": "$150.00", "3": "", "4": "$400.00", "6": "$600.00", "7": "$700.00", "8": "$80.00"}
    for scrape_id, prices in (("20260619061251", june), ("20260917015706", september)):
        rows = [{"scrape_id": scrape_id, "id": listing_id, "price": price} for listing_id, price in prices.items()]
        write_snapshot(spark, load(*rows), "price_snapshots")

    build_price_changes(spark, "price_snapshots", "price_changes")
    build_price_changes(spark, "price_snapshots", "price_changes")  # a rerun must not add rows

    result = {
        row.listing_id: (row.price_change, row.price_change_pct) for row in spark.table("price_changes").collect()
    }
    assert result == {
        1: (25, 25),  # went up
        2: (-50, -25),  # went down
        3: (None, None),  # price missing in September: unknown, not a drop to zero
        4: (None, None),  # price missing in June
        7: (0, 0),  # same price
        8: (80, None),  # previous price is zero: there is no percentage
        # 5 and 6 are in only one snapshot, so there is nothing to compare
    }
    assert spark.table("price_changes").count() == 6
