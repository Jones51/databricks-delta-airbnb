"""Compare each listing's price with its previous snapshot."""

from pyspark.sql import SparkSession

PRICE_CHANGES_SQL = """
WITH with_previous AS (
    SELECT
        listing_id,
        name,
        neighbourhood,
        room_type,
        snapshot_date,
        price,
        LAG(snapshot_date) OVER (PARTITION BY listing_id ORDER BY snapshot_date) AS previous_snapshot_date,
        LAG(price) OVER (PARTITION BY listing_id ORDER BY snapshot_date) AS previous_price
    FROM {snapshots}
)
SELECT
    *,
    price - previous_price AS price_change,
    ROUND(price_change / NULLIF(previous_price, 0) * 100, 2) AS price_change_pct
FROM with_previous
WHERE previous_snapshot_date IS NOT NULL
"""


def build_price_changes(spark: SparkSession, snapshots_table: str, target_table: str) -> None:
    """Rebuild the table from the history, so running it again gives the same result."""
    query = PRICE_CHANGES_SQL.format(snapshots=snapshots_table)
    spark.sql(f"CREATE OR REPLACE TABLE {target_table} USING DELTA AS {query}")
