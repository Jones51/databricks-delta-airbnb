"""Keep one row per listing, with its most recent version."""

from pyspark.sql import Row, SparkSession

from airbnb_delta.listings import SNAPSHOTS_SCHEMA

MERGE_SQL = """
MERGE INTO {current} AS t
USING (
    SELECT *
    FROM {snapshots}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY listing_id
        ORDER BY snapshot_date DESC
    ) = 1
) AS s
ON s.listing_id = t.listing_id
WHEN MATCHED AND s.row_hash <> t.row_hash THEN
    UPDATE SET *
WHEN NOT MATCHED THEN
    INSERT *
"""


def merge_current(spark: SparkSession, snapshots_table: str, current_table: str) -> Row:
    """Merge the latest version of each listing and return the MERGE row counts."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {current_table} ({SNAPSHOTS_SCHEMA}) USING DELTA")
    return spark.sql(MERGE_SQL.format(current=current_table, snapshots=snapshots_table)).first()
