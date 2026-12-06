"""Read, clean and store Inside Airbnb listings snapshots."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Columns that describe the listing. A change in any of them is a real change.
# Scrape metadata stays out: it is different in every snapshot.
# `bedrooms` is not loaded: it is empty in 26% of June 2026 and 0.05% of September,
# which would look like thousands of changes.
BUSINESS_COLUMNS = [
    "name",
    "host_id",
    "neighbourhood",
    "property_type",
    "room_type",
    "accommodates",
    "minimum_nights",
    "price",
]

SNAPSHOTS_SCHEMA = """
    listing_id BIGINT NOT NULL,
    name STRING,
    host_id BIGINT,
    neighbourhood STRING,
    property_type STRING,
    room_type STRING,
    accommodates INT,
    minimum_nights INT,
    price DECIMAL(10, 2),
    scrape_source STRING,
    last_scraped DATE,
    snapshot_date DATE NOT NULL,
    row_hash STRING NOT NULL
"""


def read_listings_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read the raw file with every column as string. Types are set in clean_listings."""
    return spark.read.csv(
        path,
        header=True,
        inferSchema=False,
        sep=",",
        quote='"',
        escape='"',
        multiLine=True,
        mode="FAILFAST",  # stop on a malformed row instead of loading shifted columns
    )


def text(column: str):
    """Trim a raw column and turn empty text into null."""
    return F.nullif(F.trim(F.col(column)), F.lit(""))


def parse_price(column: str):
    """'$1,234.00' -> 1234.00. An empty price is unknown, so it becomes null and not zero."""
    return F.regexp_replace(text(column), "[$,]", "").cast("decimal(10,2)")


def clean_listings(raw: DataFrame) -> DataFrame:
    """One typed row per listing, with the snapshot date and a hash of the business columns."""
    typed = raw.select(
        text("id").cast("bigint").alias("listing_id"),
        text("name").alias("name"),
        text("host_id").cast("bigint").alias("host_id"),
        text("neighbourhood_cleansed").alias("neighbourhood"),
        text("property_type").alias("property_type"),
        text("room_type").alias("room_type"),
        text("accommodates").cast("int").alias("accommodates"),
        text("minimum_nights").cast("int").alias("minimum_nights"),
        parse_price("price").alias("price"),
        text("source").alias("scrape_source"),
        text("last_scraped").cast("date").alias("last_scraped"),
        # The date comes from the file (scrape_id = yyyyMMddHHmmss), not from whoever runs
        # the load: the same file always lands on the same date.
        F.to_date(F.substring(text("scrape_id"), 1, 8), "yyyyMMdd").alias("snapshot_date"),
    )
    # to_json keeps the column names, so a null in one column and a null in another
    # do not produce the same hash.
    return typed.withColumn("row_hash", F.sha2(F.to_json(F.struct(*BUSINESS_COLUMNS)), 256))


def write_snapshot(spark: SparkSession, listings: DataFrame, table: str) -> str:
    """Replace one snapshot date in the history table and return that date.

    Running the same file again replaces its own rows, so nothing is duplicated.
    """
    check = listings.agg(
        F.count("*").alias("total"),
        F.countDistinct("listing_id").alias("unique_ids"),
        F.min("snapshot_date").alias("first_date"),
        F.max("snapshot_date").alias("last_date"),
    ).first()
    if check.total == 0:
        raise ValueError("The snapshot is empty")
    if check.total != check.unique_ids:
        raise ValueError(f"listing_id must be filled and unique: {check.total} rows, {check.unique_ids} ids")
    if check.first_date is None or check.first_date != check.last_date:
        raise ValueError(f"Expected one snapshot date, found {check.first_date} to {check.last_date}")

    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SNAPSHOTS_SCHEMA}) USING DELTA")
    (
        listings.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"snapshot_date = DATE'{check.first_date}'")
        .saveAsTable(table)
    )
    return str(check.first_date)
