import csv

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from airbnb_delta.listings import clean_listings, read_listings_csv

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


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark session with Delta Lake. Tables go to a temporary warehouse."""
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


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
