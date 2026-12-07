# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Load a listings snapshot
# MAGIC Reads one Inside Airbnb file from the volume and stores it in `listings_snapshots`.
# MAGIC Running the same month again replaces its rows.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from airbnb_delta.listings import clean_listings, read_listings_csv, write_snapshot

# COMMAND ----------

dbutils.widgets.dropdown("snapshot_month", "2026-06", ["2026-06", "2026-09"])
snapshot_month = dbutils.widgets.get("snapshot_month")

SOURCE = f"/Volumes/workspace/airbnb/raw/{snapshot_month}-listings.csv.gz"
TABLE = "workspace.airbnb.listings_snapshots"

# COMMAND ----------

listings = clean_listings(read_listings_csv(spark, SOURCE))
snapshot_date = write_snapshot(spark, listings, TABLE)
print(f"{SOURCE} loaded as snapshot_date = {snapshot_date}")

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT snapshot_date,
               count(*) AS total_rows,
               count(DISTINCT listing_id) AS listings,
               count(price) AS with_price
        FROM {TABLE}
        GROUP BY snapshot_date
        ORDER BY snapshot_date
    """)
)

# COMMAND ----------

# Only these columns: the full history also shows the user's email and account id
display(spark.sql(f"DESCRIBE HISTORY {TABLE}").select("version", "timestamp", "operation", "operationMetrics"))