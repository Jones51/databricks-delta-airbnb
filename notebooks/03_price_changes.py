# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Price changes between snapshots
# MAGIC Rebuilds `listing_price_changes` from the history, with one row per listing and pair of consecutive snapshots.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from airbnb_delta.price_changes import build_price_changes

SNAPSHOTS = "workspace.airbnb.listings_snapshots"
PRICE_CHANGES = "workspace.airbnb.listing_price_changes"

# COMMAND ----------

build_price_changes(spark, SNAPSHOTS, PRICE_CHANGES)

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT count(*) AS total_rows,
               count(price_change) AS comparable,
               count_if(price_change > 0) AS went_up,
               count_if(price_change < 0) AS went_down,
               count_if(price_change = 0) AS same_price,
               median(price_change_pct) AS median_pct
        FROM {PRICE_CHANGES}
    """)
)

# COMMAND ----------

# Median instead of average: a few listings change by more than 10 times and distort the average
display(
    spark.sql(f"""
        SELECT neighbourhood, count(price_change) AS comparable, median(price_change_pct) AS median_pct
        FROM {PRICE_CHANGES}
        GROUP BY neighbourhood
        HAVING count(price_change) >= 100
        ORDER BY median_pct DESC
    """)
)