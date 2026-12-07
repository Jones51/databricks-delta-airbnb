# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Update the current listings
# MAGIC Merges the latest version of each listing from `listings_snapshots` into `listings_current`.
# MAGIC Running it again without new data changes nothing.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from airbnb_delta.current import merge_current

SNAPSHOTS = "workspace.airbnb.listings_snapshots"
CURRENT = "workspace.airbnb.listings_current"

# COMMAND ----------

result = merge_current(spark, SNAPSHOTS, CURRENT)
print(f"updated: {result.num_updated_rows}, inserted: {result.num_inserted_rows}")

# COMMAND ----------

display(spark.sql(f"SELECT count(*) AS total_rows, count(DISTINCT listing_id) AS listings FROM {CURRENT}"))

# COMMAND ----------

# Only these columns: the full history also shows the user's email and account id
display(spark.sql(f"DESCRIBE HISTORY {CURRENT}").select("version", "timestamp", "operation", "operationMetrics"))