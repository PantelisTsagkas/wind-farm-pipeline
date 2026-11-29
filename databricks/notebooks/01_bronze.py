# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze: load raw files with Auto Loader
# MAGIC
# MAGIC Every column is kept as text, exactly as it arrived. Two columns are added for lineage:
# MAGIC the source file name and the load time. Auto Loader remembers which files it has loaded,
# MAGIC so running this again only loads new files.

# COMMAND ----------

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.append(str(Path.cwd().parent))
from spark_transforms import RAW_SCHEMA

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "wind_farm")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

landing_path = f"/Volumes/{catalog}/{schema}/landing/readings"
checkpoint_path = f"/Volumes/{catalog}/{schema}/checkpoints/bronze_readings"
bronze_table = f"{catalog}.{schema}.bronze_readings"

# COMMAND ----------

raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .schema(RAW_SCHEMA)
    .load(landing_path)
    .select(
        "*",
        F.col("_metadata.file_name").alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    )
)

query = (
    raw.writeStream.option("checkpointLocation", checkpoint_path)
    # Load everything new, then stop. Run it on a schedule for batch-style loading.
    .trigger(availableNow=True)
    .toTable(bronze_table)
)
query.awaitTermination()

# COMMAND ----------

display(
    spark.table(bronze_table)
    .groupBy("source_file", "ingested_at")
    .count()
    .orderBy("ingested_at", "source_file")
)
