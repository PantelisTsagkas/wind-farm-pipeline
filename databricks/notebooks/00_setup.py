# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC
# MAGIC Creates a schema and two volumes, then copies the raw CSVs from this repo into the
# MAGIC landing volume, where Auto Loader will pick them up.
# MAGIC
# MAGIC - `landing`: raw files arrive here, like an S3 landing bucket
# MAGIC - `checkpoints`: Auto Loader's record of which files it has already loaded

# COMMAND ----------

import shutil
from pathlib import Path

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "wind_farm")
# Copy fewer files to watch Auto Loader pick up only the new ones on the next run.
dbutils.widgets.dropdown("files_to_copy", "3", ["1", "2", "3"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
files_to_copy = int(dbutils.widgets.get("files_to_copy"))

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.checkpoints")

# COMMAND ----------

# This notebook sits in databricks/notebooks, so the repo root is two folders up.
repo_raw = Path.cwd().parents[1] / "data" / "raw"
landing = Path(f"/Volumes/{catalog}/{schema}/landing/readings")
landing.mkdir(parents=True, exist_ok=True)

for source in sorted(repo_raw.glob("data_group_*.csv"))[:files_to_copy]:
    shutil.copy(source, landing / source.name)
    print(f"Copied {source.name}")

print(sorted(p.name for p in landing.iterdir()))
