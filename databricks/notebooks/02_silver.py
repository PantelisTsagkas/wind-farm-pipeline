# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver: clean the readings
# MAGIC
# MAGIC Applies the same rules as the pandas pipeline (see the main README) and writes:
# MAGIC
# MAGIC - `silver_readings`: one trusted row per turbine per hour, with flag columns
# MAGIC - `dq_report`: one row per rule per run, so quality can be tracked over time

# COMMAND ----------

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.append(str(Path.cwd().parent))
from spark_transforms import clean_readings

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "wind_farm")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# The timestamps look like UTC (27 March, the clock change, has 24 hours), so read
# them as UTC. Otherwise days could shift with the workspace's time zone.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

bronze = spark.table(f"{catalog}.{schema}.bronze_readings").drop("ingested_at")
silver, metrics = clean_readings(bronze)

(
    silver.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.silver_readings")
)

# COMMAND ----------

report = spark.createDataFrame(
    [(name, float(value)) for name, value in metrics.items()],
    "metric STRING, value DOUBLE",
).withColumn("run_at", F.current_timestamp())
report.write.mode("append").saveAsTable(f"{catalog}.{schema}.dq_report")

display(report)

# COMMAND ----------

# Counts that should be zero on clean data. Anything above zero needs a look.
problem_metrics = [
    name
    for name in metrics
    if name.startswith(("dropped_", "missing_", "out_of_range_", "flagged_")) and metrics[name] > 0
]
if problem_metrics:
    print("Data quality issues found:", {name: metrics[name] for name in problem_metrics})
else:
    print("No data quality issues found.")
