# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold: daily summary and anomalies
# MAGIC
# MAGIC - `gold_daily_summary`: min, max and average power per turbine per day, with z-scores
# MAGIC - `gold_anomalies`: a view of the turbine-days more than 2 SD from the farm mean

# COMMAND ----------

import sys
from pathlib import Path

sys.path.append(str(Path.cwd().parent))
from spark_transforms import daily_summary, flag_anomalies

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "wind_farm")
dbutils.widgets.text("sd_threshold", "2.0")
dbutils.widgets.dropdown("ddof", "0", ["0", "1"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
sd_threshold = float(dbutils.widgets.get("sd_threshold"))
ddof = int(dbutils.widgets.get("ddof"))

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

silver = spark.table(f"{catalog}.{schema}.silver_readings")
summary = flag_anomalies(daily_summary(silver), sd_threshold=sd_threshold, ddof=ddof)

(
    summary.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.gold_daily_summary")
)

spark.sql(f"""
    CREATE OR REPLACE VIEW {catalog}.{schema}.gold_anomalies AS
    SELECT date, turbine_id, avg_power_mw, farm_mean_mw, z_score
    FROM {catalog}.{schema}.gold_daily_summary
    WHERE is_anomaly
""")

# COMMAND ----------

anomalies = spark.table(f"{catalog}.{schema}.gold_anomalies").orderBy("date", "turbine_id")
print(f"{anomalies.count()} turbine-days flagged (the pandas version flags 20)")
display(anomalies)
