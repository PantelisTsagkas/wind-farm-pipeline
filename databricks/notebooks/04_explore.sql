-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 Explore
-- MAGIC
-- MAGIC Practice queries on the tables the pipeline built. Change `workspace.wind_farm`
-- MAGIC if you used a different catalog or schema.

-- COMMAND ----------

USE workspace.wind_farm;

-- COMMAND ----------

-- Which turbines were flagged most often? The README names turbines 2 and 4.
SELECT turbine_id, COUNT(*) AS days_flagged, ROUND(AVG(z_score), 2) AS avg_z
FROM gold_anomalies
GROUP BY turbine_id
ORDER BY days_flagged DESC, turbine_id;

-- COMMAND ----------

-- Persistence: turbines low on 3 or more of the last 7 days (README next step 2).
SELECT date, turbine_id, low_days_in_last_7
FROM (
  SELECT
    date,
    turbine_id,
    SUM(CASE WHEN is_anomaly AND z_score < 0 THEN 1 ELSE 0 END) OVER (
      PARTITION BY turbine_id ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS low_days_in_last_7
  FROM gold_daily_summary
)
WHERE low_days_in_last_7 >= 3
ORDER BY turbine_id, date;

-- COMMAND ----------

-- Delta keeps every version of a table. Run 02_silver twice, then look here.
DESCRIBE HISTORY silver_readings;

-- COMMAND ----------

-- Time travel: read the first version of the table.
SELECT COUNT(*) AS rows_in_version_0 FROM silver_readings VERSION AS OF 0;

-- COMMAND ----------

-- Data quality over time: one row per rule per run.
SELECT run_at, metric, value
FROM dq_report
ORDER BY run_at DESC, metric;
