-- Declarative version of the same pipeline (Lakeflow Spark Declarative Pipelines).
--
-- Instead of writing each step and the order to run them, you declare the tables
-- you want and Databricks works out the order, the incremental loading and the
-- retries. Data quality rules become expectations.
--
-- This is a simplified version for learning: rows that fail a key check are
-- dropped, and range problems are recorded as warnings rather than blanked out.
-- Change the volume path if you used a different catalog or schema.

-- Bronze: new files only, every column kept as text.
CREATE OR REFRESH STREAMING TABLE dp_bronze_readings
AS SELECT
  *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/workspace/wind_farm/landing/readings/',
  format => 'csv',
  header => true,
  schema => 'timestamp STRING, turbine_id STRING, wind_speed STRING, wind_direction STRING, power_output STRING'
);

-- Silver: typed columns plus expectations.
--   ON VIOLATION DROP ROW  removes the row and counts it
--   no ON VIOLATION        keeps the row and counts it as a warning
CREATE OR REFRESH STREAMING TABLE dp_silver_readings (
  CONSTRAINT valid_timestamp EXPECT (reading_ts IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT known_turbine EXPECT (turbine_id IS NOT NULL AND turbine_id BETWEEN 1 AND 15) ON VIOLATION DROP ROW,
  CONSTRAINT power_in_range EXPECT (power_output IS NULL OR power_output BETWEEN 0 AND 5),
  CONSTRAINT wind_in_range EXPECT (wind_speed IS NULL OR wind_speed BETWEEN 0 AND 50),
  CONSTRAINT power_needs_wind EXPECT (NOT (power_output > 0 AND (wind_speed < 3 OR wind_speed > 25)))
)
AS SELECT
  try_to_timestamp(trim(`timestamp`)) AS reading_ts,
  try_cast(trim(turbine_id) AS INT) AS turbine_id,
  try_cast(trim(wind_speed) AS DOUBLE) AS wind_speed,
  try_cast(trim(wind_direction) AS DOUBLE) AS wind_direction,
  try_cast(trim(power_output) AS DOUBLE) AS power_output,
  source_file
FROM STREAM(dp_bronze_readings);

-- Gold: daily summary, refreshed as a materialized view.
CREATE OR REFRESH MATERIALIZED VIEW dp_gold_daily_summary
AS SELECT
  DATE(reading_ts) AS date,
  turbine_id,
  MIN(power_output) AS min_power_mw,
  MAX(power_output) AS max_power_mw,
  AVG(power_output) AS avg_power_mw,
  COUNT(power_output) AS n_readings
FROM dp_silver_readings
GROUP BY ALL;

-- Gold: turbine-days more than 2 SD from the farm mean (population SD, like the pandas version).
CREATE OR REFRESH MATERIALIZED VIEW dp_gold_anomalies
AS SELECT date, turbine_id, avg_power_mw, z_score
FROM (
  SELECT
    *,
    -- try_divide returns NULL instead of failing if a day's SD is zero.
    try_divide(
      avg_power_mw - AVG(avg_power_mw) OVER (PARTITION BY date),
      STDDEV_POP(avg_power_mw) OVER (PARTITION BY date)
    ) AS z_score
  FROM dp_gold_daily_summary
)
WHERE ABS(z_score) > 2;
