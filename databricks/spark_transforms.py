"""Spark version of the cleaning, summary and anomaly steps.

The rules are the same as in src/wind_farm_pipeline (the pandas version). Each
function takes a DataFrame and returns a DataFrame, so the Databricks notebooks
stay short and pytest can check these functions locally without Databricks.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Every raw column is read as text, like load.py does, so a value such as "abc"
# reaches the cleaning step instead of failing the read.
RAW_COLUMNS = ["timestamp", "turbine_id", "wind_speed", "wind_direction", "power_output"]
RAW_SCHEMA = ", ".join(f"{col} STRING" for col in RAW_COLUMNS)

NUMERIC_COLUMNS = ["wind_speed", "wind_direction", "power_output"]
VALID_TURBINE_IDS = list(range(1, 16))

# Same physical limits as clean.py: (min, max) for each measurement.
LIMITS = {
    "power_output": (0.0, 5.0),
    "wind_speed": (0.0, 50.0),
    "wind_direction": (0.0, 360.0),
}
CUT_IN_MS = 3.0
CUT_OUT_MS = 25.0

HOURS_PER_DAY = 24
SD_THRESHOLD = 2.0
DDOF = 0
MIN_TURBINES = 3

FLAG_COLUMNS = [
    "flag_missing_value",
    "flag_out_of_range",
    "flag_duplicate_conflict",
    "flag_power_wind_mismatch",
]


def _flag(condition: Column) -> Column:
    """Turn a condition into a plain True/False column.

    In Spark, comparing with a missing value gives NULL, not False. pandas
    treats it as False, so coalesce keeps the two versions in step.
    """
    return F.coalesce(condition, F.lit(False))


def _count_true(condition: Column) -> Column:
    return F.coalesce(F.sum(_flag(condition).cast("int")), F.lit(0))


def clean_readings(raw: DataFrame) -> tuple[DataFrame, dict[str, float]]:
    """Return (cleaned readings, data quality metrics).

    Steps run in the same order as clean.py. Each step adds its counts to the
    metrics, so a rule that found nothing still shows up as a zero.
    """
    metrics: dict[str, float] = {"rows_loaded": raw.count()}

    df = _parse_keys(raw, metrics)
    df = _parse_numbers(df, metrics)
    df = _null_out_of_range(df, metrics)
    df = _drop_exact_duplicates(df, metrics)
    df = _resolve_conflicting_duplicates(df, metrics)
    df = _flag_power_wind_mismatch(df, metrics)

    any_flag = F.greatest(*[F.col(c) for c in FLAG_COLUMNS])
    summary = df.agg(
        F.count(F.lit(1)).alias("rows"),
        _count_true(any_flag).alias("flagged"),
        F.corr("wind_speed", "power_output").alias("corr"),
    ).first()
    metrics["rows_cleaned"] = summary["rows"]
    metrics["rows_with_any_flag"] = summary["flagged"]
    metrics.update(_coverage(df))
    corr = summary["corr"]
    metrics["wind_power_correlation"] = round(corr, 4) if corr is not None else float("nan")
    return df, metrics


def _parse_keys(df: DataFrame, metrics: dict) -> DataFrame:
    """Drop rows that cannot be placed in time or tied to a turbine.

    try_to_timestamp and try_cast return NULL for bad text instead of failing
    the whole job, which matters on Databricks where ANSI mode is on.
    """
    df = df.withColumn("timestamp", F.expr("try_to_timestamp(trim(timestamp))")).withColumn(
        "turbine_id", F.expr("try_cast(trim(turbine_id) AS INT)")
    )
    bad_timestamp = F.col("timestamp").isNull()
    bad_turbine = ~_flag(F.col("turbine_id").isin(VALID_TURBINE_IDS))

    counts = df.agg(
        _count_true(bad_timestamp).alias("ts"),
        _count_true(bad_turbine & ~bad_timestamp).alias("turbine"),
    ).first()
    metrics["dropped_bad_timestamp"] = counts["ts"]
    metrics["dropped_unknown_turbine"] = counts["turbine"]
    return df.filter(~bad_timestamp & ~bad_turbine)


def _parse_numbers(df: DataFrame, metrics: dict) -> DataFrame:
    """Turn the measurements into numbers. Blank or non-numeric text becomes NULL and is flagged."""
    for col in NUMERIC_COLUMNS:
        df = df.withColumn(col, F.expr(f"try_cast(trim({col}) AS DOUBLE)"))

    missing = {col: F.col(col).isNull() for col in NUMERIC_COLUMNS}
    counts = df.agg(*[_count_true(cond).alias(col) for col, cond in missing.items()]).first()
    for col in NUMERIC_COLUMNS:
        metrics[f"missing_{col}"] = counts[col]

    return df.withColumn("flag_missing_value", F.greatest(*missing.values()))


def _null_out_of_range(df: DataFrame, metrics: dict) -> DataFrame:
    """Blank out impossible values and flag the row, keeping its other measurements."""
    # 360 degrees is the same direction as 0, so normalise it rather than flag it.
    df = df.withColumn(
        "wind_direction",
        F.when(F.col("wind_direction") == 360.0, F.lit(0.0)).otherwise(F.col("wind_direction")),
    )

    out_of_range = {
        col: _flag((F.col(col) < low) | (F.col(col) > high)) for col, (low, high) in LIMITS.items()
    }
    counts = df.agg(*[_count_true(cond).alias(col) for col, cond in out_of_range.items()]).first()
    for col in LIMITS:
        metrics[f"out_of_range_{col}"] = counts[col]

    # The flag must be computed before the values are blanked out.
    df = df.withColumn("flag_out_of_range", F.greatest(*out_of_range.values()))
    for col, cond in out_of_range.items():
        df = df.withColumn(col, F.when(cond, F.lit(None).cast("double")).otherwise(F.col(col)))
    return df


def _drop_exact_duplicates(df: DataFrame, metrics: dict) -> DataFrame:
    before = df.count()
    df = df.dropDuplicates(["timestamp", "turbine_id", *NUMERIC_COLUMNS])
    metrics["dropped_exact_duplicates"] = before - df.count()
    return df


def _resolve_conflicting_duplicates(df: DataFrame, metrics: dict) -> DataFrame:
    """Keep one reading per turbine per hour when copies disagree.

    The copy with the most usable measurements wins. pandas breaks a tie by file
    order, but Spark has no reliable row order, so this version breaks it by
    source file name and then by the values, which gives the same answer on
    every run.
    """
    key = ["timestamp", "turbine_id"]
    valid_count = sum(F.col(c).isNotNull().cast("int") for c in NUMERIC_COLUMNS)
    best_first = Window.partitionBy(*key).orderBy(
        F.desc("_valid_count"), "source_file", *NUMERIC_COLUMNS
    )

    df = (
        df.withColumn("_valid_count", valid_count)
        .withColumn("_rank", F.row_number().over(best_first))
        .withColumn("flag_duplicate_conflict", F.count(F.lit(1)).over(Window.partitionBy(*key)) > 1)
    )
    metrics["dropped_conflicting_duplicates"] = df.filter("_rank > 1").count()
    return df.filter("_rank = 1").drop("_valid_count", "_rank")


def _flag_power_wind_mismatch(df: DataFrame, metrics: dict) -> DataFrame:
    """Flag power produced when the wind is outside the operating range. Nothing is removed."""
    wind = F.col("wind_speed")
    mismatch = _flag((F.col("power_output") > 0) & ((wind < CUT_IN_MS) | (wind > CUT_OUT_MS)))
    df = df.withColumn("flag_power_wind_mismatch", mismatch)
    metrics["flagged_power_wind_mismatch"] = df.agg(_count_true(mismatch)).first()[0]
    return df


def _coverage(df: DataFrame) -> dict[str, int]:
    """Count hourly slots with no reading. Gaps are reported, never filled."""
    # The hours are counted inside Spark. Collecting the timestamps into Python would
    # turn them into the machine's local time, and a clock change would add or lose an hour.
    day = F.date_trunc("day", "timestamp")
    bounds = df.agg(
        ((F.unix_timestamp(F.max(day)) - F.unix_timestamp(F.min(day))) / 3600 + HOURS_PER_DAY)
        .cast("int")
        .alias("hours"),
        F.countDistinct("timestamp", "turbine_id").alias("present"),
    ).first()
    if bounds["hours"] is None:
        return {"expected_hourly_readings": 0, "missing_hourly_readings": 0}

    expected = bounds["hours"] * len(VALID_TURBINE_IDS)
    return {
        "expected_hourly_readings": expected,
        "missing_hourly_readings": expected - bounds["present"],
    }


def daily_summary(cleaned: DataFrame) -> DataFrame:
    """One row per turbine per day. NULL power values are skipped by the aggregates."""
    return (
        cleaned.groupBy(F.to_date("timestamp").alias("date"), "turbine_id")
        .agg(
            F.min("power_output").alias("min_power_mw"),
            F.max("power_output").alias("max_power_mw"),
            F.avg("power_output").alias("avg_power_mw"),
            F.count("power_output").alias("n_readings"),
        )
        .withColumn("complete_day", F.col("n_readings") == HOURS_PER_DAY)
    )


def flag_anomalies(
    summary: DataFrame, sd_threshold: float = SD_THRESHOLD, ddof: int = DDOF
) -> DataFrame:
    """Add farm mean, farm SD, z-score and an is_anomaly flag, per day.

    A window over each date does what groupby(...).transform(...) does in pandas:
    every row gets its day's mean and SD without collapsing the rows.
    """
    if ddof not in (0, 1):
        raise ValueError("ddof must be 0 (population SD) or 1 (sample SD)")
    stddev = F.stddev_pop if ddof == 0 else F.stddev_samp
    by_day = Window.partitionBy("date")

    df = (
        summary.withColumn("farm_mean_mw", F.avg("avg_power_mw").over(by_day))
        .withColumn("farm_sd_mw", stddev("avg_power_mw").over(by_day))
        .withColumn("turbines_reporting", F.count("avg_power_mw").over(by_day))
    )
    distance = F.col("avg_power_mw") - F.col("farm_mean_mw")
    usable = _flag((F.col("turbines_reporting") >= MIN_TURBINES) & (F.col("farm_sd_mw") > 0))

    return df.withColumn("z_score", F.when(usable, distance / F.col("farm_sd_mw"))).withColumn(
        "is_anomaly", usable & _flag(F.abs(distance) > sd_threshold * F.col("farm_sd_mw"))
    )
