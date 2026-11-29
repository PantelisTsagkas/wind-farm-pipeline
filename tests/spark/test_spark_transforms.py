"""Checks for the Spark version in databricks/spark_transforms.py.

These need PySpark and Java, so they are skipped unless the spark group is
installed: `uv sync --group spark` then `uv run pytest tests/spark`.
"""

from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from spark_transforms import (
    RAW_SCHEMA,
    clean_readings,
    daily_summary,
    flag_anomalies,
)

from wind_farm_pipeline.anomalies import flag_anomalies as pandas_flag_anomalies
from wind_farm_pipeline.clean import clean as pandas_clean
from wind_farm_pipeline.load import load_raw
from wind_farm_pipeline.summarise import daily_summary as pandas_daily_summary

RAW_DIR = Path(__file__).resolve().parents[2] / "data" / "raw"
GOOD = ("2022-03-01 00:00:00", "1", "10.0", "180", "3.0")


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("wind-farm-tests")
        # Same setting as the notebooks: read timestamps as UTC.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def make_raw(spark, *rows):
    df = spark.createDataFrame(list(rows), RAW_SCHEMA)
    return df.withColumn("source_file", F.lit("test.csv"))


def hour(h: int, turbine: str = "1"):
    return (f"2022-03-01 {h:02d}:00:00", turbine, "10.0", "180", "3.0")


def test_clean_row_passes_through_unflagged(spark):
    cleaned, metrics = clean_readings(make_raw(spark, GOOD))
    row = cleaned.first()
    assert metrics["rows_cleaned"] == 1
    assert metrics["rows_with_any_flag"] == 0
    assert row["power_output"] == 3.0


def test_bad_timestamp_and_unknown_turbine_are_dropped(spark):
    raw = make_raw(
        spark,
        GOOD,
        ("not a date", "1", "10.0", "180", "3.0"),
        ("2022-03-01 01:00:00", "99", "10.0", "180", "3.0"),
    )
    cleaned, metrics = clean_readings(raw)
    assert cleaned.count() == 1
    assert metrics["dropped_bad_timestamp"] == 1
    assert metrics["dropped_unknown_turbine"] == 1


def test_non_numeric_value_is_blanked_and_flagged(spark):
    cleaned, metrics = clean_readings(
        make_raw(spark, ("2022-03-01 00:00:00", "1", "abc", "180", "3.0"))
    )
    row = cleaned.first()
    assert row["wind_speed"] is None
    assert row["flag_missing_value"] is True
    assert row["power_output"] == 3.0
    assert metrics["missing_wind_speed"] == 1


def test_impossible_power_is_blanked_but_row_kept(spark):
    cleaned, metrics = clean_readings(
        make_raw(spark, ("2022-03-01 00:00:00", "1", "10.0", "180", "9.9"))
    )
    row = cleaned.first()
    assert row["power_output"] is None
    assert row["wind_speed"] == 10.0
    assert row["flag_out_of_range"] is True
    assert metrics["out_of_range_power_output"] == 1


def test_direction_360_becomes_0_without_a_flag(spark):
    cleaned, _ = clean_readings(make_raw(spark, ("2022-03-01 00:00:00", "1", "10.0", "360", "3.0")))
    row = cleaned.first()
    assert row["wind_direction"] == 0.0
    assert row["flag_out_of_range"] is False


def test_exact_duplicate_is_removed(spark):
    cleaned, metrics = clean_readings(make_raw(spark, GOOD, GOOD))
    assert cleaned.count() == 1
    assert metrics["dropped_exact_duplicates"] == 1


def test_conflicting_duplicate_keeps_the_more_complete_copy(spark):
    raw = make_raw(
        spark,
        ("2022-03-01 00:00:00", "1", "", "180", "3.0"),
        ("2022-03-01 00:00:00", "1", "10.0", "180", "2.0"),
    )
    cleaned, metrics = clean_readings(raw)
    row = cleaned.first()
    assert cleaned.count() == 1
    assert row["wind_speed"] == 10.0
    assert row["flag_duplicate_conflict"] is True
    assert metrics["dropped_conflicting_duplicates"] == 1


def test_power_with_wind_below_cut_in_is_flagged_not_removed(spark):
    cleaned, metrics = clean_readings(
        make_raw(spark, ("2022-03-01 00:00:00", "1", "1.0", "180", "3.0"))
    )
    assert cleaned.first()["flag_power_wind_mismatch"] is True
    assert metrics["flagged_power_wind_mismatch"] == 1


def test_missing_hours_are_counted(spark):
    _, metrics = clean_readings(make_raw(spark, hour(0), hour(1)))
    assert metrics["expected_hourly_readings"] == 24 * 15
    assert metrics["missing_hourly_readings"] == 24 * 15 - 2


def test_daily_summary_counts_readings(spark):
    cleaned, _ = clean_readings(make_raw(spark, *[hour(h) for h in range(24)]))
    row = daily_summary(cleaned).first()
    assert row["n_readings"] == 24
    assert row["complete_day"] is True
    assert row["avg_power_mw"] == pytest.approx(3.0)


def test_ddof_must_be_0_or_1(spark):
    cleaned, _ = clean_readings(make_raw(spark, GOOD))
    with pytest.raises(ValueError):
        flag_anomalies(daily_summary(cleaned), ddof=2)


def load_raw_spark(spark):
    return (
        spark.read.schema(RAW_SCHEMA)
        .option("header", True)
        .csv(str(RAW_DIR / "data_group_*.csv"))
        .withColumn("source_file", F.col("_metadata.file_name"))
    )


def test_spark_and_pandas_agree_on_the_real_data(spark):
    """The Spark port must give the same answers as the original pandas pipeline."""
    pandas_cleaned, pandas_report = pandas_clean(load_raw(RAW_DIR))
    pandas_summary = pandas_flag_anomalies(pandas_daily_summary(pandas_cleaned))
    pandas_flags = {
        (str(r.date), int(r.turbine_id))
        for r in pandas_summary[pandas_summary["is_anomaly"]].itertuples()
    }

    cleaned, metrics = clean_readings(load_raw_spark(spark))
    summary = flag_anomalies(daily_summary(cleaned))
    spark_flags = {
        (str(r["date"]), r["turbine_id"]) for r in summary.filter("is_anomaly").collect()
    }

    assert spark_flags == pandas_flags
    assert len(spark_flags) == 20
    for key, value in metrics.items():
        assert value == pytest.approx(pandas_report[key]), key
