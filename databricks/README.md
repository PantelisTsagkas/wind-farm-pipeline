# Wind Farm Pipeline on Databricks

The same pipeline as the pandas version, rebuilt on Databricks as a medallion
lakehouse. It runs on Databricks Free Edition.

```
data/raw CSVs → landing volume → bronze_readings → silver_readings → gold_daily_summary
                 (Auto Loader)    raw text + lineage  cleaned + flags    daily stats + z-scores
                                                       dq_report          gold_anomalies (view)
```

| File | What it does |
| --- | --- |
| `spark_transforms.py` | The cleaning, summary and anomaly rules in PySpark. Same rules as `src/wind_farm_pipeline` |
| `notebooks/00_setup.py` | Creates the schema and volumes, copies the raw CSVs into the landing volume |
| `notebooks/01_bronze.py` | Auto Loader: loads new files only, keeps every column as text, adds file name and load time |
| `notebooks/02_silver.py` | Cleans the readings, writes `silver_readings` and appends to `dq_report` |
| `notebooks/03_gold.py` | Writes `gold_daily_summary` and the `gold_anomalies` view |
| `notebooks/04_explore.sql` | Practice queries: top flagged turbines, persistence, Delta history, time travel |
| `pipeline/wind_farm_pipeline.sql` | Optional: the same idea as a declarative pipeline with expectations |

## Run it in Databricks Free Edition

Menu names can change slightly between Databricks releases.

1. **Bring the repo in.** Go to **Workspace**, open your user folder, then
   **Create → Git folder**. Paste `https://github.com/PantelisTsagkas/wind-farm-pipeline`
   and create it. It's a public repo, so no token is needed to read it.
2. **Check the catalog name.** Open **Catalog**. Free Edition usually has a catalog called
   `workspace`. If yours is different, type its name in the `catalog` box at the top of
   each notebook.
3. **Run `00_setup`.** Open `databricks/notebooks/00_setup`, choose **Serverless** compute,
   then **Run all**. It prints the three copied files.
4. **Run `01_bronze`.** Expect 3,720 rows from each file, 11,160 in total.
5. **Run `02_silver`.** Expect 11,160 rows and "No data quality issues found".
6. **Run `03_gold`.** Expect "20 turbine-days flagged", the same as the pandas version.
7. **Explore.** Open `04_explore` and run each cell.

### Try incremental loading

1. Drop the tables and volumes to start fresh: `DROP SCHEMA workspace.wind_farm CASCADE;`
2. Run `00_setup` with `files_to_copy` set to **2**, then `01_bronze`: 7,440 rows.
3. Run `00_setup` again with **3**, then `01_bronze` again: only `data_group_3.csv` is
   loaded. The checkpoint remembers the first two files.

### Schedule it as a job

1. **Jobs & Pipelines → Create → Job.**
2. Add three notebook tasks: `bronze` (01_bronze), `silver` (02_silver, depends on bronze),
   `gold` (03_gold, depends on silver). Use serverless compute.
3. Add job parameters `catalog` and `schema`. The notebooks' widgets pick them up.
4. Add a daily schedule, then **Run now** and watch the task graph.

### Optional: the declarative version

1. **Jobs & Pipelines → Create → ETL pipeline.**
2. Add the existing file `databricks/pipeline/wind_farm_pipeline.sql` as the source.
3. Set the default catalog to `workspace` and schema to `wind_farm`, then start it.
4. Open the pipeline graph and the data quality tab to see each expectation's pass and fail
   counts. Free Edition allows one active pipeline of each type.

## Tests

The Spark rules are tested locally with PySpark (needs Java 17 or later):

```bash
uv sync --group spark
uv run pytest tests/spark
```

`test_spark_and_pandas_agree_on_the_real_data` runs both versions on the real files and
checks that they flag the same 20 turbine-days and report the same quality counts. CI
skips these tests because it doesn't install the spark group.

## Differences from the pandas version

- **Tie-breaking duplicates.** pandas keeps the first copy in file order. Spark has no
  reliable row order, so when two copies are equally complete this version keeps the one
  from the alphabetically first file, then the lowest values. The answer is the same on
  every run.
- **Time zone.** The notebooks set the Spark session to UTC, because the timestamps look
  like UTC. Without that, a reading near midnight could land on a different day.
- **Bad text.** `try_cast` and `try_to_timestamp` turn bad values into NULL. Databricks
  runs with ANSI mode on, where a plain `cast` would fail the whole job.
- **Quality history.** `dq_report` is appended on every run, so you can see whether
  problems are growing over time, not just in the latest run.
