# Incident: re-running a backfill duplicated rows and broke `dbt build`

This is a real failure I caused on purpose and then fixed. All output below is pasted from actual runs on 2026-12-02 (logs are timestamped in UTC for dbt and local time for Prefect).

## Summary

| | |
|---|---|
| Symptom | `dbt build` fails on `unique_combination_of_columns` for the staging model; both marts are skipped |
| Impact | 372 duplicated rows (12 cities x 31 days); no mart refresh. Without the test, monthly day counts and gap hours would have been silently doubled for January 2025 |
| Root cause | The loader was append-only: every run did a plain `INSERT`, so loading a range that was already loaded wrote the same keys again |
| Fix | Make the load idempotent at the source: delete the incoming `(city_id, date)` keys and insert, in one transaction |
| Not done | I did not add `distinct` / `qualify row_number()` to the staging model. That would hide the duplicates and leave the raw table wrong |

## 1. What happened

Initial full load (2024-01-01 to 2025-12-31) was green: `PASS=28 WARN=0 ERROR=0`.

Then I re-ran January 2025 as a backfill, the normal thing to do after a failed or partial run:

```
python flows/ingest.py --start 2025-01-01 --end 2025-01-31
...
07:31:21.337 | INFO | Flow run 'girlish-oriole' - Loaded 372 rows into duckdb (2025-01-01 .. 2025-01-31)
07:31:21.366 | INFO | Flow run 'girlish-oriole' - Finished in state Completed()
```

The flow reported success. The problem only shows up downstream.

## 2. The failing test

```
$ dbt build
...
06:31:24  18 of 28 FAIL 372 unique_combination_of_columns_stg_open_meteo__daily_daylight_city_id__observation_date  [FAIL 372 in 0.04s]
06:31:24  19 of 28 SKIP relation marts.mart_city_monthly_daylight ........................ [SKIP]
06:31:24  24 of 28 SKIP relation marts.mart_daylight_gap ................................. [SKIP]
...
06:31:24  Completed with 1 error, 0 partial successes, and 0 warnings:
06:31:24
06:31:24  [ERROR]: in test unique_combination_of_columns_stg_open_meteo__daily_daylight_city_id__observation_date (models\staging\stg_open_meteo__daily_daylight.yml)
06:31:24    Got 372 results, configured to fail if != 0
06:31:24
06:31:24  Done. PASS=17 WARN=0 ERROR=1 SKIP=10 NO-OP=0 REUSED=0 TOTAL=28
```

`dbt build` stops the downstream marts when an upstream test fails, so bad data did not reach them. That is the behaviour I want.

## 3. Root cause analysis

The failing test is on staging, but staging is a view over the raw table, so I checked the raw table first.

```
-- rows per (city_id, date) key:
┌──────────────┬────────┐
│ rows_per_key │ n_keys │
├──────────────┼────────┤
│            1 │   8400 │
│            2 │    372 │
└──────────────┴────────┘

-- the duplicated keys:
┌────────────┬────────────┬────────┬──────────┐
│ first_day  │  last_day  │ n_days │ n_cities │
├────────────┼────────────┼────────┼──────────┤
│ 2025-01-01 │ 2025-01-31 │     31 │       12 │
└────────────┴────────────┴────────┴──────────┘

-- which loads wrote Warsaw 2025-01-15:
┌───────────────────────────────────┬────────────────────────────┬───────┐
│           _source_file            │         _loaded_at         │   n   │
├───────────────────────────────────┼────────────────────────────┼───────┤
│ warsaw_2024-01-01_2025-12-31.json │ 2026-12-02 06:30:39.401299 │     1 │
│ warsaw_2025-01-01_2025-01-31.json │ 2026-12-02 06:31:15.29636  │     1 │
└───────────────────────────────────┴────────────────────────────┴───────┘
```

What this tells me:

- The duplicates are exactly the backfilled window (31 days x 12 cities = 372), not random.
- The two rows for the same key come from two different loads. The values are identical, so the API is not at fault; the pipeline wrote the same fact twice.
- The `_source_file` and `_loaded_at` columns made this a two-minute diagnosis. That is why they exist.
- In `load_duckdb`, the load was `insert into raw.open_meteo_daily select * from incoming`. Append-only. Any overlap between two runs (retry after a partial failure, a backfill over an already loaded range, the same flow scheduled twice) duplicates data.

A fix in dbt (`select distinct`, or `qualify row_number() over (partition by city_id, date order by _loaded_at desc) = 1` in staging) would turn the test green, but it would be a symptom patch: the raw table would keep growing with copies, every downstream reader of the raw table would need the same patch, and the next person would not know why.

## 4. Root-cause fix

`flows/ingest.py`, `load_duckdb`: replace exactly the keys being written, atomically.

```diff
         con.register("incoming", df)
-        con.execute(f"insert into raw.{RAW_TABLE} select * from incoming")
+        # Idempotent: replace exactly the (city_id, date) keys we are about to write,
+        # in one transaction, so a re-run or an overlapping backfill never duplicates rows.
+        con.execute("begin")
+        con.execute(
+            f"""delete from raw.{RAW_TABLE} t
+                using (select distinct city_id, date from incoming) i
+                where t.city_id = i.city_id and t.date = cast(i.date as date)"""
+        )
+        con.execute(f"insert into raw.{RAW_TABLE} select * from incoming")
+        con.execute("commit")
```

The Snowflake loader already uses a `MERGE` on the same key, so both targets now have the same semantics. The dbt uniqueness test stays as the guard.

Because the delete removes every row for the incoming keys, re-running the same backfill also repaired the polluted table, so no manual cleanup was needed.

## 5. Verification: re-run the same backfill twice, then build

```
$ python flows/ingest.py --start 2025-01-01 --end 2025-01-31      # run 1
... Loaded 372 rows into duckdb (2025-01-01 .. 2025-01-31)
$ python flows/ingest.py --start 2025-01-01 --end 2025-01-31      # run 2, identical
... Loaded 372 rows into duckdb (2025-01-01 .. 2025-01-31)

select count(*) total, count(distinct (city_id, date)) distinct_keys from raw.open_meteo_daily
-> (8772, 8772)            # 12 cities x 731 days, one row per key

$ dbt build
06:33:14  Completed successfully
06:33:14  Done. PASS=28 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=28
```

Side note from the same runs: the API reset the connection a few times, and the extract task retried and succeeded without intervention:

```
Task run 'extract-bcf' - Task run failed with exception: ConnectionError(... ConnectionResetError(10054 ...)) - Retry 1/3 will start 2 second(s) from now
```

Retries are one more reason the load has to be idempotent: a task that is retried or a flow that is re-run must be safe.

## 6. Follow-ups

- CI now runs the same ingestion twice before `dbt build`, so a regression to append-only loading fails the pipeline before merge.
- Next step I would take: a `freshness` alert in the scheduler and a row-count reconciliation check between the landed JSON and the raw table.
