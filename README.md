# Daylight pipeline

A small, end-to-end data engineering project: Prefect ingests daily daylight and sunshine data for 12 European cities from the free [Open-Meteo archive API](https://open-meteo.com/en/docs/historical-weather-api), lands the raw JSON, loads a warehouse idempotently, and dbt turns it into tested, documented models that answer one question: **how much of the available daylight actually reaches a roof window?**

It runs fully locally (DuckDB, no accounts, no API keys) and is written to run on Snowflake with a one-line target switch.

Stack: Prefect 3, dbt (dbt-duckdb, optional dbt-snowflake), DuckDB, GitHub Actions. Python 3.13.

## Architecture

```mermaid
flowchart LR
    API[Open-Meteo archive API] -->|extract, 3 retries| T[Prefect flow<br/>flows/ingest.py]
    T -->|land untouched JSON| RAW[(data/raw/*.json)]
    T -->|idempotent load<br/>+ _loaded_at| W[(raw.open_meteo_daily<br/>DuckDB or Snowflake)]
    SEED[seeds/cities.csv] --> T
    SEED --> S
    W --> S
    subgraph DBT[dbt]
        direction LR
        S[stg_open_meteo__daily_daylight] --> M1[mart_city_monthly_daylight]
        M1 --> M2[mart_daylight_gap]
    end
    GH[GitHub Actions] -. ingest + dbt build .-> T
```

## What is in here

| Path | Purpose |
|---|---|
| `flows/ingest.py` | Prefect flow: `extract` (retries) -> `land_raw` -> `load_duckdb` / `load_snowflake`. Parameters `start_date`, `end_date`, `target`, `cities` double as the backfill interface |
| `seeds/cities.csv` | The 12 cities with lat/lon. Read by the flow and loaded as the dbt `cities` seed, so one file drives both |
| `models/sources.yml` | Source with freshness check on `_loaded_at` (warn 24h, error 72h) |
| `models/staging/` | `stg_open_meteo__daily_daylight`: typed, renamed, seconds converted to hours |
| `models/marts/` | `mart_city_monthly_daylight` and `mart_daylight_gap` (sunshine hours vs possible daylight hours per city and month) |
| `tests/generic/` | Three small generic tests: `unique_combination_of_columns`, `accepted_range`, `column_lte_column` |
| `.github/workflows/ci.yml` | Installs deps, ingests January 2025 twice, runs `dbt build` and `dbt source freshness` |
| `INCIDENT.md` | A real failure (backfill duplicated rows), root cause, fix, green rerun |

Tests (24 in total): `not_null`, uniqueness of `city_id + observation_date`, daylight between 0 and 24 hours, sunshine between 0 and 24 hours and never above daylight, radiation not negative, `relationships` from staging to the city seed, and mart grain checks. Every model and column is documented in YAML.

## Run it locally

Needs Python 3.13 and [uv](https://docs.astral.sh/uv/).

```bash
uv venv .venv --python 3.13
uv pip install --python .venv/Scripts/python.exe -r requirements.txt   # on Linux/macOS: .venv/bin/python
source .venv/Scripts/activate          # Linux/macOS: source .venv/bin/activate
export DBT_PROFILES_DIR=.              # PowerShell: $env:DBT_PROFILES_DIR="."

python flows/ingest.py                 # full default range, 2024-01-01 .. 2025-12-31 (about 15 seconds)
dbt build                              # seed + models + tests
dbt source freshness
dbt docs generate && dbt docs serve    # optional: browse the docs and lineage
```

Backfill any range, any subset of cities. Re-running is safe:

```bash
python flows/ingest.py --start 2025-03-01 --end 2025-03-31
python flows/ingest.py --start 2025-03-01 --end 2025-03-31 --cities warsaw berlin
```

Prefect runs in its local ephemeral mode, so there is no server to start. Its state is kept in `.prefect/` inside the project.

Result on the default range: 8,772 raw rows (12 cities x 731 days), 288 rows in each mart (12 cities x 24 months), `PASS=28 WARN=0 ERROR=0` on `dbt build`.

## Switch to Snowflake

The project is developed and tested on DuckDB. The same models run on Snowflake through the `snowflake` target in `profiles.yml`:

```bash
uv pip install -r requirements-snowflake.txt
export SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PASSWORD=... \
       SNOWFLAKE_ROLE=... SNOWFLAKE_WAREHOUSE=... SNOWFLAKE_DATABASE=... SNOWFLAKE_SCHEMA=...
export SNOWFLAKE_RAW_SCHEMA=RAW        # optional, where the flow lands raw data (default RAW)

python flows/ingest.py --target snowflake
DBT_TARGET=snowflake dbt build --vars '{raw_schema: RAW}'
```

The Snowflake loader writes to a temporary stage table with `write_pandas` and then runs a `MERGE` on `(city_id, date)`, which gives the same idempotent behaviour as the DuckDB loader. The dbt profile reads the connection from the environment (see `profiles.yml`); no credentials are stored in the repo.

## Design decisions

- **Land raw JSON first.** The untouched API response is kept per city and range under `data/raw/`, so any load can be replayed or audited without calling the API again. In production this would be an S3/Azure blob stage.
- **Idempotent load by key, not by "drop and reload".** The loader replaces exactly the `(city_id, date)` keys it is writing, in a transaction. Backfills, retries and overlapping runs are all safe. This was found the hard way, see `INCIDENT.md`.
- **Lineage columns on the raw table.** `_loaded_at` drives the freshness check; `_source_file` points to the landed file. Both made the incident diagnosis fast.
- **Staging does typing and units only.** No deduplication or business logic in staging. If data is wrong, I want a test to fail and the cause fixed upstream.
- **One config file for the city list.** The seed feeds both the flow and dbt, so they cannot drift apart. The `relationships` test still catches a city that is ingested but not in the seed.
- **Own generic tests instead of `dbt_utils`.** Three short macros, no package dependency, easy to read in an interview.
- **Retries on extract only.** The network call is the part that fails transiently (I saw connection resets from the API during development, and the retries recovered). Landing and loading are local and deterministic.
- **Same file, two warehouses.** DuckDB for fast local and CI runs; Snowflake via profile target and loader option. The SQL avoids warehouse-specific functions where possible (`date_trunc`, casts).
- **Schemas named as-is.** A `generate_schema_name` override gives `staging` and `marts` instead of `<target>_staging`.

## What I would do next

- Prefect deployments with a schedule, work pool, and failure notifications (Slack/Teams) instead of running from the command line.
- Incremental ingestion: ask the API only for the days after the latest loaded date, with a small rolling re-load window for late corrections.
- Read the raw landing zone from cloud storage and load via `COPY INTO` in Snowflake rather than `write_pandas`.
- Row-count reconciliation between landed files and the raw table, and `dbt` `warn` severity tiers with alerting on `source freshness`.
- Slim CI: `dbt build --select state:modified+` with deferral against production artifacts, `sqlfluff` linting, and a Snowflake CI schema per pull request.
- Expose the marts to a BI tool and add an exposure in dbt.

## How I used AI

Developed with AI coding agents (Claude Code) under my review. I wrote the models and tests to a spec, reproduced the incident myself and checked the fix against the real outputs.

## License

MIT, see [LICENSE](LICENSE).
