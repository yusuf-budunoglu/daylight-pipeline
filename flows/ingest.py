"""Ingest daily daylight data from the Open-Meteo archive API.

    python flows/ingest.py                                   # default range, local DuckDB
    python flows/ingest.py --start 2025-03-01 --end 2025-03-31   # backfill a range
    python flows/ingest.py --target snowflake                # needs SNOWFLAKE_* env vars

Runs with Prefect's local ephemeral engine: no server or cloud account needed.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Keep Prefect's local state (SQLite, logs) inside the project instead of ~/.prefect.
os.environ.setdefault("PREFECT_HOME", str(ROOT / ".prefect"))
os.environ.setdefault("PREFECT_SERVER_ANALYTICS_ENABLED", "false")

import duckdb  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
from prefect import flow, get_run_logger, task  # noqa: E402

API_URL = "https://archive-api.open-meteo.com/v1/archive"
DAILY_VARS = ["daylight_duration", "sunshine_duration", "shortwave_radiation_sum"]
CITIES_CSV = ROOT / "seeds" / "cities.csv"
RAW_DIR = ROOT / "data" / "raw" / "open_meteo"
DUCKDB_PATH = ROOT / "data" / "warehouse.duckdb"
RAW_TABLE = "open_meteo_daily"
COLUMNS = ["city_id", "date", *DAILY_VARS, "_source_file", "_loaded_at"]


def load_cities(only: list[str] | None = None) -> pd.DataFrame:
    cities = pd.read_csv(CITIES_CSV)
    if only:
        cities = cities[cities["city_id"].isin(only)]
        if cities.empty:
            raise ValueError(f"No known city in {only}")
    return cities


@task(retries=3, retry_delay_seconds=[2, 10, 30])
def extract(city_id: str, lat: float, lon: float, start: str, end: str) -> dict:
    """Call the API for one city. Retries on network errors, 429 and 5xx."""
    resp = requests.get(
        API_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "start_date": start,
            "end_date": end,
            "daily": ",".join(DAILY_VARS),
            "timezone": "auto",
        },
        timeout=60,
    )
    resp.raise_for_status()
    payload = resp.json()
    if "daily" not in payload or "time" not in payload["daily"]:
        raise ValueError(f"{city_id}: response has no daily block: {str(payload)[:200]}")
    return payload


@task
def land_raw(city_id: str, start: str, end: str, payload: dict) -> Path:
    """Write the untouched API response to disk (one file per city and range)."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    path = RAW_DIR / f"{city_id}_{start}_{end}.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def to_frame(city_id: str, path: Path, loaded_at: datetime) -> pd.DataFrame:
    daily = json.loads(path.read_text(encoding="utf-8"))["daily"]
    df = pd.DataFrame({"date": daily["time"], **{v: daily[v] for v in DAILY_VARS}})
    df.insert(0, "city_id", city_id)
    df["_source_file"] = path.name
    df["_loaded_at"] = loaded_at
    return df[COLUMNS]


@task
def load_duckdb(df: pd.DataFrame) -> int:
    DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DUCKDB_PATH))
    try:
        con.execute("create schema if not exists raw")
        con.execute(
            f"""create table if not exists raw.{RAW_TABLE} (
                city_id varchar, date date,
                daylight_duration double, sunshine_duration double,
                shortwave_radiation_sum double,
                _source_file varchar, _loaded_at timestamp)"""
        )
        con.register("incoming", df)
        # Idempotent: replace exactly the (city_id, date) keys we are about to write,
        # in one transaction, so a re-run or an overlapping backfill never duplicates rows.
        con.execute("begin")
        con.execute(
            f"""delete from raw.{RAW_TABLE} t
                using (select distinct city_id, date from incoming) i
                where t.city_id = i.city_id and t.date = cast(i.date as date)"""
        )
        con.execute(f"insert into raw.{RAW_TABLE} select * from incoming")
        con.execute("commit")
    finally:
        con.close()
    return len(df)


@task
def load_snowflake(df: pd.DataFrame) -> int:
    """Idempotent MERGE into Snowflake. Written but not exercised in this repo (no credentials)."""
    import snowflake.connector  # optional dependency, see requirements-snowflake.txt
    from snowflake.connector.pandas_tools import write_pandas

    raw_schema = os.environ.get("SNOWFLAKE_RAW_SCHEMA", "RAW")
    con = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
    )
    try:
        cur = con.cursor()
        cur.execute(f"create schema if not exists {raw_schema}")
        cur.execute(
            f"""create table if not exists {raw_schema}.{RAW_TABLE} (
                city_id varchar, date date,
                daylight_duration float, sunshine_duration float,
                shortwave_radiation_sum float,
                _source_file varchar, _loaded_at timestamp_ntz)"""
        )
        cur.execute(f"create or replace temporary table {raw_schema}.{RAW_TABLE}_stage like {raw_schema}.{RAW_TABLE}")
        out = df.copy()
        out["date"] = pd.to_datetime(out["date"]).dt.date
        out["_loaded_at"] = pd.to_datetime(out["_loaded_at"]).dt.tz_localize(None)
        write_pandas(con, out, f"{RAW_TABLE}_stage", schema=raw_schema, auto_create_table=False,
                     quote_identifiers=False)
        cur.execute(
            f"""merge into {raw_schema}.{RAW_TABLE} t
                using {raw_schema}.{RAW_TABLE}_stage s
                on t.city_id = s.city_id and t.date = s.date
                when matched then update set
                    daylight_duration = s.daylight_duration,
                    sunshine_duration = s.sunshine_duration,
                    shortwave_radiation_sum = s.shortwave_radiation_sum,
                    _source_file = s._source_file, _loaded_at = s._loaded_at
                when not matched then insert
                    (city_id, date, daylight_duration, sunshine_duration,
                     shortwave_radiation_sum, _source_file, _loaded_at)
                values (s.city_id, s.date, s.daylight_duration, s.sunshine_duration,
                        s.shortwave_radiation_sum, s._source_file, s._loaded_at)"""
        )
    finally:
        con.close()
    return len(df)


@flow(name="open-meteo-daylight-ingest", log_prints=True)
def ingest(
    start_date: str = "2024-01-01",
    end_date: str = "2025-12-31",
    target: str = "duckdb",
    cities: list[str] | None = None,
) -> int:
    """Extract -> land raw JSON -> load. Pass start_date/end_date to backfill any range."""
    logger = get_run_logger()
    if date.fromisoformat(start_date) > date.fromisoformat(end_date):
        raise ValueError("start_date must be <= end_date")
    loader = {"duckdb": load_duckdb, "snowflake": load_snowflake}[target]
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    frames = []
    for row in load_cities(cities).itertuples():
        payload = extract(row.city_id, row.latitude, row.longitude, start_date, end_date)
        path = land_raw(row.city_id, start_date, end_date, payload)
        frames.append(to_frame(row.city_id, path, loaded_at))
        logger.info("%s: %d days landed to %s", row.city_id, len(frames[-1]), path.name)

    n = loader(pd.concat(frames, ignore_index=True))
    logger.info("Loaded %d rows into %s (%s .. %s)", n, target, start_date, end_date)
    return n


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", default="2024-01-01", help="start date (YYYY-MM-DD)")
    p.add_argument("--end", default="2025-12-31", help="end date (YYYY-MM-DD)")
    p.add_argument("--target", default="duckdb", choices=["duckdb", "snowflake"])
    p.add_argument("--cities", nargs="*", help="city_ids to load (default: all in seeds/cities.csv)")
    a = p.parse_args()
    ingest(a.start, a.end, a.target, a.cities)
