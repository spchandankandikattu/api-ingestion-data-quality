"""Bronze -> silver -> gold ingestion of USGS earthquake events.

bronze  raw API responses, gzipped JSON, never modified (data/bronze/date=YYYY-MM-DD/)
silver  one row per earthquake in DuckDB, upserted - USGS revises events (magnitude, location) after the
        first report, so a newer `updated` timestamp replaces the old row
gold    small aggregate tables for reporting
"""
import gzip
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd
import requests

API = "https://earthquake.usgs.gov/fdsnws/event/1/query"
log = logging.getLogger(__name__)


# ---------------------------------------------------------------- extract
def fetch(start, end, min_mag=2.5, retries=4):
    params = {"format": "geojson", "starttime": start.isoformat(), "endtime": end.isoformat(),
              "minmagnitude": min_mag, "orderby": "time-asc", "limit": 20000}
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(API, params=params, timeout=60)
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"status {r.status_code}")
            r.raise_for_status()
            return r.json()
        except requests.RequestException as e:
            if attempt == retries:
                raise
            wait = 2 ** attempt
            log.warning("fetch failed (%s), retry in %ss", e, wait)
            time.sleep(wait)


def write_bronze(payload, root, run_ts):
    folder = Path(root) / "bronze" / f"date={run_ts:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"batch_{run_ts:%H%M%S}.json.gz"
    with gzip.open(path, "wt") as f:
        json.dump(payload, f)
    return path


# ---------------------------------------------------------------- transform
def flatten(payload):
    rows = []
    for f in payload.get("features", []):
        p, g = f.get("properties", {}), (f.get("geometry") or {}).get("coordinates") or [None, None, None]
        rows.append({
            "event_id": f.get("id"),
            "event_time": pd.to_datetime(p.get("time"), unit="ms", utc=True),
            "updated_at": pd.to_datetime(p.get("updated"), unit="ms", utc=True),
            "magnitude": p.get("mag"), "mag_type": p.get("magType"), "place": p.get("place"),
            "longitude": g[0], "latitude": g[1], "depth_km": g[2] if len(g) > 2 else None,
            "significance": p.get("sig"), "felt_reports": p.get("felt"), "alert": p.get("alert"),
            "tsunami_flag": p.get("tsunami"), "status": p.get("status"), "event_type": p.get("type"),
            "network": p.get("net"), "url": p.get("url"),
        })
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    # region = text after the last comma in "10 km SSW of Town, Country"
    df["region"] = df["place"].fillna("").str.split(",").str[-1].str.strip().replace("", "Unknown")
    df["mag_band"] = pd.cut(df["magnitude"], [-10, 3, 4, 5, 6, 7, 11], right=False,
                            labels=["<3", "3-3.9", "4-4.9", "5-5.9", "6-6.9", "7+"]).astype(str)
    return df


# ---------------------------------------------------------------- load
SILVER_DDL = """
CREATE TABLE IF NOT EXISTS events (
    event_id VARCHAR PRIMARY KEY, event_time TIMESTAMPTZ, updated_at TIMESTAMPTZ, magnitude DOUBLE, mag_type VARCHAR,
    place VARCHAR, longitude DOUBLE, latitude DOUBLE, depth_km DOUBLE, significance INTEGER, felt_reports INTEGER,
    alert VARCHAR, tsunami_flag INTEGER, status VARCHAR, event_type VARCHAR, network VARCHAR, url VARCHAR,
    region VARCHAR, mag_band VARCHAR, loaded_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS ingestion_log (
    run_at TIMESTAMPTZ, window_start TIMESTAMPTZ, window_end TIMESTAMPTZ, fetched INTEGER, inserted INTEGER,
    updated INTEGER, status VARCHAR, bronze_file VARCHAR
);
"""


def connect(root):
    con = duckdb.connect(str(Path(root) / "quakes.duckdb"))
    for stmt in filter(str.strip, SILVER_DDL.split(";")):
        execute(con, stmt)
    return con


def execute(con, sql, params=None):
    """Run a statement and consume its result (newer DuckDB versions refuse new work while a result is pending)."""
    return con.execute(sql, params or []).fetchall()


def upsert_silver(con, df):
    """Insert new events, replace existing ones only if the new version is more recent."""
    if df.empty:
        return 0, 0
    df = df.sort_values("updated_at").drop_duplicates("event_id", keep="last").assign(loaded_at=datetime.now(timezone.utc))
    con.register("batch", df)
    new = con.execute("SELECT count(*) FROM batch b WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id = b.event_id)").fetchall()[0][0]
    newer = con.execute("SELECT count(*) FROM batch b JOIN events e USING (event_id) WHERE b.updated_at > e.updated_at").fetchall()[0][0]
    execute(con, """
        INSERT INTO events BY NAME
        SELECT * FROM batch
        ON CONFLICT (event_id) DO UPDATE SET
            event_time = excluded.event_time, updated_at = excluded.updated_at, magnitude = excluded.magnitude,
            mag_type = excluded.mag_type, place = excluded.place, longitude = excluded.longitude,
            latitude = excluded.latitude, depth_km = excluded.depth_km, significance = excluded.significance,
            felt_reports = excluded.felt_reports, alert = excluded.alert, tsunami_flag = excluded.tsunami_flag,
            status = excluded.status, region = excluded.region, mag_band = excluded.mag_band, loaded_at = excluded.loaded_at
        WHERE excluded.updated_at > events.updated_at
    """)
    con.unregister("batch")
    return new, newer


def build_gold(con, root):
    execute(con, """CREATE OR REPLACE TABLE gold_daily AS
        SELECT CAST(event_time AS DATE) AS day, count(*) AS events, round(max(magnitude), 1) AS max_mag,
               count(*) FILTER (WHERE magnitude >= 5) AS m5_plus, count(*) FILTER (WHERE tsunami_flag = 1) AS tsunami_flags
        FROM events WHERE event_type = 'earthquake' GROUP BY 1 ORDER BY 1""")
    execute(con, """CREATE OR REPLACE TABLE gold_region_30d AS
        SELECT region, count(*) AS events, round(avg(magnitude), 2) AS avg_mag, round(max(magnitude), 1) AS max_mag,
               round(avg(depth_km), 1) AS avg_depth_km
        FROM events
        WHERE event_type = 'earthquake' AND event_time >= (SELECT max(event_time) FROM events) - INTERVAL 30 DAY
        GROUP BY 1 ORDER BY events DESC""")
    out = Path(root) / "gold"; out.mkdir(exist_ok=True)
    for t in ["gold_daily", "gold_region_30d"]:
        execute(con, f"COPY {t} TO '{out / (t + '.csv')}' (HEADER)")


# ---------------------------------------------------------------- state
def window(con, now, lookback_days=2, first_run_days=30):
    """Incremental window: from the last loaded event time minus a lookback (to catch revisions), to now."""
    last = con.execute("SELECT max(event_time) FROM events").fetchall()[0][0]
    start = (pd.Timestamp(last).to_pydatetime() - timedelta(days=lookback_days)) if last else now - timedelta(days=first_run_days)
    return start.replace(tzinfo=None), now.replace(tzinfo=None)
