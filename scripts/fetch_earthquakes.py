"""
fetch_earthquakes.py — USGS GeoJSON ingestion script.

What it does:
  1. Fetches the USGS "all_hour" feed (every earthquake globally, past hour)
  2. Parses each GeoJSON feature into a flat dict
  3. Bulk-inserts into earthquakes_raw using ON CONFLICT DO NOTHING
     so re-running the same hour is always safe (idempotent)

Can be run:
  - Manually:  python fetch_earthquakes.py
  - By Airflow: imported as a module, call run_ingestion()

USGS feed docs: https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson_detail.php
"""

import json
import logging
import sys
from datetime import datetime, timezone

import psycopg2.extras
import requests

# Use the shared db helper — works both locally and inside Docker
sys.path.insert(0, "/opt/airflow/scripts")  # Airflow mounts scripts here
try:
    from db import get_connection
except ImportError:
    import os
    sys.path.insert(0, os.path.dirname(__file__))
    from db import get_connection


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ── USGS feed URL ─────────────────────────────────────────────────────────────
# "all_hour"  → every event globally in the past 60 minutes, refreshed every minute
# Switch to "all_day" during backfill testing if you want more rows immediately.
FEED_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_month.geojson"

# ── Insert SQL ────────────────────────────────────────────────────────────────
INSERT_SQL = """
    INSERT INTO earthquakes_raw (
        usgs_id, magnitude, mag_type, place, event_time, updated_at,
        latitude, longitude, depth_km,
        alert, status, tsunami, felt, cdi, mmi, sig,
        net, event_type, raw_payload
    ) VALUES %s
    ON CONFLICT (usgs_id, event_time) DO NOTHING
"""


def fetch_feed(url: str = FEED_URL) -> dict:
    """
    Fetch the GeoJSON feed from USGS.
    Raises requests.HTTPError on non-200 responses.
    """
    log.info("Fetching feed: %s", url)
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.json()
    count = data.get("metadata", {}).get("count", "?")
    log.info("Feed returned %s features", count)
    return data


def parse_feature(feature: dict) -> tuple:
    """
    Parse a single GeoJSON feature into a flat tuple matching INSERT_SQL.

    USGS GeoJSON structure:
      feature["id"]                     → usgs_id   e.g. "us7000pbtf"
      feature["properties"]["mag"]      → magnitude
      feature["properties"]["time"]     → Unix ms timestamp (origin time)
      feature["geometry"]["coordinates"] → [lon, lat, depth_km]

    Returns None if the feature is missing critical fields.
    """
    props = feature.get("properties", {})
    geom = feature.get("geometry") or {}
    coords = geom.get("coordinates") or [None, None, None]

    usgs_id = feature.get("id")
    if not usgs_id:
        return None

    # USGS timestamps are Unix milliseconds — convert to UTC datetime
    raw_time = props.get("time")
    raw_updated = props.get("updated")
    event_time = (
        datetime.fromtimestamp(raw_time / 1000, tz=timezone.utc) if raw_time else None
    )
    updated_at = (
        datetime.fromtimestamp(raw_updated / 1000, tz=timezone.utc)
        if raw_updated
        else None
    )

    if event_time is None:
        log.warning("Skipping %s — missing event time", usgs_id)
        return None

    longitude = coords[0]
    latitude = coords[1]
    depth_km = coords[2]

    return (
        usgs_id,
        props.get("mag"),           # magnitude  (can be None for very recent events)
        props.get("magType"),       # mag_type   e.g. "ml", "mw"
        props.get("place"),         # place      e.g. "10km N of Ridgecrest, CA"
        event_time,
        updated_at,
        latitude,
        longitude,
        depth_km,
        props.get("alert"),         # alert      green/yellow/orange/red or None
        props.get("status"),        # status     automatic/reviewed
        int(props.get("tsunami") or 0),  # tsunami   0 or 1
        props.get("felt"),          # felt       integer or None
        props.get("cdi"),           # cdi        float or None
        props.get("mmi"),           # mmi        float or None
        props.get("sig"),           # sig        integer 0-1000
        props.get("net"),           # net        network code e.g. "us", "ci"
        props.get("type"),          # event_type e.g. "earthquake", "quarry blast"
        json.dumps(feature),        # raw_payload full GeoJSON as JSONB
    )


def insert_rows(rows: list, conn) -> int:
    """
    Bulk-insert parsed rows using execute_values (much faster than executemany).
    Returns the number of rows actually inserted (conflicts are skipped silently).
    """
    if not rows:
        log.info("No rows to insert")
        return 0

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, INSERT_SQL, rows, page_size=500)
        inserted = cur.rowcount  # -1 means "unknown" for some drivers; log anyway
    conn.commit()
    log.info("Inserted %s rows (duplicates skipped)", inserted)
    return inserted


def run_ingestion(feed_url: str = FEED_URL) -> dict:
    """
    Main entry point — called by Airflow task and by __main__ block below.
    Returns a summary dict that Airflow can log as XCom.
    """
    data = fetch_feed(feed_url)
    features = data.get("features", [])

    # Parse every feature; drop None results (missing id or time)
    rows = [r for f in features if (r := parse_feature(f)) is not None]
    skipped = len(features) - len(rows)
    if skipped:
        log.warning("Skipped %s features (missing required fields)", skipped)

    conn = get_connection()
    try:
        inserted = insert_rows(rows, conn)
    finally:
        conn.close()

    summary = {
        "feed_url": feed_url,
        "features_in_feed": len(features),
        "rows_parsed": len(rows),
        "rows_inserted": inserted,
        "skipped": skipped,
        "run_at": datetime.now(tz=timezone.utc).isoformat(),
    }
    log.info("Ingestion summary: %s", summary)
    return summary


# ── Manual run ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    # Optionally pass a different feed URL as a CLI arg for testing:
    #   python fetch_earthquakes.py https://...all_day.geojson
    url = sys.argv[1] if len(sys.argv) > 1 else FEED_URL
    result = run_ingestion(url)
    print("\nDone:", result)