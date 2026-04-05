"""
export_kepler.py — export earthquake data for Kepler.gl visualisation.

What it does:
  1. Queries earthquakes_raw from PostgreSQL
  2. Writes a CSV to viz/earthquakes_export.csv
  3. Writes a GeoJSON to viz/earthquakes_export.geojson
     (Kepler.gl accepts both formats via drag-and-drop)

Usage:
  # From project root (with Postgres running):
  docker run --rm `
    --network earthquake-pipeline_default `
    -v "${PWD}/scripts:/scripts" `
    -v "${PWD}/viz:/viz" `
    -e EARTHQUAKE_DB_HOST=postgres `
    -e EARTHQUAKE_DB_NAME=earthquakes `
    -e EARTHQUAKE_DB_USER=postgres `
    -e EARTHQUAKE_DB_PASSWORD=postgres `
    python:3.11-slim bash -c "pip install psycopg2-binary -q && python /scripts/export_kepler.py"

  The files will appear in your local viz/ folder after the run.
"""

import csv
import json
import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/opt/airflow/scripts")
try:
    from db import get_connection
except ImportError:
    sys.path.insert(0, os.path.dirname(__file__))
    from db import get_connection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# Output paths — /viz is mounted from ./viz on the host
CSV_PATH     = "/viz/earthquakes_export.csv"
GEOJSON_PATH = "/viz/earthquakes_export.geojson"

QUERY = """
    SELECT
        usgs_id,
        magnitude,
        mag_type,
        place,
        event_time AT TIME ZONE 'UTC'   AS event_time_utc,
        latitude,
        longitude,
        depth_km,
        alert,
        status,
        tsunami,
        sig,
        event_type,
        CASE
            WHEN magnitude <  2.0 THEN 'micro'
            WHEN magnitude <  4.0 THEN 'minor'
            WHEN magnitude <  6.0 THEN 'moderate'
            WHEN magnitude <  8.0 THEN 'strong'
            ELSE                       'major'
        END AS mag_bin
    FROM  earthquakes_raw
    WHERE latitude  IS NOT NULL
      AND longitude IS NOT NULL
      AND magnitude IS NOT NULL
    ORDER BY event_time DESC;
"""

CSV_COLUMNS = [
    "usgs_id", "magnitude", "mag_type", "place", "event_time_utc",
    "latitude", "longitude", "depth_km", "alert", "status",
    "tsunami", "sig", "event_type", "mag_bin",
]


def fetch_rows() -> list[dict]:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(QUERY)
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()

    log.info("Fetched %d rows from earthquakes_raw", len(rows))
    return rows


def write_csv(rows: list[dict], path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            # Convert datetime to ISO string for CSV
            row = dict(row)
            if row.get("event_time_utc"):
                row["event_time_utc"] = row["event_time_utc"].isoformat()
            writer.writerow(row)
    log.info("CSV written → %s  (%d rows)", path, len(rows))


def write_geojson(rows: list[dict], path: str) -> None:
    """
    GeoJSON FeatureCollection — each earthquake is a Point feature.
    Kepler.gl reads the properties object directly for tooltip fields.
    """
    features = []
    for row in rows:
        lon = float(row["longitude"]) if row["longitude"] is not None else None
        lat = float(row["latitude"])  if row["latitude"]  is not None else None
        if lon is None or lat is None:
            continue

        props = {
            "usgs_id":        row["usgs_id"],
            "magnitude":      float(row["magnitude"]) if row["magnitude"] else None,
            "mag_type":       row["mag_type"],
            "mag_bin":        row["mag_bin"],
            "place":          row["place"],
            "event_time_utc": row["event_time_utc"].isoformat()
                              if row["event_time_utc"] else None,
            "depth_km":       float(row["depth_km"]) if row["depth_km"] else None,
            "alert":          row["alert"],
            "status":         row["status"],
            "tsunami":        int(row["tsunami"]) if row["tsunami"] is not None else 0,
            "sig":            int(row["sig"]) if row["sig"] else None,
            "event_type":     row["event_type"],
        }

        features.append({
            "type": "Feature",
            "geometry": {
                "type": "Point",
                "coordinates": [lon, lat],   # GeoJSON: [lon, lat]
            },
            "properties": props,
        })

    collection = {
        "type": "FeatureCollection",
        "metadata": {
            "exported_at": datetime.now(tz=timezone.utc).isoformat(),
            "count": len(features),
        },
        "features": features,
    }

    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(collection, f, indent=2)
    log.info("GeoJSON written → %s  (%d features)", path, len(features))


def run_export():
    rows = fetch_rows()
    if not rows:
        log.warning("No rows returned — is the pipeline running?")
        return

    write_csv(rows, CSV_PATH)
    write_geojson(rows, GEOJSON_PATH)
    log.info("Export complete. Load either file into https://kepler.gl/demo")


if __name__ == "__main__":
    run_export()