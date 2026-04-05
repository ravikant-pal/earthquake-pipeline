# Developer Guide — Earthquake Pipeline

Detailed architecture notes, data flow, design decisions, and extension points.
Read this after the README if you want to understand how everything works and why.

---

## Table of contents

1. [System overview](#1-system-overview)
2. [Docker Compose services](#2-docker-compose-services)
3. [Database design](#3-database-design)
4. [Ingestion script deep dive](#4-ingestion-script-deep-dive)
5. [Airflow DAG design](#5-airflow-dag-design)
6. [Visualisation server](#6-visualisation-server)
7. [Data flow end to end](#7-data-flow-end-to-end)
8. [Key design decisions](#8-key-design-decisions)
9. [Extending the project](#9-extending-the-project)
10. [Common failure modes](#10-common-failure-modes)

---

## 1. System overview

The pipeline has four layers, each with a single responsibility:

```
┌─────────────────────────────────────────────────────────────────┐
│  EXTERNAL                                                        │
│  USGS GeoJSON API  →  all_hour.geojson (refreshed every minute) │
└────────────────────────────┬────────────────────────────────────┘
                             │ HTTP GET (every hour via Airflow)
┌────────────────────────────▼────────────────────────────────────┐
│  INGESTION  (scripts/fetch_earthquakes.py)                       │
│  • Fetches GeoJSON feed                                          │
│  • Parses each Feature into a flat tuple                         │
│  • Bulk-inserts via psycopg2.extras.execute_values               │
│  • ON CONFLICT DO NOTHING — fully idempotent                     │
└────────────────────────────┬────────────────────────────────────┘
                             │ writes rows
┌────────────────────────────▼────────────────────────────────────┐
│  STORAGE  (PostgreSQL 15)                                        │
│  • earthquakes_raw          — partitioned by event_time          │
│  • earthquakes_analytical   — daily magnitude-bin aggregates     │
│  • earthquakes_binned       — view used by aggregation procedure │
└──────────────┬────────────────────────────┬─────────────────────┘
               │ scheduled by               │ queried by
┌──────────────▼──────────────┐  ┌──────────▼──────────────────  ┐
│  ORCHESTRATION (Airflow)    │  │  VISUALISATION (Flask/Leaflet) │
│  • Triggers ingest hourly   │  │  • /api/earthquakes → GeoJSON  │
│  • Runs aggregation after   │  │  • /api/stats       → counts   │
│  • Retries on failure       │  │  • /                → map UI   │
└─────────────────────────────┘  └────────────────────────────────┘
```

---

## 2. Docker Compose services

Five services are defined in `docker-compose.yml`:

### `postgres`
- Image: `postgres:15`
- Runs two logical databases on a single instance:
  - `airflow` — Airflow's internal metadata (task runs, DAG state, logs)
  - `earthquakes` — all pipeline data (raw events + aggregates)
- On first start, Docker runs every file in `/docker-entrypoint-initdb.d/` alphabetically.
  We mount only `init.sh` there. The SQL files are mounted to `/sql/` so they
  don't auto-execute — `init.sh` calls them in the correct order via `psql -f`.
- **Why one Postgres for both?** Simpler for local dev. In production you'd
  separate Airflow's metadata DB from pipeline data.

### `airflow-init`
- Runs `airflow db migrate` (creates Airflow's 70+ metadata tables) then
  `airflow users create` (admin user), then exits with code 0.
- `restart: "no"` prevents Docker from restarting it in a loop after it exits.
- Must complete before scheduler or webserver start — handled by `depends_on`.

### `airflow-scheduler`
- The Airflow component that reads DAG files, evaluates schedules, and submits
  task instances for execution.
- With `LocalExecutor`, tasks run as subprocesses on the scheduler container
  itself. No separate worker container needed.
- Mounts `./dags`, `./logs`, `./scripts`, and `./sql` so DAG code can import
  our ingestion helpers and run SQL files.

### `airflow-webserver`
- Serves the Airflow UI at port 8080.
- Stateless — reads everything from the shared Postgres metadata DB.
- Health check polls `/health` every 30 seconds; Docker restarts it if it fails
  5 times in a row.

### `vizserver`
- A plain `python:3.11-slim` container running `viz/app.py` (Flask).
- No custom Docker image needed — we install `flask` and `psycopg2-binary` at
  container startup via `pip install`. Startup takes ~15 seconds on first run
  (package download); subsequent starts reuse Docker's layer cache.
- Mounts `./viz` as `/app` (Flask app code) and `./scripts` as `/scripts`
  (so `app.py` can import `db.py`).

---

## 3. Database design

### `earthquakes_raw` — the append-only event store

```sql
CREATE TABLE earthquakes_raw (
    id          BIGSERIAL,
    usgs_id     TEXT         NOT NULL,   -- USGS event identifier
    magnitude   NUMERIC(5,2),
    ...
    event_time  TIMESTAMPTZ  NOT NULL,   -- partition key
    raw_payload JSONB,                   -- full GeoJSON feature
    PRIMARY KEY (usgs_id, event_time)
) PARTITION BY RANGE (event_time);
```

**Why partition by `event_time`?**
Range partitioning on a timestamp means every query with a `WHERE event_time BETWEEN ...`
clause only scans the relevant monthly partition(s), not the entire table.
Once a month is complete, its partition is effectively frozen — good for archival.

**Why monthly partitions?**
The USGS feed produces ~500–2,000 events per day globally. Monthly partitions
keep each partition at a manageable 15,000–60,000 rows. Daily would create too
many partitions; yearly would make them too large to benefit from pruning.

**Why `PRIMARY KEY (usgs_id, event_time)` not just `(usgs_id)`?**
Postgres requires that every unique constraint on a partitioned table includes
the partition column. `(usgs_id, event_time)` satisfies this. In practice,
a given USGS event id never appears on two different dates, so this is a true
uniqueness constraint.

**What is `raw_payload JSONB`?**
Every row stores the full original GeoJSON feature. This is the audit/replay
column — if we add new fields to the schema later, we can re-parse from the
stored JSON rather than re-fetching from the API.

**Indexes:**
- `idx_raw_magnitude` — for magnitude-range filter queries (`WHERE magnitude >= 6.0`)
- `idx_raw_latlon` — for bounding-box queries used by the map
- `idx_raw_usgs_id` — for direct event lookups by ID

### `earthquakes_analytical` — the pre-aggregated query layer

```sql
CREATE TABLE earthquakes_analytical (
    event_date    DATE        NOT NULL,
    mag_bin       VARCHAR(20) NOT NULL,  -- micro / minor / moderate / strong / major
    event_count   INTEGER     NOT NULL,
    avg_magnitude NUMERIC(5,2),
    max_magnitude NUMERIC(5,2),
    avg_latitude  NUMERIC(9,6),          -- centroid of all events in this bin/day
    avg_longitude NUMERIC(9,6),
    tsunami_count INTEGER,
    UNIQUE (event_date, mag_bin)         -- upsert key
);
```

**Why have this at all?**
The map's stats panel and any dashboard query that asks "how many magnitude 6+
events happened this week?" would otherwise scan millions of raw rows. This
table pre-computes the answers. The `UNIQUE (event_date, mag_bin)` constraint
enables the `ON CONFLICT DO UPDATE` upsert so re-running aggregation for the
same day is always safe.

### `earthquakes_binned` — the aggregation view

A `CREATE OR REPLACE VIEW` that encodes the `CASE WHEN magnitude < 2 THEN 'micro' ...`
logic once. Both the `upsert_analytical` procedure and any ad-hoc queries use
this view, so the bin boundaries are defined in exactly one place.

### `upsert_analytical(p_date DATE)` — the stored procedure

```sql
CREATE OR REPLACE PROCEDURE upsert_analytical(p_date DATE) ...
```

Called by Airflow's `aggregate_analytical` task with `CALL upsert_analytical(%s)`.
It queries `earthquakes_binned` for the given date and upserts the results into
`earthquakes_analytical`. Idempotent — re-running for the same date overwrites,
never doubles.

---

## 4. Ingestion script deep dive

### `scripts/db.py`

A thin wrapper that reads connection parameters from environment variables and
returns a `psycopg2` connection. Using env vars (not hardcoded strings) means
the same code works identically in three contexts:

- **Inside Docker** — env vars set by `docker-compose.yml`
- **Inside Airflow containers** — env vars inherited from the compose `environment` block
- **Local development** — env vars exported in your shell or loaded by `python-dotenv`

### `scripts/fetch_earthquakes.py`

**`fetch_feed(url)`**
Simple `requests.get` with a 30-second timeout. Raises `HTTPError` on non-200
so Airflow's retry mechanism catches transient USGS API outages automatically.

**`parse_feature(feature)`**
The USGS GeoJSON structure is:
```json
{
  "id": "ci40758312",
  "properties": { "mag": 2.5, "time": 1743840000000, ... },
  "geometry": { "coordinates": [-117.6, 35.7, 8.4] }
}
```
Key things to know:
- `properties.time` is **Unix milliseconds**, not seconds. We divide by 1000
  before passing to `datetime.fromtimestamp()`.
- `geometry.coordinates` order is **[longitude, latitude, depth]** — GeoJSON
  standard puts longitude first, opposite of most people's intuition.
- `magnitude` can be `None` for events detected in the last few seconds before
  the feed snapshot — we store `NULL` and the analytical aggregation filters
  them out with `WHERE magnitude IS NOT NULL`.

**`insert_rows(rows, conn)`**
Uses `psycopg2.extras.execute_values` which builds a single multi-row
`INSERT ... VALUES (r1), (r2), ...` statement instead of one statement per row.
For 200 rows this is roughly 200× fewer network round-trips to Postgres.

`ON CONFLICT (usgs_id, event_time) DO NOTHING` is the idempotency guarantee —
re-running the same hourly batch is always safe. The `RETURNING` clause isn't
used because `rowcount` after `execute_values` with a conflict target reflects
only the rows actually inserted.

---

## 5. Airflow DAG design

```python
with DAG(
    dag_id="earthquake_pipeline",
    schedule_interval="@hourly",
    start_date=datetime(2026, 4, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    ...
```

**`catchup=False`**
Without this, Airflow would try to backfill every missed hourly run from
`start_date` to now when the DAG is first unpaused — hundreds of API calls
fired simultaneously. We disable it and trigger manually or let the hourly
schedule take over from the current time.

**`max_active_runs=1`**
Prevents a slow run (e.g. USGS API is temporarily sluggish) from stacking a
second concurrent run on top. The second trigger is simply skipped.

**`retries=3, retry_delay=timedelta(minutes=5)`**
USGS does occasionally return 503s or connection timeouts. Three retries at
5-minute intervals handles most transient outages without alerting.

**Task 1 — `ingest_raw`**
Imports `fetch_earthquakes.run_ingestion` at runtime (inside the task function,
not at module level). This is an Airflow best practice — module-level imports
run when the scheduler parses the DAG file, which happens every 30 seconds.
Heavy imports or connection attempts at parse time slow the scheduler down.

Pushes the ingestion summary dict to **XCom** so you can inspect it in the
Airflow UI: Task Instance → XCom tab. Useful for debugging without tailing logs.

**Task 2 — `aggregate_analytical`**
Runs `CALL upsert_analytical(date)` for both today and yesterday. The yesterday
run catches events that were published to the USGS feed a few minutes after
midnight UTC — they have an `event_time` from the previous day but wouldn't
have been captured by the last run of that day if the pipeline was slightly
behind schedule.

**Task dependency**
```python
ingest_raw >> aggregate_analytical
```
`aggregate_analytical` only runs if `ingest_raw` succeeds. If ingestion fails
all three retries, the aggregation task is marked `upstream_failed` and skipped.
This is correct — there's no point aggregating if nothing was ingested.

---

## 6. Visualisation server

`viz/app.py` is a Flask application with three routes:

**`GET /api/earthquakes`**
Queries `earthquakes_raw` for the last 30 days, returns a GeoJSON
`FeatureCollection`. Each feature's `geometry.coordinates` is `[lon, lat]`
(GeoJSON standard). Properties include all fields needed for the popup tooltip.
Limited to 5,000 rows to keep browser rendering snappy — more than enough for
a 30-day window of global seismicity.

**`GET /api/stats`**
Queries magnitude bin counts and max magnitudes for the stats panel in the
left sidebar. Returns a lightweight JSON object — not GeoJSON.

**`GET /`**
Returns a self-contained HTML string (no template files). The page:
- Initialises a Leaflet map with a CartoDB Dark Matter base tile layer
  (free, no API key required)
- Fetches `/api/earthquakes` and `/api/stats` via `Promise.all`
- Builds a `L.heatLayer` weighted by magnitude (brighter = higher magnitude)
- Builds a `L.layerGroup` of `circleMarker` points, radius scaled to magnitude
- Lets the user toggle between the two layers with checkboxes
- Re-fetches data every 5 minutes automatically

The heatmap colour gradient runs `#5A1846 → #C70039 → #E3611C → #F1920E → #FFC300`
(deep purple → red → orange → yellow), which maps intuitively to low → high
seismic intensity.

---

## 7. Data flow end to end

Here is what happens from the moment the Airflow scheduler fires the hourly
trigger to the moment new data appears on the map:

```
T+0:00  Airflow scheduler triggers earthquake_pipeline DAG run

T+0:01  task_ingest_raw starts
          → requests.get("https://earthquake.usgs.gov/.../all_hour.geojson")
          → parse_feature() called for each of ~20-200 features
          → psycopg2.extras.execute_values() fires one INSERT statement
             with all rows, ON CONFLICT DO NOTHING
          → conn.commit()
          → summary pushed to XCom

T+0:03  task_aggregate_analytical starts
          → psycopg2 connection opened to earthquakes DB
          → CALL upsert_analytical(yesterday) — updates yesterday's bins
          → CALL upsert_analytical(today)     — updates today's bins
          → conn.commit()

T+0:04  DAG run marked SUCCESS

T+5:00  Browser auto-refresh fires on map page
          → fetch('/api/earthquakes') hits Flask
          → Flask queries earthquakes_raw (last 30 days)
          → Returns updated GeoJSON — new events now visible on map
```

---

## 8. Key design decisions

### Idempotent ingestion
Every insert uses `ON CONFLICT DO NOTHING`. This means:
- Re-running a failed task never creates duplicates
- You can safely run the ingestion script manually for testing at any time
- Backfilling (pointing the script at `all_month.geojson`) can be run multiple
  times without corrupting data

### Schema-first, raw-first
Raw events are stored verbatim (including the full `raw_payload JSONB`) before
any transformation. The analytical aggregation runs as a separate step. If you
later discover a bug in the aggregation logic, you can fix it and recompute
from the raw table — you haven't lost the original data.

### No ORM, no heavy framework
The ingestion script uses `psycopg2` directly with hand-written SQL. For a
pipeline that runs one INSERT per hour, an ORM adds complexity without benefit.
The SQL is readable, debuggable, and runs identically in psql.

### LocalExecutor over CeleryExecutor
CeleryExecutor requires Redis and separate worker containers — overkill for a
pipeline with 2 tasks per hour. LocalExecutor runs tasks as subprocesses on
the scheduler container. Simpler to operate and sufficient for this workload.
Migrating to CeleryExecutor later requires only a config change and adding a
Redis + worker service to `docker-compose.yml`.

### vizserver queries raw, not analytical
The map's `/api/earthquakes` endpoint queries `earthquakes_raw` directly (not
the analytical table) because it needs individual lat/lon coordinates for
point placement. The analytical table stores only centroids (average lat/lon
per bin per day), which are too coarse for an interactive point layer.
The stats panel queries the analytical table for counts since that aggregation
is already done.

---

## 9. Extending the project

### Add a new field from the USGS feed

1. Add the column to `sql/create_raw.sql` and apply via `ALTER TABLE` or reset
2. Add the field to the `parse_feature()` return tuple in `fetch_earthquakes.py`
3. Add it to the `INSERT_SQL` column list and `VALUES %s` positional list
4. Add it to the `vizserver` popup in `viz/app.py` if relevant

### Change the schedule

Edit `schedule_interval` in `dags/earthquake_pipeline.py`. Airflow accepts
cron expressions (`"*/30 * * * *"` for every 30 minutes) or presets
(`@daily`, `@hourly`). The USGS `all_hour` feed refreshes every minute —
running more frequently than every 15 minutes gives diminishing returns.

### Add alerting on large earthquakes

In `task_ingest_raw`, read the XCom summary and check if any ingested row has
`magnitude >= 6.0`. Send an email or Slack webhook via an Airflow Connection.

### Add data quality checks

After `ingest_raw`, add a third task that runs assertions against `earthquakes_raw`:
- Row count is within expected range (0–500 per hour)
- No rows with `latitude` outside ±90 or `longitude` outside ±180
- `ingested_at` is within 5 minutes of `NOW()`

Use `airflow.operators.python.ShortCircuitOperator` to halt the DAG if checks fail.

### Add a new partition year

Add new `CREATE TABLE earthquakes_raw_YYYY_MM PARTITION OF ...` statements to
`create_raw.sql` for the new year. The `DEFAULT` partition acts as a safety net
in the meantime — events that have no matching named partition land there
rather than raising an error.

---

## 10. Common failure modes

### `airflow-init` fails: password authentication failed for user "airflow"
**Cause:** The `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` still references `airflow:airflow`
as the DB user, but the Postgres instance only has the `postgres` superuser.
**Fix:** Set the connection string to `postgresql+psycopg2://postgres:postgres@postgres:5432/airflow`
and run `docker compose down -v && docker compose up airflow-init`.

### Postgres init scripts run in wrong order
**Cause:** Docker runs all files in `/docker-entrypoint-initdb.d/` alphabetically.
If `create_analytical.sql` runs before `init.sh` creates the `earthquakes` database,
the table creation fails.
**Fix:** Only mount `init.sh` into `initdb.d/`. Mount the SQL files to a
separate `/sql/` path and call them from `init.sh` with `psql -f /sql/create_raw.sql`.

### `ingest_raw` fails: could not connect to server
**Cause:** The `vizserver` or Airflow container starts before Postgres is fully ready.
**Fix:** All services that depend on Postgres use `depends_on: postgres: condition: service_healthy`,
and the Postgres healthcheck uses `pg_isready`. Allow 30–60 seconds after
`docker compose up` before triggering the DAG.

### Feed returns 0 features
**Cause:** Genuinely quiet hour — the USGS `all_hour` feed can return 0 events.
The ingestion completes successfully with `rows_inserted: 0`. This is normal,
not a failure. The DAG will mark the run as `SUCCESS`.

### Map shows no data after first deploy
**Cause:** `catchup=False` means Airflow won't backfill historical runs. The
first hourly run has only just started.
**Fix:** Trigger the DAG manually from the Airflow UI, or run the monthly
backfill command from the README to load 30 days of history immediately.

### `vizserver` is slow to start
**Cause:** `pip install flask psycopg2-binary` runs on every container start
because we use the base `python:3.11-slim` image without pre-installed packages.
**Fix for production:** Build a custom Docker image with a `Dockerfile` that
runs `pip install` at build time, so startup is instant. For local dev the
15-second install time is acceptable.