-- earthquakes_raw
-- One row per USGS event. Partitioned by event_time (monthly ranges)
-- so queries scoped to a date window only scan the relevant partition(s).
--
-- Deduplication strategy: PRIMARY KEY is (usgs_id, event_time).
-- The ingestion script uses INSERT ... ON CONFLICT DO NOTHING so re-running
-- the same hourly batch is always safe.

CREATE TABLE IF NOT EXISTS earthquakes_raw (
    id          BIGSERIAL,
    usgs_id     TEXT            NOT NULL,   -- USGS event id e.g. "us7000pbtf"
    magnitude   NUMERIC(5, 2),              -- Richter / moment magnitude
    mag_type    VARCHAR(10),                -- ml, mw, mb, ms, md …
    place       TEXT,                       -- "10km N of Ridgecrest, CA"
    event_time  TIMESTAMPTZ     NOT NULL,   -- origin time (partition key)
    updated_at  TIMESTAMPTZ,                -- last USGS update
    latitude    NUMERIC(9, 6),
    longitude   NUMERIC(9, 6),
    depth_km    NUMERIC(8, 3),              -- hypocentre depth
    alert       VARCHAR(20),                -- green / yellow / orange / red
    status      VARCHAR(20),                -- automatic / reviewed
    tsunami     SMALLINT        DEFAULT 0,  -- 1 = tsunami warning issued
    felt        INTEGER,                    -- number of "felt" reports
    cdi         NUMERIC(4, 2),              -- max reported intensity (DYFI)
    mmi         NUMERIC(4, 2),              -- max estimated intensity (ShakeMap)
    sig         INTEGER,                    -- USGS significance score 0-1000
    net         VARCHAR(10),                -- contributing network code
    event_type  VARCHAR(30),                -- earthquake / quarry blast / …
    raw_payload JSONB,                      -- full GeoJSON feature (audit / replay)
    ingested_at TIMESTAMPTZ     DEFAULT NOW(),
    PRIMARY KEY (usgs_id, event_time)       -- must include partition key
) PARTITION BY RANGE (event_time);

-- ── Monthly partitions ────────────────────────────────────────────────────
-- Each partition holds one calendar month of events.
-- New months must be added before data arrives (the DEFAULT partition below
-- acts as a safety net while you haven't yet created next month's partition).

-- 2025
CREATE TABLE earthquakes_raw_2025_01 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
CREATE TABLE earthquakes_raw_2025_02 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
CREATE TABLE earthquakes_raw_2025_03 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-03-01') TO ('2025-04-01');
CREATE TABLE earthquakes_raw_2025_04 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-04-01') TO ('2025-05-01');
CREATE TABLE earthquakes_raw_2025_05 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-05-01') TO ('2025-06-01');
CREATE TABLE earthquakes_raw_2025_06 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-06-01') TO ('2025-07-01');
CREATE TABLE earthquakes_raw_2025_07 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-07-01') TO ('2025-08-01');
CREATE TABLE earthquakes_raw_2025_08 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-08-01') TO ('2025-09-01');
CREATE TABLE earthquakes_raw_2025_09 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-09-01') TO ('2025-10-01');
CREATE TABLE earthquakes_raw_2025_10 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
CREATE TABLE earthquakes_raw_2025_11 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-11-01') TO ('2025-12-01');
CREATE TABLE earthquakes_raw_2025_12 PARTITION OF earthquakes_raw FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');

-- 2026
CREATE TABLE earthquakes_raw_2026_01 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE earthquakes_raw_2026_02 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
CREATE TABLE earthquakes_raw_2026_03 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');
CREATE TABLE earthquakes_raw_2026_04 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');
CREATE TABLE earthquakes_raw_2026_05 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');
CREATE TABLE earthquakes_raw_2026_06 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-06-01') TO ('2026-07-01');
CREATE TABLE earthquakes_raw_2026_07 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-07-01') TO ('2026-08-01');
CREATE TABLE earthquakes_raw_2026_08 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');
CREATE TABLE earthquakes_raw_2026_09 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-09-01') TO ('2026-10-01');
CREATE TABLE earthquakes_raw_2026_10 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-10-01') TO ('2026-11-01');
CREATE TABLE earthquakes_raw_2026_11 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
CREATE TABLE earthquakes_raw_2026_12 PARTITION OF earthquakes_raw FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

-- Default partition: catches any event outside the named ranges above.
-- Useful during dev and as a safety net for unexpected old/future dates.
CREATE TABLE earthquakes_raw_default PARTITION OF earthquakes_raw DEFAULT;

-- ── Indexes ───────────────────────────────────────────────────────────────
-- Postgres creates a local index on each partition automatically for the PK.
-- Add extra indexes for the query patterns we care about:

-- Fast magnitude range filters (e.g. WHERE magnitude >= 6.0)
CREATE INDEX idx_raw_magnitude  ON earthquakes_raw (magnitude);

-- Geo bounding-box queries for the Kepler heatmap
CREATE INDEX idx_raw_latlon     ON earthquakes_raw (latitude, longitude);

-- Lookup by USGS id (dedup checks, event detail pages)
CREATE INDEX idx_raw_usgs_id    ON earthquakes_raw (usgs_id);