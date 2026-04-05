-- earthquakes_analytical
-- Pre-aggregated daily summary by magnitude bin.
-- Populated by the second Airflow task after each raw ingestion run.
-- Kepler.gl and any dashboard queries hit this table, not earthquakes_raw.
--
-- Magnitude bins follow USGS / ANSS convention:
--   micro  : mag < 2.0   (not felt; detected by instruments only)
--   minor  : 2.0 – 3.9   (felt slightly; little damage)
--   moderate: 4.0 – 5.9  (noticeable; minor to moderate damage)
--   strong : 6.0 – 7.9   (strong shaking; serious damage)
--   major  : 8.0+         (great earthquake; widespread destruction)

CREATE TABLE IF NOT EXISTS earthquakes_analytical (
    id              BIGSERIAL   PRIMARY KEY,
    event_date      DATE        NOT NULL,
    mag_bin         VARCHAR(20) NOT NULL,   -- micro / minor / moderate / strong / major
    mag_bin_label   VARCHAR(30) NOT NULL,   -- "< 2.0" / "2.0 – 3.9" / …  (display)
    event_count     INTEGER     NOT NULL DEFAULT 0,
    avg_magnitude   NUMERIC(5, 2),
    max_magnitude   NUMERIC(5, 2),
    avg_depth_km    NUMERIC(8, 3),
    avg_latitude    NUMERIC(9, 6),          -- centroid for heatmap tile
    avg_longitude   NUMERIC(9, 6),
    tsunami_count   INTEGER     NOT NULL DEFAULT 0,  -- events with tsunami flag
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_date, mag_bin)            -- upsert key for re-runs
);

-- ── Indexes ───────────────────────────────────────────────────────────────
-- Dashboard: "show me the last 30 days" style queries
CREATE INDEX idx_analytical_date    ON earthquakes_analytical (event_date DESC);

-- Kepler filter: "show only strong / major events"
CREATE INDEX idx_analytical_bin     ON earthquakes_analytical (mag_bin);


-- ── Magnitude bin helper view ─────────────────────────────────────────────
-- Used by the Airflow aggregation task (Step 4) and can be queried directly.
-- CASE expression is defined once here so the DAG SQL stays clean.

CREATE OR REPLACE VIEW earthquakes_binned AS
SELECT
    DATE(event_time AT TIME ZONE 'UTC')     AS event_date,
    CASE
        WHEN magnitude <  2.0 THEN 'micro'
        WHEN magnitude <  4.0 THEN 'minor'
        WHEN magnitude <  6.0 THEN 'moderate'
        WHEN magnitude <  8.0 THEN 'strong'
        ELSE                       'major'
    END                                     AS mag_bin,
    CASE
        WHEN magnitude <  2.0 THEN '< 2.0'
        WHEN magnitude <  4.0 THEN '2.0 – 3.9'
        WHEN magnitude <  6.0 THEN '4.0 – 5.9'
        WHEN magnitude <  8.0 THEN '6.0 – 7.9'
        ELSE                       '8.0+'
    END                                     AS mag_bin_label,
    COUNT(*)                                AS event_count,
    ROUND(AVG(magnitude)::numeric, 2)       AS avg_magnitude,
    MAX(magnitude)                          AS max_magnitude,
    ROUND(AVG(depth_km)::numeric,  3)       AS avg_depth_km,
    ROUND(AVG(latitude)::numeric,  6)       AS avg_latitude,
    ROUND(AVG(longitude)::numeric, 6)       AS avg_longitude,
    SUM(tsunami)                            AS tsunami_count
FROM  earthquakes_raw
WHERE magnitude IS NOT NULL
GROUP BY 1, 2, 3;


-- ── Aggregation upsert (called by Airflow, also runnable manually) ────────
-- Insert today's aggregates; if the row exists, overwrite counts/averages.
-- The DAG calls this with a specific date parameter (see Step 4).

CREATE OR REPLACE PROCEDURE upsert_analytical(p_date DATE)
LANGUAGE SQL
AS $$
    INSERT INTO earthquakes_analytical (
        event_date, mag_bin, mag_bin_label,
        event_count, avg_magnitude, max_magnitude,
        avg_depth_km, avg_latitude, avg_longitude,
        tsunami_count, updated_at
    )
    SELECT
        event_date, mag_bin, mag_bin_label,
        event_count, avg_magnitude, max_magnitude,
        avg_depth_km, avg_latitude, avg_longitude,
        tsunami_count, NOW()
    FROM earthquakes_binned
    WHERE event_date = p_date
    ON CONFLICT (event_date, mag_bin) DO UPDATE SET
        event_count   = EXCLUDED.event_count,
        avg_magnitude = EXCLUDED.avg_magnitude,
        max_magnitude = EXCLUDED.max_magnitude,
        avg_depth_km  = EXCLUDED.avg_depth_km,
        avg_latitude  = EXCLUDED.avg_latitude,
        avg_longitude = EXCLUDED.avg_longitude,
        tsunami_count = EXCLUDED.tsunami_count,
        updated_at    = NOW();
$$;