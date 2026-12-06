-- =====================================================================
-- Real-time Weather Analytics - FINAL PostgreSQL setup
--
-- PART 1 (connected to the default "postgres" database):
--         run each of the two statements ONE AT A TIME
--         (CREATE DATABASE cannot run inside a multi-statement batch)
-- PART 2 (connected to weather_db): run the whole rest of the file
--
-- Change the password before using it, and use the same one in
-- weather_streaming.py (PG_PASSWORD) and in the dashboard.
-- =====================================================================

-- ---------- PART 1 : database + user ----------
CREATE USER weather_user WITH PASSWORD 'ChangeMe123';
CREATE DATABASE weather_db OWNER weather_user;

-- ---------- PART 2 : connect to weather_db, then run everything below ----------
-- (psql: \c weather_db)

-- Spark writes one row per country per time window into each table.

-- 1) Temperature analysis
CREATE TABLE IF NOT EXISTS weather_temperature (
    id              BIGSERIAL PRIMARY KEY,
    country         VARCHAR(100) NOT NULL,
    window_start    TIMESTAMPTZ  NOT NULL,
    window_end      TIMESTAMPTZ  NOT NULL,
    avg_temp_c      NUMERIC(6,2),
    max_temp_c      NUMERIC(6,2),
    min_temp_c      NUMERIC(6,2),
    avg_humidity    NUMERIC(6,2),
    avg_pressure_mb NUMERIC(7,2),
    total_precip_mm NUMERIC(8,2),
    record_count    INTEGER,
    created_at      TIMESTAMPTZ DEFAULT now()
);

-- 2) Wind analysis
CREATE TABLE IF NOT EXISTS weather_wind (
    id                   BIGSERIAL PRIMARY KEY,
    country              VARCHAR(100) NOT NULL,
    window_start         TIMESTAMPTZ  NOT NULL,
    window_end           TIMESTAMPTZ  NOT NULL,
    avg_wind_mph         NUMERIC(8,2),
    max_gust_mph         NUMERIC(8,2),
    prevailing_direction VARCHAR(5),
    record_count         INTEGER,
    created_at           TIMESTAMPTZ DEFAULT now()
);

-- 3) Air quality analysis
CREATE TABLE IF NOT EXISTS weather_air_quality (
    id            BIGSERIAL PRIMARY KEY,
    country       VARCHAR(100) NOT NULL,
    window_start  TIMESTAMPTZ  NOT NULL,
    window_end    TIMESTAMPTZ  NOT NULL,
    avg_pm25      NUMERIC(8,2),
    avg_pm10      NUMERIC(8,2),
    avg_ozone     NUMERIC(8,2),
    avg_no2       NUMERIC(8,2),
    avg_epa_index NUMERIC(4,2),
    record_count  INTEGER,
    created_at    TIMESTAMPTZ DEFAULT now()
);

-- Indexes (the dashboard filters by country and time)
CREATE INDEX IF NOT EXISTS idx_temp_country_time ON weather_temperature (country, window_start);
CREATE INDEX IF NOT EXISTS idx_wind_country_time ON weather_wind (country, window_start);
CREATE INDEX IF NOT EXISTS idx_air_country_time  ON weather_air_quality (country, window_start);
CREATE INDEX IF NOT EXISTS idx_temp_time ON weather_temperature (window_start);

-- ---------- Views used by the dashboard ----------

-- latest window per country
CREATE OR REPLACE VIEW v_latest_temperature AS
SELECT DISTINCT ON (country) *
FROM weather_temperature
ORDER BY country, window_start DESC;

CREATE OR REPLACE VIEW v_latest_wind AS
SELECT DISTINCT ON (country) *
FROM weather_wind
ORDER BY country, window_start DESC;

CREATE OR REPLACE VIEW v_latest_air_quality AS
SELECT DISTINCT ON (country) *
FROM weather_air_quality
ORDER BY country, window_start DESC;

-- one row per country: latest temperature + wind + air quality together
CREATE OR REPLACE VIEW v_country_summary AS
SELECT t.country,
       t.window_end      AS last_update,
       t.avg_temp_c, t.max_temp_c, t.min_temp_c, t.avg_humidity,
       w.avg_wind_mph, w.max_gust_mph, w.prevailing_direction,
       a.avg_pm25, a.avg_pm10, a.avg_ozone, a.avg_no2, a.avg_epa_index
FROM v_latest_temperature t
LEFT JOIN v_latest_wind w        ON w.country = t.country
LEFT JOIN v_latest_air_quality a ON a.country = t.country;

-- temperature trend per hour (weighted by number of records in each window)
CREATE OR REPLACE VIEW v_temperature_hourly AS
SELECT country,
       date_trunc('hour', window_start) AS hour,
       ROUND(SUM(avg_temp_c * record_count) / NULLIF(SUM(record_count), 0), 2) AS avg_temp_c,
       MAX(max_temp_c) AS max_temp_c,
       MIN(min_temp_c) AS min_temp_c,
       SUM(record_count) AS records
FROM weather_temperature
GROUP BY country, date_trunc('hour', window_start);

-- ---------- permissions ----------
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO weather_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO weather_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO weather_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO weather_user;
