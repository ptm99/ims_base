-- ============================================================
-- Bootstrap: extensions and schemas for the IMS platform
-- Runs once on first container start (docker-entrypoint-initdb.d)
-- ============================================================

-- Extensions
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgrouting;
CREATE EXTENSION IF NOT EXISTS h3 CASCADE;
CREATE EXTENSION IF NOT EXISTS h3_postgis CASCADE;
CREATE EXTENSION IF NOT EXISTS postgis_raster;
-- enabling advanced 3d support
CREATE EXTENSION IF NOT EXISTS postgis_sfcgal;
-- enabling SQL/MM Net Topology
CREATE EXTENSION IF NOT EXISTS postgis_topology;
-- using US census data for geocoding and standardization
CREATE EXTENSION IF NOT EXISTS address_standardizer;
CREATE EXTENSION IF NOT EXISTS fuzzystrmatch;
CREATE EXTENSION IF NOT EXISTS postgis_tiger_geocoder;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Schemas (match blueprint sections 3 & 5-8)
CREATE SCHEMA IF NOT EXISTS core;      -- assets, documents, i18n
CREATE SCHEMA IF NOT EXISTS survey;    -- kobo forms, submissions, attachments
CREATE SCHEMA IF NOT EXISTS ts;        -- time-series: series + measurement
CREATE SCHEMA IF NOT EXISTS auth;      -- users, roles, scopes
CREATE SCHEMA IF NOT EXISTS etl;       -- watermarks / ingestion state
CREATE SCHEMA IF NOT EXISTS map;       -- layer catalog

-- Timeseries schema (stations, series, datasource, measurements)
CREATE SCHEMA IF NOT EXISTS ts;


-- Datasource catalog
CREATE TABLE IF NOT EXISTS ts.datasource (
  datasource_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  code text UNIQUE NOT NULL,
  name text NOT NULL,
  api_base_url text NOT NULL,
  lookback_days integer NOT NULL DEFAULT 1,
  schedule_cron text NOT NULL DEFAULT '0 1 * * *',
  headers jsonb DEFAULT '{}'::jsonb,
  meta jsonb DEFAULT '{}'::jsonb,
  active boolean NOT NULL DEFAULT true
);

-- Station metadata
CREATE TABLE IF NOT EXISTS ts.station (
  station_code text PRIMARY KEY,
  station_name text,
  datasource_id uuid REFERENCES ts.datasource(datasource_id),
  country text, -- Refer to country table
  latitude double precision,
  longitude double precision,
  meta jsonb DEFAULT '{}'::jsonb
);

-- Series catalog
CREATE TABLE IF NOT EXISTS ts.series (
  ts_code text PRIMARY KEY NOT NULL,
  station_code text NOT NULL REFERENCES ts.station (station_code),
  datasource_id uuid REFERENCES ts.datasource(datasource_id),
  parameter text NOT NULL, 
  type text NOT NULL CHECK (type IN ('telemetry','manual')),
  unit text,
  interval integer, -- in minutes, if applicable
  data_start timestamptz,
  data_end timestamptz,
  active boolean NOT NULL DEFAULT true,
  meta jsonb DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_series_datasource ON ts.series(datasource_id);

-- Measurements table (hypertable recommended)
CREATE TABLE IF NOT EXISTS ts.measurement (
  ts timestamptz NOT NULL,
  ts_code text NOT NULL REFERENCES ts.series(ts_code),
  value double precision NOT NULL,
  quality smallint NOT NULL DEFAULT 0,
  inserted_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (ts_code, ts)
);

-- Convert measurement to hypertable if not already
SELECT create_hypertable('ts.measurement', by_range('ts'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_measurement_series_ts_desc ON ts.measurement (ts_code, ts DESC);

-- Seed default MRC datasource
INSERT INTO ts.datasource (code, name, api_base_url, lookback_days, schedule_cron, headers)
VALUES (
  'mrc',
  'Mekong River Commission Data Time Series',
  'https://timeseries.api.mrcmekong.org/api/v1/ts/highcharts/{ts_code}?sd={startdate}&ed={enddate}',
  1,
  '* * * * *',
  jsonb_build_object('referer', 'https://portal.mrcmekong.org/', 'x-mrc-data-portal-chart-key', '56b6f095-2243-4d73-9bcf-57600ef1f38b')
)
ON CONFLICT (code) DO NOTHING;

-- Seed default station and series for MRC
INSERT INTO ts.station (station_code, station_name, datasource_id, country, latitude, longitude)
SELECT '011901', 'Vientiane KM4', ds.datasource_id, 'LAO', 14.4342342, 105.345345
FROM ts.datasource ds WHERE ds.code = 'mrc'
ON CONFLICT (station_code) DO NOTHING;

INSERT INTO ts.series (ts_code, station_code, datasource_id, parameter, type, unit, interval, data_start, data_end, active)
SELECT
  '20686db946054485b9bbdf3602a47e1d',
  '011901',
  ds.datasource_id,
  'rainfall',
  'telemetry',
  'mm',
  15,
  '2010-05-03',
  '2026-02-10',
  true
FROM ts.datasource ds
WHERE ds.code = 'mrc'
ON CONFLICT (ts_code) DO NOTHING;
