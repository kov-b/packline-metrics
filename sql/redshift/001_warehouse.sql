-- Serving warehouse for packaging-line and machine OEE.
-- Distribution and sort keys follow the dashboard access path:
-- machine-hour facts are joined and filtered by machine and recent hours,
-- and line-day facts are rolled up by facility.

CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS ds;

CREATE TABLE IF NOT EXISTS mart.dim_machine (
  machine_id VARCHAR(32) NOT NULL ENCODE RAW,
  ideal_cycle_sec DOUBLE PRECISION ENCODE RAW,
  PRIMARY KEY (machine_id)
)
DISTSTYLE ALL
SORTKEY (machine_id);

CREATE TABLE IF NOT EXISTS mart.fact_machine_hour (
  facility_id VARCHAR(32) NOT NULL ENCODE ZSTD,
  line_id VARCHAR(32) NOT NULL ENCODE ZSTD,
  machine_id VARCHAR(32) NOT NULL ENCODE ZSTD,
  hour_ts TIMESTAMP NOT NULL ENCODE AZ64,
  total_units BIGINT ENCODE AZ64,
  defect_units BIGINT ENCODE AZ64,
  defect_events BIGINT ENCODE AZ64,
  downtime_sec DOUBLE PRECISION ENCODE RAW,
  planned_sec DOUBLE PRECISION ENCODE RAW,
  run_sec DOUBLE PRECISION ENCODE RAW,
  availability DOUBLE PRECISION ENCODE RAW,
  performance DOUBLE PRECISION ENCODE RAW,
  quality DOUBLE PRECISION ENCODE RAW,
  oee DOUBLE PRECISION ENCODE RAW
)
DISTSTYLE KEY
DISTKEY (machine_id)
SORTKEY (hour_ts, facility_id);

CREATE TABLE IF NOT EXISTS mart.fact_line_day (
  event_date DATE NOT NULL ENCODE AZ64,
  facility_id VARCHAR(32) NOT NULL ENCODE ZSTD,
  line_id VARCHAR(32) NOT NULL ENCODE ZSTD,
  throughput_units BIGINT ENCODE AZ64,
  defect_units BIGINT ENCODE AZ64,
  defect_events BIGINT ENCODE AZ64,
  total_events BIGINT ENCODE AZ64
)
DISTSTYLE KEY
DISTKEY (facility_id)
SORTKEY (event_date, line_id);

CREATE TABLE IF NOT EXISTS ops.quarantine_event (
  event_id VARCHAR(64) NOT NULL ENCODE ZSTD,
  quarantine_reason VARCHAR(64) NOT NULL ENCODE ZSTD
)
DISTSTYLE EVEN
SORTKEY (quarantine_reason);

-- Hourly feature contract for a later downtime model.
-- Analysts do not receive this role.
CREATE OR REPLACE VIEW ds.feature_machine_hour AS
SELECT
  facility_id,
  line_id,
  machine_id,
  hour_ts,
  availability,
  performance,
  quality,
  oee,
  downtime_sec,
  total_units,
  defect_units
FROM mart.fact_machine_hour;

-- Loads: src/packline/redshift_load.py COPYs one run_date into a temp staging
-- table and MERGEs on the natural key, so reruns update rows instead of duplicating them.
