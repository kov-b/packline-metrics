WITH ordered AS (
  SELECT
    facility_id,
    line_id,
    machine_id,
    event_id,
    event_ts,
    event_type,
    units,
    LEAD(event_ts) OVER (
      PARTITION BY facility_id, line_id, machine_id
      ORDER BY event_ts, event_id
    ) AS next_ts,
    LEAD(event_type) OVER (
      PARTITION BY facility_id, line_id, machine_id
      ORDER BY event_ts, event_id
    ) AS next_type
  FROM silver_events
),
downtime AS (
  SELECT
    facility_id,
    line_id,
    machine_id,
    date_trunc('hour', event_ts) AS hour_ts,
    SUM(
      CASE
        WHEN event_type = 'downtime_start' AND next_type = 'downtime_end'
        THEN CAST(unix_timestamp(next_ts) - unix_timestamp(event_ts) AS DOUBLE)
        ELSE 0.0
      END
    ) AS downtime_sec
  FROM ordered
  GROUP BY facility_id, line_id, machine_id, date_trunc('hour', event_ts)
),
activity AS (
  SELECT
    facility_id,
    line_id,
    machine_id,
    date_trunc('hour', event_ts) AS hour_ts,
    SUM(CASE WHEN event_type = 'throughput_tick' THEN units ELSE 0 END) AS total_units,
    SUM(CASE WHEN event_type = 'defect_event' THEN units ELSE 0 END) AS defect_units,
    SUM(CASE WHEN event_type = 'defect_event' THEN 1 ELSE 0 END) AS defect_events
  FROM silver_events
  GROUP BY facility_id, line_id, machine_id, date_trunc('hour', event_ts)
),
scored AS (
  SELECT
    a.facility_id,
    a.line_id,
    a.machine_id,
    a.hour_ts,
    a.total_units,
    a.defect_units,
    a.defect_events,
    COALESCE(d.downtime_sec, 0.0) AS downtime_sec,
    3600.0 AS planned_sec,
    GREATEST(3600.0 - LEAST(COALESCE(d.downtime_sec, 0.0), 3600.0), 0.0) AS run_sec,
    COALESCE(m.ideal_cycle_sec, 2.0) AS ideal_cycle_sec
  FROM activity a
  LEFT JOIN downtime d
    ON a.facility_id = d.facility_id
   AND a.line_id = d.line_id
   AND a.machine_id = d.machine_id
   AND a.hour_ts = d.hour_ts
  LEFT JOIN dim_machine m
    ON a.machine_id = m.machine_id
),
components AS (
  SELECT
    facility_id,
    line_id,
    machine_id,
    hour_ts,
    total_units,
    defect_units,
    defect_events,
    downtime_sec,
    planned_sec,
    run_sec,
    ROUND(run_sec / planned_sec, 4) AS availability,
    CASE
      WHEN run_sec = 0 OR total_units = 0 THEN NULL
      ELSE ROUND(LEAST((ideal_cycle_sec * total_units) / run_sec, 1.0), 4)
    END AS performance,
    CASE
      WHEN total_units = 0 THEN NULL
      ELSE ROUND(
        CAST(GREATEST(total_units - defect_units, 0) AS DOUBLE)
        / CAST(total_units AS DOUBLE),
        4
      )
    END AS quality
  FROM scored
)
SELECT
  facility_id,
  line_id,
  machine_id,
  hour_ts,
  total_units,
  defect_units,
  defect_events,
  downtime_sec,
  planned_sec,
  run_sec,
  availability,
  performance,
  quality,
  ROUND(availability * performance * quality, 4) AS oee
FROM components
