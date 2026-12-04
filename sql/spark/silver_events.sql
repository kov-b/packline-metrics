WITH ranked AS (
  SELECT
    event_id,
    event_ts_parsed AS event_ts,
    facility_id,
    line_id,
    machine_id,
    event_type,
    CAST(units AS INT) AS units,
    status,
    error_code,
    ROW_NUMBER() OVER (
      PARTITION BY event_id
      ORDER BY event_ts_parsed DESC NULLS LAST, event_id
    ) AS rn
  FROM raw_events
  WHERE event_id IS NOT NULL
),
deduped AS (
  SELECT * FROM ranked WHERE rn = 1
)
SELECT
  event_id,
  event_ts,
  facility_id,
  line_id,
  machine_id,
  event_type,
  units,
  status,
  error_code
FROM deduped
WHERE event_ts IS NOT NULL
  AND units IS NOT NULL
  AND units >= 0
  AND event_type IN ('throughput_tick', 'defect_event', 'downtime_start', 'downtime_end')
  AND facility_id IS NOT NULL
  AND line_id IS NOT NULL
  AND machine_id IS NOT NULL
