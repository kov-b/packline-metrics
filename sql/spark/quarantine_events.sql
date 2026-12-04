WITH ranked AS (
  SELECT
    event_id,
    event_ts_parsed,
    facility_id,
    line_id,
    machine_id,
    event_type,
    CAST(units AS INT) AS units,
    CASE
      WHEN event_ts_parsed IS NULL THEN 'bad_timestamp'
      WHEN units IS NULL OR CAST(units AS INT) < 0 THEN 'bad_units'
      WHEN event_type NOT IN (
        'throughput_tick', 'defect_event', 'downtime_start', 'downtime_end'
      ) THEN 'bad_event_type'
      WHEN facility_id IS NULL OR line_id IS NULL OR machine_id IS NULL THEN 'missing_key'
      ELSE NULL
    END AS quarantine_reason,
    ROW_NUMBER() OVER (
      PARTITION BY event_id
      ORDER BY event_ts_parsed DESC NULLS LAST, event_id
    ) AS rn
  FROM raw_events
  WHERE event_id IS NOT NULL
)
SELECT
  event_id,
  quarantine_reason
FROM ranked
WHERE rn = 1
  AND quarantine_reason IS NOT NULL
