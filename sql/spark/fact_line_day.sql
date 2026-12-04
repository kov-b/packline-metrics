SELECT
  to_date(event_ts) AS event_date,
  facility_id,
  line_id,
  SUM(CASE WHEN event_type = 'throughput_tick' THEN units ELSE 0 END) AS throughput_units,
  SUM(CASE WHEN event_type = 'defect_event' THEN units ELSE 0 END) AS defect_units,
  SUM(CASE WHEN event_type = 'defect_event' THEN 1 ELSE 0 END) AS defect_events,
  COUNT(*) AS total_events
FROM silver_events
GROUP BY to_date(event_ts), facility_id, line_id
