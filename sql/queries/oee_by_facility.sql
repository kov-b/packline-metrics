-- Dashboard query served from the hourly mart rather than raw events.
SELECT
  facility_id,
  ROUND(AVG(oee), 4) AS avg_oee,
  SUM(total_units) AS total_units,
  ROUND(AVG(availability), 4) AS avg_availability
FROM mart.fact_machine_hour
GROUP BY facility_id
ORDER BY facility_id;
