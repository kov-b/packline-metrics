-- Analysts can read the governed marts only.
-- Quarantine and any future raw identity fields stay on the ops role.

CREATE ROLE analyst_packaging;
CREATE ROLE ds_features;
CREATE ROLE ops_quality;

GRANT USAGE ON SCHEMA mart TO ROLE analyst_packaging;
GRANT SELECT ON mart.dim_machine TO ROLE analyst_packaging;
GRANT SELECT ON mart.fact_machine_hour TO ROLE analyst_packaging;
GRANT SELECT ON mart.fact_line_day TO ROLE analyst_packaging;

GRANT USAGE ON SCHEMA ds TO ROLE ds_features;
GRANT SELECT ON ds.feature_machine_hour TO ROLE ds_features;

GRANT USAGE ON SCHEMA ops TO ROLE ops_quality;
GRANT SELECT ON ops.quarantine_event TO ROLE ops_quality;
