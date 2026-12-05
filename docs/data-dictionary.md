# Packline data dictionary

Who reads what, at what grain, and where it lives. All data in this repository is synthetic.

## Consumers and access

| Consumer | Redshift role | Can read | Cannot read |
| --- | --- | --- | --- |
| BI engineers and analysts | `analyst_packaging` | `mart.dim_machine`, `mart.fact_machine_hour`, `mart.fact_line_day` | `ops.*`, `ds.*`, silver, raw |
| Data scientists | `ds_features` | `ds.feature_machine_hour` | `ops.*`, raw |
| Data quality on-call | `ops_quality` | `ops.quarantine_event` | — |

The S3 analyst policy in `infra/terraform/main.tf` mirrors this: analysts can read
`curated/marts/` and are explicitly denied `curated/ops/`, `curated/silver/`, and `raw/`.
Athena users query the same published marts through the `packline` Glue database.

## Lake layout

| Path | Written by | Contents |
| --- | --- | --- |
| `raw/events/event_date=D/` | `generate` | Raw JSON events, including duplicates and bad rows |
| `curated/silver/events/run_date=D/` | `transform` | One row per `event_id` after validation; no operator identifier |
| `curated/ops/quarantine/run_date=D/` | `transform` | Rejected rows with `quarantine_reason` |
| `staging/marts/<table>/run_date=D/` | `transform` | Candidate marts awaiting the quality gate |
| `curated/marts/<table>/run_date=D/` | `publish` | Published marts; source for Redshift COPY and Athena |
| `stream/machine_minute/run_date=D/` | `stream` | Streamed per-minute counts |
| `metrics/<step>/run_date=D/` | each step | JSON evidence: transform stats, gate result, reconciliation |

## `mart.fact_machine_hour`

Grain: one row per facility, line, machine, and hour. Natural key: `(facility_id, line_id, machine_id, hour_ts)`.
Redshift: `DISTKEY (machine_id)`, `SORTKEY (hour_ts, facility_id)`.

| Column | Type | Meaning |
| --- | --- | --- |
| `facility_id` | varchar | Facility code |
| `line_id` | varchar | Packaging line within the facility |
| `machine_id` | varchar | Machine; joins to `mart.dim_machine` |
| `hour_ts` | timestamp (UTC) | Start of the hour |
| `total_units` | bigint | Units from `throughput_tick` events |
| `defect_units` | bigint | Units from `defect_event` events |
| `defect_events` | bigint | Count of defect events |
| `downtime_sec` | double | Seconds between paired `downtime_start` and `downtime_end` events |
| `planned_sec` | double | Planned production time; 3600 for every hour |
| `run_sec` | double | `planned_sec - downtime_sec`, floored at 0 |
| `availability` | double | `run_sec / planned_sec` |
| `performance` | double | `min(ideal_cycle_sec * total_units / run_sec, 1)`; null when nothing ran |
| `quality` | double | `(total_units - defect_units) / total_units`; null when no units |
| `oee` | double | `availability * performance * quality` |

## `mart.fact_line_day`

Grain: one row per date, facility, and line. Natural key: `(event_date, facility_id, line_id)`.
Redshift: `DISTKEY (facility_id)`, `SORTKEY (event_date, line_id)`.

| Column | Type | Meaning |
| --- | --- | --- |
| `event_date` | date (UTC) | Calendar day |
| `facility_id` | varchar | Facility code |
| `line_id` | varchar | Packaging line |
| `throughput_units` | bigint | Units from `throughput_tick` events |
| `defect_units` | bigint | Units from `defect_event` events |
| `defect_events` | bigint | Count of defect events |
| `total_events` | bigint | All valid events for the line that day |

## `mart.dim_machine`

| Column | Type | Meaning |
| --- | --- | --- |
| `machine_id` | varchar | Machine |
| `ideal_cycle_sec` | double | Seconds per unit at rated speed (1.5 for `M-01`, 2.0 for `M-02`) |

## `ds.feature_machine_hour`

A view over `fact_machine_hour` with the OEE components, downtime, and unit counts, as
the feature contract for a future downtime model. Analysts are not granted this schema.

## `ops.quarantine_event`

| Column | Type | Meaning |
| --- | --- | --- |
| `event_id` | varchar | Rejected event |
| `quarantine_reason` | varchar | `bad_timestamp`, `bad_units`, `bad_event_type`, or `missing_key` |

## Freshness and quality

- The DAG runs daily at 06:00 UTC for the previous day's partition.
- A run publishes only when the gate passes: quarantine rate at most 5%, zero duplicate
  keys in silver, non-empty marts, no operator identifier in any mart column, and every
  labeled bad row quarantined.
- `reconcile` compares streamed per-machine counts with silver and fails on any difference.
