# ADR 001: Machine-hour fact grain

## Status

Accepted

## Context

Operations asks for OEE, defect rate, and throughput by facility, line, and machine.
Raw events arrive as throughput ticks, defect events, and downtime start/end pairs.
Reporting queries that scan the raw feed repeat the same window logic and get slower
as history grows.

## Decision

- Silver keeps one row per `event_id` after validation and deduplication.
- Downtime duration is the gap from `downtime_start` to the following `downtime_end`
  on the same machine. The whole interval is attributed to the hour of the start.
  Intervals are not split across hour boundaries in this version.
- The source-of-truth serving table is `fact_machine_hour` at facility, line, machine, hour.
- `fact_line_day` is the consumer rollup for daily throughput and defects.
- `dim_machine` is small and distributed `DISTSTYLE ALL`. The fact is `DISTKEY (machine_id)`
  and `SORTKEY (hour_ts, facility_id)` so recent-hour dashboards prune on the sort key.
- Operator identifiers stay in the raw contract and are not projected into silver or marts.
- A structured stream can publish machine counts for freshness. The batch mart is the
  source of truth and is what consumers query.

## Consequences

- Dashboard queries read thousands of fact rows instead of replaying every event.
- A downtime interval that crosses an hour is reported in the starting hour until a
  later change splits it.
- Data science reads `ds.feature_machine_hour`, which uses the same OEE definition as the mart.
