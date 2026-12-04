import json

import pytest

from src.packline.oee import score_oee
from src.packline.spark_streaming import run_machine_counts
from src.packline.spark_warehouse import generate_raw_events, run_warehouse


def test_machine_hour_oee_matches_formula(spark, tmp_path):
    raw = tmp_path / "fixture.jsonl"
    rows = [
        _row("evt-units", "2026-12-01T00:01:00Z", "throughput_tick", 1000),
        _row("evt-defect", "2026-12-01T00:02:00Z", "defect_event", 50),
        _row("evt-down-start", "2026-12-01T00:10:00Z", "downtime_start", 0),
        _row("evt-down-end", "2026-12-01T00:20:00Z", "downtime_end", 0),
        _row("evt-units", "2026-12-01T00:01:00Z", "throughput_tick", 1000),
        _row("bad-00000001", "2026-12-01T00:03:00Z", "not_real", 1),
    ]
    raw.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    first = run_warehouse(spark, raw, tmp_path / "out-1", optimized=True, quarantine_ids=["bad-00000001"])
    second = run_warehouse(spark, raw, tmp_path / "out-2", optimized=True, quarantine_ids=["bad-00000001"])

    fact = spark.table("fact_machine_hour").collect()
    assert len(fact) == 1
    expected = score_oee(1000, 50, 600, 1.5)
    assert fact[0]["downtime_sec"] == pytest.approx(600.0)
    assert fact[0]["oee"] == pytest.approx(expected["oee"], abs=1e-4)
    assert fact[0]["availability"] == pytest.approx(expected["availability"], abs=1e-4)
    assert first["duplicate_keys_remaining_in_silver"] == 0
    assert first["quarantine_recall"] == 1.0
    assert first["analyst_mart_contains_operator_id"] is False
    assert first["units_checksum"] == second["units_checksum"]
    assert "operator_id_hashed" not in spark.table("silver_events").columns


def test_generated_feed_keeps_no_duplicate_keys(spark, tmp_path):
    raw = tmp_path / "raw.jsonl"
    meta = generate_raw_events(raw, rows=2000, seed=11)
    result = run_warehouse(
        spark,
        raw,
        tmp_path / "out",
        optimized=False,
        quarantine_ids=meta["quarantine_ids"],
    )
    assert meta["duplicate_extra_rows"] > 0
    assert result["duplicate_keys_remaining_in_silver"] == 0
    assert result["quarantine_recall"] == 1.0
    assert result["units_checksum"] > 0
    assert result["fact_machine_hour_rows"] > 0


def test_stream_counts_match_input_rows(spark, tmp_path):
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    payload = "".join(
        json.dumps({"event_id": f"e-{i}", "machine_id": "M-01" if i % 2 == 0 else "M-02"}) + "\n"
        for i in range(20)
    )
    (incoming / "events.jsonl").write_text(payload, encoding="utf-8")
    total = run_machine_counts(spark, incoming, tmp_path / "stream-out")
    assert total == 20


def _row(event_id: str, event_ts: str, event_type: str, units: int) -> dict:
    return {
        "event_id": event_id,
        "event_ts": event_ts,
        "facility_id": "FC-AB12",
        "line_id": "L1",
        "machine_id": "M-01",
        "event_type": event_type,
        "sku_id": "SKU-100",
        "units": units,
        "status": "ok",
        "error_code": None,
        "operator_id_hashed": "h_secret",
    }
