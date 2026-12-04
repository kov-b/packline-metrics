from src.packline.oee import score_oee


def test_score_oee_standard_hour():
    scored = score_oee(total_units=1000, defect_units=50, downtime_sec=600, ideal_cycle_sec=1.5)
    assert scored["availability"] == 0.8333
    assert scored["performance"] == 0.5
    assert scored["quality"] == 0.95
    assert scored["oee"] == 0.3958
    assert scored["run_sec"] == 3000


def test_score_oee_caps_performance_and_downtime():
    scored = score_oee(total_units=5000, defect_units=0, downtime_sec=9000, ideal_cycle_sec=2.0)
    assert scored["run_sec"] == 0
    assert scored["availability"] == 0.0
    assert scored["performance"] is None
    assert scored["oee"] is None
