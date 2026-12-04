"""OEE scoring shared by tests and warehouse documentation.

Availability, performance, and quality follow the standard manufacturing
definition. Performance is capped at 1.0 so a fast interval cannot inflate OEE.
"""

from typing import Dict, Optional


def score_oee(
    total_units: float,
    defect_units: float,
    downtime_sec: float,
    ideal_cycle_sec: float,
    planned_sec: float = 3600.0,
) -> Dict[str, Optional[float]]:
    bounded_downtime = min(max(float(downtime_sec), 0.0), float(planned_sec))
    run_sec = float(planned_sec) - bounded_downtime
    availability = round(run_sec / float(planned_sec), 4)
    if run_sec == 0 or total_units == 0:
        performance = None
    else:
        performance = round(min((float(ideal_cycle_sec) * float(total_units)) / run_sec, 1.0), 4)
    if total_units == 0:
        quality = None
    else:
        quality = round(max(float(total_units) - float(defect_units), 0.0) / float(total_units), 4)
    if performance is None or quality is None:
        oee = None
    else:
        oee = round(availability * performance * quality, 4)
    return {
        "availability": availability,
        "performance": performance,
        "quality": quality,
        "oee": oee,
        "run_sec": run_sec,
        "downtime_sec": bounded_downtime,
    }
