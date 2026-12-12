"""scripts/measure_in_indonesia.py: the polygon rules and the cross-tab they are scored by."""

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

_spec = importlib.util.spec_from_file_location(
    "measure_in_indonesia", Path(__file__).parents[1] / "scripts" / "measure_in_indonesia.py"
)
assert _spec
assert _spec.loader
m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m)

OFFSHORE = np.array([False, True, True, True])
KM = np.array([0.0, 10.0, 60.0, 400.0])


def test_rule_inside_only_and_within_a_distance() -> None:
    assert m.rule(OFFSHORE, KM, None).tolist() == [True, False, False, False]
    assert m.rule(OFFSHORE, KM, 10.0).tolist() == [True, True, False, False]  # the limit counts
    assert m.rule(OFFSHORE, KM, 200 * m.NMI_KM).tolist() == [True, True, True, False]


def test_crosstab_counts_each_direction_and_kappa() -> None:
    current = np.array([True, True, False, False])
    t = m.crosstab(current, np.array([True, False, True, False]))
    assert (t["both"], t["current_only"], t["alternative_only"], t["neither"]) == (1, 1, 1, 1)
    assert (t["agree"], t["agree_share"], t["kappa"]) == (2, 0.5, 0.0)  # no better than chance
    assert m.crosstab(current, current)["kappa"] == 1.0
    # Calling everything Indonesian agrees on half the events and adds nothing over chance.
    assert m.crosstab(current, np.ones(4, dtype=bool))["kappa"] == 0.0


def test_measure_picks_the_rule_by_kappa_and_counts_usgs_countries() -> None:
    df = pd.DataFrame(
        {
            "event_id": ["a", "b", "c", "d"],
            "place": ["x, Indonesia", "Banda Sea", "y, Timor Leste", "z, Philippines"],
            "place_country_code": ["ID", None, "TL", "PH"],
            "in_indonesia": [True, True, False, False],
            "province_code": ["ID-MA"] * 4,
            "province_km": [0.0, 30.0, 60.0, 300.0],
            "offshore": [False, True, True, True],
            "magnitude": [5.0, 6.0, 4.0, 4.5],
        }
    )
    r = m.measure(df)
    assert r["best_match"] == "within_50km"  # matches all 4; within 100 km takes in Timor Leste
    assert r["rules"]["within_100km"]["examples_alternative_only"][0]["event_id"] == "c"
    assert r["rules"]["inside_polygon"]["examples_current_only"][0]["event_id"] == "b"
    assert r["all_by_usgs_country"] == {"ID": 1, "PH": 1, "TL": 1, "none": 1}
    assert r["rules"]["within_200nmi_370.4km"]["alternative_by_usgs_country"] == {
        "ID": 1,
        "PH": 1,
        "TL": 1,
        "none": 1,
    }
    assert r["agree_share_if_all_indonesian"] == pytest.approx(0.5)
