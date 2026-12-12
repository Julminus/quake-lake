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
            "updated_utc": pd.to_datetime(["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-01"]),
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
    assert r["gold_max_updated_utc"] == "2026-12-03 00:00:00"


def test_kappa_not_raw_agreement_picks_the_best_match() -> None:
    # 9 of 10 Indonesian today. Within 200 nmi calls all 10 Indonesian: 9 of 10 agree, kappa 0.
    # The other rules (tied) miss two Indonesian ones but get the foreign one: 8 of 10, kappa 0.41.
    df = pd.DataFrame(
        {
            "event_id": list("abcdefghij"),
            "place": ["p"] * 10,
            "place_country_code": ["ID"] * 9 + ["PH"],
            "in_indonesia": [True] * 9 + [False],
            "province_code": ["ID-SA"] * 10,
            "province_km": [0.0] * 7 + [150.0, 150.0, 300.0],
            "offshore": [False] * 7 + [True] * 3,
            "magnitude": [None] + [4.0] * 9,
            "updated_utc": pd.to_datetime(["2026-12-01"] * 10),
        }
    )
    r = m.measure(df)
    rules = r["rules"]
    assert rules["within_200nmi_370.4km"]["agree"] > rules["inside_polygon"]["agree"]
    assert r["best_match"] == "inside_polygon"  # the first of the tied rules
    assert (rules["within_200nmi_370.4km"]["kappa"], rules["inside_polygon"]["kappa"]) == (
        0.0,
        0.412,
    )
    # A null magnitude stays null, so the report is valid JSON.
    assert {e["magnitude"] for e in rules["inside_polygon"]["examples_current_only"]} == {4.0}
    ones = np.ones(3, dtype=bool)
    assert m.crosstab(ones, ones)["kappa"] == 0.0  # chance is 1: kappa is undefined, reported 0


def test_measure_refuses_a_null_offshore() -> None:
    df = pd.DataFrame({"in_indonesia": [True], "offshore": [None], "province_km": [0.0]})
    with pytest.raises(AssertionError):
        m.measure(df)
