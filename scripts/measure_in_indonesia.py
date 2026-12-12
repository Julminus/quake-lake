"""Cross-tabulate gold's in_indonesia against rules built from silver's province polygons.

    uv run python scripts/measure_in_indonesia.py --gold lake/gold.duckdb

Measurement only: gold is opened read-only and nothing changes how in_indonesia is
computed. Today's rule (``int_earthquakes.sql``) reads the country from USGS's place text:
Indonesian unless the nearest town on USGS's list is in another country. The alternatives
use the columns silver's polygons give every event: ``offshore`` (outside every Indonesian
province polygon) and ``province_km`` (then the distance to the nearest province's boundary
vertex, up to about 2.8 km more than to the coast). "Inside" is ``not offshore``; "within
N km" is inside, or offshore at most N km from a boundary. The polygons cover Indonesia
only, so an event outside them is at sea or on another country's land and they can't say
which: a short distance can be Timor-Leste or Sabah, not Indonesian water.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

NMI_KM = 1.852
RULES_KM = {  # rule -> km offshore that still counts (None: inside a polygon only)
    "inside_polygon": None,
    "within_12nmi_22.2km": 12 * NMI_KM,
    "within_50km": 50.0,
    "within_100km": 100.0,
    "within_200nmi_370.4km": 200 * NMI_KM,
}
COLUMNS = (
    "event_id, row_source, place, place_country_code, in_indonesia,"
    " province_code, province_km, offshore, magnitude, updated_utc"
)


def rule(offshore: np.ndarray, km: np.ndarray, limit: float | None) -> np.ndarray:
    """Indonesian under a polygon rule: inside a province, or offshore within ``limit`` km."""
    inside = ~offshore
    return inside if limit is None else inside | (km <= limit)


def crosstab(current: np.ndarray, alt: np.ndarray) -> dict[str, int | float]:
    """The 2x2 table of today's rule against an alternative, their agreement and Cohen's kappa.

    Raw agreement rewards calling everything Indonesian (77% of events are, today), so kappa,
    agreement beyond what the two rules' shares alone would give, ranks the alternatives.
    """
    n = len(current)
    agree = int((current == alt).sum())
    p_cur, p_alt = current.mean(), alt.mean()
    chance = p_cur * p_alt + (1 - p_cur) * (1 - p_alt)
    kappa = 0.0 if chance == 1 else (agree / n - chance) / (1 - chance)
    return {
        "both": int((current & alt).sum()),
        "current_only": int((current & ~alt).sum()),
        "alternative_only": int((~current & alt).sum()),
        "neither": int((~current & ~alt).sum()),
        "alternative_count": int(alt.sum()),
        "agree": agree,
        "agree_share": round(agree / n, 4),
        "kappa": round(float(kappa), 3),
    }


def examples(df: pd.DataFrame, mask: np.ndarray, n: int = 3) -> list[dict[str, object]]:
    """The n largest-magnitude events in ``mask`` (ties by id), for a reader to check on a map."""
    rows = df[mask].sort_values(["magnitude", "event_id"], ascending=[False, True]).head(n)
    return [
        {
            "event_id": r.event_id,
            "place": r.place,
            "province": r.province_code,
            "province_km": r.province_km,
            "offshore": bool(r.offshore),
            "magnitude": None if pd.isna(r.magnitude) else r.magnitude,
        }
        for r in rows.itertuples()
    ]


def by_country(df: pd.DataFrame, mask: np.ndarray) -> dict[str, int]:
    """Events in ``mask`` by the country USGS's place names (``none``: a sea, or BMKG only)."""
    counts = df.loc[mask, "place_country_code"].fillna("none").value_counts()
    return {str(k): int(v) for k, v in counts.sort_index().items()}


def measure(df: pd.DataFrame) -> dict[str, object]:
    # to_numpy(dtype=bool) would read a null offshore as False, i.e. "inside".
    assert not df[["in_indonesia", "offshore", "province_km"]].isna().any().any()
    current = df["in_indonesia"].to_numpy(dtype=bool)
    offshore = df["offshore"].to_numpy(dtype=bool)
    km = df["province_km"].to_numpy(dtype=float)
    rules: dict[str, object] = {}
    for name, limit in RULES_KM.items():
        alt = rule(offshore, km, limit)
        rules[name] = {
            "km": None if limit is None else round(limit, 1),
            **crosstab(current, alt),
            "alternative_by_usgs_country": by_country(df, alt),
            "examples_current_only": examples(df, current & ~alt),
            "examples_alternative_only": examples(df, ~current & alt),
        }
    best = max(rules, key=lambda r: rules[r]["kappa"])  # type: ignore[index]
    return {
        "earthquakes": len(df),
        # Which gold this is: a daily refresh changes the counts.
        "gold_max_updated_utc": str(df["updated_utc"].max()),
        "current_in_indonesia": int(current.sum()),
        "inside_polygon": int((~offshore).sum()),
        "offshore": int(offshore.sum()),
        "best_match": best,
        # Calling every event Indonesian: the agreement a rule gets for free.
        "agree_share_if_all_indonesian": round(float(current.mean()), 4),
        "rules": rules,
        # The polygons can't tell another country's land from the sea; per rule,
        # alternative_by_usgs_country shows what each takes in from USGS's foreign places.
        "all_by_usgs_country": by_country(df, np.ones(len(df), dtype=bool)),
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--gold", default="lake/gold.duckdb")
    p.add_argument("--out", default="docs/results/in-indonesia-s12j.json")
    args = p.parse_args()
    with duckdb.connect(args.gold, read_only=True) as con:
        df = con.sql(f"select {COLUMNS} from fct_earthquakes order by event_id").df()
    report = measure(df)
    text = json.dumps(report, indent=2, default=str, allow_nan=False) + "\n"
    Path(args.out).write_text(text, newline="\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
