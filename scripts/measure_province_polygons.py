"""Score silver's province step before (nearest reference point) and after (polygons).

    uv run --with shapely python scripts/measure_province_polygons.py --silver lake/silver \\
        --ocha geoBoundaries-IDN-ADM1_simplified.geojson --osm gbOpen-IDN-ADM1_simplified.geojson \\
        --gold-before old-gold.duckdb --gold-after lake/gold.duckdb

Both rules run on the same silver events. Each is scored against two sets of 34-province
polygons, as ``measure_silver.py`` scored the old rule (93.5% in S8): the province that
contains the epicentre, or for an event outside all of them the nearest one in degrees.
``--ocha`` is the reference S8 used (OCHA's ADM1); the new polygons are built from OCHA's
ADM2, so agreeing with it measures the simplification and the offshore rule, not truth.
``--osm`` (OpenStreetMap, 2017, geoBoundaries gbOpen) was drawn independently. Both
predate the 2022 split of Papua, so the comparison is at the 34-province level. The two
golds give each province's Indonesian earthquakes under each rule.
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from importlib.resources import files
from pathlib import Path

import duckdb
import numpy as np
import pyarrow.dataset as ds
import shapely

from quake_lake import silver

# 2022 provinces -> the 2020 province they were cut from.
SPLIT = {"ID-PS": "ID-PA", "ID-PT": "ID-PA", "ID-PE": "ID-PA", "ID-PD": "ID-PB"}
OCHA_ISO = {"Daerah Istimewa Yogyakarta": "ID-YO", "Dki Jakarta": "ID-JK"}  # the rest by name


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--silver", default="lake/silver")
    p.add_argument("--ocha", required=True, help="OCHA's ADM1 (geoBoundaries gbHumanitarian)")
    p.add_argument("--osm", required=True, help="OpenStreetMap's ADM1 (geoBoundaries gbOpen)")
    p.add_argument("--gold-before")
    p.add_argument("--gold-after")
    p.add_argument("--out", default="docs/results/province-polygons-s12i.json")
    args = p.parse_args()

    df = ds.dataset(Path(args.silver) / "events", format="parquet", partitioning="hive")
    df = df.to_table(columns=["event_id", "latitude", "longitude"]).to_pandas()
    lat, lon = df["latitude"].to_numpy(), df["longitude"].to_numpy()
    started = time.perf_counter()
    old_code, old_km = _nearest_point(lat, lon)
    old_s = time.perf_counter() - started
    started = time.perf_counter()
    new_code, _, new_km, offshore = silver._province(lat, lon)
    new_s = time.perf_counter() - started
    changed = old_code != new_code

    names = dict(_table())
    ocha = _truth(Path(args.ocha), lambda f: OCHA_ISO.get(f["shapeName"]) or _iso(names, f))
    osm = _truth(Path(args.osm), lambda f: f["shapeISO"])
    report = {
        "events": len(df),
        "seconds": {"nearest_point": round(old_s, 3), "polygons": round(new_s, 3)},
        "polygons": {
            "inside_a_province": int((~offshore).sum()),
            "offshore": int(offshore.sum()),
            "offshore_km_quantiles": {
                q: round(float(np.quantile(new_km[offshore], q)), 1)
                for q in (0.25, 0.5, 0.75, 0.95)
            },
        },
        "changed_province": {
            "events": int(changed.sum()),
            "share": round(float(changed.mean()), 3),
            "inside_a_province": int((changed & ~offshore).sum()),
            "offshore": int((changed & offshore).sum()),
            "top_moves": _moves(old_code[changed], new_code[changed]),
        },
        "events_by_province": {
            "nearest_point": _counts(old_code),
            "polygons": _counts(new_code),
        },
        "vs_ocha_adm1": _score(lat, lon, ocha, old_code, new_code, old_km, offshore),
        "vs_osm_adm1": _score(lat, lon, osm, old_code, new_code, old_km, offshore),
    }
    if args.gold_after:
        gold = dict(_query(args.gold_after, "select event_id, in_indonesia from fct_earthquakes"))
        indonesian = df["event_id"].map(gold).fillna(False).to_numpy(dtype=bool)
        report["changed_province"]["indonesian_earthquakes"] = int((changed & indonesian).sum())
        report["indonesian_earthquakes"] = int(indonesian.sum())
    for key, path in (("gold_before", args.gold_before), ("gold_after", args.gold_after)):
        if path:
            report[key] = _gold(path)
    Path(args.out).write_text(json.dumps(report, indent=2) + "\n", newline="\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


def _nearest_point(lats: np.ndarray, lons: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Silver's province step until 2026-12-13: the nearest of 522 regency reference points."""
    with (files("quake_lake") / "provinces.csv").open(encoding="utf-8") as f:
        table = list(csv.DictReader(f))
    codes = np.array([r["province_code"] for r in table])
    points = silver._unit(
        np.array([float(r["latitude"]) for r in table]),
        np.array([float(r["longitude"]) for r in table]),
    )
    dots = silver._unit(lats, lons) @ points.T
    km = silver.EARTH_KM * np.arccos(np.clip(dots.max(axis=1), -1.0, 1.0))
    return codes[dots.argmax(axis=1)], km


def _truth(path: Path, iso) -> tuple[np.ndarray, np.ndarray]:
    """Each event's province in these polygons (nearest in degrees outside them), and on land."""
    features = json.loads(path.read_text(encoding="utf-8"))["features"]
    codes = np.array([iso(f["properties"]) for f in features])
    assert len(set(codes)) == 34, sorted(codes)
    tree = shapely.STRtree([shapely.geometry.shape(f["geometry"]) for f in features])
    return codes, tree


def _score(lat, lon, ref, old_code, new_code, old_km, offshore) -> dict:
    codes, tree = ref
    points = shapely.points(lon, lat)
    inside_pt, inside_poly = tree.query(points, predicate="within")
    truth = np.full(len(lat), "", dtype=object)
    truth[inside_pt] = codes[inside_poly]
    on_land = truth != ""
    near_pt, near_poly = tree.query_nearest(points[~on_land], all_matches=False)
    truth[np.flatnonzero(~on_land)[near_pt]] = codes[near_poly]
    out = {"on_land": int(on_land.sum()), "at_sea": int((~on_land).sum())}
    for rule, code in (("nearest_point", old_code), ("polygons", new_code)):
        ok = np.array([SPLIT.get(c, c) for c in code]) == truth
        out[rule] = {
            "agree": round(float(ok.mean()), 4),
            "on_land": round(float(ok[on_land].mean()), 4),
            "at_sea": round(float(ok[~on_land].mean()), 4),
        }
    ok = np.array([SPLIT.get(c, c) for c in new_code]) == truth
    out["polygons"]["offshore_by_our_polygons"] = round(float(ok[offshore].mean()), 4)
    out["polygons"]["inside_our_polygons"] = round(float(ok[~offshore].mean()), 4)
    # Where the old rule was weakest (S8: at sea 100 to 200 km from a reference point).
    old_ok = np.array([SPLIT.get(c, c) for c in old_code]) == truth
    out["at_sea_by_km_from_a_reference_point"] = {
        f"{lo}_{hi}": {
            "events": int(m.sum()),
            "nearest_point": round(float(old_ok[m].mean()), 4),
            "polygons": round(float(ok[m].mean()), 4),
        }
        for lo, hi in ((0, 50), (50, 100), (100, 200), (200, 10_000))
        for m in [~on_land & (old_km >= lo) & (old_km < hi)]
    }
    return out


def _counts(codes: np.ndarray) -> dict[str, int]:
    values, counts = np.unique(codes, return_counts=True)
    return {
        str(v): int(n) for v, n in sorted(zip(values, counts, strict=True), key=lambda x: -x[1])
    }


def _moves(old: np.ndarray, new: np.ndarray) -> list[dict]:
    pairs, counts = np.unique(
        np.char.add(np.char.add(old.astype(str), " -> "), new), return_counts=True
    )
    order = np.argsort(-counts, kind="stable")[:15]
    return [{"move": str(pairs[i]), "events": int(counts[i])} for i in order]


def _gold(path: str) -> dict:
    return {
        "indonesian_earthquakes_by_province": dict(
            _query(
                path,
                "select province, sum(earthquakes)::int from agg_province_magnitude"
                " join dim_province using (province_code) group by 1 order by 2 desc, 1",
            )
        ),
        # The busiest UTC day (docs/gold.md: the M7.4 in the northern Molucca Sea).
        "indonesian_on_2026_04_02_by_province": dict(
            _query(
                path,
                "select province_code, count(*)::int from fct_earthquakes where in_indonesia"
                " and origin_date_utc = '2026-04-02' group by 1 order by 2 desc, 1",
            )
        ),
        "provinces_with_any": _query(
            path, "select count(distinct province_code) from agg_province_magnitude"
        )[0][0],
    }


def _query(path: str, sql: str) -> list:
    with duckdb.connect(path, read_only=True) as con:
        return con.execute(sql).fetchall()


def _iso(names: dict[str, str], f: dict) -> str:
    return {n: c for c, n in names.items()}[f["shapeName"]]


def _table() -> list[tuple[str, str]]:
    with (files("quake_lake") / "provinces.csv").open(encoding="utf-8") as f:
        return sorted({(r["province_code"], r["province"]) for r in csv.DictReader(f)})


if __name__ == "__main__":
    main()
