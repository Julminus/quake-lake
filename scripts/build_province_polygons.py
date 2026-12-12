"""Build src/quake_lake/provinces.json: the 38 provinces as simplified polygons.

Source: OCHA's Indonesia administrative boundaries (COD-AB, from BPS and BIG), level 2:
522 regencies, cities and large lakes, as geoBoundaries redistributes them (gbHumanitarian,
pinned to a commit and checked by SHA-256). License CC BY 3.0 IGO, credited in the README.
Changes made to it: each regency is given the province ``provinces.csv`` gives it (so the
2022 split of Papua and Papua Barat into six provinces is applied, regency by regency),
the regencies are merged into their province, the 38 provinces are simplified together
(GEOS coverage simplification, so neighbours keep one shared border) with a tolerance of
0.01 degrees (about 1.1 km), islands left under 1 km² are dropped, edges are cut into
pieces of at most 0.05 degrees (about 5.5 km, so the nearest vertex is a fair stand-in for
the nearest point of the coast), and coordinates are rounded to 0.001 degrees (about 110 m).

Run it only to refresh the file (needs network the first time, and shapely 2.1+):

    uv run --with shapely python scripts/build_province_polygons.py [adm2.geojson]
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
import urllib.request
from pathlib import Path

import numpy as np
import shapely

URL = (
    "https://github.com/wmgeolab/geoBoundaries/raw/9469f09/releaseData/gbHumanitarian/IDN/"
    "ADM2/geoBoundaries-IDN-ADM2_simplified.geojson"
)
SHA256 = "d5242d59f3805558bf50964ae14361e3470cefc5a82e4162b33b933dff9fe9e3"
TOLERANCE = 0.01  # degrees
MIN_KM2 = 1.0
MAX_EDGE = 0.05  # degrees
ROOT = Path(__file__).resolve().parents[1] / "src" / "quake_lake"


def main(argv: list[str]) -> int:
    src = Path(argv[0]) if argv else Path("geoBoundaries-IDN-ADM2_simplified.geojson")
    if not src.exists():
        print(f"downloading {URL} -> {src}")
        urllib.request.urlretrieve(URL, src)
    body = src.read_bytes()
    if hashlib.sha256(body).hexdigest() != SHA256:
        raise SystemExit(f"{src} is not the pinned file (SHA-256 {SHA256})")
    features = json.loads(body)["features"]

    with (ROOT / "provinces.csv").open(encoding="utf-8") as f:
        points = list(csv.DictReader(f))
    codes = sorted({p["province_code"] for p in points})
    geoms = np.array([shapely.geometry.shape(f["geometry"]) for f in features], dtype=object)
    province, used = [], set()
    for f, g in zip(features, geoms, strict=True):
        # Names repeat ("Danau", four lakes): the reference point inside or nearest decides.
        same = [p for p in points if p["regency"] == f["properties"]["shapeName"]]
        if not same:
            raise SystemExit(f"regency {f['properties']['shapeName']!r} not in provinces.csv")
        near = min(
            same,
            key=lambda p: g.distance(shapely.Point(float(p["longitude"]), float(p["latitude"]))),
        )
        province.append(near["province_code"])
        used.add(id(near))
    if sorted(set(province)) != codes or not len(used) == len(features) == len(points):
        raise SystemExit("the regencies don't cover provinces.csv one to one")

    # Both coverage functions assume edge-matched, non-overlapping polygons and don't check.
    if not shapely.coverage_is_valid(geoms):
        raise SystemExit("the regencies overlap or their shared edges don't match")
    merged = np.array(
        [shapely.coverage_union_all(geoms[np.array(province) == c]) for c in codes], dtype=object
    )
    simple = shapely.coverage_simplify(merged, TOLERANCE)
    if not shapely.coverage_is_valid(simple):
        raise SystemExit("the simplified provinces overlap or their shared edges don't match")
    out, vertices, dropped, dropped_km2, land_km2 = {}, 0, 0, 0.0, 0.0
    for code, geom in zip(codes, simple, strict=True):
        rings = []
        for part in shapely.get_parts(geom):
            # deg² to km²: a degree of longitude is cos(latitude) of a degree of latitude.
            km2 = shapely.area(part) * 111.32**2 * np.cos(np.radians(part.centroid.y))
            land_km2 += km2
            if km2 < MIN_KM2:
                dropped, dropped_km2 = dropped + 1, dropped_km2 + km2
                continue
            for ring in [part.exterior, *part.interiors]:
                xy = shapely.get_coordinates(shapely.segmentize(ring, MAX_EDGE)).round(3)
                rings.append([float(v) for v in xy.ravel()])
                vertices += len(xy)
        out[code] = rings
    doc = {
        "about": (
            "The 38 provinces of Indonesia, simplified (tolerance 0.01 degrees, islands under"
            " 1 km2 dropped) from OCHA's Indonesia administrative boundaries, level 2"
            " (COD-AB, BPS and BIG; https://data.humdata.org/dataset/cod-ab-idn), via"
            f" geoBoundaries ({URL}), merged into provinces with the 2022 split of Papua"
            " applied. Each province is a list of rings, each ring a flat list of"
            " longitude, latitude pairs; a point is inside when it is inside an odd number"
            " of its rings. Built by scripts/build_province_polygons.py."
        ),
        "license": "CC BY 3.0 IGO, https://creativecommons.org/licenses/by/3.0/igo/legalcode",
        "provinces": out,
    }
    path = ROOT / "provinces.json"
    path.write_text(json.dumps(doc, separators=(",", ":")) + "\n", newline="\n", encoding="utf-8")
    rings = sum(len(r) for r in out.values())
    print(
        f"{len(out)} provinces, {rings} rings, {vertices} vertices,"
        f" {path.stat().st_size:,} bytes; dropped {dropped} islands under {MIN_KM2} km²"
        f" ({dropped_km2 / land_km2:.2%} of the land)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
