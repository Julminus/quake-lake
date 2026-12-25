# Gold

[Back to the README](../README.md).

Measured on one PC (Windows 11, Docker Desktop, a home connection in Indonesia) on 2026-11-22
(UTC) unless a bullet gives another date. The raw files, and how to re-run each measurement, are in
[`docs/results/`](results/README.md).

Built with dbt from the [silver](silver.md) of the day before (26,782 events).

- **A full `dbt build` runs 8 models, 2 seeds, 51 data tests and 2 unit tests in about
  1.1 s** (1.11 to 1.23 s on 2026-12-11, after the local-day mart was added; before it, 7
  models and 41 tests took 0.92 to 0.98 s, 2.6 s when dbt had to parse the project from
  scratch, and `make gold`, with dbt's start-up, 2.7 s on a repeat run and about 5 s on the
  first). All 63 pass. Since 2026-12-13 there are 52 data tests (`offshore` is not null), and
  all 64 pass on the local lake.
- **20,638 of the 26,781 earthquakes count as Indonesian (77%).** USGS places the other
  6,143 in another country: 3,722 in the Philippines, 2,167 in Timor-Leste, 180 in Papua New
  Guinea, 48 in Palau, 23 in Malaysia, 2 near India's Nicobar Islands and 1 in Australia. The
  1,193 that USGS names only by a sea or region (1,017 "Banda Sea", 114 "Molucca Sea") and
  the 13 that only BMKG lists count as Indonesian. Sulawesi Utara keeps 2,056 of the 5,734
  events silver gave it (1,533 of 5,229 with polygons, 2026-12-13).
- **The rule's limit, measured:** USGS names the nearest town on its own list, which can be
  far away. 287 events it places in the Philippines, 134 in Timor-Leste and 28 in Papua New
  Guinea are within 50 km of an Indonesian regency reference point (S9), such as one "214 km S of
  Sarangani, Philippines" that is 10 km from a Sulawesi Utara point. Some of those are
  Indonesian; the ones near the Timor-Leste border may not be. Polygons of territory would
  settle it (see the [design decisions](design-decisions.md)).
- **`in_indonesia` against the province polygons, measured, rule unchanged (2026-12-13).**
  `scripts/measure_in_indonesia.py` reads gold read-only and scores today's rule (20,740 of
  26,919) against polygon rules
  ([`in-indonesia-s12j.json`](results/in-indonesia-s12j.json)): inside a province
  4,118 (agree 37.2%, Cohen's kappa 0.09); inside or offshore within 12 nmi (22.2 km, the
  territorial sea's width, measured to a boundary vertex of the simplified polygons, so up
  to about 2.8 km short of 12 nmi from the coast) 10,405 (51.7%, 0.14); within 50 km 17,055 (65.9%, 0.20);
  within 100 km 22,627 (76.2%, **0.25, the closest match**); within 200 nmi (370.4 km)
  26,857 (77.0%, 0.005: it calls almost everything Indonesian, and calling everything
  Indonesian agrees 77.05% for free). No polygon rule reproduces the place-text rule; they
  answer different questions. Today's rule counts the open Indian Ocean ("southwest of
  Sumatra, Indonesia", 622 km from Sumatera Barat, M7.8) and leaves out 147 events inside
  Indonesian provinces whose USGS place is in another country, such as "47 km NW of Maubara,
  Timor Leste" (inside Nusa Tenggara Timur's polygon, by its coordinates on Alor) and
  "207 km SE of Sarangani, Philippines" (inside Sulawesi Utara's, the Talaud Islands), and
  water 1.3 km from Maluku's islands ("125 km NNE of Lospalos, Timor Leste", M7.3).
  Distance rules err the other way: within 200 nmi takes in 3,727 Philippine-placed events,
  such as an M7.8 "25 km SW of Kablalan, Philippines" 169 km from Indonesia. What the
  polygons can't tell: they cover Indonesia only, so an event outside them is at sea or on
  another country's land (Timor-Leste, Sabah, Papua New Guinea, Mindanao) and the data
  can't say which; 720 offshore events within 22.2 km have a Timor-Leste place and 27 a
  Papua New Guinea one, while Malaysia hardly matters (23 events in all). Nor can a distance
  from the coast see Indonesia's archipelagic baselines (the Banda Sea is Indonesian water
  however far from land) or the median lines with its neighbours; that needs maritime
  boundaries. **The rule is left as it was until the owner chooses one.**
- **Where they are:** Maluku 3,943, Maluku Utara 3,616, Sulawesi Utara 2,056, Nusa Tenggara
  Timur 1,596 and Papua 1,100 lead the 36 provinces with any; by region, Maluku has 7,559 and
  Kalimantan 42. With polygons (2026-12-13, 20,740 Indonesian earthquakes): Maluku Utara
  4,230, Maluku 3,948, Nusa Tenggara Timur 1,610, Sulawesi Utara 1,533 and Papua 1,160 lead
  37 provinces (Kepulauan Riau gets its first). 68% are shallow (under 70 km) and 708 are deep (300 km or more).
- **A median of 4 Indonesian earthquakes a day** (UTC) over the 4,343 days since 2015, and 87
  days with none. The busiest, 2 April 2026 (UTC), had 135: 132 of them in the northern
  Molucca Sea, which USGS places near Bitung or Ternate, in the hours after an M7.4 there
  at 22:48 UTC on 1 April (07:48 on the 2nd in Maluku Utara's time, WIT). UTC days put the
  M7.4 on the day before. The nearest reference points split the 132 between Sulawesi
  Utara (69) and Maluku Utara (63). Of the day's 135 Indonesian earthquakes in the gold of
  2026-12-13, they put 70 in Sulawesi Utara and 63 in Maluku Utara; the polygons put 130 in
  Maluku Utara and 3 in Sulawesi Utara.
- **The incremental fact table, on a real next fetch.** After a BMKG snapshot and a 7-day
  USGS look-back on 2026-11-22, `fct_earthquakes` rewrote **6 of its 26,786 rows** (5 new
  events, 1 that USGS had revised) and the result was **identical to a full refresh** (no
  event left silver in that fetch; the tests cover that case). At this size it saves
  nothing: both take about 0.1 s, because both read and hash all of silver.
- **Source freshness:** silver's newest event was 33.3 hours old (pass). dbt warns after 4
  days and errors after 7: the longest gap between two events since 2015 was 49.7 hours,
  and a daily fetch can add a day to that.
