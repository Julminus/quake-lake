# Silver

[Back to the README](../README.md).

Measured on one PC (Windows 11, Docker Desktop, a home connection in Indonesia) on 2026-11-21
(UTC) unless a bullet gives another date. The raw files, and how to re-run each measurement, are in
[`docs/results/`](results/README.md).

Built from the local bronze: the full USGS backfill (143 objects), a 30-day USGS look-back
fetched a day later, and one BMKG snapshot. 147 objects, 26,913 records.

- **26,782 events in 143 monthly Parquet files, 3.1 MB** (the 147 JSON objects are 19.1 MB),
  rebuilt in 0.5 to 0.7 s (three runs; 1.0 to 1.2 s from the CLI, with imports). Rebuilding over the previous output gives **byte-identical files** (with
  the same library versions: the Parquet files record pandas' and pyarrow's).
- **116 repeats of an event dropped.** 113 USGS ids were in both the backfill and the
  look-back, and USGS had revised 5 of them in between (the newer version is kept); none had
  been renamed. BMKG's 31 records hold 28 events: the latest was in all three feeds, another
  in two.
- **15 BMKG events folded into the USGS event they match.** BMKG's 28 events split cleanly:
  the 15 matched (BMKG M5.1 to 7.2) were 0 to 5.0 s and 8 to 36 km from their USGS match
  (median 17 km), and each had only one USGS event within 300 s at any distance. The 13
  unmatched (BMKG M2.0 to M4.6) have no USGS event within 413 s; they're below the size USGS
  lists consistently here. **BMKG's magnitude was the same or higher for all 15**, by up to
  0.5 (median +0.3), so silver keeps USGS's values and links BMKG's id rather than mixing
  the two.
- **The merge tolerance, 10 s and 100 km, rarely fits two distinct events:** in 12 years of
  USGS data, 6 pairs of different events were that close.
- **0 of 26,913 real records failed validation.** The tests cover 31 kinds of bad record and
  8 kinds of unreadable object; each lands in `quarantine/events.jsonl` with its raw record.
- **Provinces: polygons since 2026-12-13, measured before and after on the same 26,920
  events.** Until then, silver gave each event the province of the nearest of 522 regency
  reference points, which agreed with OCHA's 34-province boundaries for 93.5% of events
  (S8: 98.1% on land, 92.7% at sea, 87.5% at sea 100 to 200 km from a reference point).
  Now the province is the polygon that holds the epicentre, else the nearest one
  ([design decisions](design-decisions.md)). **1,863 events (6.9%) changed province, 1,710 of
  them Indonesian**; 1,696 of the 1,863 are outside every polygon. The commonest move is
  Sulawesi Utara to Maluku Utara (621 events, the northern Molucca Sea), then Bengkulu to
  Sumatera Barat (147, at sea south of the Mentawai Islands). Against OCHA's ADM1, the
  reference S8 used, agreement went from 93.5% to 99.8%, but that is close to circular: the
  new polygons are OCHA's own regencies, so it measures the simplification and the offshore
  rule. The independent check is OpenStreetMap's ADM1 (2017, drawn independently, also 34
  provinces) **on land: 98.0% to 99.6% of the 4,115 events inside an OSM province**. At sea
  it went from 93.5% to 98.9% (89.1% to 98.0% at sea 100 to 200 km from a reference point),
  but there the "truth" is the nearest OSM province and the new rule is the nearest of our
  provinces, so that mostly shows two nearest-province rules agree, not that either is
  right. All events: 94.2% to 99.0%
  ([`province-polygons-s12i.json`](results/province-polygons-s12i.json), `vs_osm_adm1`).
  4,119 events are inside a province and 22,801 outside all of them, a median 43 km from the
  nearest province's boundary vertex (95% within 189 km). The step takes 1.2 to 1.6 s of the silver
  build (two runs; the nearest point took 0.02 s).
- **The USGS box is not Indonesia.** For 22.9% of the USGS events, USGS's nearest town is in
  another country (3,712 in the Philippines, 2,160 in Timor-Leste, 180 in Papua New Guinea,
  43 in Palau). Silver still gives each its nearest Indonesian province, with `province_km`,
  so gold can decide what counts: 3,666 of Sulawesi Utara's 5,734 events have a USGS place
  in the Philippines (S8, nearest reference point; with polygons Sulawesi Utara has 5,229 of
  26,920, 2026-12-13).
- **`--incremental` writes the same bytes as a full rebuild, and paid off as bronze grew,
  not on that day's lake** (2026-12-13, before the next point's change,
  [`incremental-silver-s12m.json`](results/incremental-silver-s12m.json); a model job
  ran on the same PC throughout, so single times vary up to 2x: 7 runs of each, alternated,
  medians; the speed-up is the median of each pair's ratio). On a
  copy of the local lake (157 objects, 19.3 MB, 26,920 events) a full rebuild gave silver
  byte-identical to `lake/silver` and an incremental run byte-identical to the full one
  (DuckDB `EXCEPT ALL` both ways: 0 rows). Incremental read 6 objects and the 1.6 MB state
  instead of 19.3 MB, but took 1.4 s against 1.7 s: the province step over all 26,920
  events (1.1 to 1.4 s in profiles) and the 144 partition writes are in both. To see growth,
  the AWS schedules were simulated on top (the three BMKG feeds every hour and the daily
  USGS fetch by update time, copies of the newest real ones, so no new events: this
  measures reading and listing, not a growing silver), then one more day added and built
  both ways:

  | Bronze | Objects | Full rebuild | Incremental (reads) | Speed-up | Same files |
  |---|---|---|---|---|---|
  | + 30 days | 2,347 (27.7 MB) | 2.4 s | 2.2 s (146 objects + 1.6 MB state) | 1.1x | yes |
  | + 90 days | 6,727 (44.3 MB) | 3.3 s | 2.4 s (146 + 1.6 MB state) | 1.4x | yes |
  | + 365 days | 26,802 (120.8 MB) | 5.8 s | 2.4 s (146 + 1.6 MB state) | 2.7x | yes |

  The first run of this measurement found the local folder listing, not the reading, was
  the slowest part at a year: `LocalStorage.list` walked the whole lake with pathlib for
  each source, 1.4 s a call (cProfile, not in the JSON); it now walks only the prefix's folder (full 8.9 s and
  incremental 4.8 s at + 365 days before,
  [`…-before-list-fix.json`](results/incremental-silver-s12m-before-list-fix.json),
  whose state still listed the closed keys).
  On S3 (not measured here: no S3 run) the difference is requests and transfer, and from
  outside AWS 26,802 GETs on 8 threads would take far longer than a local read: a daily run at + 365 days GETs 147
  objects (2.1 MB) instead of 26,802 (120.8 MB), which is most of the $0.34 a month the
  cost estimate gives month 12's rebuild requests; listing all of bronze (28 LIST pages of up to
  1,000 keys) and the 146 PUTs stay. The state is 1.6 MB, the newest row of each id; it
  grows with the events, not the objects (the first version also listed every closed key,
  6.1 MB at a year, and pyarrow stored that list twice; it now keeps a digest). Peak memory of the measuring process: 1.5 GB (the full
  rebuild at + 365 days, 326,930 records).
- **Since 2026-12-14 an incremental run computes provinces only for new places and rewrites
  only the months that changed: 0.28 s instead of 1.28 s on the 13 December lake** (S12q,
  [`incremental-silver-s12q.json`](results/incremental-silver-s12q.json), before:
  [`…-s12q-before.json`](results/incremental-silver-s12q-before.json), both with the same
  script on the same 161-object copy of the lake, 7 alternated pairs each, medians, the
  model job running alongside as before; the script now puts silver back as it was before
  each incremental run, so every one does the same writes). Today it reads the 4 objects of
  the open day, computes the province of 18 of 26,925 events and writes none of the 144
  months (nothing changed); a full rebuild took 1.56 s (1.62 s before: the batch-independent
  search costs nothing measurable) and gave the same bytes as the old code's `lake/silver`.
  On the simulated growth, where the new day changes 5 months:

  | Bronze | Full rebuild | Incremental before | Incremental now | Speed-up now | Same files |
  |---|---|---|---|---|---|
  | + 30 days (2,351 objects) | 2.3 s | 1.3 s | 0.39 s | 5.8x | yes |
  | + 90 days (6,731) | 3.2 s | 1.2 s | 0.41 s | 7.9x | yes |
  | + 365 days (26,806) | 6.0 s | 1.6 s | 0.57 s | 11.8x | yes |

  The full rebuilds took 2.1, 2.5 and 6.8 s in the "before" run, so the + 90 days one came out
  27% slower this time with the same province cost on the real lake; with the model job
  running, single sizes vary that much (S12m's figures for the same sizes were 2.4, 3.3 and
  5.8 s). On S3 a daily run now PUTs only the changed months (5 here instead of 144) and
  GETs the existing 144 to compare (GETs cost a twelfth of PUTs; not measured on S3).
