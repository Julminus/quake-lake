# End to end, from an empty folder

[Back to the README](../README.md).

The quickstart's commands with the whole history (`--since 2015-01-01`) and `dbt source
freshness`, each timed as a separate process, then the dashboard on the gold they built
(`scripts/measure_pipeline.py`, starting 18:46 UTC on 2026-11-26):

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.5 s | 3 BMKG feeds → 3 objects, 31 records |
| Bronze | `quake-lake usgs --since 2015-01-01` | 143.1 s | 143 monthly requests → 143 objects, 26,806 events, 19.0 MB |
| Silver | `quake-lake silver` | 1.1 s | 146 objects, 26,837 records → 26,816 events in 143 Parquet files, 3.1 MB |
| Gold | `dbt build` | 4.0 s | 26,815 earthquakes (20,654 Indonesian), 38 provinces, 4,348 days, 122 province and magnitude rows |
| Freshness | `dbt source freshness` | 1.7 s | the newest event is recent: pass |
| **All** | | **150.3 s** | |

Each time includes the command's start-up; `dbt build`'s also includes a first parse of the
project.

- **21 of the 26,837 records (0.08%) are not events of their own.** 4 are repeats (BMKG's
  three feeds share events) and 17 are BMKG events folded into the USGS event they match. A
  fresh backfill has few repeats; a bronze that has been running for a while has more:
  silver's own measurement ([Silver](silver.md)), with a 30-day USGS look-back on top of the backfill,
  dropped 116 repeats and merged 15 of 26,913 records. Gold then drops the one volcanic
  eruption (26,816 events, 26,815 earthquakes).
- **The data-quality checks, all passed.** Each of the 146 bronze objects had the shape of
  its feed before it was written. pandera typed 13 fields of each of the 26,837 records and
  applied 8 value checks (a non-empty id, a known source, a time from 1900 to an hour after
  the fetch, coordinates inside the box, a depth from -10 to 800 km, a magnitude from -2 to
  10 or none) before deduplication: 0 quarantined. `dbt build` ran 41 data tests and 2
  unit tests between its 7 models and 2 seeds: 43 passed. `dbt source freshness` passed.
- **The dashboard:** its query returns all 26,815 earthquakes in 0.04 s. Rendered headless
  with Streamlit's `AppTest`, the page takes 0.25 to 0.27 s with the rows in Streamlit's
  cache and 0.28 to 0.29 s when it reads gold again (0.72 s the first time in a process,
  mostly warm-up); the map's points are 5.6 MB of JSON as pydeck sends them, indented. With
  the default filters it shows
  20,654 Indonesian earthquakes since 2015, 2,173 of M5 and up, 150 of M6 and up, the
  largest M7.8, and
  Maluku (3,945), Maluku Utara (3,618) and Sulawesi Utara (2,061) at the top of the
  provinces. The [README's screenshot](../README.md) is the later lake of 2026-12-14: more events, and silver's
  province polygons (since 2026-12-13, [Silver](silver.md)) put Maluku Utara (4,230), Maluku (3,949)
  and Nusa Tenggara Timur (1,610) first.
