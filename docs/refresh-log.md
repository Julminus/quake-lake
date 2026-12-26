# Refresh log

[Back to the README](../README.md).

Newest first. Each entry is one refresh of the local lake, with its own counts and checks.

## The local lake, refreshed on 2026-12-27, and checked against USGS

The same script a day later (19:37 UTC on 2026-12-26, 02:37 WIB on the 27th;
[`refresh-s12al.json`](results/refresh-s12al.json)), on a laptop with little else running (4% CPU
load just before, read by hand):

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.9 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.4 s | 1 object: 89 events added, revised or deleted since 19 December |
| Silver | `quake-lake silver --incremental` | 1.4 s | read 9 of 202 objects (757 records), rewrote 8 of 144 months → 26,999 events |
| Gold | `dbt build` | 5.6 s | 64 of 64 passed; 4 new earthquakes, 4 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.4 s | 5 marts |

- **The lake now:** 26,998 earthquakes in gold (was 26,994), 20,800 of them Indonesian (was 20,797;
  2,196 of M5 and up, was 2,195; 150 of M6 and up, unchanged). Bronze went from 198 to 202 objects
  (29,282 records).
- **The 4 new ones:** 25 December's M5.5 199 km N of Palu, which BMKG's feed also listed; M4.3 288 km
  WSW of Tual the same day; a late entry, 2 December's M4.1 150 km NE of Palu; and the newest, M4.1
  127 km NNE of Lospalos at 02:47 UTC on 26 December, which USGS places in Timor Leste.
- **The 4 revisions:** 3 changed only the update time in gold, the 2018 Palu M7.5 among them. The
  fourth, 5 December's M4.7 east of Lospalos, moved by about 17 km.
- **Incremental equals full:** a full rebuild of the same bronze (4.2 s) gave the same 146 files byte
  for byte and 0 rows either way.
- **Checked against USGS right after:** `quake-lake reconcile` found the same 26,970 USGS events on
  both sides, with nothing missed and nothing newer (14.0 s; [how it works](bronze.md#silver-checked-against-usgs)).

## The local lake, refreshed on 2026-12-26, and a gap closed

A bug hunt that night found the lake short of USGS's changes from 20 November to 5 December
to events from before November. Until 12 December the daily fetch asked by origin time; that
day's catch-up refetched events from 1 November on, and the first fetch by update time reached
back to 5 December. So the totals in every entry below are short by up to 6 earthquakes, 2 of
them Indonesian; no M5+ or M6+ count was affected. One fetch reaching back 37 days,
`quake-lake usgs --days 37` (1 object, 517 events, 1.7 s), closed the gap. Then the same script ran as usual (18:15 UTC on 2026-12-25, 01:15 WIB on the 26th;
[`refresh-s12aj.json`](results/refresh-s12aj.json), whose "before" counts already include that
object but no silver or gold built from it):

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 1.1 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.6 s | 1 object: 89 events added, revised or deleted since 18 December |
| Silver | `quake-lake silver --incremental` | 2.8 s | read 9 of 198 objects (754 records), rewrote 7 of 144 months → 26,995 events |
| Gold | `dbt build` | 10.3 s | 64 of 64 passed; 9 new earthquakes, 113 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.7 s | 5 marts |

- **The lake now:** 26,994 earthquakes in gold (was 26,985), 20,797 of them Indonesian (was
  20,793; 2,195 of M5 and up, 150 of M6 and up, both unchanged). The newest is still 24
  December's M5.3 off Pondaguitan, Philippines: neither USGS nor BMKG listed a newer one in the
  box. Bronze went from 193 to 198 objects (29,162 records).
- **From the gap: 6 earthquakes and 108 revisions.** The 6 are of 29 to 31 October, M4.0 to M4.6;
  2 are Indonesian (M4.2 40 km SW of Cilacap, M4.0 133 km NE of Tobelo). In gold, 89 of the 108
  revisions changed only the update time (one also changed `felt` and `sig` in USGS's raw record);
  the other 19 moved the epicentre by 0.1 to 48 km, 8 of them with a new magnitude. The largest
  change: 27 October's SSE of Tabiauan went from 10 to 539 km deep and from M4.5 to M4.3. None
  crossed M5, and the one whose place changed country in USGS's text
  ("Banda Sea" to "281 km SSE of Ambon, Indonesia") already counted as Indonesian.
- **From the usual 7 days: 3 earthquakes and 5 revisions.** All 3 are late entries, older than the
  last refresh's newest; 2 are Indonesian: 15 October's M4.4 13 km N of Pelabuhanratu and 24
  December's M4.4 108 km ENE of Nabire. The third is 15 December's M4.2 near Lamitan,
  Philippines. In gold, 3 of the 5 revisions changed only the update time (USGS's raw records also
  changed `felt` and `sig`, which gold doesn't keep). The other 2 moved: 18 November's NNE of
  Ruteng by 5.6 km, now 28.8 km shallower (38.8 to 10.0 km), and 15 December's NW of Tobelo by
  8.9 km, now 15.9 km deeper (78.9 to 94.8 km).
- **Incremental equals full:** a full rebuild of the same bronze into another folder (7.4 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs on the laptop, each time including the process's start-up, with
  other work running (Windows reported 31% CPU load just before, read by hand; the JSON
  doesn't record load), so every step was slower than the day before.

## The local lake, refreshed on 2026-12-25

The same script three days later (18:18 UTC on 2026-12-24, 01:18 WIB on the 25th;
[`refresh-s12ai.json`](results/refresh-s12ai.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.9 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.5 s | 1 object: 86 events added, revised or deleted since 17 December |
| Silver | `quake-lake silver --incremental` | 1.9 s | read 8 of 193 objects (248 records), rewrote 4 of 144 months → 26,986 events |
| Gold | `dbt build` | 6.4 s | 64 of 64 passed; 18 new earthquakes, 8 revised, 1 removed |
| Export | `quake-lake export-gold` | 0.4 s | 5 marts |

- **The lake after it:** 26,985 earthquakes in gold (was 26,968), 20,793 of them Indonesian (was
  20,779; 2,195 of M5 and up, was 2,192; 150 of M6 and up, unchanged), the newest at 14:37 UTC
  on 2026-12-24 (USGS's M5.3 76 km SSE of Pondaguitan, Philippines, 115 km deep; not
  Indonesian). The newest Indonesian one is about 15 minutes older: USGS's M5.2 78 km WSW of
  Tuapejat (Mentawai). Bronze went from 189 to 193 objects (28,525 records).
- **18 new earthquakes, 15 of them Indonesian:** of all 18, 14 came from USGS and 4 from BMKG
  alone (M2.9 to M4.2, on 22 and 23 December). 5 of USGS's are late entries, older than the last refresh's
  newest: 18 November near Ruteng (M5.1), 27 November ENE of Lospalos (M4.2, not Indonesian),
  2 December NE of Bitung (M4.4), 7 December near Ruteng (M4.5) and 10 December NW of Tobelo
  (M4.4). The 3 new Indonesian M5+ are the 18 November one, 22 December's M5.0 SW of Bandar
  Lampung and the M5.2 near Tuapejat.
- **The 1 removal is a new match, not a lost earthquake:** BMKG's M4.5 47 km N of Ruteng at
  14:51:13 UTC on 7 December had been in gold on its own; USGS's late entry for the same
  second and magnitude now absorbs it. BMKG events folded into a USGS one: 54 → 58 (that one,
  and the same-day matches for the M5.0 near Bandar Lampung, the M5.2 near Tuapejat and the
  M5.3 in the Philippines).
- **8 revisions, all USGS's own:** 7 moved the epicentre 2.4 to 8.4 km; of those, 8 December's
  M4.6 SE of Gorontalo became M4.7 and 15.6 km shallower (159.5 to 143.9 km), 28 November's
  near Ambon got 19.2 km deeper (90.6 to 109.8 km), and 2 (that one and 14 December's near
  Maumere) now lie just off the coast (3.1 and 1.5 km) instead of inside their province. The
  8th, 18 December's M5.9 SSW of Ende, changed only its update time in gold; USGS's raw record
  also gained a felt report (`felt` 2 to 3, `sig` 536 to 537), fields gold doesn't keep. No
  province changed, and none crossed M5.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (5.4 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 2.48 s of the 6.4 s. The PC was not idle (Windows reported 17% CPU load just before
  the run, read by hand; the JSON doesn't record load), and every step took longer than
  three days before. This run was on a different machine: a laptop (Ryzen 9 5900HX, 16 GB)
  instead of the desktop every earlier entry was timed on, so its times don't compare with theirs.
  Re-timed the same morning on the same bronze with the laptop quiet (about 8% CPU): a full
  rebuild from the CLI took 4.45 to 4.57 s (3 runs, same files as the lake's silver), in-process
  3.31 to 3.42 s (3 runs, julminus.dev's export script), and dbt's own timer 1.89 s (gold
  unchanged, 0 rows different). So most of the slowdown is the laptop, the rest the load.

## The local lake, refreshed on 2026-12-22

The same script a day later again (18:29 UTC on 2026-12-21, 01:29 WIB on the 22nd;
[`refresh-s12ah.json`](results/refresh-s12ah.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.8 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.0 s | 1 object: 100 events added, revised or deleted since 14 December |
| Silver | `quake-lake silver --incremental` | 1.1 s | read 8 of 189 objects (232 records), rewrote 5 of 144 months → 26,969 events |
| Gold | `dbt build` | 4.5 s | 64 of 64 passed; 3 new earthquakes, 36 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,968 earthquakes in gold (was 26,965), 20,779 of them Indonesian (was
  20,776; 2,192 of M5 and up, 150 of M6 and up, both unchanged), the newest at 22:33 UTC on
  2026-12-20 (USGS's M4.4 in the Banda Sea, 199 km deep). Bronze went from 185 to 189 objects
  (28,408 records).
- **All 3 new earthquakes are Indonesian and USGS's:** the newest above, and 2 late entries
  (30 September near Ende, M4.4, and 27 November near Ruteng, M4.3). BMKG's lists brought no
  new earthquake, and no new match with a USGS one (54 folded, unchanged).
- **34 of the 36 revisions changed only the update time:** in USGS's raw records too, nothing
  else differs. 33 are earthquakes of 24 to 30 September and one is the M7.8 near Ende of
  14 August. The other 2 changed the earthquake itself: 24 September's M4.6 near Tobelo moved
  2.4 km, and 27 November's, 150 km WNW of Tobelo, went from M4.6 to M4.7, moved 5.4 km and
  got 8.9 km shallower (42.5 to 33.6 km). None crossed M5.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.3 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.17 s of the 4.5 s. The PC was not idle (Windows reported 34% CPU load just before
  the run, read by hand; the JSON doesn't record load).

## The local lake, refreshed on 2026-12-21

The same script a day later again (22:02 UTC on 2026-12-20, 05:02 WIB on the 21st;
[`refresh-s12ag.json`](results/refresh-s12ag.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.8 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.2 s | 1 object: 70 events added, revised or deleted since 13 December |
| Silver | `quake-lake silver --incremental` | 1.0 s | read 8 of 185 objects (239 records), rewrote 5 of 144 months → 26,966 events |
| Gold | `dbt build` | 3.6 s | 64 of 64 passed; 6 new earthquakes, 9 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,965 earthquakes in gold (was 26,959), 20,776 of them Indonesian (was
  20,770; 2,192 of M5 and up, 150 of M6 and up, both unchanged), the newest at 08:16 UTC on
  2026-12-20 (USGS's M4.9 146 km WSW of Ternate). Bronze went from 181 to 185 objects
  (28,277 records).
- **All 6 new earthquakes are Indonesian;** 3 are late USGS entries (30 November near Agats,
  10 December near Abepura, 12 December near Tobelo, M4.2 to M4.5), 2 are USGS's of
  20 December (the M4.9 above and an M4.6 264 km W of Tual), and one is a BMKG-only M3.8
  30 km E of Morowali. No new BMKG event matched a USGS one (54 folded, unchanged).
- **The 9 revisions are USGS's own:** 8 earthquakes of 6 November to 13 December moved
  2.5 to 22.2 km and changed depth by 0.5 to 30 km (seven shallower; the most, one now
  174 km W of Gorontalo, from 186 to 156 km), three of them with a
  new magnitude: 12 December's near Tobelo M5.4 to M5.5, a deep one east of Katobu M4.4 to
  M4.5, and 12 December's near Bukid (Philippines, so not counted as Indonesian) M4.9 (mb)
  to M5.0 (mww). None crossed M5 among Indonesian earthquakes, so M5 and up stayed at 2,192.
  The ninth, 19 December's Masohi M5.7, changed only its update time.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.0 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.19 s of the 3.6 s. Nothing else heavy was running (Windows reported 3% CPU load
  just before the run, read by hand; the JSON doesn't record load).

## The local lake, refreshed on 2026-12-20

The same script a day later (21:24 UTC on 2026-12-19, 04:24 WIB on the 20th;
[`refresh-s12ad.json`](results/refresh-s12ad.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.8 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.2 s | 1 object: 107 events added, revised or deleted since 12 December |
| Silver | `quake-lake silver --incremental` | 1.1 s | read 8 of 181 objects (283 records), rewrote 6 of 144 months → 26,960 events |
| Gold | `dbt build` | 3.8 s | 64 of 64 passed; 6 new earthquakes, 4 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,959 earthquakes in gold (was 26,953), 20,770 of them Indonesian (was
  20,765; 2,192 of M5 and up, was 2,190; 150 of M6 and up, unchanged), the newest at 06:03 UTC
  on 2026-12-19. Bronze went from 177 to 181 objects (28,176 records).
- **5 of the 6 new earthquakes are Indonesian;** the sixth, an M4.0 50 km ESE of Mangili
  (Philippines), is one of 2 late USGS entries from 29 November. The largest and newest is
  USGS's M5.7 (mww) 252 km SE of Masohi; BMKG listed it as M5.9, and silver folded BMKG's
  event into it (54 folded, was 53).
- **The 4 revisions are USGS's own:** an earthquake of 29 November 180 km NW of Tobelo went
  from M4.9 to M5.0 (so, with the M5.7, M5 and up gained 2), the 18 November one near Ruteng
  from M5.8 to M5.9 (both also moved 1 to 4 km), an intermediate-depth one of 6 December
  near Pante Makasar (Timor-Leste, so not counted as Indonesian) moved 8.6 km and 7.5 km
  shallower, and 18 December's Ende earthquake changed only its update time.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.4 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.28 s of the 3.8 s. Nothing else heavy was running (Windows reported 7% CPU load just
  before the run; the JSON doesn't record load): the times are close to the 17 December
  ones and faster than the 19 December ones, which ran under a video render.

## The local lake, refreshed on 2026-12-19

The same script two days later again (18:18 UTC on 2026-12-18, 01:18 WIB on the 19th;
[`refresh-s12aa.json`](results/refresh-s12aa.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.9 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.5 s | 1 object: 114 events added, revised or deleted since 11 December |
| Silver | `quake-lake silver --incremental` | 1.6 s | read 8 of 177 objects (300 records), rewrote 6 of 144 months → 26,954 events |
| Gold | `dbt build` | 4.9 s | 64 of 64 passed; 11 new earthquakes, 22 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.5 s | 5 marts |

- **The lake after it:** 26,953 earthquakes in gold (was 26,942), 20,765 of them Indonesian (was
  20,754; 2,190 of M5 and up, was 2,188; 150 of M6 and up, unchanged), the newest at 11:39 UTC
  on 2026-12-18 (a BMKG-only M3.1 near Bantul). Bronze went from 173 to 177 objects.
- **All 11 new earthquakes are Indonesian;** 4 of them are USGS's late entries from 23 to 25
  November. The largest is USGS's M5.9 (mww) of 07:06 UTC on 18 December, 76 km SSW of
  Ende; BMKG listed it as M6.8, and silver folded BMKG's event into it.
- **12 of the 22 revisions are October earthquakes that gained a BMKG link:** BMKG's list of
  recent M5+ events (`gempaterkini`) of 18 December reached back to 9 October (the
  16 December one began at 29 November), so 12 October events entered bronze for the first
  time (a 13th had come on 21 November) and silver folded each into the USGS event it
  matches (53 folded, was 40, Ende's M6.8 the 13th). None was in gold as a BMKG-only event, so nothing was removed.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (3.9 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.65 s of the 4.9 s. A video render that had started ten minutes earlier kept the
  CPU busy (94% a few minutes later), so these times are slower than the 17 December ones.

## The local lake, refreshed again (2026-12-17)

The same script, two days later (18:52 UTC on 2026-12-16, 01:52 WIB on the 17th;
[`refresh-s12y.json`](results/refresh-s12y.json)); this time `silver --incremental`
took the incremental path on the first try:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.7 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.1 s | 1 object: 124 events added, revised or deleted since 9 December |
| Silver | `quake-lake silver --incremental` | 1.0 s | read 12 of 173 objects (469 records), rewrote 6 of 144 months → 26,943 events |
| Gold | `dbt build` | 4.8 s | 64 of 64 passed; 19 new earthquakes, 7 revised, 3 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,942 earthquakes in gold (was 26,926), 20,754 of them Indonesian (was
  20,745; 2,188 of M5 and up, 150 of M6 and up, both unchanged), the newest at 02:36 UTC on
  2026-12-16. Bronze went from 169 to 173 objects.
- **The 3 removed were BMKG-only events that USGS has since published:** USGS's late
  entries (origin times from 20 November to 10 December) matched them, so silver folded
  each into its USGS event (40 folded, was 37). Of the 19 new earthquakes, 9 are from
  before 15 December.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.2 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.37 s of the 4.8 s.

## The local lake, refreshed the daily way (2026-12-14)

The local lake (backfill of 2026-11-20, then daily fetches) was brought from 13 to 14
December with `make run`'s commands, but `quake-lake silver --incremental` in place of its
full rebuild, each a separate process and timed
once (`scripts/measure_refresh.py`, 14:46 UTC,
[`refresh-s12r.json`](results/refresh-s12r.json)); a full rebuild of the same bronze
into another folder checked the incremental silver before dbt ran:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.7 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.1 s | 1 object: 126 events added, revised or deleted since 7 December |
| Silver | `quake-lake silver --incremental` | 2.3 s | a full rebuild (see below): 165 objects, 27,581 records → 26,927 events |
| Gold | `dbt build` | 3.3 s | 64 of 64 passed; 2 new earthquakes, 5 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,926 earthquakes in gold (was 26,924), 20,745 of them Indonesian (was
  20,743; 2,188 of M5 and up, 150 of M6 and up, both unchanged), the newest at 11:06 UTC on
  2026-12-14 (was 13:06 UTC on 2026-12-13). Bronze went from 161 to 165 objects.
- **The incremental run fell back to a full rebuild, as designed:** it printed "the code or a
  library changed since the state was written" (most likely `silver.py`'s change of the same
  morning, `07d156f`; the state doesn't record when it was written). Its output was the same as the full rebuild's: 146 files byte for byte (the
  state too) and 0 rows either way with DuckDB `EXCEPT ALL`.
- **A second refresh 25 s later took the incremental path**
  ([`refresh-s12r-rerun.json`](results/refresh-s12r-rerun.json)): it read 8 of 169
  objects (the open day's, 314 records) in 0.9 s, against 2.3 s for the full rebuild it was
  checked against (same files, 0 rows either way), and rewrote 6 of the 144 months. No event
  changed (gold: 0 added, revised or removed), but USGS's 126 events and BMKG's re-fetched
  ones now come from the new objects, and silver keeps each event's `bronze_key`. Single
  runs, not medians, and each time includes the process's start-up (the in-process medians
  are in [Silver](silver.md): 0.28 s against 1.28 s on the 13 December lake).
- **Found in review:** these two runs gave the CLI absolute paths, so silver's state recorded
  a bronze the plain daily command doesn't name, and the next `quake-lake silver
  --incremental` rebuilt in full once (it printed "the state was built from another
  bronze"; the run after it read only the open day). The script now uses the CLI's default
  paths.
