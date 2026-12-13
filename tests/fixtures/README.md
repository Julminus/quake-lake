# Recorded responses

Real answers from the two sources, recorded on 2026-11-20 at about 18:12 UTC with the
package's own `fetch` and URL builder, and stored byte for byte. Tests replay
them, so CI never touches the network.

| File | Request |
|---|---|
| `usgs-palu-2018-09-28.json` | USGS FDSN query, Indonesia box, 2018-09-28T00:00:00 to 2018-09-29T00:00:00 UTC: the day of the M7.5 Palu earthquake, 81 events |
| `usgs-empty.json` | the same query for one quiet minute (2026-11-19T00:00:00 to 00:01:00): `features` is empty, status 200 |
| `usgs-updated-2026-12-03.json` | recorded 2026-12-12 at about 16:21 UTC: the daily fetch's kind of query, every event in the box with an origin time from 2015-01-01 to 2026-11-06T12:00:00 that USGS added or revised after 2026-12-03T13:00:00 (`updatedafter`): 63 events, 47 of them from September 2026; among them `us7000tuua` revised (now placed in Timor-Leste) and `us7000txzs`, an event of 5 November that the 20 November backfill did not have (its `updated` is 28 days after its origin time) |
| `usgs-deleted-2026-03-03.json` | recorded 2026-12-12 at about 16:43 UTC with `ingest_usgs` (the daily fetch's kind of query, `includedeleted=true`): every event in the box with an origin time on 2026-03-03 that USGS added, revised or deleted after 2026-05-12T00:00:00: 6 events, among them `us6000sgm9` with `status: "deleted"` (deleted on 12 May; its geometry and magnitude kept, `place` and `magType` null) |
| `usgs-over-limit-400.txt` | recorded 2026-12-13 at 18:39 UTC with curl: the body of USGS's `HTTP 400` (`text/plain`) to the daily fetch's kind of query over the whole catalogue (origin times 2015-01-01 to 2026-12-14, `updatedafter=2015-01-01`, `includedeleted=true`): "26965 matching events exceeds search limit of 20000" |
| `bmkg-autogempa.json` | `https://data.bmkg.go.id/DataMKG/TEWS/autogempa.json`: the latest event (one object) |
| `bmkg-gempaterkini.json` | `.../gempaterkini.json`: the latest 15 events of M5.0+ |
| `bmkg-gempadirasakan.json` | `.../gempadirasakan.json`: the latest 15 felt events |

USGS data is in the public domain. BMKG asks that its data be credited to
BMKG (Badan Meteorologi, Klimatologi, dan Geofisika).
