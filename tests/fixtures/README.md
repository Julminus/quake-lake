# Recorded responses

Real answers from the two sources, recorded on 2026-11-20 at about 18:12 UTC with the
package's own `fetch` and URL builder, and stored byte for byte. Tests replay
them, so CI never touches the network.

| File | Request |
|---|---|
| `usgs-palu-2018-09-28.json` | USGS FDSN query, Indonesia box, 2018-09-28T00:00:00 to 2018-09-29T00:00:00 UTC: the day of the M7.5 Palu earthquake, 81 events |
| `usgs-empty.json` | the same query for one quiet minute (2026-11-19T00:00:00 to 00:01:00): `features` is empty, status 200 |
| `usgs-updated-2026-12-03.json` | recorded 2026-12-12 at about 16:21 UTC: the daily fetch's kind of query, every event in the box with an origin time from 2015-01-01 to 2026-11-06T12:00:00 that USGS added or revised after 2026-12-03T13:00:00 (`updatedafter`): 63 events, 47 of them from September 2026; among them `us7000tuua` revised (now placed in Timor-Leste) and `us7000txzs`, an event of 5 November that the 20 November backfill did not have (its `updated` is 28 days after its origin time) |
| `bmkg-autogempa.json` | `https://data.bmkg.go.id/DataMKG/TEWS/autogempa.json`: the latest event (one object) |
| `bmkg-gempaterkini.json` | `.../gempaterkini.json`: the latest 15 events of M5.0+ |
| `bmkg-gempadirasakan.json` | `.../gempadirasakan.json`: the latest 15 felt events |

USGS data is in the public domain. BMKG asks that its data be credited to
BMKG (Badan Meteorologi, Klimatologi, dan Geofisika).
