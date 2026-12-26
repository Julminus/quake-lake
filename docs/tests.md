# Tests

[Back to the README](../README.md).

- **447 offline tests** (recorded responses and small built records) at 100% branch
  coverage of the Python package (CI fails below 90%). On Windows 429 of them run, in about
  40 s (with 414, one run on 2026-12-20 WIB, S12af; 41 s with 405 before S12ae; 38 s with 399 earlier that night; 36 s with 386 on 2026-12-19 WIB, S12ac; 34 s with 370 earlier that night; 37 s with 364 on 2026-12-17 WIB; 41 s with 362 that night; 38 s with 356 on the night of 2026-12-15; 37 s with 352 that evening; 39 s with 348 earlier that evening; 36 s with 347 that morning; 36 s with 343 earlier that night; 34 s with 342 on 2026-12-14; 25 s with 276 on 2026-12-13; 48 s with coverage, 312 tests, on 2026-12-14); the other 18 are the 14 that test the
  Airflow DAG and need Airflow, which CI runs inside its image, 3 that need MinIO
  (`QUAKE_LAKE_MINIO=1`, run by CI), and one concurrency test that runs on Linux only. 37
  are for the sources' addresses (`QUAKE_LAKE_USGS_URL`, `QUAKE_LAKE_BMKG_URL`): set, blank,
  18 values refused (other schemes, no host, a bad port, an empty `?` or `#`, a newline or
  space, plain http to another machine), 4 allowed (plain http to localhost and ::1, and https), the
  defaults being https, 6 refused values that hold a secret and must not be echoed, an
  address checked once and passed on, the CLI's single error line for each source, the Lambda's (the other source
  still fetched),
  and the CLI fetching from `tests/stub_sources.py` over real HTTP; one more checks the stub
  failing a source on request (503: 4 attempts, no waits, the other source still fetched)
  and taking an alert on `/alert`. 2 are for `scripts/live_run.py`: a source that is down or sends no events fails the run and is named. 23 are for redirects
  (https to https, http to https, and http on this machine to http on it followed; https to http, HTTP or ftp refused at once, also
  as the second hop; plain http on this machine to http on another, to a user@ address, to an address whose port doesn't parse (4 forms), or to ftp, refused; an address that doesn't parse at all refused, 4 forms and each of the 5 redirect codes). 7
  are for a query over USGS's 20,000-event limit: the recorded 400 is the one split on, a
  week's query and a backfill month cut in halves (their requests and keys), a window too
  short to split and another 400 both fail as before, a bad piece stores no piece, and
  silver from 12 pieces of the
  recorded 63-event answer equals silver from the answer whole. 11 are for `quake-lake
  reconcile`: missing, revised and deleted events on each side of the last fetch, a lake left
  alone for longer than the daily look-back, an event gone from USGS's answer, one with no
  update time, no false alarm for BMKG's events, a new preferred id, a folded duplicate or a
  record silver refuses, an equal or older version (2), the catalogue asked for in halves with
  nothing written, errors, and the printed command run on a lake missing 25 of the recorded
  63 events, after which it reports none. 19
  are for `--incremental`: one builds six steps of bronze (an unreadable object, bad records,
  a key with no day, a day read twice, a late revision, a renamed id, a deletion of an
  event stored days before, a refetch of older versions, a BMKG event left alone when its
  USGS match is deleted, another matched when USGS lists it late) and after each step
  compares every file, the state included, with a full rebuild into a fresh folder; 9
  start from a full rebuild's state, as it is or made to fall back (no state, other code,
  a corrupt or foreign state, metadata of the wrong type, a footer pyarrow refuses, a
  closed day that gained or lost an object), and compare the
  same way; one gives it another bronze with the same keys, one loses the newest day
  (events and quarantine still match; only the state keeps that day open); one checks the CLI's lines, and one that an exact tie between two BMKG events
  goes to the smaller id. One counts what each run computes and writes over three days (a
  revision that moves an event to another province, a new event, a deletion that empties a
  month, a refetch of an older version): provinces only for the open days' events, only the
  month that changed written, every file equal to a full rebuild's; one damages a month
  that won't change and checks the next run rewrites it (months are compared with the files,
  not with digests); one perturbs the matrix product by up to 1e-15 at a point whose nearest
  boundary vertex two provinces share, and the answer stays the same (it flips between them
  with the old search); one that the fingerprint follows what sin, cos and arccos give (one
  bit of arccos changes it; a missing dispatch table doesn't stop it), one that two
  processes get the same fingerprint. 25
  test the DAG's alert callbacks, which need no Airflow: the messages (a run's queued time
  missing, without a zone or unreadable leaves the age out; the context Airflow 3.4.1
  passed in the live check gives the text the webhook got), and the webhook
  against a local HTTP server (the JSON it gets, nothing sent when the variable is unset, and
  an HTTP 500, a closed port, a timeout and a malformed URL each logged as one warning
  without the URL, never raised; a 301, 302, 303 or 307 logged, not followed; a `file:` or `data:` URL,
  which urllib "opens" without an error, and an `ftp:` one logged and not opened). 7 run
  dbt (the five builds about 8 s; two only compile, to check that `SILVER_URI` with or
  without a trailing `/` reads the folder the CLI writes), and one of those also checks the dashboard's province and month counts against the aggregate marts. 9 check `infra/` from
  Python (the Glue table matches silver's schema; the cost estimate reads the right numbers,
  alarms included, from the Terraform); the gold tables' columns are checked against what the export writes in
  the dbt test that builds gold from the recorded feeds. 16 test the dashboard, 14 of them by running it headless with
  Streamlit's `AppTest` on a small gold: the filters, read back from the metrics, the
  table, the map's points (one exactly: position, radius, colour, tooltip) and both charts'
  data (the month chart's quiet months at either end of the selected years too); a one-year gold; events with no magnitude, no province or no place; a rebuilt,
  missing or empty gold; the same page from the exported Parquet, a re-export, and a missing export
  (5 s in all). `scripts/mutate_dashboard.py` plants 33 bugs in the
  dashboard one at a time: 32 fail a test; the one left is the cache's size limit, which
  changes memory, not the page ([`mutations-s12.txt`](results/mutations-s12.txt)).
  Two reviews got there: the first tests let 8 of a reviewer's 11 bugs through, the second
  12 of another's 12, most of them in the map's details. Two more run against a real
  MinIO (a storage round trip and a silver rebuild); CI runs them too. The Terraform has 7
  tests of its own ([Terraform](terraform.md)).
