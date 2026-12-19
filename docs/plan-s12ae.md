# S12ae plan: a run at its due time, judged on true UTC

Written 2026-12-20, before the run. The run uses `scripts/measure_due.py` as committed with
this file; its output is `docs/results/airflow-due-s12ae.json`.

## The question

S12ac ([plan](plan-s12ac.md), [result](results/airflow-due-s12ac.json)) saw the scheduler
queue the run due at 00:00 UTC 0.3 s after it, on the scheduler's own clock. That clock
follows the PC's, and the PC was 101.9 s behind true UTC (read by hand after the run), so on
true UTC the run was queued about 102 s late: a host clock error, not a slow scheduler, but
the plan's 60 s rule was only ever checked on the wrong clock. The Windows Time service has
since been started and resynced; on 2026-12-20 at 04:37 local the PC was 0.022 s ahead of
time.google.com.

S12ae repeats S12ac with the clock right and the true-UTC check in the script: **is the run
due at 2026-12-20T00:00:00Z queued no earlier than that time and at most 60 s after it, by
true UTC**, i.e. the
scheduler's own lag plus its clock's measured error?

## How

From the repo root, in PowerShell, Docker Desktop already running and the main `quake-lake`
stack stopped:

```powershell
$env:DOCKER_CONFIG = (Resolve-Path ..\logs\docker-anon).Path
uv run python scripts/measure_due.py --start-date 2026-12-20 --project quake-lake-s12ae --out docs/results/airflow-due-s12ae.json --yes
```

(`DOCKER_CONFIG`: the sprint folder's `logs/docker-anon`, outside this repo, a Docker config
with no credential helper, as S12ac used; the images pulled are public.) Started between 06:20 and 06:50 by the PC clock (UTC+7; due
time 07:00:00 local = 2026-12-20T00:00:00Z). Everything else is S12ac's, unchanged: the
script refuses to start under 5 minutes before the due time, after it or more than 3 hours
before it, and refuses to unpause under 2 minutes before it; its own compose project
(`quake-lake-s12ae`, which `--project` must spell `quake-lake-<name>`) on fresh volumes,
`down -v` before and at the end only after `docker compose config` names that project; the
S12z override (DAG paused at creation, alerts to the stub receiver, nothing triggered by
hand); the unpause through REST; polling every 5 s until the due time by the container's
clock, then up to 10 min for the one run and 30 min for it to finish; the same memory stops
(36 GB commit, 27 GB RAM in use).

New in S12ae (the defaults keep S12ac's command and file):

- `--project` and `--out` name the compose project and the results file.
- **NTP readings**, at the start (before the stack is built) and at the end (after the run,
  just before `down -v`): `w32tm /stripchart /computer:time.google.com /samples:3`, raw
  lines kept, each sample's offset `o` and round trip `d` parsed, the median `o` taken.
  `o` is the server's time minus the PC's, positive when the PC is behind (S12ac's hand
  check read +101.9 s while HTTPS `Date` headers showed the PC ~102 s behind). If w32tm
  fails or prints no sample, the error and raw lines are recorded and the run goes on.
  The command leaves out `/dataonly` so that `d` is printed.
- **True-UTC lag**, computed by the script (`true_utc` in the JSON) once the run exists.

## How the true-UTC lag is computed

Let `o` be the PC's offset to NTP (true UTC minus PC) and `c` the container's clock minus the
PC's (read with `docker exec date` at `up` and at the end, as in S12ac). The container's
clock is then true UTC minus `o` plus `c`, so

    true-UTC lag = (queued_at - due, on the scheduler's clock) + o - c

with `o` the midpoint of the start and end medians and `c` the midpoint of the two container
readings. With S12ac's numbers this gives 0.255 + 101.9 - 0.095 = 102.06 s.

Its error bound, recorded as `error_bound_seconds`, is the sum of:

- half the change in `o` between the two readings (the PC's clock drifting or being slewed
  during the 10 to 40 minutes between them, by when the script starts; holds if the offset
  moves one way between readings);
- half the largest NTP round trip `d` (an asymmetric network path can shift `o` by at most
  that; tonight `d` was about 0.018 s);
- half the change in `c` between its two readings;
- half the largest `docker exec` round trip (S12ac: 0.21 s, so about 0.1 s).

It assumes that `queued_at` is written from the same clock that `docker exec date` reads in
the scheduler container (both are the WSL VM's clock), and that time.google.com is right
(S12ac's hand check found time.windows.com agreeing with it to 0.001 s). No leap second
falls near 20 December, so Google's leap smear does not matter.

## What counts as on time (decided before the run)

**On time = `run_after` is 2026-12-20T00:00:00Z and the true-UTC lag plus its error bound is
between 0 and 60 s** (`true_utc.on_time` = `true`): queued no more than 60 s after true
00:00, and not shown to be before it (a lag below zero but within the bound counts as on
time). Checked in this order: **not on time** (`false`) if `run_after` is anything else,
whatever the readings; then **undecided** (`null`) if a reading is missing (an NTP offset or
a container offset at the start or the end); then **not on time** (`false`) if the lag plus
the bound is below 0 (queued early) or the lag minus the bound is over 60 s (late); then
**undecided** (`null`) if the lag plus the bound is over 60 s (the bound straddles it); else
on time. Undecided is not reported as on time. If computing it fails, the error is recorded
in `true_utc.error` (also not on time). The 60 s is S12ac's, for the same reason: an
idle scheduler loops about once a second, and 60 s allows a slow loop without calling a
missed minute on time.

S12ac's own rule on the scheduler's clock (`on_time`, queued at most 60 s after
`run_after`) is recorded too, so the two nights compare on the same footing. With the PC
0.02 s from NTP and a scheduler as quick as S12ac's, the expectation is a true-UTC lag
under a second; a lag of a minute or more would point at the scheduler or the clocks and is
reported as measured.

The script's asserts are S12ac's, after saving: exactly one run, type `scheduled`, triggered
by `timetable`, logical date = `run_after` = the due time, queued no earlier than it on the
scheduler's clock. A run state other than `success` (a live BMKG/USGS failure) is recorded,
not asserted; it does not change when the run was queued.

## What it can and cannot show

- Two nights, two runs (S12ac and S12ae), same Airflow 3.4.1 stack on the same PC: whether
  this scheduler queues a due run on time when the clock is right, not a long-lived stack's
  day-to-day behaviour or a rate of misses.
- The true-UTC check rests on one NTP server read twice, bracketing the run, not a
  continuous log of the clock; a jump and return between the readings would not be seen.
- S12ac's true-UTC lag stays a by-hand figure (read 6 minutes after the run, outside the
  script); S12ae is the first run whose true-UTC lag the script records.
- That the Windows Time service keeps the PC right over days is not tested here.
