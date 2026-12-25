# How this was built: what checked it

[Back to the README](../README.md), whose
[How this was built](../README.md#how-this-was-built) has the sessions, what Claude wrote and what still
needs a person.

**What checked it:**

- Before every commit, the staged files were exported to an empty folder, installed with
  `uv sync --locked` and run through ruff, mypy (strict) and pytest with coverage on
  Windows, plus the Terraform checks from S11 (`scripts/verify_staged.sh`). At the last
  session commit (`57047aa`), 207 of the 222 tests ran there, at 100% branch coverage (5 of
  them run `dbt build`, with its 41 data tests and 2 unit tests, on a small gold); CI runs the
  other 15 (the Airflow DAG tests in the Airflow image, a Linux-only test and the 2 against
  MinIO). See [Tests](tests.md).
- Run during the sessions, not on every commit: the planted-bug runs (96 of 97 caught in
  `infra/`, 32 of 33 in the dashboard).
- CI on GitHub during the sessions: 34 runs from 2026-11-21 to 2026-11-27. 31 green, 1
  cancelled by a newer push, 2 red: on `28d1d2e`, a CI step looked for an error message the
  code no longer printed (fixed in `bca00f1`); on `892f255`, `terraform validate` found a lock
  file with no Linux hashes (fixed in `2c2e7ac`).
- At the end of each session, Claude reviewer agents that hadn't written the code reviewed the
  session's changes: for bugs, and the README's claims against the raw results files. Each
  round of fixes went to a new reviewer, until a round found nothing of medium severity or
  higher: 21 rounds in all ([table](../README.md#how-this-was-built)). Their fixes are the `fix:`, `test:` and `docs:` commits at
  the end of each session.
- The later additions (from 2026-12-11) didn't always keep to that: in 11 of them the last
  round's fixes had no reviewer of their own. On 2026-12-15 two more fresh Opus reviewers read
  those fixes, each given the findings it was meant to address, and recomputed the numbers they
  touched (all matched their results files). One was incomplete: the loopback rule for
  redirects from the stand-in's plain http could still be passed by an address with an extra
  colon (`http://127.0.0.1:evil.example.invalid:/`, since `urlsplit` reads the host up to the
  first colon and `http.client` connects to everything before the last). A redirect whose port
  doesn't parse is now refused (`38797dd`); a fresh review of that fix tried about 1.6 million
  addresses offline and found none that gets past it. A later re-review found that a redirect
  to an address that doesn't parse at all (`http://[::1`) escaped as a bare `ValueError`
  before any request was made; it is now refused like the others (`8fe5623`).
- Each session's README commands were re-run from a fresh clone of this repository at its end.
