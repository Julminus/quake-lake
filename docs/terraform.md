# Terraform (planned, not applied)

[Back to the README](../README.md).

Measured on one PC (Windows 11, Docker Desktop, a home connection in Indonesia) on 2026-11-25
(UTC) unless a bullet gives another date. The raw files, and how to re-run each measurement, are in
[`docs/results/`](results/README.md).

- **`make plan` plans 43 resources with no AWS account** (2 to 3 s once initialised): four
  buckets with their access blocks, TLS-only policies and lifecycle rules, the ingest
  Lambda with its role, log group, retry setting, two EventBridge schedules and four alarms
  with an SNS topic (added 2026-12-13), a Glue
  database with silver's table and one per gold mart (the five added 2026-12-12), an Athena
  workgroup and two IAM policies ([the plan](results/plan-s11.txt), first recorded in
  S11 with 33, re-recorded 2026-12-13). The plan is byte-identical from Windows and from
  Linux (CI's plan step), down to the hash of the Lambda's 174,395-byte zip.
- **About 63 cents a month as deployed** ($0.626 in the first month, $0.628 in the twelfth),
  from AWS's own price list for Singapore (fetched 2026-12-13) with no free tier applied; 60 cents of it are the
  four alarms' six metrics, which CloudWatch's first 10 alarm metrics in an account make
  free (3 cents without them). A daily silver rebuild
  from a PC and 300 Athena queries a month bring it to $1.19 and $1.76 ($1.11 and $1.40
  inside the free 100 GB of transfer); the biggest line after the alarms is Athena considering partitions
  that don't exist yet (an assumed S3 LIST each). Details and assumptions:
  [`docs/aws-cost-estimate.md`](aws-cost-estimate.md).
- **256 MB for the Lambda: half the init time of 128 MB, for a fraction of a cent.** The
  handler's process peaks at 51.3 MiB, but Lambda's CPU grows with memory. Emulating 256 MB's
  share of a CPU (`docker --cpus 0.1447` on AWS's Lambda image, on this PC's CPU, not AWS's),
  a cold start was 0.81 to 0.91 s of init and a 2.4 to 3.5 s first invocation (three BMKG
  feeds and 7 days of USGS into MinIO), 3.3 to 4.4 s in all; at 128 MB, 1.75 to 1.86 s and
  4.0 to 4.2 s, 5.8 to 6.0 s in all ([`lambda-s11.log`](results/lambda-s11.log)).
  128 MB would bill fewer GB-seconds
  (0.76 against 1.09 for the slowest cold start, about $0.004 a month less); for an hourly
  poll either is fine, so the Lambda uses the faster 256 MB. A fetch past USGS's
  20,000-event limit peaks higher, at 112.4 MiB offline, about 142 to 150 if the cut falls
  badly ([bronze](bronze.md)).
- **Checks:** `terraform fmt`, `terraform validate`, `tflint` with the AWS ruleset on the
  root and every module (no findings), and 7 `terraform test` runs against a mocked AWS
  provider, which check what the modules build: public access blocked and plain HTTP denied
  on every bucket, the lifecycle rules and which buckets keep old versions, every IAM policy
  compared whole (an ingest role that can only put objects into bronze and write its own
  logs, a pipeline policy that reads bronze, rewrites silver and puts gold's marts, a query
  policy limited to silver's events, the gold bucket (read only) and the results bucket),
  each schedule's rule, event and permission, the memory, timeout and retries, each
  alarm's metric, function or rule, statistic, unit, threshold, window, missing-data rule
  and the topic it notifies (a topic with no KMS key, and an email only when `alarm_email`
  is set), the Glue
  tables' locations, format, columns, partition types and projection, and the wiring between modules
  (the Lambda writes bronze, Athena reads silver and gold and writes results). To see that the checks have teeth, `scripts/mutate_infra.py` plants
  97 bugs one at a time (wider permissions, a module given the wrong bucket, a lost
  condition, an hourly schedule made daily, an alarm on the wrong metric or rule, ...): 96
  fail a test; the one left is the projection's year range, a setting
  ([`mutations-s11.txt`](results/mutations-s11.txt), re-run 2026-12-12 with 8 bugs for
  gold's tables and 2026-12-13 with 37 for the alarms, then 4 more for their second
  dimension set and its sum, all caught; the tests missed 2 of gold's, a table's column types and a table left with one
  column, until they compared each table's columns with `gold_columns.json`). Two reviews got there: the first
  version of the tests let 13 of 14 of a reviewer's mutations through, the second missed the
  root's wiring. CI runs all of it, plus the plan, on every push to `main` and every pull
  request; `make infra-check` locally (7 to 8.5 s).
