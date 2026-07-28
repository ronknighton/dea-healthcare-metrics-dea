# Healthcare Metrics Project — Build Sequence

The exact order this project was actually built in, start to finish. Each step names the code file it produced or depended on, and points to `iam_roles_and_policies.md` rather than repeating role/policy detail here. Written as a rebuild reference — if this pipeline had to be recreated from scratch in a new account, this is the order to follow.

## Phase 0 — Scope and design

1. Reconciled the source file count discrepancy (brief said 15, Drive folder had 20, dictionary listed 27) against Table 1 of `NH_Data_Dictionary.pdf`.
2. Ran a metric-to-file feasibility pass across the full 22-item requested metric list, narrowing to 8 supported metrics needing 3 of the 21 source files.
3. Produced the solution design doc (`Healthcare_Metrics_Solution_Design.docx`) — architecture, cost table, alternatives considered.

No code, no AWS resources yet.

## Phase 1 — AWS foundation

4. Created S3 bucket `dea-healthcare-metrics` with `raw/`, `processed/`, `marts/`, `athena-results/` prefixes.
5. Created the Secrets Manager secret container `dea_healthcare_google_auth` (type: Other, key/value pairs `client_id`/`client_secret`/`refresh_token`), left as placeholders at this point.
6. Created IAM role `dea-healthcare-metrics-glue-raw` (empty at first — trust policy auto-populated for the Glue service).
7. Created and attached the four policies covering this role's needs, in this order as gaps were discovered: `dea-healthcare-metrics-glue-raw-write`, `dea-healthcare-metrics-secrets-read`, `dea-healthcare-metrics-ssm-checkpoint`, and later `dea-healthcare-metrics-glue-script-read` (added after a 403 error on the first job run). Full detail: `iam_roles_and_policies.md`.

## Phase 2 — Google OAuth credentials

8. Google Cloud Console → created OAuth client, application type **Desktop app** (not Web application — Desktop app skips the redirect-URI configuration entirely, since the consent flow runs locally rather than through any AWS-side URL).
9. Downloaded the resulting `client_secret.json`; regenerated the client secret once after it was accidentally exposed in plaintext, and updated Secrets Manager to match.
10. Copied `client_id`/`client_secret` into the Secrets Manager secret from step 5.
11. Set up a local Python virtual environment, ran `get_refresh_token.py` — a one-time local script that opens the OAuth consent flow in a browser and prints the resulting refresh token.
12. Copied the printed `refresh_token` into Secrets Manager, completing the secret (all three values now real, not placeholders).

`get_refresh_token.py` is never deployed anywhere — its only job was producing this one value.

## Phase 3 — Extract jobs

13. Wrote `extract_master.py` — checks the SSM checkpoint, calls the Drive API for the single master file's `modifiedTime`, downloads and uploads to `raw/pbj_nurse_staffing/` only if changed.
14. Created Glue job `healthcare-metrics-extract-master` (Python Shell, Python 3.9, 0.0625 DPU, 15 min timeout, 0 retries), job parameters `--additional-python-modules google-api-python-client,google-auth`, `--SECRET_NAME`, `--SSM_PARAM_NAME`, `--S3_BUCKET`, `--MASTER_FILE_ID`. Attached role from Phase 1. Tested standalone — confirmed both the first-run full pull and the second-run skip-on-no-change path.
15. Wrote `extract_supporting.py` — same pattern, but scans a Drive folder rather than a single file, filtered against a hardcoded filename whitelist (only `NH_ProviderInfo` and the SNF QRP Provider Data file), advancing the checkpoint past every file scanned regardless of whitelist match.
16. Created Glue job `healthcare-metrics-extract-supporting`, same role and DPU/timeout settings, job parameter `--SUPPORTING_FOLDER_ID` replacing `--MASTER_FILE_ID`. Tested standalone the same way, plus confirmed the shared SSM checkpoint's two keys update independently without clobbering each other.

## Phase 4 — Transform

17. Created IAM role `dea-healthcare-metrics-glue-processed` and its policy (detail in the reference doc), following the same policy-first-then-attach order established by this point.
18. Wrote `transform.py` and its local test twin `transform_local_test.py` (identical transform logic, swapped I/O layer — local files and CSV output instead of S3 and Parquet, for a fast local iteration loop). Debugging happened almost entirely against the local version before ever touching Glue:
    - UTF-8 BOM stripping (`encoding="utf-8-sig"`) and a `cp1252` fallback for the full PBJ file's smart-quote characters.
    - CCN/PROVNUM zero-padding (`.str.zfill(6)`) to restore leading zeros stripped somewhere upstream.
    - `WorkDate` format corrected from an assumed `%m/%d/%Y` to the actual `%Y%m%d`, caught by checking real sample rows.
    - SNF QRP's footnote sentinel corrected from an assumed blank/NaN to the actual literal string `"-"`.
    - A one-character capitalization typo in the Provider Info footnote-pairing config, which pandas' `.loc` silently turned into a phantom duplicate column rather than an error — fixed both the typo and added an explicit existence check to the helper function so any future mismatch fails loudly instead.
    - Removed an eager join between PBJ and the widened Provider Info table that had inflated `pbj_nurse_staffing`'s output from ~200MB to 900MB+ by duplicating ~85 mostly-static columns across every daily row; PBJ and Provider Info now write as two independent tables, joined only at Athena query time.
    - Dropped the `year_qtr` column from the written Parquet data itself (while still using its value to build the partition folder path) — leaving it in both places caused a Glue Catalog "duplicate columns" error once a crawler inferred it as both a partition key and a regular column.
19. Created Glue job `healthcare-metrics-transform` (Python Shell, **1 DPU** — bumped up from the 0.0625 default after an out-of-memory kill on the full dataset, 30 min timeout), `--additional-python-modules pandas,pyarrow`, `--S3_BUCKET`. Attached the Phase 17 role. Tested standalone against the real data.

## Phase 5 — Cataloging and manual metric validation

20. Created IAM role `dea-healthcare-metrics-glue-crawler` and its read-only policy.
21. Created a Glue crawler over `processed/`, target database `dea_healthcare_metrics`. Ran it, producing three tables (`provider_info`, `snf_qrp`, `pbj_nurse_staffing`, the last correctly picking up `year_qtr` as a partition column once the duplicate-column bug above was fixed).
22. Athena console: set the query result location to `s3://dea-healthcare-metrics/athena-results/`; created the `marts` database (`CREATE DATABASE IF NOT EXISTS marts;`).
23. Manually ran and validated all 8 metric queries one at a time in the Athena console, checking row counts and spot-checking values against expectations before considering any of them correct — this is the validation pass that later got automated in Phase 6, not skipped.

## Phase 6 — Aggregate automation

24. Wrote `aggregate.py` — wraps the 7 validated CTAS statements (metric 6 needed no table of its own) in a drop-table/delete-S3-files/recreate cycle per metric, driven via `boto3`'s Athena client (`start_query_execution`/`get_query_execution` polling), not raw pandas computation.
25. Created IAM role `dea-healthcare-metrics-glue-aggregate` and its policy.
26. Created Glue job `healthcare-metrics-aggregate` (Python Shell, 1 DPU, 45 min timeout, no `--additional-python-modules` needed since `boto3` is preinstalled), `--S3_BUCKET`. Tested standalone; cross-checked all 7 automated table outputs against the manually-validated Athena numbers from Phase 5 — confirmed exact or fully-explained matches.

## Phase 7 — Freshness-check optimization ("Option A")

27. Added `/dea-healthcare-metrics/last-transform-build` and `/dea-healthcare-metrics/last-aggregate-build` SSM parameters (created implicitly on first run, not pre-provisioned).
28. Updated `transform.py` and `aggregate.py` with a guard clause: compare the latest S3 object timestamp in the relevant input prefix against the build marker, skip the expensive rebuild and exit early if nothing changed.
29. Added `dea-healthcare-metrics-transform-build-marker` and `dea-healthcare-metrics-aggregate-build-marker` policies to the respective roles.
30. Verified both jobs' skip path by running each twice in a row with no upstream changes — confirmed via CloudWatch log text and the timing gap between first and second runs (44s→12s, 1m→11s).

## Phase 8 — Orchestration

31. Created Glue Workflow `healthcare-metrics-workflow`.
32. Added a `Scheduled` trigger (`healthcare-trigger`), wired to start both `healthcare-metrics-extract-master` and `healthcare-metrics-extract-supporting`.
33. Added an `Event` trigger (Glue's current console label for the classic `CONDITIONAL` type), `healthcare-trigger-transform`, logic set to **"Start after ALL watched event"**, watching both extract jobs, starting `healthcare-metrics-transform`.
34. Added a second `Event` trigger, `healthcare-trigger-aggregate`, watching `healthcare-metrics-transform`, starting `healthcare-metrics-aggregate`.
35. Verified a fully unattended scheduled run — every node green, including the freshness-check skip path firing correctly with nobody manually starting anything.

## Phase 9 — Dashboard

36. Local Streamlit development stalled on Python 3.9.7's specific, documented Streamlit incompatibility (every release after 1.12.0 explicitly excludes that one patch version). Resolved by installing Python 3.14 and rebuilding the virtual environment (`venv-dashboard2`) against it.
37. Evaluated three hosting paths in sequence as new information surfaced: AWS App Runner (originally planned, discovered mid-project to have stopped accepting new customers), Amazon ECS Express Mode (App Runner's official replacement, but without scale-to-zero — real monthly cost estimate came in higher than initially assumed), and Amazon QuickSight (final choice — no Docker/ECR step at all, connects directly to the already-validated Athena tables).
38. QuickSight signup (new-account 30-day free trial applied). Created Athena data source `dea-healthcare-metrics-athena`, workgroup `primary`.
39. Granted QuickSight's own service role explicit S3 access to the `dea-healthcare-metrics` bucket (Manage QuickSight → Security & permissions) — required separately from Athena access, which was already enabled. Detail in `iam_roles_and_policies.md`.
40. Created 4 SPICE datasets against the `marts` namespace: `nurse_hours_per_patient_day`, `bed_utilization`, `occupancy_trend`, `staffing_vs_readmission`.
41. Built one visual per dataset — correcting the default Count aggregation to Average on every single one, a recurring QuickSight default rather than a one-off mistake.
42. Consolidated all 4 visuals, which had each opened in their own separate Analysis, into a single Analysis using QuickSight's **Import** feature (pulls an already-built visual from one Analysis into another).
43. Published the consolidated Analysis as the final dashboard.

## Companion files

- `iam_roles_and_policies.md` — every role, every policy, exact purpose.
- `extract_master.py`, `extract_supporting.py` — Glue extract jobs.
- `transform.py`, `transform_local_test.py` — Glue transform job and its local test twin.
- `aggregate.py` — Glue aggregate job.
- `get_refresh_token.py` — one-time local OAuth script, not deployed.
- `healthcare_metrics_build_log.md` — narrative account of the bugs and decisions behind each phase above, written for interview prep rather than as a rebuild reference.
