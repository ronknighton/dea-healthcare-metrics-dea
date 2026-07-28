# Healthcare Metrics Project — IAM Roles & Policies Reference

Every role used in this project, what it's attached to, and exactly why each attached policy exists. Referenced from `build_sequence.md` rather than repeated there. Account: `022868553110`, region: `us-east-1`.

## dea-healthcare-metrics-glue-raw

Used by: `healthcare-metrics-extract-master`, `healthcare-metrics-extract-supporting` (both extract jobs share this one role — same permission needs, both only ever write to `raw/`).

**dea-healthcare-metrics-glue-raw-write** — `s3:PutObject` scoped to `arn:aws:s3:::dea-healthcare-metrics/raw/*`, plus `s3:ListBucket` on the bucket itself with a `StringLike` condition restricting the prefix to `raw/*`. This is write-only, deliberately — the extract jobs never read anything back from `raw/`, so no `GetObject` was ever added here.

**dea-healthcare-metrics-secrets-read** — `secretsmanager:GetSecretValue` scoped to the one Google OAuth secret's exact ARN. Originally this was mistakenly satisfied by attaching the AWS-managed `SecretsManagerReadWrite` policy, which grants read/write to every secret in the account — replaced with this narrow custom policy once caught.

**dea-healthcare-metrics-ssm-checkpoint** — `ssm:GetParameter` and `ssm:PutParameter` scoped to `arn:aws:ssm:us-east-1:022868553110:parameter/dea-healthcare-metrics/checkpoint`. Backs the shared incremental-sync checkpoint (`master_last_synced`/`supporting_last_synced` JSON blob) both extract jobs read and update.

**dea-healthcare-metrics-glue-script-read** — `s3:GetObject` scoped to `arn:aws:s3:::aws-glue-assets-022868553110-us-east-1/scripts/*`. Added after the first job run failed with a `403 Forbidden` fetching its own script. Glue Studio auto-creates this asset bucket per account to hold uploaded job scripts — it's separate from the project's own S3 bucket, and nothing grants a Glue role access to it by default.

**AWSGlueServiceRole** (AWS-managed) — CloudWatch Logs write access plus baseline Glue-internal permissions. Without it the job still runs, but produces no log output to debug with on failure.

## dea-healthcare-metrics-glue-processed

Used by: `healthcare-metrics-transform`.

**dea-healthcare-metrics-glue-processed-rw** — four statements: `s3:GetObject` on `raw/*` (read the source CSVs), `s3:PutObject` on `processed/*` (write the cleaned Parquet output), `s3:ListBucket` scoped to both prefixes, and the same glue-assets script-read statement as the raw role (added proactively this time, having already been bitten once).

**dea-healthcare-metrics-transform-build-marker** — `ssm:GetParameter`/`PutParameter` scoped to `arn:aws:ssm:us-east-1:022868553110:parameter/dea-healthcare-metrics/last-transform-build`. Backs the freshness-check optimization added later — lets the job compare `raw/`'s latest modified timestamp against the marker and skip the expensive rebuild if nothing changed.

**AWSGlueServiceRole** (AWS-managed) — same as above, logging.

## dea-healthcare-metrics-glue-crawler

Used by: the Glue crawler that scans `processed/` and populates the `dea_healthcare_metrics` database in the Glue Data Catalog.

**dea-healthcare-metrics-glue-crawler-read** — `s3:GetObject` and `s3:ListBucket` scoped to `processed/*`. Read-only, since a crawler only inspects data, never writes it.

**AWSGlueServiceRole** (AWS-managed) — for a crawler specifically this one is load-bearing, not just nice-to-have: it's what grants `glue:CreateTable`/`UpdateTable`/`BatchCreatePartition` and similar Catalog-write actions. Without it a crawler will scan successfully and then fail to register anything, since the scoped S3 policy only covers reading the data files, not writing Catalog metadata.

## dea-healthcare-metrics-glue-aggregate

Used by: `healthcare-metrics-aggregate`.

**dea-healthcare-metrics-glue-aggregate-rw** — `s3:GetObject` on `processed/*`; `s3:PutObject`/`GetObject` on both `marts/*` and `athena-results/*` (the job drops and rewrites marts tables, and every Athena query needs somewhere to write its output/metadata); `s3:ListBucket` scoped across all three prefixes; `athena:StartQueryExecution`/`GetQueryExecution`/`GetQueryResults`/`StopQueryExecution` (drives every CTAS and DROP TABLE statement); `glue:GetTable`/`GetDatabase`/`GetPartitions` (needed for Athena to resolve table references). Athena and Glue Catalog actions use `"Resource": "*"` deliberately — these action types don't support the same resource-level ARN scoping S3 does, so the real scoping already happened via which tables/databases exist in the account, not the IAM statement itself.

**dea-healthcare-metrics-aggregate-build-marker** — same freshness-check pattern as the transform role's marker policy, scoped instead to `arn:aws:ssm:us-east-1:022868553110:parameter/dea-healthcare-metrics/last-aggregate-build`, comparing against `processed/`'s latest modified timestamp.

**AWSGlueServiceRole** (AWS-managed) — logging, same as every other role.

## QuickSight service role (not a role this project created directly)

QuickSight provisions its own managed service role automatically at account signup. It starts with **no S3 access at all** — Athena access alone isn't sufficient, since Athena still has to reach the underlying Parquet files in S3 to answer any query. This has to be granted explicitly: account menu → **Manage QuickSight** → **Security & permissions** → enable **Amazon S3** → select the `dea-healthcare-metrics` bucket specifically (not "all buckets"). **Amazon Athena** also needs to be enabled in this same panel, using the `primary` workgroup already configured for query result output (`s3://dea-healthcare-metrics/athena-results/`). Missing the S3 grant specifically produced a "User does not have permission to access the above project" SPICE import failure the first time this was set up — the Athena connection itself succeeded, since Athena was already checked, but Athena couldn't complete the underlying data read.

## Pattern used throughout

Every role follows the same shape: one AWS-managed `AWSGlueServiceRole` for the baseline logging/Catalog-write needs every Glue resource shares, plus one or more narrow, hand-written customer-managed policies scoped to exactly the S3 prefixes, Secrets Manager ARN, or SSM parameter path that specific job actually touches — never a broader AWS-managed data-access policy like `AmazonS3FullAccess`, even when a narrower policy meant hitting an avoidable permissions error first (the script-read gap, the S3-for-QuickSight gap) and fixing it after the fact rather than granting broad access upfront.
