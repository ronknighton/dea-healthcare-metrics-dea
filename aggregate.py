"""
Glue Python Shell job: aggregate

Runs the 7 validated CTAS statements (metric 6 has no table of its own —
it's metric 5's output sorted at dashboard render time) against Athena,
computing the confirmed metrics from processed/ into marts/.

Checks processed/'s freshness against a build marker in SSM Parameter
Store before doing any real work — the Glue Workflow always fires this
job on schedule regardless of whether transform actually rebuilt
anything, so this skips the expensive Athena rebuild on a no-op day
rather than dropping and recreating all 7 tables for identical output.

Each metric's table is dropped (catalog entry) and its S3 files deleted
(the data itself) before being recreated — DROP TABLE only removes the
catalog entry, not the underlying Parquet files, and CTAS errors if a
table with that name already exists.

Required job parameters:
    --S3_BUCKET            e.g. dea-healthcare-metrics
    --BUILD_MARKER_PARAM   e.g. /dea-healthcare-metrics/last-aggregate-build

Required job detail (set in the Glue console, not as an argument):
    --additional-python-modules   (none needed — boto3 is preinstalled)
"""

import sys
import time

import boto3
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["S3_BUCKET", "BUILD_MARKER_PARAM"])
S3_BUCKET = args["S3_BUCKET"]
BUILD_MARKER_PARAM = args["BUILD_MARKER_PARAM"]

RAW_DATABASE = "dea_healthcare_metrics"
MARTS_DATABASE = "marts"
ATHENA_WORKGROUP = "primary"
ATHENA_RESULTS_LOCATION = f"s3://{S3_BUCKET}/athena-results/"
POLL_SECONDS = 3
MAX_WAIT_SECONDS = 600  # 10 min per query — generous given tiny data volume

athena_client = boto3.client("athena")
s3_client = boto3.client("s3")
ssm_client = boto3.client("ssm")


def get_max_modified_time(prefix):
    """Returns the most recent LastModified timestamp (as an ISO string)
    across every object under prefix, or None if the prefix is empty."""
    max_time = None
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if max_time is None or obj["LastModified"] > max_time:
                max_time = obj["LastModified"]
    return max_time.isoformat() if max_time else None


def get_build_marker():
    try:
        param = ssm_client.get_parameter(Name=BUILD_MARKER_PARAM)
        return param["Parameter"]["Value"]
    except ssm_client.exceptions.ParameterNotFound:
        return None


def update_build_marker(timestamp):
    ssm_client.put_parameter(
        Name=BUILD_MARKER_PARAM, Value=timestamp, Type="String", Overwrite=True,
    )

# ---------------------------------------------------------------------------
# The 7 validated metric queries. Metric 6 (lowest staffing vs. patient
# load) intentionally has no entry — it's metric 5's table, sorted
# ascending at dashboard render time, not a separate CTAS.
# ---------------------------------------------------------------------------
METRICS = [
    {
        "table": "nurse_hours_per_patient_day",
        "select_sql": """
            SELECT ccn, state, year_qtr,
              SUM(Hrs_RN + Hrs_LPN + Hrs_CNA) / NULLIF(SUM(MDScensus), 0) AS nurse_hours_per_patient_day
            FROM dea_healthcare_metrics.pbj_nurse_staffing
            GROUP BY ccn, state, year_qtr
        """,
    },
    {
        "table": "total_hours_by_month",
        "select_sql": """
            SELECT ccn, state, date_trunc('month', WorkDate) AS month,
              SUM(Hrs_RN+Hrs_LPN+Hrs_CNA+Hrs_RNDON+Hrs_RNadmin+Hrs_LPNadmin+Hrs_NAtrn+Hrs_MedAide) AS total_hours
            FROM dea_healthcare_metrics.pbj_nurse_staffing
            GROUP BY ccn, state, date_trunc('month', WorkDate)
        """,
    },
    {
        "table": "occupancy_trend",
        "select_sql": """
            SELECT p.ccn, p.state, date_trunc('month', p.WorkDate) AS month,
              AVG(p.MDScensus / NULLIF(CAST(pi.certified_beds AS DOUBLE), 0)) AS occupancy_rate
            FROM dea_healthcare_metrics.pbj_nurse_staffing p
            JOIN dea_healthcare_metrics.provider_info pi ON p.ccn = pi.ccn
            GROUP BY p.ccn, p.state, date_trunc('month', p.WorkDate)
        """,
    },
    {
        "table": "bed_utilization",
        "select_sql": """
            SELECT p.ccn, p.state,
              AVG(p.MDScensus / NULLIF(CAST(pi.certified_beds AS DOUBLE), 0)) AS bed_utilization
            FROM dea_healthcare_metrics.pbj_nurse_staffing p
            JOIN dea_healthcare_metrics.provider_info pi ON p.ccn = pi.ccn
            GROUP BY p.ccn, p.state
        """,
    },
    {
        "table": "staffing_vs_occupancy",
        "select_sql": """
            SELECT p.ccn, p.state, date_trunc('month', p.WorkDate) AS month,
              SUM(p.Hrs_RN+p.Hrs_LPN+p.Hrs_CNA)/NULLIF(SUM(p.MDScensus),0) AS nurse_hours_per_patient_day,
              AVG(p.MDScensus / NULLIF(CAST(pi.certified_beds AS DOUBLE), 0)) AS occupancy_rate
            FROM dea_healthcare_metrics.pbj_nurse_staffing p
            JOIN dea_healthcare_metrics.provider_info pi ON p.ccn = pi.ccn
            GROUP BY p.ccn, p.state, date_trunc('month', p.WorkDate)
        """,
    },
    {
        "table": "staffing_vs_readmission",
        "select_sql": """
            SELECT p.ccn,
              SUM(p.Hrs_RN+p.Hrs_LPN+p.Hrs_CNA)/NULLIF(SUM(p.MDScensus),0) AS nurse_hours_per_patient_day,
              s.score_numeric AS readmission_rate
            FROM dea_healthcare_metrics.pbj_nurse_staffing p
            JOIN dea_healthcare_metrics.snf_qrp s
              ON p.ccn = s.ccn AND s.measure_code = 'S_004_01_PPR_PD_RSRR'
            GROUP BY p.ccn, s.score_numeric
        """,
    },
    {
        "table": "permanent_vs_contract",
        "select_sql": """
            SELECT ccn, state,
              SUM(Hrs_RN_emp+Hrs_LPN_emp+Hrs_CNA_emp+Hrs_RNDON_emp+Hrs_RNadmin_emp+Hrs_LPNadmin_emp+Hrs_NAtrn_emp+Hrs_MedAide_emp) AS permanent_hours,
              SUM(Hrs_RN_ctr+Hrs_LPN_ctr+Hrs_CNA_ctr+Hrs_RNDON_ctr+Hrs_RNadmin_ctr+Hrs_LPNadmin_ctr+Hrs_NAtrn_ctr+Hrs_MedAide_ctr) AS contract_hours
            FROM dea_healthcare_metrics.pbj_nurse_staffing
            GROUP BY ccn, state
        """,
    },
]


def run_athena_query(sql, database=RAW_DATABASE):
    """Starts an Athena query and blocks until it succeeds or fails.
    Raises with Athena's own error message on failure, rather than
    letting the job continue against a partially-built marts/."""
    response = athena_client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": ATHENA_RESULTS_LOCATION},
        WorkGroup=ATHENA_WORKGROUP,
    )
    query_id = response["QueryExecutionId"]

    elapsed = 0
    while elapsed < MAX_WAIT_SECONDS:
        result = athena_client.get_query_execution(QueryExecutionId=query_id)
        state = result["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            return query_id
        if state in ("FAILED", "CANCELLED"):
            reason = result["QueryExecution"]["Status"].get("StateChangeReason", "unknown")
            raise RuntimeError(f"Athena query {query_id} {state}: {reason}\nSQL: {sql}")
        time.sleep(POLL_SECONDS)
        elapsed += POLL_SECONDS

    raise TimeoutError(f"Athena query {query_id} did not finish within {MAX_WAIT_SECONDS}s")


def delete_s3_prefix(prefix):
    """Deletes every object under a prefix. Needed because DROP TABLE
    only removes the Glue Catalog entry, not the underlying Parquet
    files — confirmed the hard way earlier in this build."""
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3_client.delete_objects(Bucket=S3_BUCKET, Delete={"Objects": keys})


def rebuild_metric_table(table, select_sql):
    print(f"Rebuilding marts.{table}...")

    run_athena_query(f"DROP TABLE IF EXISTS {MARTS_DATABASE}.{table}", database=MARTS_DATABASE)
    delete_s3_prefix(f"marts/{table}/")

    create_sql = f"""
        CREATE TABLE {MARTS_DATABASE}.{table}
        WITH (external_location='s3://{S3_BUCKET}/marts/{table}/', format='PARQUET') AS
        {select_sql}
    """
    run_athena_query(create_sql, database=MARTS_DATABASE)
    print(f"  Done: marts.{table}")


def main():
    processed_last_modified = get_max_modified_time("processed/")
    build_marker = get_build_marker()

    if processed_last_modified is None:
        raise FileNotFoundError("processed/ is empty — nothing to aggregate yet.")

    if build_marker is not None and processed_last_modified <= build_marker:
        print(f"processed/ unchanged since last build ({build_marker}). "
              f"Skipping rebuild — this run did no real work.")
        return

    print(f"processed/ changed (latest: {processed_last_modified}, "
          f"last build: {build_marker}). Proceeding with full rebuild.")

    for metric in METRICS:
        rebuild_metric_table(metric["table"], metric["select_sql"])

    update_build_marker(processed_last_modified)
    print(f"\nAll {len(METRICS)} metric tables rebuilt. Build marker updated.")


if __name__ == "__main__":
    main()
