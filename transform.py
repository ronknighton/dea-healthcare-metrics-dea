"""
Glue Python Shell job: transform

Reads all raw/ CSVs across every ingestion-date partition, cleans and
types them, joins PBJ staffing to Provider Info for certified bed count,
and writes three cleaned Parquet outputs to processed/. Per the
"preserve distinct data" decision, this keeps nearly all of Provider
Info's columns and all of SNF QRP's measure codes, rather than narrowing
to only the fields the 8 confirmed metrics currently use — trading a
larger processed/ footprint for not having to revisit the extract/
transform layers every time a new metric gets added.

Per the design doc's documented tradeoff: this fully rebuilds processed/
from all of raw/ on every run rather than doing partition-level upserts,
since total data volume is well under 500 MB. To avoid doing that full
rebuild on days when nothing in raw/ actually changed (the Glue Workflow
always fires this job on schedule, regardless of whether extract found
anything new), this checks raw/'s freshness against a marker in SSM
Parameter Store before doing any real work — Option A from the "how
would you avoid running the whole sequence for no reason" discussion:
the job still runs and reports success either way, it just skips the
expensive read/clean/write work on a no-op day rather than never
starting at all (that would require Step Functions branching on
extract's output, not just a Glue trigger watching success/failure).

Required job parameters:
    --S3_BUCKET               e.g. dea-healthcare-metrics
    --BUILD_MARKER_PARAM      e.g. /dea-healthcare-metrics/last-transform-build

Required job detail (set in the Glue console, not as an argument):
    --additional-python-modules   pandas,pyarrow
"""

import sys
import io

import boto3
import pandas as pd
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["S3_BUCKET", "BUILD_MARKER_PARAM"])
S3_BUCKET = args["S3_BUCKET"]
BUILD_MARKER_PARAM = args["BUILD_MARKER_PARAM"]

s3_client = boto3.client("s3")
ssm_client = boto3.client("ssm")

# ---------------------------------------------------------------------------
# CONFIG — kept as clearly separated constants for now rather than an
# external file, to avoid the added operational cost (uploading a config
# file to S3, a new IAM read permission, independent versioning) before
# the core pipeline is stable. Structured so migrating to JSON/YAML later
# is a copy-paste of this section, not a rewrite of the logic around it.
# ---------------------------------------------------------------------------

# Genuinely redundant/identifying columns with no analytical value for any
# confirmed metric — everything else in NH_ProviderInfo is kept.
PROVIDER_INFO_DROP_COLUMNS = [
    "Provider Name", "Legal Business Name", "Provider Address", "City/Town",
    "Telephone Number", "County/Parish", "Provider SSA County Code", "Location",
]

# (value_column, footnote_column) pairs — wherever the footnote is populated,
# the value is nulled rather than aggregated as a real number, since a
# footnote code means "too small to report" / "not submitted" / etc.,
# not an actual measurement. Confirmed via sample data that these footnote
# columns are genuinely blank (not a "-" sentinel like SNF QRP) when unused.
PROVIDER_INFO_FOOTNOTE_PAIRS = [
    ("Average Number of Residents per Day", "Average Number of Residents per Day Footnote"),
    ("Overall Rating", "Overall Rating Footnote"),
    ("Health Inspection Rating", "Health Inspection Rating Footnote"),
    ("QM Rating", "QM Rating Footnote"),
    ("Long-Stay QM Rating", "Long-Stay QM Rating Footnote"),
    ("Short-Stay QM Rating", "Short-Stay QM Rating Footnote"),
    ("Staffing Rating", "Staffing Rating Footnote"),
    ("Total nursing staff turnover", "Total nursing staff turnover footnote"),
    ("Registered Nurse turnover", "Registered Nurse turnover footnote"),
    ("Number of administrators who have left the nursing home", "Administrator turnover footnote"),
    ("Reported Physical Therapist Staffing Hours per Resident Per Day", "Physical Therapist Staffing Footnote"),
    ("Latitude", "Geocoding Footnote"),
    ("Longitude", "Geocoding Footnote"),
]

# ASSUMPTION, not verified against fuller CMS technical docs: the dictionary
# doesn't state a precise 1:1 mapping for "Reported Staffing Footnote" — it
# sits positionally before this block of five related columns. Treated here
# as one shared footnote applying to all five. Worth confirming later if
# these specific fields end up feeding a metric directly.
PROVIDER_INFO_SHARED_FOOTNOTE = "Reported Staffing Footnote"
PROVIDER_INFO_SHARED_FOOTNOTE_APPLIES_TO = [
    "Reported Nurse Aide Staffing Hours per Resident per Day",
    "Reported LPN Staffing Hours per Resident per Day",
    "Reported RN Staffing Hours per Resident per Day",
    "Reported Licensed Staffing Hours per Resident per Day",
    "Reported Total Nurse Staffing Hours per Resident per Day",
]


def get_max_modified_time(prefix):
    """Returns the most recent LastModified timestamp (as an ISO string)
    across every object under prefix, or None if the prefix is empty.
    A cheap metadata-only scan — no object bodies are read."""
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
        return None  # first run — treat as "always rebuild"


def update_build_marker(timestamp):
    ssm_client.put_parameter(
        Name=BUILD_MARKER_PARAM, Value=timestamp, Type="String", Overwrite=True,
    )


def list_csv_keys(prefix):
    keys = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                keys.append(obj["Key"])
    return keys


def read_all_csvs(prefix, id_column=None):
    """Reads every CSV across every dt= partition under prefix and
    concatenates them. Supports the full-rebuild-from-raw approach.

    id_column, if given, is forced to string dtype on read, avoiding a
    DtypeWarning from pandas guessing the type of a column that mixes
    purely-numeric and alphanumeric CCN/PROVNUM values across chunks.

    encoding="utf-8-sig" strips the UTF-8 byte-order-mark these files
    are saved with (confirmed via sample rows) — without it, the first
    column's name gets a hidden \ufeff prefix and every rename() lookup
    on that column silently fails to match.

    Falls back to Windows-1252 if UTF-8 decoding fails partway through
    a file — confirmed against the full PBJ file, which contains
    smart-quote characters (e.g. apostrophes in facility names) saved
    in that legacy encoding despite the file otherwise looking like
    UTF-8 in its first rows."""
    dtype = {id_column: str} if id_column else None
    keys = list_csv_keys(prefix)
    if not keys:
        raise FileNotFoundError(f"No CSVs found under raw/{prefix}")
    frames = []
    for key in keys:
        obj = s3_client.get_object(Bucket=S3_BUCKET, Key=key)
        body = obj["Body"].read()
        try:
            frames.append(pd.read_csv(io.BytesIO(body), encoding="utf-8-sig", dtype=dtype))
        except UnicodeDecodeError:
            print(f"UTF-8 decode failed for {key}, retrying as cp1252.")
            frames.append(pd.read_csv(io.BytesIO(body), encoding="cp1252", dtype=dtype))
    return pd.concat(frames, ignore_index=True)


def zero_pad_ccn(series):
    """CCN/PROVNUM is documented as Text(6), but confirmed via sample
    rows that leading zeros are stripped in the actual files (the
    dictionary's own intro warns about this Excel behavior). Restore
    the padding so joins are robust regardless of a facility's natural
    ID length."""
    return series.astype(str).str.strip().str.zfill(6)


def apply_footnote_nulling(df, pairs, shared_footnote=None, shared_applies_to=None):
    """Nulls each value column wherever its paired footnote column is
    populated (not NaN and not empty string).

    Explicitly checks both column names exist before touching anything —
    pandas' df.loc[...] = None silently CREATES a new column if the name
    doesn't match an existing one exactly, rather than raising an error.
    That's exactly how a one-character capitalization typo in this config
    once produced a phantom near-duplicate column that only surfaced much
    later as a Glue Catalog "duplicate columns" error — this guard makes
    that class of typo fail immediately and loudly instead."""
    for value_col, footnote_col in pairs:
        missing = [c for c in (value_col, footnote_col) if c not in df.columns]
        if missing:
            raise KeyError(
                f"apply_footnote_nulling: column(s) not found in dataframe: {missing}. "
                f"Check PROVIDER_INFO_FOOTNOTE_PAIRS for a typo against the real header."
            )
        has_footnote = df[footnote_col].notna() & (df[footnote_col] != "")
        df.loc[has_footnote, value_col] = None

    if shared_footnote and shared_applies_to:
        missing = [c for c in [shared_footnote, *shared_applies_to] if c not in df.columns]
        if missing:
            raise KeyError(
                f"apply_footnote_nulling: shared-footnote column(s) not found: {missing}."
            )
        has_footnote = df[shared_footnote].notna() & (df[shared_footnote] != "")
        for value_col in shared_applies_to:
            df.loc[has_footnote, value_col] = None

    return df


def write_parquet(df, dest_key):
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine="pyarrow", index=False)
    buffer.seek(0)
    s3_client.put_object(Bucket=S3_BUCKET, Key=dest_key, Body=buffer.getvalue())
    print(f"Wrote s3://{S3_BUCKET}/{dest_key} ({len(df)} rows)")


def load_provider_info():
    """Keeps nearly the entire file now (only genuinely redundant identity
    columns dropped, per PROVIDER_INFO_DROP_COLUMNS) to preserve optionality
    for metrics not yet confirmed, per the "preserve distinct data" decision."""
    df = read_all_csvs("raw/nh_provider_info/", id_column="CMS Certification Number (CCN)")
    df = df.rename(columns={
        "CMS Certification Number (CCN)": "ccn",
        "State": "state",
        "Number of Certified Beds": "certified_beds",
    })
    df["ccn"] = zero_pad_ccn(df["ccn"])
    df = df.drop_duplicates(subset="ccn", keep="last")

    df = apply_footnote_nulling(
        df, PROVIDER_INFO_FOOTNOTE_PAIRS,
        PROVIDER_INFO_SHARED_FOOTNOTE, PROVIDER_INFO_SHARED_FOOTNOTE_APPLIES_TO,
    )

    drop_cols = [c for c in PROVIDER_INFO_DROP_COLUMNS if c in df.columns]
    return df.drop(columns=drop_cols)


def load_pbj():
    df = read_all_csvs("raw/pbj_nurse_staffing/", id_column="PROVNUM")
    df = df.rename(columns={"PROVNUM": "ccn"})
    df["ccn"] = zero_pad_ccn(df["ccn"])
    # Confirmed via sample rows: WorkDate is YYYYMMDD (e.g. 20240401),
    # not a slash-delimited date — this was wrong in the first draft.
    df["WorkDate"] = pd.to_datetime(df["WorkDate"], format="%Y%m%d", errors="coerce")
    df["year_qtr"] = df["WorkDate"].dt.to_period("Q").astype(str)
    df = df.drop_duplicates(subset=["ccn", "WorkDate"], keep="last")

    keep_cols = [
        "ccn", "PROVNAME", "STATE", "WorkDate", "year_qtr", "MDScensus",
        "Hrs_RN", "Hrs_RN_emp", "Hrs_RN_ctr",
        "Hrs_LPN", "Hrs_LPN_emp", "Hrs_LPN_ctr",
        "Hrs_CNA", "Hrs_CNA_emp", "Hrs_CNA_ctr",
        "Hrs_RNDON", "Hrs_RNDON_emp", "Hrs_RNDON_ctr",
        "Hrs_RNadmin", "Hrs_RNadmin_emp", "Hrs_RNadmin_ctr",
        "Hrs_LPNadmin", "Hrs_LPNadmin_emp", "Hrs_LPNadmin_ctr",
        "Hrs_NAtrn", "Hrs_NAtrn_emp", "Hrs_NAtrn_ctr",
        "Hrs_MedAide", "Hrs_MedAide_emp", "Hrs_MedAide_ctr",
    ]
    df = df[keep_cols].rename(columns={"STATE": "state"})
    return df


def load_snf_qrp_readmission():
    """Keeps every measure code and every column now, per the "intake all
    SNF QRP for now" decision — no longer filtered to just the readmission
    measure. Function name kept as-is for now to minimize churn elsewhere;
    worth renaming to load_snf_qrp() once this settles."""
    df = read_all_csvs("raw/snf_qrp_provider_data/", id_column="CMS Certification Number (CCN)")
    df = df.rename(columns={
        "CMS Certification Number (CCN)": "ccn",
        "Measure Code": "measure_code",
        "Score": "score",
        "Footnote": "footnote",
    })
    df["ccn"] = zero_pad_ccn(df["ccn"])

    # Footnote sentinel here is the literal string "-", confirmed via
    # sample data — different from NH_ProviderInfo's blank-when-unused
    # convention, so this stays a separate check rather than reusing
    # apply_footnote_nulling above.
    numeric_score = pd.to_numeric(df["score"], errors="coerce")
    has_real_footnote = df["footnote"].notna() & (df["footnote"] != "-")
    df["score_numeric"] = numeric_score.where(~has_real_footnote, None)

    return df


def main():
    raw_last_modified = get_max_modified_time("raw/")
    build_marker = get_build_marker()

    if raw_last_modified is None:
        raise FileNotFoundError("raw/ is empty — nothing to transform yet.")

    if build_marker is not None and raw_last_modified <= build_marker:
        print(f"raw/ unchanged since last build ({build_marker}). "
              f"Skipping rebuild — this run did no real work.")
        return

    print(f"raw/ changed (latest: {raw_last_modified}, last build: {build_marker}). "
          f"Proceeding with full rebuild.")

    provider_info = load_provider_info()
    pbj = load_pbj()
    snf_qrp = load_snf_qrp_readmission()

    # No join here — provider_info and pbj stay as separate, independent
    # tables (silver-layer entities), same treatment as SNF QRP. Joining
    # provider_info's ~85 columns onto every one of PBJ's 1.3M daily rows
    # would multiply a modest dataset into 900MB+, almost entirely
    # duplicating facility-level attributes that don't change day to day.
    # The join (for certified_beds specifically) belongs at the
    # aggregate/Athena step, only for the metrics that actually need it —
    # not baked into every row permanently. PBJ already carries its own
    # state column, so nothing about state grouping is lost here.

    write_parquet(provider_info, "processed/provider_info/provider_info.parquet")
    write_parquet(snf_qrp, "processed/snf_qrp/snf_qrp_all_measures.parquet")

    # Partitioned by year_qtr only — not state. The confirmed metrics all
    # GROUP BY state across every state at once rather than filtering to
    # one, so per-state partition pruning wasn't buying anything, and at
    # this data volume (~200MB) per-state files were small enough that
    # per-file scan overhead likely outweighed any pruning benefit anyway.
    # year_qtr partitioning stays, since that's what lets future quarters
    # (Q3, Q4, etc.) get added as new partitions without touching existing
    # ones — the genuinely load-bearing reason to partition here.
    #
    # year_qtr is dropped from the written data itself (not just used to
    # build the folder path) — a crawler infers it twice otherwise, once
    # as a partition column from the S3 path and once as a regular column
    # from the file's own embedded schema, which Athena rejects as a
    # duplicate column in the table descriptor.
    for year_qtr, group in pbj.groupby("year_qtr"):
        dest_key = f"processed/pbj_nurse_staffing/year_qtr={year_qtr}/data.parquet"
        write_parquet(group.drop(columns=["year_qtr"]), dest_key)

    update_build_marker(raw_last_modified)
    print("Build marker updated.")


if __name__ == "__main__":
    main()
