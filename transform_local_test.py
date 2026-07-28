"""
LOCAL TEST HARNESS — not the Glue job itself.

Runs the exact same transform logic as transform.py, but reads three
specific local files (paths you provide) instead of S3, and writes CSV
(not Parquet) so you can open the output directly and eyeball it before
trusting the real Glue job.

Setup:
    pip install pandas pyarrow

All arguments are just filenames (or a folder name for --output-dir) —
they get joined onto BASE_PATH below, since all three source files and
the output folder live under the same parent directory. Defaults are
already set to your actual filenames, so if nothing's changed you can
just run:

    python transform_local_test.py

To override any one of them (e.g. a different month's file), pass just
the filename — no need to retype the shared base path:

    python transform_local_test.py --pbj "PBJ_Daily_Nurse_Staffing_Q3_2024.csv"

Output lands in <BASE_PATH>\\Test_Output_Files as three CSVs —
provider_info.csv, snf_qrp_readmission.csv, and pbj_nurse_staffing.csv
(the last one keeps year_qtr and state as visible columns rather than
splitting into partition folders, so you can manually check the
partition values are sane in one file instead of hunting through many
small ones).
"""

import argparse
import os

import pandas as pd

BASE_PATH = r"C:\Users\ronkn\Dropbox\Data Engineering Academy\Projects\End-to-End Projects\Healthcare Metrics E2E\Source Files\Selected Source Files"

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

READMISSION_MEASURE_CODE = "S_004_01_PPR_PD_RSRR"  # kept for reference; no longer filters SNF QRP


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--pbj", default="PBJ_Daily_Nurse_Staffing_Q2_2024.csv",
        help="Filename of the PBJ master CSV, relative to BASE_PATH",
    )
    parser.add_argument(
        "--provider-info", default="NH_ProviderInfo_Oct2024.csv",
        help="Filename of the NH_ProviderInfo CSV, relative to BASE_PATH",
    )
    parser.add_argument(
        "--snf-qrp",
        default="Skilled_Nursing_Facility_Quality_Reporting_Program_Provider_Data_Oct2024.csv",
        help="Filename of the SNF QRP Provider Data CSV, relative to BASE_PATH",
    )
    parser.add_argument(
        "--output-dir", default="Test_Output_Files",
        help="Output folder name, relative to BASE_PATH",
    )
    args = parser.parse_args()

    # Each value is resolved against BASE_PATH unless it's already an
    # absolute path (os.path.join ignores BASE_PATH if the second part
    # is absolute) — so you can always override with a full path too.
    args.pbj = os.path.join(BASE_PATH, args.pbj)
    args.provider_info = os.path.join(BASE_PATH, args.provider_info)
    args.snf_qrp = os.path.join(BASE_PATH, args.snf_qrp)
    args.output_dir = os.path.join(BASE_PATH, args.output_dir)
    return args


def read_csv_file(path, id_column=None):
    """Same BOM handling as the real Glue script — reads one specific
    file, no folder scanning or filename pattern matching involved.

    id_column, if given, is forced to string dtype on read. Without
    this, pandas has to guess the column's type by scanning chunks,
    and CCN/PROVNUM columns that mix purely-numeric and alphanumeric
    values across chunks trigger a DtypeWarning — forcing str avoids
    the guesswork rather than just silencing the warning.

    Falls back to Windows-1252 if UTF-8 decoding fails — common in
    CMS-exported CSVs, which often contain smart-quote characters
    (e.g. apostrophes in facility names) saved in that legacy encoding
    rather than true UTF-8, even when the file otherwise looks fine."""
    dtype = {id_column: str} if id_column else None
    try:
        return pd.read_csv(path, encoding="utf-8-sig", dtype=dtype)
    except UnicodeDecodeError:
        print(f"UTF-8 decode failed for {os.path.basename(path)}, "
              f"retrying as cp1252 (Windows-1252).")
        return pd.read_csv(path, encoding="cp1252", dtype=dtype)


def zero_pad_ccn(series):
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


def write_csv(df, output_dir, filename):
    os.makedirs(output_dir, exist_ok=True)
    dest = os.path.join(output_dir, filename)
    df.to_csv(dest, index=False)
    print(f"Wrote {dest} ({len(df)} rows)")


def load_provider_info(path):
    """Keeps nearly the entire file now (only genuinely redundant identity
    columns dropped, per PROVIDER_INFO_DROP_COLUMNS) to preserve optionality
    for metrics not yet confirmed, per the "preserve distinct data" decision."""
    df = read_csv_file(path, id_column="CMS Certification Number (CCN)")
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


def load_pbj(path):
    df = read_csv_file(path, id_column="PROVNUM")
    df = df.rename(columns={"PROVNUM": "ccn"})
    df["ccn"] = zero_pad_ccn(df["ccn"])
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


def load_snf_qrp_readmission(path):
    """Keeps every measure code and every column now, per the "intake all
    SNF QRP for now" decision — no longer filtered to just the readmission
    measure. Function name kept as-is for now to minimize churn elsewhere;
    worth renaming to load_snf_qrp() once this settles."""
    df = read_csv_file(path, id_column="CMS Certification Number (CCN)")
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
    args = parse_args()

    provider_info = load_provider_info(args.provider_info)
    pbj = load_pbj(args.pbj)
    snf_qrp = load_snf_qrp_readmission(args.snf_qrp)

    # No join here — provider_info and pbj stay as separate, independent
    # tables (silver-layer entities), same treatment as SNF QRP. Joining
    # provider_info's ~85 columns onto every one of PBJ's 1.3M daily rows
    # multiplied a modest CSV into 900MB+, almost entirely duplicating
    # facility-level attributes that don't change day to day. The join
    # (for certified_beds specifically) belongs at the aggregate/Athena
    # step, only for the metrics that actually need it — not baked into
    # every row permanently. PBJ already carries its own state column,
    # so nothing about state grouping was lost by removing this.

    write_csv(provider_info, args.output_dir, "provider_info.csv")
    write_csv(snf_qrp, args.output_dir, "snf_qrp_all_measures.csv")
    write_csv(pbj, args.output_dir, "pbj_nurse_staffing.csv")

    print("\n--- Quick sanity checks ---")
    print(f"PBJ rows: {len(pbj)}")
    print(f"year_qtr values found: {sorted(pbj['year_qtr'].dropna().unique())}")
    print(f"NaT WorkDate count (bad date parse if > 0): "
          f"{pbj['WorkDate'].isna().sum()}")
    print(f"Provider Info columns kept: {len(provider_info.columns)}")
    print(f"SNF QRP rows kept (all measures): {len(snf_qrp)}")
    print(f"SNF QRP distinct measure codes: {snf_qrp['measure_code'].nunique()}")
    print(f"SNF QRP scores nulled by footnote: {snf_qrp['score_numeric'].isna().sum()} "
          f"(includes both real footnotes and non-numeric category scores)")
    print(f"Provider/SNF QRP same CCN set: "
          f"{set(provider_info['ccn']) == set(snf_qrp['ccn'].unique())}")
    print(f"PBJ distinct CCNs not in Provider Info (join-time check, informational only): "
          f"{len(set(pbj['ccn']) - set(provider_info['ccn']))}")


if __name__ == "__main__":
    main()
