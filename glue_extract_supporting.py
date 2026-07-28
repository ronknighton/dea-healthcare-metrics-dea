"""
Glue Python Shell job: extract_supporting

Scans the supporting-files Drive folder for changes since the last sync,
filters to just the whitelisted files needed for the 8 target metrics,
and downloads any that are new/changed into S3 raw/. Designed to run in
parallel with extract_master inside the healthcare-metrics Glue Workflow,
both gated by the same SCHEDULED trigger.

Required job parameters (set as --KEY value in the Glue job config):
    --SECRET_NAME           e.g. dea_healthcare_google_auth
    --SSM_PARAM_NAME        e.g. /dea-healthcare-metrics/checkpoint
    --S3_BUCKET             e.g. dea-healthcare-metrics
    --SUPPORTING_FOLDER_ID  the Drive folder ID from the supporting-files
                             share link

Required job detail (set in the Glue console, not as an argument):
    --additional-python-modules   google-api-python-client,google-auth
"""

import sys
import json
import io
from datetime import datetime, timezone

import boto3
from awsglue.utils import getResolvedOptions
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

EPOCH_ZERO = "1970-01-01T00:00:00.000Z"

# Filename substring -> destination S3 prefix under raw/. Only files whose
# name contains one of these keys get pulled; everything else in the
# folder (the other 18 PDC files, the data dictionary PDF) is skipped.
# See the metric-to-file mapping table for why these two specifically.
WHITELIST = {
    "NH_ProviderInfo": "nh_provider_info",
    "Skilled_Nursing_Facility_Quality_Reporting_Program_Provider_Data": "snf_qrp_provider_data",
}

args = getResolvedOptions(
    sys.argv,
    ["SECRET_NAME", "SSM_PARAM_NAME", "S3_BUCKET", "SUPPORTING_FOLDER_ID"],
)
SECRET_NAME = args["SECRET_NAME"]
SSM_PARAM_NAME = args["SSM_PARAM_NAME"]
S3_BUCKET = args["S3_BUCKET"]
SUPPORTING_FOLDER_ID = args["SUPPORTING_FOLDER_ID"]

secrets_client = boto3.client("secretsmanager")
ssm_client = boto3.client("ssm")
s3_client = boto3.client("s3")


def get_google_credentials():
    secret_value = secrets_client.get_secret_value(SecretId=SECRET_NAME)
    secret = json.loads(secret_value["SecretString"])
    return Credentials(
        token=None,
        refresh_token=secret["refresh_token"],
        client_id=secret["client_id"],
        client_secret=secret["client_secret"],
        token_uri="https://oauth2.googleapis.com/token",
    )


def get_checkpoint():
    """Shares the same SSM parameter as extract_master. This job only
    ever touches supporting_last_synced; master_last_synced is left
    untouched if present."""
    try:
        param = ssm_client.get_parameter(Name=SSM_PARAM_NAME)
        return json.loads(param["Parameter"]["Value"])
    except ssm_client.exceptions.ParameterNotFound:
        return {"master_last_synced": EPOCH_ZERO, "supporting_last_synced": EPOCH_ZERO}


def update_checkpoint(checkpoint):
    ssm_client.put_parameter(
        Name=SSM_PARAM_NAME,
        Value=json.dumps(checkpoint),
        Type="String",
        Overwrite=True,
    )


def matched_prefix(file_name):
    """Returns the destination S3 prefix if file_name matches a
    whitelisted pattern, else None."""
    for pattern, dest_prefix in WHITELIST.items():
        if pattern in file_name:
            return dest_prefix
    return None


def download_and_upload(drive, file_id, file_name, dest_prefix, today):
    request = drive.files().get_media(fileId=file_id)
    buffer = io.BytesIO()
    downloader = MediaIoBaseDownload(buffer, request)
    done = False
    while not done:
        status, done = downloader.next_chunk()
    buffer.seek(0)

    s3_key = f"raw/{dest_prefix}/dt={today}/{file_name}"
    s3_client.upload_fileobj(buffer, S3_BUCKET, s3_key)
    print(f"Uploaded to s3://{S3_BUCKET}/{s3_key}")


def main():
    creds = get_google_credentials()
    drive = build("drive", "v3", credentials=creds)

    checkpoint = get_checkpoint()
    last_synced = checkpoint.get("supporting_last_synced", EPOCH_ZERO)

    query = (
        f"'{SUPPORTING_FOLDER_ID}' in parents "
        f"and modifiedTime > '{last_synced}' "
        f"and trashed = false"
    )
    results = drive.files().list(
        q=query, fields="files(id,name,modifiedTime)"
    ).execute()
    changed_files = results.get("files", [])

    if not changed_files:
        print(f"No changes since last sync ({last_synced}).")
        return

    print(f"{len(changed_files)} changed file(s) found since {last_synced}.")

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    max_modified_time = last_synced
    downloaded_count = 0

    for f in changed_files:
        file_id, file_name, modified_time = f["id"], f["name"], f["modifiedTime"]

        if modified_time > max_modified_time:
            max_modified_time = modified_time

        dest_prefix = matched_prefix(file_name)
        if dest_prefix is None:
            print(f"Skipping {file_name} (not in whitelist).")
            continue

        print(f"Downloading {file_name} (modified {modified_time}).")
        download_and_upload(drive, file_id, file_name, dest_prefix, today)
        downloaded_count += 1

    # Advance the checkpoint past everything scanned this run, whitelisted
    # or not, so unmatched files aren't re-fetched and re-skipped forever.
    checkpoint["supporting_last_synced"] = max_modified_time
    update_checkpoint(checkpoint)
    print(f"Downloaded {downloaded_count} whitelisted file(s). Checkpoint updated.")


if __name__ == "__main__":
    main()