"""
Glue Python Shell job: extract_master

Checks the PBJ master file on Google Drive for changes since the last
sync, and if changed, downloads it into S3 raw/. Designed to run on a
SCHEDULED trigger inside the healthcare-metrics Glue Workflow.

Required job parameters (set as --KEY value in the Glue job config):
    --SECRET_NAME       e.g. healthcare-metrics/google-drive-oauth
    --SSM_PARAM_NAME    e.g. /healthcare-metrics/checkpoint
    --S3_BUCKET         e.g. dea-healthcare-metrics
    --MASTER_FILE_ID    the Drive file ID from the master file's share link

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

args = getResolvedOptions(
    sys.argv,
    ["SECRET_NAME", "SSM_PARAM_NAME", "S3_BUCKET", "MASTER_FILE_ID"],
)
SECRET_NAME = args["SECRET_NAME"]
SSM_PARAM_NAME = args["SSM_PARAM_NAME"]
S3_BUCKET = args["S3_BUCKET"]
MASTER_FILE_ID = args["MASTER_FILE_ID"]

secrets_client = boto3.client("secretsmanager")
ssm_client = boto3.client("ssm")
s3_client = boto3.client("s3")


def get_google_credentials():
    """Build OAuth credentials from the refresh token in Secrets Manager.
    google-auth handles exchanging this for a fresh access token
    automatically the first time an API call is made."""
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
    """Both source checkpoints live in one JSON-valued SSM parameter.
    This job only ever touches master_last_synced; supporting_last_synced
    is left untouched if present, or seeded to epoch-zero if this is the
    very first run of either extract job."""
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


def main():
    creds = get_google_credentials()
    drive = build("drive", "v3", credentials=creds)

    checkpoint = get_checkpoint()
    last_synced = checkpoint.get("master_last_synced", EPOCH_ZERO)

    meta = drive.files().get(
        fileId=MASTER_FILE_ID, fields="id,name,modifiedTime"
    ).execute()
    modified_time = meta["modifiedTime"]
    file_name = meta["name"]

    if modified_time <= last_synced:
        print(f"No change since last sync ({last_synced}). Skipping.")
        return

    print(f"Change detected: {file_name} modified {modified_time} "
          f"(last synced {last_synced}).")

    request = drive.files().get_media(fileId=MASTER_FILE_ID)
    buffer = io.BytesIO()
    downloader = MediaIoBaseDownload(buffer, request)
    done = False
    while not done:
        status, done = downloader.next_chunk()
        if status:
            print(f"Download progress: {int(status.progress() * 100)}%")
    buffer.seek(0)

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    s3_key = f"raw/pbj_nurse_staffing/dt={today}/{file_name}"
    s3_client.upload_fileobj(buffer, S3_BUCKET, s3_key)
    print(f"Uploaded to s3://{S3_BUCKET}/{s3_key}")

    checkpoint["master_last_synced"] = modified_time
    update_checkpoint(checkpoint)
    print("Checkpoint updated.")


if __name__ == "__main__":
    main()