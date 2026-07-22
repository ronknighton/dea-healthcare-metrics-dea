"""
One-time script: run this LOCALLY (not in AWS) to complete the Google OAuth
consent flow and obtain a refresh token for the healthcare-metrics extract job.

Setup (once):
    pip install google-auth-oauthlib google-api-python-client

Usage:
    1. Save the JSON file you downloaded from Google Cloud Console
       (the one with client_id / client_secret) as "client_secret.json"
       in the same folder as this script.
    2. Run: python get_refresh_token.py
    3. A browser window opens. Log in with the Google account that has
       access to the shared Drive folder, and click Allow.
    4. This script prints client_id, client_secret, and refresh_token.
       Copy all three into the Secrets Manager secret
       (healthcare-metrics/google-drive-oauth).

You only need to run this once. The refresh_token it prints is what the
Glue extract job will use going forward — this script itself is never
deployed or run again after that.
"""

from google_auth_oauthlib.flow import InstalledAppFlow

# Read-only is all the extract job needs — least privilege, matches the
# design doc's IAM reasoning (this job only ever reads/downloads files,
# never writes back to Drive).
SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]

CLIENT_SECRETS_FILE = "client_secret.json"


def main():
    flow = InstalledAppFlow.from_client_secrets_file(CLIENT_SECRETS_FILE, SCOPES)

    # Spins up a temporary local web server to catch the one redirect from
    # Google, then shuts down. This is why "Desktop app" client type didn't
    # need a manually configured redirect URI — this call handles it.
    credentials = flow.run_local_server(port=0)

    print("\n" + "=" * 60)
    print("SUCCESS — copy these three values into Secrets Manager")
    print("=" * 60)
    print(f"client_id:     {credentials.client_id}")
    print(f"client_secret: {credentials.client_secret}")
    print(f"refresh_token: {credentials.refresh_token}")
    print("=" * 60)
    print(
        "\nNote: client_id/client_secret should already match what's in "
        "Secrets Manager from the JSON file — only refresh_token is new."
    )


if __name__ == "__main__":
    main()
