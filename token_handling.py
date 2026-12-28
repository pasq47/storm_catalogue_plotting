import os
from pathlib import Path

import requests
from dotenv import load_dotenv

# --- .env in the same directory as this script ---
# Loaded into the environment on import (also in every worker process).
# Variables already set in the environment win over the file.
ENV_FILE = Path(__file__).parent / ".env"
load_dotenv(ENV_FILE)


def get_earthcare_token():
    """Use OFFLINE_TOKEN to fetch a short-lived access token."""
    return get_earthcare_token_with_expiry()[0]


def get_earthcare_token_with_expiry():
    """Like get_earthcare_token, but returns (access_token, lifetime_in_seconds)."""
    OFFLINE_TOKEN = os.getenv("OFFLINE_TOKEN")
    CLIENT_ID = os.getenv("CLIENT_ID")
    CLIENT_SECRET = os.getenv("CLIENT_SECRET")

    if not all([OFFLINE_TOKEN, CLIENT_ID, CLIENT_SECRET]):
        raise ValueError(f"Missing OFFLINE_TOKEN, CLIENT_ID, or CLIENT_SECRET (set them in {ENV_FILE})")

    url = "https://iam.maap.eo.esa.int/realms/esa-maap/protocol/openid-connect/token"
    data = {
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "grant_type": "refresh_token",
        "refresh_token": OFFLINE_TOKEN,
        "scope": "offline_access openid"
    }

    response = requests.post(url, data=data)
    response.raise_for_status()

    response_json = response.json()
    access_token = response_json.get('access_token')

    if not access_token:
        raise RuntimeError("Failed to retrieve access token from IAM response")

    return access_token, int(response_json.get("expires_in", 300))
