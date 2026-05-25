import os
from google.oauth2 import service_account

def get_credentials():
    """Load GCP service‑account credentials from the path set in ``GOOGLE_APPLICATION_CREDENTIALS``.
    Raises ``EnvironmentError`` if the variable is missing.
    """
    cred_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not cred_path:
        raise EnvironmentError("Set GOOGLE_APPLICATION_CREDENTIALS env var to a service‑account JSON file")
    return service_account.Credentials.from_service_account_file(cred_path)
