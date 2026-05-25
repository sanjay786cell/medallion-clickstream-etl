import os
from google.oauth2 import service_account
from google.auth import default as google_auth_default

def get_credentials():
    """Return GCP credentials.

    * If ``GOOGLE_APPLICATION_CREDENTIALS`` is set, use the service‑account JSON at that path.
    * Otherwise fall back to Application‑Default Credentials (ADC), which picks up a user‑login token or the default service‑account of the runtime environment.
    """
    cred_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if cred_path and os.path.isfile(cred_path):
        return service_account.Credentials.from_service_account_file(cred_path)

    # No key file – use ADC (user credentials, compute engine default SA, etc.)
    credentials, _ = google_auth_default()
    return credentials
