"""Module for generating tokens for other module services."""
import pytz
import logging
import requests
import os
import threading
from typing import Optional, Union
from datetime import datetime, timedelta

import google.auth
from google.auth.transport.requests import Request
from google.auth import compute_engine
from google.oauth2 import service_account


class Token:
    """Class for generating tokens for other module services."""

    def __init__(
            self,
            token_file: Optional[str] = None,
            extra_scopes: Optional[list[str]] = None,
            service_account_json: Optional[str] = None
    ) -> None:
        """Initialize the Token class.

        **Args:**
        - token_file (str, optional): The path to a file containing an existing token string.
        - extra_scopes (list[str], optional): Additional scopes to request for the token.
        - service_account_json (str, optional): Path to service account JSON key file.
        """
        self.expiry: Optional[datetime] = None
        """@private"""
        self._lock = threading.Lock()
        """@private"""
        self.token_string: Optional[str] = ""
        """@private"""

        # If provided with a file just use the contents of file
        if token_file:
            self.token_file = token_file
            with open(self.token_file) as f:
                self.token_string = f.read().rstrip()
            return

        self.token_file = ""

        # Default scopes
        scopes = [
            "https://www.googleapis.com/auth/userinfo.profile",
            "https://www.googleapis.com/auth/userinfo.email",
            "https://www.googleapis.com/auth/devstorage.full_control"
        ]

        # Add extra scopes if provided
        if extra_scopes:
            scopes.extend(extra_scopes)

        # Use service account if provided
        if service_account_json:
            self.credentials = service_account.Credentials.from_service_account_file(
                service_account_json,
                scopes=scopes
            )
        else:
            # Fall back to application default credentials. As with oauth2client before, the scopes are
            # applied only to credentials that need them (e.g. a service account key in
            # GOOGLE_APPLICATION_CREDENTIALS). A user login (gcloud auth application-default login) keeps
            # the scopes it was granted, and a GCE / Terra notebook VM keeps the VM's scopes.
            credentials, _ = google.auth.default()
            if getattr(credentials, "requires_scopes", False) and not isinstance(
                    credentials, compute_engine.Credentials):
                credentials = credentials.with_scopes(scopes)  # type: ignore[attr-defined]
            self.credentials = credentials
            """@private"""

    def _get_gcp_token(self) -> Union[str, None]:
        # Refresh token if it has not been set or if it is expired or close to expiry
        if not self.token_string or not self.expiry or self.expiry < datetime.now(pytz.UTC) + timedelta(minutes=5):
            self.credentials.refresh(Request())
            self.token_string = self.credentials.token
            # google-auth reports expiry as a naive UTC datetime; make it timezone-aware
            self.expiry = self.credentials.expiry.replace(tzinfo=pytz.UTC)  # type: ignore[union-attr]
            # Convert expiry time to EST for logging
            est_expiry = self.expiry.astimezone(pytz.timezone("US/Eastern"))  # type: ignore[union-attr]
            logging.info(f"New token expires at {est_expiry} EST")
        return self.token_string

    def _get_sa_token(self) -> Union[str, None]:
        if not self.token_string or not self.expiry or self.expiry < datetime.now(pytz.UTC) + timedelta(minutes=5):
            SCOPES = ['https://www.googleapis.com/auth/userinfo.profile',
                      'https://www.googleapis.com/auth/userinfo.email']
            url = f"http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token?scopes={','.join(SCOPES)}"  # noqa: E501
            token_response = requests.get(url, headers={'Metadata-Flavor': 'Google'})
            token_json = token_response.json()
            self.token_string = token_json['access_token']
            # Remember when it expires so the token is reused instead of fetched on every call
            self.expiry = datetime.now(pytz.UTC) + timedelta(seconds=int(token_json.get('expires_in', 0)))
        return self.token_string

    def get_token(self) -> str:
        """
        Generate a token with a set expiration time.

        Safe to call from several threads that share one `Token`: only one of them refreshes an
        expiring token, and the others wait and reuse the new one.

        **Returns:**
        - string: The generated token
        """
        # If token file provided then always return contents
        if self.token_file:
            return self.token_string  # type: ignore[return-value]
        with self._lock:
            # detect if this is running as a cloud run job
            if os.getenv("CLOUD_RUN_JOB"):
                return self._get_sa_token()  # type: ignore[return-value]
            else:
                return self._get_gcp_token()  # type: ignore[return-value]
