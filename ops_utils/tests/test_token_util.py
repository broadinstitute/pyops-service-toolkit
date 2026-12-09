import unittest
import os
from datetime import datetime
from unittest.mock import patch, MagicMock

import pytz
from google.auth import compute_engine

from ops_utils.token_util import Token


class TestToken(unittest.TestCase):
    """Test the Token class with a mocked GCP token"""

    @patch("ops_utils.token_util.google.auth.default")
    def setUp(self, mock_google_auth_default):
        self.mock_google_auth_default = mock_google_auth_default

        # Mock the credentials returned by google.auth.default() (a user login: no scopes required)
        self.mock_credentials = MagicMock()
        self.mock_credentials.requires_scopes = False
        self.mock_google_auth_default.return_value = (self.mock_credentials, "fake-project")

        # Instantiate the Token class
        self.gcp_token = Token(token_file=None)

    def test_init_gcp(self):
        """Test the init method using GCP token"""
        self.mock_google_auth_default.assert_called_once_with()
        # A user login keeps the scopes it was granted (not re-scoped)
        self.mock_credentials.with_scopes.assert_not_called()
        self.assertIs(self.gcp_token.credentials, self.mock_credentials)

    @patch("ops_utils.token_util.google.auth.default")
    def test_init_adc_service_account_key_is_scoped(self, mock_default):
        sa_credentials = MagicMock()
        sa_credentials.requires_scopes = True
        mock_default.return_value = (sa_credentials, "fake-project")
        token = Token()
        sa_credentials.with_scopes.assert_called_once_with(
            ["https://www.googleapis.com/auth/userinfo.profile", "https://www.googleapis.com/auth/userinfo.email", "https://www.googleapis.com/auth/devstorage.full_control"]
        )
        self.assertIs(token.credentials, sa_credentials.with_scopes.return_value)

    @patch("ops_utils.token_util.google.auth.default")
    def test_init_compute_engine_keeps_vm_scopes(self, mock_default):
        gce_credentials = MagicMock(spec=compute_engine.Credentials)
        gce_credentials.requires_scopes = True
        mock_default.return_value = (gce_credentials, "fake-project")
        token = Token()
        gce_credentials.with_scopes.assert_not_called()
        self.assertIs(token.credentials, gce_credentials)

    def test_get_gcp_token(self):
        self.mock_credentials.token = "fake-token"
        self.mock_credentials.expiry = datetime(2030, 1, 1, 12, 0, 0)  # google-auth: naive UTC

        # Call the method
        token = self.gcp_token._get_gcp_token()

        # Assertions
        self.mock_credentials.refresh.assert_called_once()
        self.assertEqual(token, "fake-token")
        self.assertEqual(self.gcp_token.expiry, datetime(2030, 1, 1, 12, 0, 0, tzinfo=pytz.UTC))

    def test_get_gcp_token_reuses_unexpired_token(self):
        self.mock_credentials.token = "fake-token"
        self.mock_credentials.expiry = datetime(2030, 1, 1, 12, 0, 0)
        self.gcp_token._get_gcp_token()
        self.gcp_token._get_gcp_token()
        self.mock_credentials.refresh.assert_called_once()

    @patch("ops_utils.token_util.service_account.Credentials.from_service_account_file")
    def test_init_service_account(self, mock_from_file):
        token = Token(service_account_json="/path/sa.json", extra_scopes=["https://example.com/scope"])
        mock_from_file.assert_called_once_with(
            "/path/sa.json",
            scopes=["https://www.googleapis.com/auth/userinfo.profile", "https://www.googleapis.com/auth/userinfo.email", "https://www.googleapis.com/auth/devstorage.full_control", "https://example.com/scope"]
        )
        self.assertIs(token.credentials, mock_from_file.return_value)

    @patch("ops_utils.token_util.Token._get_gcp_token")
    def test_get_token_gcp(self, mock_get_gcp_token):
        mock_get_gcp_token.return_value = "fake-token"

        # Call the method
        token = self.gcp_token.get_token()

        # Assertions
        self.assertEqual(token, "fake-token")
        mock_get_gcp_token.assert_called_once()

    @patch("ops_utils.token_util.requests.get")
    def test_get_sa_token(self, mock_requests_get):
        fake_response = MagicMock()
        fake_token = "fake-sa-token"
        fake_response.json.return_value = {"access_token": fake_token}
        mock_requests_get.return_value = fake_response

        # Call the method
        res = self.gcp_token._get_sa_token()

        # Assertions
        SCOPES = ['https://www.googleapis.com/auth/userinfo.profile', 'https://www.googleapis.com/auth/userinfo.email']
        url = f"http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token?scopes={','.join(SCOPES)}"  # noqa: E501

        self.assertEqual(res, fake_token)
        mock_requests_get.assert_called_once_with(url, headers={'Metadata-Flavor': 'Google'})
        self.assertEqual(self.gcp_token.token_string, fake_token)

    @patch.dict(os.environ, {"CLOUD_RUN_JOB": 'true'})
    @patch("ops_utils.token_util.Token._get_sa_token")
    def test_get_token_sa_token(self, sa_token_patch):
        sa_token_patch.return_value = "fake-sa-token"

        # Call the method
        self.gcp_token.get_token()

        # Assert that the SA token method was called if CLOUD_RUN_JOB env is set
        sa_token_patch.assert_called_once()

class TestTokenThreadsAndCloudRun(unittest.TestCase):
    @patch("ops_utils.token_util.google.auth.default")
    def test_concurrent_get_token_refreshes_once(self, mock_default):
        import threading
        import time
        credentials = MagicMock()
        credentials.requires_scopes = False

        def slow_refresh(_request):
            time.sleep(0.05)
            credentials.token = "fresh-token"
            credentials.expiry = datetime(2030, 1, 1, 12, 0, 0)

        credentials.refresh.side_effect = slow_refresh
        mock_default.return_value = (credentials, "fake-project")
        token = Token()
        results = []
        threads = [threading.Thread(target=lambda: results.append(token.get_token())) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        credentials.refresh.assert_called_once()
        self.assertEqual(results, ["fresh-token"] * 8)

    @patch.dict(os.environ, {"CLOUD_RUN_JOB": "true"})
    @patch("ops_utils.token_util.requests.get")
    @patch("ops_utils.token_util.google.auth.default")
    def test_cloud_run_token_is_reused_until_expiry(self, mock_default, mock_get):
        mock_default.return_value = (MagicMock(requires_scopes=False), "fake-project")
        response = MagicMock()
        response.json.return_value = {"access_token": "sa-token", "expires_in": 3599}
        mock_get.return_value = response
        token = Token()
        self.assertEqual(token.get_token(), "sa-token")
        self.assertEqual(token.get_token(), "sa-token")
        mock_get.assert_called_once()
        self.assertGreater(token.expiry, datetime.now(pytz.UTC))
