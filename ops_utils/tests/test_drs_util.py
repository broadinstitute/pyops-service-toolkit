import json
import unittest
from unittest.mock import MagicMock, patch

import requests

from ops_utils import drs_util
from ops_utils.drs_util import (
    DRSHUB_DEV_LINK,
    DRSHUB_LINK,
    DrsHub,
    DrsReadCheck,
    find_drs_uris,
    normalize_drs_uri,
    read_first_byte,
    storage_error_text,
)

GUID = "dg.4503/0d3df55e-9739-42eb-a45b-430bc3a57779"


def fake_response(status_code, body=None, headers=None, text=""):
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = body
    response.headers = headers or {}
    response.text = text
    response.__enter__.return_value = response
    return response


class TestFindDrsUris(unittest.TestCase):
    def test_normalize_drs_uri(self):
        self.assertEqual(normalize_drs_uri(" drs://host/abc "), "drs://host/abc")
        self.assertIsNone(normalize_drs_uri("gs://bucket/file"))
        self.assertIsNone(normalize_drs_uri(GUID))
        self.assertEqual(normalize_drs_uri(GUID, include_gen3_guids=True), f"drs://dg.4503:{GUID}")

    def test_find_drs_uris_in_terra_values(self):
        value = {
            "itemsType": "AttributeValue",
            "items": ["drs://dg.4503:dg.4503/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "not a uri", 42],
        }
        self.assertEqual(find_drs_uris(value), ["drs://dg.4503:dg.4503/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"])
        self.assertEqual(find_drs_uris([GUID, {"entityType": "subject", "entityName": "s1"}]), [])
        self.assertEqual(find_drs_uris([GUID], include_gen3_guids=True), [f"drs://dg.4503:{GUID}"])
        self.assertEqual(find_drs_uris(None), [])


class TestReadFirstByte(unittest.TestCase):
    @patch("ops_utils.drs_util.requests.get")
    def test_ok_sends_range_and_no_credentials(self, mock_get):
        mock_get.return_value = fake_response(206, headers={"Content-Range": "bytes 0-0/10"})
        self.assertEqual(read_first_byte("https://signed", {"X-Extra": "1"}, expected_size=10), DrsReadCheck("ok"))
        headers = mock_get.call_args.kwargs["headers"]
        self.assertEqual(headers, {"X-Extra": "1", "Range": "bytes=0-0"})
        self.assertNotIn("Authorization", headers)

    @patch("ops_utils.drs_util.requests.get")
    def test_failures(self, mock_get):
        cases = [
            (fake_response(206, headers={"Content-Range": "bytes 0-0/99"}), 10, "size_mismatch"),
            (fake_response(403, text="<Error><Details>sa@x does not have access</Details></Error>"), 10,
             "permission_denied"),
            (fake_response(404), 10, "missing_file"),
            (fake_response(500, text="boom"), 10, "error"),
            (fake_response(416), 0, "ok"),
        ]
        for response, size, expected in cases:
            mock_get.return_value = response
            self.assertEqual(read_first_byte("https://signed", expected_size=size).result, expected)
        mock_get.return_value = fake_response(403, text="<Error><Details>sa@x does not have access</Details></Error>")
        self.assertEqual(read_first_byte("https://signed").detail, "HTTP 403: sa@x does not have access")

    @patch("ops_utils.drs_util.requests.get", side_effect=requests.ConnectionError("down"))
    def test_network_error(self, _):
        self.assertEqual(read_first_byte("https://signed").result, "error")

    def test_storage_error_text(self):
        self.assertEqual(storage_error_text("<Error><Message>Access denied.</Message></Error>"), "Access denied.")
        self.assertEqual(storage_error_text("plain"), "plain")


class TestDrsHub(unittest.TestCase):
    def setUp(self):
        self.request_util = MagicMock()
        self.drshub = DrsHub(request_util=self.request_util)

    def test_env(self):
        self.assertEqual(self.drshub.resolve_link, DRSHUB_LINK)
        self.assertEqual(DrsHub(MagicMock(), env="dev").resolve_link, DRSHUB_DEV_LINK)
        with self.assertRaises(ValueError):
            DrsHub(MagicMock(), env="staging")

    def test_resolve_does_not_retry_client_errors(self):
        self.drshub.resolve("drs://x", fields=["size"])
        kwargs = self.request_util.run_request.call_args.kwargs
        self.assertEqual(kwargs["uri"], DRSHUB_LINK)
        self.assertEqual(kwargs["method"], "POST")
        self.assertEqual(json.loads(kwargs["data"]), {"url": "drs://x", "fields": ["size"], "cloudPlatform": "gs"})
        self.assertIn(403, kwargs["accept_return_codes"])

    @patch("ops_utils.drs_util.read_first_byte", return_value=DrsReadCheck("ok"))
    def test_check_readable_ok(self, mock_read):
        self.request_util.run_request.return_value = fake_response(200, {
            "fileName": "f.tsv", "size": 10, "hashes": {"md5": "abc"}, "gsUri": "gs://b/f.tsv",
            "accessUrl": {"url": "https://signed", "headers": None},
        })
        result = self.drshub.check_readable("drs://x")
        self.assertEqual((result.result, result.file_name, result.size, result.md5, result.gs_uri),
                         ("ok", "f.tsv", 10, "abc", "gs://b/f.tsv"))
        mock_read.assert_called_once_with("https://signed", None, 10)

    def test_check_readable_no_signed_url_after_one_retry(self):
        self.request_util.run_request.return_value = fake_response(200, {"size": 10, "accessUrl": None})
        self.assertEqual(self.drshub.check_readable("drs://x").result, "no_signed_url")
        self.assertEqual(self.request_util.run_request.call_count, 2)

    @patch("ops_utils.drs_util.read_first_byte", return_value=DrsReadCheck("ok"))
    def test_check_readable_retry_gets_signed_url(self, _):
        self.request_util.run_request.side_effect = [
            fake_response(200, {"size": 10, "accessUrl": None}),
            fake_response(200, {"size": 10, "accessUrl": {"url": "https://signed"}}),
        ]
        self.assertEqual(self.drshub.check_readable("drs://x").result, "ok")

    def test_check_readable_drshub_errors(self):
        self.request_util.run_request.return_value = fake_response(401, text="not linked")
        self.assertEqual(self.drshub.check_readable("drs://x").result, "permission_denied")
        self.request_util.run_request.return_value = fake_response(404, text="unknown")
        self.assertEqual(self.drshub.check_readable("drs://x").result, "no_signed_url")
        self.request_util.run_request.side_effect = requests.HTTPError("500")
        self.assertEqual(self.drshub.check_readable("drs://x").result, "error")

    def test_check_many_keeps_order(self):
        with patch.object(DrsHub, "check_readable", side_effect=lambda uri: drs_util.DrsCheckResult(drs_uri=uri)):
            results = self.drshub.check_many([f"drs://{i}" for i in range(20)], workers=4)
        self.assertEqual([r.drs_uri for r in results], [f"drs://{i}" for i in range(20)])
