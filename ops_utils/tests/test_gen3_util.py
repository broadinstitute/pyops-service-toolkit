import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from ops_utils.drs_util import DrsReadCheck
from ops_utils.gen3_util import BDC_GEN3_LINK, Gen3, gen3_guid_from_drs_uri

GUID = "dg.4503/0d3df55e-9739-42eb-a45b-430bc3a57779"


def fake_response(status_code, body=None, text=""):
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = body
    response.text = text
    return response


class TestGen3GuidFromDrsUri(unittest.TestCase):
    def test_forms(self):
        self.assertEqual(gen3_guid_from_drs_uri(f"drs://dg.4503:{GUID}"), GUID)
        self.assertEqual(gen3_guid_from_drs_uri(f"drs://gen3.biodatacatalyst.nhlbi.nih.gov/{GUID}"), GUID)
        self.assertEqual(gen3_guid_from_drs_uri(GUID), GUID)
        self.assertIsNone(gen3_guid_from_drs_uri("drs://jade.datarepo-prod.broadinstitute.org/v1_abc"))


class TestGen3PublicApis(unittest.TestCase):
    def setUp(self):
        self.gen3 = Gen3()
        self.gen3.session = MagicMock()

    def test_get_discovery_metadata(self):
        self.gen3.get_discovery_metadata("phs003768.v4.p2.c1")
        self.assertEqual(self.gen3.session.get.call_args.args[0], f"{BDC_GEN3_LINK}/mds/metadata/phs003768.v4.p2.c1")

    def test_find_discovery_guids(self):
        self.gen3.session.get.return_value = fake_response(200, ["phs003768.v4.p2.c2", "phs003768.v4.p2.c1"])
        self.assertEqual(self.gen3.find_discovery_guids("phs003768"), ["phs003768.v4.p2.c1", "phs003768.v4.p2.c2"])
        self.assertEqual(self.gen3.session.get.call_args.kwargs["params"]["gen3_discovery.dbgap_phs"], "phs003768")

    @patch("ops_utils.gen3_util.INDEX_PAGE_SIZE", 2)
    def test_list_index_records_pages(self):
        pages = [[{"did": "a"}, {"did": "b"}], [{"did": "c"}]]
        self.gen3.session.get.side_effect = [fake_response(200, {"records": page}) for page in pages]
        self.assertEqual([r["did"] for r in self.gen3.list_index_records("/programs/p/projects/x")], ["a", "b", "c"])
        second_params = self.gen3.session.get.call_args_list[1].kwargs["params"]
        self.assertEqual(second_params["start"], "b")


class TestGen3SignedUrls(unittest.TestCase):
    def setUp(self):
        handle, self.key_path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(handle, "w") as key_file:
            json.dump({"api_key": "secret", "key_id": "kid"}, key_file)
        os.chmod(self.key_path, 0o600)
        self.gen3 = Gen3(credentials_path=self.key_path)

    def tearDown(self):
        os.remove(self.key_path)

    @patch("ops_utils.gen3_util.requests.post")
    def test_access_token_is_cached(self, mock_post):
        mock_post.return_value = fake_response(200, {"access_token": "bdc-token"})
        self.assertEqual(self.gen3.get_access_token(), "bdc-token")
        self.assertEqual(self.gen3.get_access_token(), "bdc-token")
        mock_post.assert_called_once()
        self.assertEqual(mock_post.call_args.kwargs["json"], {"api_key": "secret", "key_id": "kid"})

    @patch("ops_utils.gen3_util.requests.post")
    def test_rejected_key(self, mock_post):
        mock_post.return_value = fake_response(401)
        with self.assertRaises(PermissionError):
            self.gen3.get_access_token()

    def test_missing_key(self):
        with self.assertRaises(FileNotFoundError):
            Gen3(credentials_path="/nonexistent/credentials.json").get_access_token()
        with self.assertRaises(ValueError):
            Gen3().get_access_token()

    @patch("ops_utils.gen3_util.requests.get")
    @patch("ops_utils.gen3_util.requests.post")
    def test_get_signed_url(self, mock_post, mock_get):
        mock_post.return_value = fake_response(200, {"access_token": "bdc-token"})
        mock_get.return_value = fake_response(200, {"url": "https://signed"})
        self.assertEqual(self.gen3.get_signed_url(GUID, protocol="gs"), "https://signed")
        kwargs = mock_get.call_args.kwargs
        self.assertEqual(mock_get.call_args.args[0], f"{BDC_GEN3_LINK}/user/data/download/{GUID}")
        self.assertEqual(kwargs["params"], {"expires_in": 3600, "protocol": "gs"})
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer bdc-token"})
        mock_get.return_value = fake_response(403)
        with self.assertRaises(PermissionError):
            self.gen3.get_signed_url(GUID)

    @patch("ops_utils.gen3_util.read_first_byte", return_value=DrsReadCheck("ok"))
    @patch("ops_utils.gen3_util.requests.get")
    @patch("ops_utils.gen3_util.requests.post")
    def test_check_readable(self, mock_post, mock_get, mock_read):
        mock_post.return_value = fake_response(200, {"access_token": "bdc-token"})
        mock_get.return_value = fake_response(200, {"url": "https://signed"})
        self.assertEqual(self.gen3.check_readable(GUID, "s3", expected_size=10).result, "ok")
        mock_read.assert_called_once_with("https://signed", expected_size=10)
        mock_get.return_value = fake_response(403)
        self.assertEqual(self.gen3.check_readable(GUID, "gs").result, "permission_denied")
        mock_get.return_value = fake_response(404, text="no gs copy")
        self.assertEqual(self.gen3.check_readable(GUID, "gs").result, "no_signed_url")
