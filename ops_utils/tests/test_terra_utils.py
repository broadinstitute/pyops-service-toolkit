import json
import re
import pytest
import unittest
import responses
from unittest.mock import MagicMock, mock_open, patch

from ops_utils.request_util import RunRequest
from ops_utils.terra_util import (
    TerraWorkspace, Terra, TerraGroups, RAWLS_LINK, SAM_LINK, RAWLS_DEV_LINK, SAM_DEV_LINK, TERRA_PROD_LINK
)

mock_token = MagicMock()
request_util = RunRequest(token=mock_token)


class TestTerraWorkspaceUtils:
    workspace = TerraWorkspace(
        workspace_name="test_workspace",
        billing_project="test_billing_project",
        request_util=request_util
    )

    @responses.activate
    def test_get_workspace(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/get_workspace.yaml")
        workspace_info = self.workspace.get_workspace_info().json()
        assert workspace_info

    @responses.activate
    def test_get_workspace_bucket(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/get_workspace.yaml")
        workspace_bucket = self.workspace.get_workspace_bucket()
        assert workspace_bucket == "gs-bucket-id"

    @responses.activate
    def test_get_workspace_entity_info(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/workspace_entity_info.yaml")
        entify_info = self.workspace.get_workspace_entity_info().json()
        assert entify_info['file_metadata']['idName'] == "file_metadata_id"

    @responses.activate
    def test_get_workspace_acl(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/workspace_acl_info.yaml")
        workspace_acl = self.workspace.get_workspace_acl().json()
        assert workspace_acl

    @responses.activate
    def test_get_workspace_metrics(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/workspace_metrics.yaml")
        workspace_metrics = self.workspace.get_gcp_workspace_metrics(entity_type='file_metadata')
        assert workspace_metrics

    @responses.activate
    def test_get_workspace_workflows(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/get_workspace_workflows.yaml")
        workflows = self.workspace.get_workspace_workflows().json()
        assert workflows

    @responses.activate
    def test_check_workspace_public(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/check_workspace_public.yaml")
        workspace_public = self.workspace.check_workspace_public().json()
        assert not workspace_public

    @responses.activate
    def test_create_workspace(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/create_workspace.yaml")
        new_workspace_metadata = self.workspace.create_workspace().json()
        assert new_workspace_metadata

    @responses.activate
    def test_update_workspace_attributes(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/update_workspace_attributes.yaml")
        attributes = [{"op": "AddUpdateAttribute", "attributeName": "dataset_id", "addUpdateAttribute": 'ex-dataset-guid'}]
        workspace_update = self.workspace.update_workspace_attributes(attributes=attributes).json()
        assert workspace_update

    @responses.activate
    def test_update_user_acl(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/update_acl.yaml")
        update_acl = self.workspace.update_user_acl(
            email='test-account@integration-project.iam.gserviceaccount.com', access_level='READER').json()
        assert update_acl

    @responses.activate
    def test_update_multiple_user_acl(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/update_multiple_acl.yaml")
        acl_list = [{"email": "test@broadinstitute.org", "accessLevel": "READER", "canShare": False, "canCompute": False, },
                    {"email": "test-account@integration-project.iam.gserviceaccount.com", "accessLevel": "READER", "canShare": False, "canCompute": False, }]
        update_multiple_acl = self.workspace.update_multiple_users_acl(acl_list=acl_list, invite_users_not_found=False).json()
        assert update_multiple_acl

    @responses.activate
    def test_upload_metadata_metadata(self):
        responses._add_from_file(file_path="ops_utils/tests/data/terra_util/put_library_metadata.yaml")
        with patch('ops_utils.terra_util.open', mock_open(read_data="entity:sample_id\tsample_alias\nRP-123_ABC\tABC")):
            upload_metadata_res = self.workspace.upload_metadata_to_workspace_table("sample.tsv")
        assert upload_metadata_res


class TestTerra(unittest.TestCase):

    @patch("ops_utils.terra_util.RunRequest")
    def setUp(self, mock_request_util):
        self.mock_request_util = mock_request_util

        # Mock the RunRequest instance
        self.mock_request_instance = MagicMock()
        self.mock_request_instance.return_value = self.mock_request_util

        # Instantiate the Terra class with the mocked request_util
        self.terra = Terra(request_util=self.mock_request_instance)

    def test_fetch_accessible_workspaces(self):
        # Run the method
        self.terra.fetch_accessible_workspaces(fields=None)

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{RAWLS_LINK}/workspaces?",
            method="GET"
        )

    def test_get_pet_account_json(self):
        # Run the method
        self.terra.get_pet_account_json()

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/google/v1/user/petServiceAccount/key",
            method="GET"
        )


class TestTerraGroups(unittest.TestCase):

    @patch("ops_utils.terra_util.RunRequest")
    def setUp(self, mock_request_util):
        self.mock_request_util = mock_request_util

        # Mock the RunRequest instance
        self.mock_request_instance = MagicMock()
        self.mock_request_instance.return_value = self.mock_request_util

        # Instantiate the TerraGroups class with the mocked request_util
        self.terra_groups = TerraGroups(request_util=self.mock_request_instance)

    def test_check_role_accepted_role(self):
        res = self.terra_groups._check_role("member")
        self.assertIsNone(res)

    def test_check_role_non_accepted_role(self):
        with pytest.raises(ValueError, match=re.escape("Role must be one of ['member', 'admin']")):
            self.terra_groups._check_role("invalid_role")

    def test_remove_user_from_group(self):
        self.terra_groups.remove_user_from_group(group="fake-group", email="fake-email@fake.com", role="member")

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/groups/v1/fake-group/member/fake-email@fake.com",
            method="DELETE",
        )

    def test_create_group(self):
        self.terra_groups.create_group(group_name="fake-group", continue_if_exists=False)

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/groups/v1/fake-group",
            method="POST",
            accept_return_codes=[]
        )

    def test_create_group_already_exists(self):
        self.terra_groups.create_group(group_name="fake-group", continue_if_exists=True)

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/groups/v1/fake-group",
            method="POST",
            accept_return_codes=[409]
        )

    def test_delete_group(self):
        self.terra_groups.delete_group(group_name="fake-group")

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/groups/v1/fake-group",
            method="DELETE",
        )

    def test_add_user_to_group(self):
        self.terra_groups.add_user_to_group(
            group="fake-group", email="fake-email@fake.com", role="member", continue_if_exists=False
        )

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/groups/v1/fake-group/member/fake-email@fake.com",
            method="PUT",
            accept_return_codes=[]
        )

    def test_add_user_to_group_already_exists(self):
        self.terra_groups.add_user_to_group(
            group="fake-group", email="fake-email@fake.com", role="member", continue_if_exists=True
        )
        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/groups/v1/fake-group/member/fake-email@fake.com",
            method="PUT",
            accept_return_codes=[409]
        )


class TestTerraWorkspaceMethods(unittest.TestCase):
    def setUp(self):
        self.mock_request_instance = MagicMock()
        self.workspace = TerraWorkspace(
            workspace_name="test_workspace",
            billing_project="test_billing_project",
            request_util=self.mock_request_instance
        )

    def test_delete_workspace_accepts_plain_text_response(self):
        self.workspace.delete_workspace()
        _, kwargs = self.mock_request_instance.run_request.call_args
        self.assertEqual(kwargs["method"], "DELETE")
        self.assertEqual(kwargs["accept"], "*/*")

    def test_validate_terra_headers_for_tdr_conversion_valid(self):
        # Test with valid headers
        valid_headers = ["validHeader", "valid_header", "valid2", "v"]
        result = self.workspace.validate_terra_headers_for_tdr_conversion("test_table", valid_headers)
        self.assertIsNone(result)

    def test_validate_terra_headers_for_tdr_conversion_too_long(self):
        # Test with header that's too long (>63 chars)
        long_header = "a" * 64
        with self.assertRaises(ValueError) as context:
            self.workspace.validate_terra_headers_for_tdr_conversion("test_table", ["validHeader", long_header])

        self.assertIn("contain too many", str(context.exception))

    def test_validate_terra_headers_for_tdr_conversion_invalid_chars(self):
        # Test with header that contains invalid characters
        invalid_headers = ["invalid-header", "1startsWithNumber", "has space"]
        with self.assertRaises(ValueError) as context:
            self.workspace.validate_terra_headers_for_tdr_conversion("test_table", invalid_headers)

        self.assertIn("contain invalid", str(context.exception))

    def test_get_specific_entity_metrics(self):
        # Test get_specific_entity_metrics method
        self.workspace.get_specific_entity_metrics("sample", "sample1")

        self.mock_request_instance.run_request.assert_called_once_with(
            uri=f"{self.workspace.terra_link}/workspaces/test_billing_project/test_workspace/entities/sample/sample1",
            method="GET"
        )

    @patch('json.loads')
    def test_yield_all_entity_metrics_single_page(self, mock_json_loads):
        # Mock response for first page
        mock_response = MagicMock()
        mock_response.text = '{"results": [{"id": "entity1"}, {"id": "entity2"}], "resultMetadata": {"filteredPageCount": 1}}'

        # Mock json.loads to return formatted data
        mock_json_loads.return_value = {
            "results": [{"id": "entity1"}, {"id": "entity2"}],
            "resultMetadata": {"filteredPageCount": 1}
        }

        # Mock the run_request method to return our mock response
        self.mock_request_instance.run_request.return_value = mock_response

        # Call the method and collect results
        results = list(self.workspace._yield_all_entity_metrics("sample"))

        # Assert that the request was made with correct parameters
        self.mock_request_instance.run_request.assert_called_once()

        # Assert that we got expected results
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["results"], [{"id": "entity1"}, {"id": "entity2"}])

    @patch('json.loads')
    def test_yield_all_entity_metrics_multiple_pages(self, mock_json_loads):
        # Mock responses for first and second pages
        first_response = MagicMock()
        first_response.text = '{"results": [{"id": "entity1"}], "resultMetadata": {"filteredPageCount": 2}}'

        second_response = MagicMock()
        second_response.text = '{"results": [{"id": "entity2"}], "resultMetadata": {"filteredPageCount": 2}}'

        # Set up side effects for run_request to return different responses
        self.mock_request_instance.run_request.side_effect = [first_response, second_response]

        # Set up side effects for json.loads to return different parsed data
        mock_json_loads.side_effect = [
            {
                "results": [{"id": "entity1"}],
                "resultMetadata": {"filteredPageCount": 2}
            },
            {
                "results": [{"id": "entity2"}],
                "resultMetadata": {"filteredPageCount": 2}
            }
        ]

        # Call the method and collect results
        results = list(self.workspace._yield_all_entity_metrics("sample"))

        # Assert that requests were made with correct parameters
        self.assertEqual(self.mock_request_instance.run_request.call_count, 2)

        # Assert that we got expected results from both pages
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["results"], [{"id": "entity1"}])
        self.assertEqual(results[1]["results"], [{"id": "entity2"}])


class TestEnvironmentLinks(unittest.TestCase):
    """Rawls and Sam calls follow the selected environment (previously they always went to prod)."""

    def test_dev_terra_uses_dev_rawls_and_sam(self):
        request_util = MagicMock()
        terra = Terra(request_util=request_util, env="dev")
        terra.fetch_accessible_workspaces(fields=None)
        terra.get_user_info()
        uris = [call.kwargs["uri"] for call in request_util.run_request.call_args_list]
        self.assertEqual(uris[0], f"{RAWLS_DEV_LINK}/workspaces?")
        self.assertEqual(uris[1], f"{SAM_DEV_LINK}/users/v2/self")

    def test_dev_terra_groups_use_dev_sam(self):
        request_util = MagicMock()
        TerraGroups(request_util=request_util, env="dev").get_all_groups()
        self.assertTrue(request_util.run_request.call_args.kwargs["uri"].startswith(SAM_DEV_LINK))

    def test_dev_workspace_uses_dev_rawls(self):
        request_util = MagicMock()
        workspace = TerraWorkspace(
            billing_project="test_billing_project",
            workspace_name="test_workspace",
            request_util=request_util,
            env="dev",
        )
        workspace.get_submission_status(submission_id="sub-1")
        self.assertEqual(
            request_util.run_request.call_args.kwargs["uri"],
            f"{RAWLS_DEV_LINK}/workspaces/test_billing_project/test_workspace/submissions/sub-1",
        )

    def test_prod_is_the_default(self):
        terra = Terra(request_util=MagicMock())
        self.assertEqual((terra.rawls_link, terra.sam_link), (RAWLS_LINK, SAM_LINK))

    def test_invalid_env_raises(self):
        with self.assertRaises(ValueError):
            Terra(request_util=MagicMock(), env="staging")


class TestSamLookups(unittest.TestCase):
    def setUp(self):
        self.request_util = MagicMock()
        self.terra = Terra(request_util=self.request_util)

    def test_get_user_info(self):
        self.terra.get_user_info()
        self.request_util.run_request.assert_called_once_with(uri=f"{SAM_LINK}/users/v2/self", method="GET")

    def test_get_snapshot_auth_domain(self):
        self.terra.get_snapshot_auth_domain(snapshot_id="snap-1")
        self.request_util.run_request.assert_called_once_with(
            uri=f"{SAM_LINK}/resources/v2/datasnapshot/snap-1/authDomain", method="GET"
        )


class TestWorkspaceCreateAndImport(unittest.TestCase):
    def setUp(self):
        self.request_util = MagicMock()
        self.workspace = TerraWorkspace(
            billing_project="test_billing_project",
            workspace_name="test_workspace",
            request_util=self.request_util,
        )
        self.base = f"{TERRA_PROD_LINK}/workspaces/test_billing_project/test_workspace"

    def _payload(self):
        return json.loads(self.request_util.run_request.call_args.kwargs["data"])

    def test_create_workspace_omits_bucket_logging_by_default(self):
        self.workspace.create_workspace()
        self.assertNotIn("enhancedBucketLogging", self._payload())

    def test_create_workspace_with_enhanced_bucket_logging(self):
        self.workspace.create_workspace(enhanced_bucket_logging=True)
        self.assertIs(self._payload()["enhancedBucketLogging"], True)

    def test_create_workspace_goes_through_orchestration_by_default(self):
        self.workspace.create_workspace()
        self.assertEqual(self.request_util.run_request.call_args.kwargs["uri"], f"{TERRA_PROD_LINK}/workspaces")

    def test_create_workspace_direct_to_rawls(self):
        self.workspace.create_workspace(direct_to_rawls=True)
        self.assertEqual(self.request_util.run_request.call_args.kwargs["uri"], f"{RAWLS_LINK}/workspaces")

    def test_import_job(self):
        self.workspace.import_job(
            url="https://example.com/manifest.json", filetype="tdrexport", options={"tdrSyncPermissions": False}
        )
        kwargs = self.request_util.run_request.call_args.kwargs
        self.assertEqual(kwargs["uri"], f"{self.base}/importJob")
        self.assertEqual(kwargs["method"], "POST")
        self.assertEqual(kwargs["content_type"], "application/json")
        self.assertEqual(
            self._payload(),
            {"url": "https://example.com/manifest.json", "filetype": "tdrexport",
             "options": {"tdrSyncPermissions": False}},
        )

    def test_import_job_default_options(self):
        self.workspace.import_job(url="https://example.com/x.pfb", filetype="pfb")
        self.assertIsNone(self._payload()["options"])

    def test_get_import_job_status(self):
        self.workspace.get_import_job_status(job_id="job-1")
        self.request_util.run_request.assert_called_once_with(uri=f"{self.base}/importJob/job-1", method="GET")


class TestLinkedAccountAndDrsUris(unittest.TestCase):
    def setUp(self):
        self.request_util = MagicMock()

    def test_get_linked_account(self):
        Terra(request_util=self.request_util).get_linked_account("fence")
        self.request_util.run_request.assert_called_once_with(
            uri="https://externalcreds.dsde-prod.broadinstitute.org/api/oauth/v1/fence",
            method="GET",
            accept_return_codes=[400, 404],
        )
        Terra(request_util=self.request_util, env="dev").get_linked_account("ras")
        self.assertEqual(self.request_util.run_request.call_args.kwargs["uri"],
                         "https://externalcreds.dsde-dev.broadinstitute.org/api/oauth/v1/ras")

    def test_get_drs_uris(self):
        workspace = TerraWorkspace(billing_project="bp", workspace_name="ws", request_util=self.request_util)
        guid = "dg.4503/0d3df55e-9739-42eb-a45b-430bc3a57779"
        rows = {
            "file": [
                {"name": "f1", "attributes": {"object_id": guid, "drs": f"drs://dg.4503:{guid}"}},
                {"name": "f2", "attributes": {"other": "drs://host/x", "n": 1}},
            ],
            "subject": [{"name": "s1", "attributes": {"age": 3}}],
        }
        with patch.object(TerraWorkspace, "get_workspace_entity_info") as entity_info, \
                patch.object(TerraWorkspace, "get_gcp_workspace_metrics",
                             side_effect=lambda entity_type, verbose: rows[entity_type]):
            entity_info.return_value.json.return_value = {"subject": {}, "file": {}}
            self.assertEqual(workspace.get_drs_uris(), {
                f"drs://dg.4503:{guid}": ["file/f1/drs"],
                "drs://host/x": ["file/f2/other"],
            })
            self.assertEqual(workspace.get_drs_uris(include_gen3_guids=True)[f"drs://dg.4503:{guid}"],
                             ["file/f1/object_id", "file/f1/drs"])
