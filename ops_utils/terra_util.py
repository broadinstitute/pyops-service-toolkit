"""Utilities for working with Terra."""
import json
import logging
import re
from typing import Any, Optional
import requests
import time
import zipfile
import os

from . import deprecated
from .vars import GCP, APPLICATION_JSON
from .gcp_utils import GCPCloudFunctions
from .request_util import GET, POST, PATCH, PUT, DELETE, RunRequest
from .drs_util import find_drs_uris

# Constants for Terra API links
TERRA_DEV_LINK = "https://firecloud-orchestration.dsde-dev.broadinstitute.org/api"
"""@private"""
TERRA_PROD_LINK = "https://api.firecloud.org/api"
"""@private"""
LEONARDO_LINK = "https://leonardo.dsde-prod.broadinstitute.org/api"
"""@private"""
WORKSPACE_LINK = "https://workspace.dsde-prod.broadinstitute.org/api/workspaces/v1"
"""@private"""
SAM_LINK = "https://sam.dsde-prod.broadinstitute.org/api"
"""@private"""
SAM_DEV_LINK = "https://sam.dsde-dev.broadinstitute.org/api"
"""@private"""
RAWLS_LINK = "https://rawls.dsde-prod.broadinstitute.org/api"
"""@private"""
RAWLS_DEV_LINK = "https://rawls.dsde-dev.broadinstitute.org/api"
"""@private"""
ECM_LINK = "https://externalcreds.dsde-prod.broadinstitute.org/api"
"""@private"""
ECM_DEV_LINK = "https://externalcreds.dsde-dev.broadinstitute.org/api"
"""@private"""

MEMBER = "member"
ADMIN = "admin"


def _rawls_and_sam_links(env: str) -> tuple[str, str]:
    """
    Return the (Rawls, Sam) base links for the given environment.

    Args:
        env (str): Either 'dev' or 'prod' (case-insensitive).

    Returns:
        tuple[str, str]: The Rawls link and the Sam link for that environment.
    """
    if env.lower() == "dev":
        return RAWLS_DEV_LINK, SAM_DEV_LINK
    if env.lower() == "prod":
        return RAWLS_LINK, SAM_LINK
    raise ValueError(f"Invalid environment: {env}. Must be 'dev' or 'prod'.")


class Terra:
    """Class for generic Terra utilities."""

    def __init__(self, request_util: RunRequest, env: str = "prod"):
        """
        Initialize the Terra class.

        **Args:**
        - request_util (`ops_utils.request_util.RunRequest`): An instance of a
            request utility class to handle HTTP requests.
        - env (str, optional): The Terra environment, `dev` or `prod`. Selects the Rawls and Sam
            links. Defaults to `prod`.
        """
        self.request_util = request_util
        """@private"""
        self.rawls_link, self.sam_link = _rawls_and_sam_links(env)
        """@private"""
        self.ecm_link = ECM_DEV_LINK if env.lower() == "dev" else ECM_LINK
        """@private"""

    def get_linked_account(self, provider: str) -> requests.Response:
        """
        Get the current user's link to an outside account (Terra > Profile > External Identities).

        Uses Terra's External Credentials Manager. A data commons such as NHLBI BioData Catalyst must be
        linked before DRSHub can get signed URLs for the user's data there.

        **Args:**
        - provider (str): The provider, e.g. `fence` (NHLBI BioData Catalyst), `dcf-fence` (NCI CRDC),
                `kids-first`, `ras` or `github`.

        **Returns:**
        - requests.Response: The response. 200 means linked; its JSON includes `externalUserId` and
                `expirationTimestamp`. 404 means not linked. 400 means an unknown provider.
        """
        return self.request_util.run_request(
            uri=f"{self.ecm_link}/oauth/v1/{provider}",
            method=GET,
            accept_return_codes=[400, 404],
        )

    def get_user_info(self) -> requests.Response:
        """
        Get the Terra user behind the current credentials (Sam `GET /users/v2/self`).

        Resolves a Terra pet service account to its owning user, so it can be used to find out which
        Terra user a workflow is running as.

        **Returns:**
        - requests.Response: The response from the request. Its JSON includes the user's `email`.
        """
        return self.request_util.run_request(
            uri=f"{self.sam_link}/users/v2/self",
            method=GET
        )

    def get_snapshot_auth_domain(self, snapshot_id: str) -> requests.Response:
        """
        Get the authorization domain of a TDR snapshot (Sam `datasnapshot` resource).

        **Args:**
        - snapshot_id (str): The TDR snapshot id.

        **Returns:**
        - requests.Response: The response from the request. Its JSON is the list of auth-domain group
            names (empty for a snapshot with no auth domain).
        """
        return self.request_util.run_request(
            uri=f"{self.sam_link}/resources/v2/datasnapshot/{snapshot_id}/authDomain",
            method=GET
        )

    def fetch_accessible_workspaces(self, fields: Optional[list[str]]) -> requests.Response:
        """
        Fetch the list of accessible workspaces.

        **Args:**
        - fields (list[str], optional): A list of fields to include in the response. If None, all fields are included.

        **Returns:**
        - requests.Response: The response from the request.
        """
        fields_str = "fields=" + ",".join(fields) if fields else ""
        url = f'{self.rawls_link}/workspaces?{fields_str}'
        return self.request_util.run_request(
            uri=url,
            method=GET
        )

    def get_pet_account_json(self) -> requests.Response:
        """
        Get the service account JSON.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/google/v1/user/petServiceAccount/key"
        return self.request_util.run_request(
            uri=url,
            method=GET
        )


class TerraGroups:
    """A class to manage Terra groups and their memberships."""

    GROUP_MEMBERSHIP_OPTIONS = [MEMBER, ADMIN]
    """@private"""
    CONFLICT_STATUS_CODE = 409
    """@private"""

    def __init__(self, request_util: RunRequest, env: str = "prod"):
        """
        Initialize the TerraGroups class.

        **Args:**
        - request_util (`ops_utils.request_util.RunRequest`): An instance of a request
         utility class to handle HTTP requests.
        - env (str, optional): The Terra environment, `dev` or `prod`. Selects the Sam link.
            Defaults to `prod`.
        """
        self.request_util = request_util
        """@private"""
        self.rawls_link, self.sam_link = _rawls_and_sam_links(env)
        """@private"""

    def _check_role(self, role: str) -> None:
        """
        Check if the role is valid.

        Args:
            role (str): The role to check.

        Raises:
            ValueError: If the role is not one of the allowed options.
        """
        if role not in self.GROUP_MEMBERSHIP_OPTIONS:
            raise ValueError(f"Role must be one of {self.GROUP_MEMBERSHIP_OPTIONS}")

    def get_all_groups(self) -> requests.Response:
        """
        Get all groups.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/groups/v1"
        return self.request_util.run_request(
            uri=url,
            method=GET
        )

    def remove_user_from_group(self, group: str, email: str, role: str) -> requests.Response:
        """
        Remove a user from a group.

        **Args:**
        - group (str): The name of the group.
        - email (str): The email of the user to remove.
        - role (str): The role of the user in the group
            (must be one of `ops_utils.terra_utils.MEMBER` or `ops_utils.terra_utils.ADMIN`).

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/groups/v1/{group}/{role}/{email}"
        self._check_role(role)
        logging.info(f"Removing {email} from group {group}")
        return self.request_util.run_request(
            uri=url,
            method=DELETE
        )

    def create_group(self, group_name: str, continue_if_exists: bool = False) -> requests.Response:
        """
        Create a new group.

        **Args:**
        - group_name (str): The name of the group to create.
        - continue_if_exists (bool, optional): Whether to continue if the group already exists. Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/groups/v1/{group_name}"
        accept_return_codes = [self.CONFLICT_STATUS_CODE] if continue_if_exists else []
        response = self.request_util.run_request(
            uri=url,
            method=POST,
            accept_return_codes=accept_return_codes
        )
        if continue_if_exists and response.status_code == self.CONFLICT_STATUS_CODE:
            logging.info(f"Group {group_name} already exists. Continuing.")
            return response
        else:
            logging.info(f"Created group {group_name}")
            return response

    def delete_group(self, group_name: str) -> requests.Response:
        """
        Delete a group.

        **Args:**
        - group_name (str): The name of the group to delete.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/groups/v1/{group_name}"
        logging.info(f"Deleting group {group_name}")
        return self.request_util.run_request(
            uri=url,
            method=DELETE
        )

    def add_user_to_group(
            self, group: str, email: str, role: str, continue_if_exists: bool = False
    ) -> requests.Response:
        """
        Add a user to a group.

        **Args:**
        - group (str): The name of the group.
        - email (str): The email of the user to add.
        - role (str): The role of the user in the group
            (must be one of `ops_utils.terra_utils.MEMBER` or `ops_utils.terra_utils.ADMIN`).
        - continue_if_exists (bool, optional): Whether to continue if the user is already in the group.
                Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/groups/v1/{group}/{role}/{email}"
        self._check_role(role)
        accept_return_codes = [self.CONFLICT_STATUS_CODE] if continue_if_exists else []
        logging.info(f"Adding {email} to group {group} as {role}")
        return self.request_util.run_request(
            uri=url,
            method=PUT,
            accept_return_codes=accept_return_codes
        )

    def check_group_members(self, group: str, role: str) -> requests.Response:
        """
        Check the members of a group.

        **Args:**
        - group (str): The name of the group.
        - role (str): The role to check for in the group
            (must be one of `ops_utils.terra_utils.MEMBER` or `ops_utils.terra_utils.ADMIN`).

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.sam_link}/groups/v1/{group}/{role}"
        self._check_role(role)
        logging.info(f"Checking {role}s in group {group}")
        return self.request_util.run_request(
            uri=url,
            method=GET
        )


class TerraWorkspace:
    """Terra workspace class to manage workspaces and their attributes."""

    CONFLICT_STATUS_CODE = 409
    """@private"""

    def __init__(self, billing_project: str, workspace_name: str, request_util: RunRequest, env: str = "prod"):
        """
        Initialize the TerraWorkspace class.

        **Args:**
        - billing_project (str): The billing project associated with the workspace.
        - workspace_name (str): The name of the workspace.
        - request_util (`ops_utils.request_util.RunRequest`): An instance of a
            request utility class to handle HTTP requests.
        """
        self.billing_project = billing_project
        """@private"""
        self.workspace_name = workspace_name
        """@private"""
        self.workspace_id = None
        """@private"""
        self.resource_id = None
        """@private"""
        self.storage_container = None
        """@private"""
        self.bucket = None
        """@private"""
        self.wds_url = None
        """@private"""
        self.account_url: Optional[str] = None
        """@private"""
        self.request_util = request_util
        """@private"""
        if env.lower() == "dev":
            self.terra_link = TERRA_DEV_LINK
            """@private"""
        elif env.lower() == "prod":
            self.terra_link = TERRA_PROD_LINK
            """@private"""
        else:
            raise ValueError(f"Invalid environment: {env}. Must be 'dev' or 'prod'.")
        self.rawls_link, self.sam_link = _rawls_and_sam_links(env)
        """@private"""

    def __repr__(self) -> str:
        """
        Return a string representation of the TerraWorkspace instance.

        Returns:
            str: The string representation of the TerraWorkspace instance.
        """
        return f"{self.billing_project}/{self.workspace_name}"

    def _yield_all_entity_metrics(self, entity: str, total_entities_per_page: int = 40000, verbose: bool = True, columns_to_return: list | None = None) -> Any:
        """
        Yield all entity metrics from the workspace.

        Args:
            entity (str): The type of entity to query.
            total_entities_per_page (int, optional): The number of entities per page. Defaults to 40000.
            verbose (bool, optional): If True, will log the progress of fetching entity metrics. Defaults to True.
            columns_to_return (list, optional): A list of columns to return. Defaults to None.

        Yields:
            Any: The JSON response containing entity metrics.
        """
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/entityQuery/{entity}?pageSize={total_entities_per_page}"  # noqa: E501
        if columns_to_return is not None:
            url += f"&fields={','.join(columns_to_return)}"
        response = self.request_util.run_request(
            uri=url,
            method=GET,
            content_type=APPLICATION_JSON
        )
        raw_text = response.text
        first_page_json = json.loads(
            raw_text,
            parse_float=lambda x: int(float(x)) if float(x).is_integer() else float(x)
        )
        yield first_page_json
        total_pages = first_page_json["resultMetadata"]["filteredPageCount"]
        if verbose:
            logging.info(
                f"Looping through {total_pages} pages of data")

        for page in range(2, total_pages + 1):
            if verbose:
                logging.info(f"Getting page {page} of {total_pages}")
            next_page = self.request_util.run_request(
                uri=url,
                method=GET,
                content_type=APPLICATION_JSON,
                params={"page": page}
            )
            raw_text = next_page.text
            page_json = json.loads(
                raw_text,
                parse_float=lambda x: int(float(x)) if float(x).is_integer() else float(x)
            )
            yield page_json

    @staticmethod
    def validate_terra_headers_for_tdr_conversion(table_name: str, headers: list[str]) -> None:
        """Check that all headers follow the standards required by TDR.

        **Args:**
        - table_name (str): The name of the Terra table.
        - headers (list[str]): The headers of the Terra table to validate.

        **Raises:**
        - ValueError if any headers are considered invalid by TDR standards
        """
        tdr_header_allowed_pattern = "^[a-zA-Z][_a-zA-Z0-9]*$"
        tdr_max_header_length = 63

        headers_containing_too_many_characters = []
        headers_contain_invalid_characters = []

        for header in headers:
            if len(header) > tdr_max_header_length:
                headers_containing_too_many_characters.append(header)
            if not re.match(tdr_header_allowed_pattern, header):
                headers_contain_invalid_characters.append(header)

        base_error_message = """In order to proceed, please update the problematic header(s) in you Terra table,
        and then re-attempt the import once all problematic header(s) have been updated to follow TDR rules for
        header naming."""
        too_many_characters_error_message = f"""The following header(s) in table "{table_name}" contain too many
        characters: "{', '.join(headers_containing_too_many_characters)}". The max number of characters for a header
        allowed in TDR is {tdr_max_header_length}.\n"""
        invalid_characters_error_message = f"""The following header(s) in table "{table_name}" contain invalid
        characters: "{', '.join(headers_contain_invalid_characters)}". TDR headers must start with a letter, and must
        only contain numbers, letters, and underscore characters.\n"""

        error_to_report = ""
        if headers_containing_too_many_characters:
            error_to_report += too_many_characters_error_message
        if headers_contain_invalid_characters:
            error_to_report += invalid_characters_error_message
        if error_to_report:
            error_to_report += base_error_message
            raise ValueError(error_to_report)

    def get_workspace_info(self) -> requests.Response:
        """
        Get workspace information.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}"
        logging.info(
            f"Getting workspace info for {self.billing_project}/{self.workspace_name}")
        return self.request_util.run_request(uri=url, method=GET)

    def get_gcp_workspace_metrics(self, entity_type: str, remove_dicts: bool = False, total_entities_per_page: int = 40000, columns_to_return: list | None = None, verbose: bool = True) -> list[dict]:
        """
        Get metrics for a specific entity type in the workspace (specifically for Terra on GCP).

        **Args:**
        - entity_type (str): The type of entity to get metrics for.
        - remove_dicts (bool, optional): Whether to remove dictionaries from the workspace metrics. Defaults to `False`.
        - total_entities_per_page (int, optional): The total number of entities per page. Defaults to 40000.
        - columns_to_return (list | None, optional): A list of columns to return. Defaults to None.
        - verbose (bool, optional): Whether to log verbose output. Defaults to `True`.

        **Returns:**
        - list[dict]: A list of dictionaries containing entity metrics.
        """
        results = []
        if verbose:
            logging.info(f"Getting {entity_type} metadata for {self.billing_project}/{self.workspace_name}")

        for page in self._yield_all_entity_metrics(entity=entity_type, total_entities_per_page=total_entities_per_page, columns_to_return=columns_to_return, verbose=verbose):
            results.extend(page["results"])

        # If remove_dicts is True, remove dictionaries from the workspace metrics
        if remove_dicts:
            for row in results:
                row['attributes'] = self._remove_dict_from_attributes(row['attributes'])
        return results

    def get_flat_list_of_table_entity(self, entity_type: str, remove_dicts: bool = False, columns_to_return: list | None = None, verbose: bool = True) -> list[dict]:
        """
        Convert metrics returned by get_gcp_workspace_metrics to a flat list of dictionaries.

        Adds the entity name to the dictionary with key "{entity_type}_id".

        **Args:**
        - entity_type (str): The type of entity to get metrics for.
        - remove_dicts (bool, optional): Whether to remove dictionaries from the workspace metrics. Defaults to `False`.
        - columns_to_return (list | None, optional): A list of columns to return. Defaults to None.
        - verbose (bool, optional): Whether to log verbose output. Defaults to `True`.

        **Returns:**
        - list[dict]: A list of dictionaries containing entity metrics.
        """
        table_metrics = self.get_gcp_workspace_metrics(
            entity_type=entity_type, remove_dicts=remove_dicts, columns_to_return=columns_to_return, verbose=verbose)
        convert_metrics = []
        for row in table_metrics:
            converted_row = row['attributes']
            converted_row[f"{row['entityType']}_id"] = row['name']
            convert_metrics.append(converted_row)
        return convert_metrics

    def get_drs_uris(self, include_gen3_guids: bool = False) -> dict[str, list[str]]:
        """
        Find every unique DRS URI in the workspace's tables, and where each one is used.

        **Args:**
        - include_gen3_guids (bool, optional): Also count bare Gen3 GUIDs such as `dg.4503/<uuid>` (how a Gen3
                PFB import stores `object_id`), returned as `drs://dg.4503:dg.4503/<uuid>`. Defaults to `False`.

        **Returns:**
        - dict[str, list[str]]: Each DRS URI, mapped to every `table/row/column` it appears in.
        """
        locations: dict[str, list[str]] = {}
        for table in sorted(self.get_workspace_entity_info().json()):
            for row in self.get_gcp_workspace_metrics(entity_type=table, verbose=False):
                for column, value in row.get("attributes", {}).items():
                    for uri in dict.fromkeys(find_drs_uris(value, include_gen3_guids)):
                        locations.setdefault(uri, []).append(f"{table}/{row['name']}/{column}")
        return locations

    def get_specific_entity_metrics(self, entity_type: str, entity_name: str) -> requests.Response:
        """
        Get specific entity metrics for a given entity type and name.

        **Args:**
        - entity_type (str): The type of entity to get metrics for.
        - entity_name (str): The name of the entity to get metrics for.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/entities/{entity_type}/{entity_name}"  # noqa: E501
        return self.request_util.run_request(uri=url, method=GET)

    def _remove_dict_from_attributes(self, attributes: dict) -> dict:
        """
        Remove dictionaries from the attributes.

        Args:
            attributes (dict): The attributes to remove dictionaries from.

        Returns:
            dict: The updated attributes with no dictionaries.
        """
        for key, value in attributes.items():
            attributes[key] = self._remove_dict_from_cell(value)
        return attributes

    def _remove_dict_from_cell(self, cell_value: Any) -> Any:
        """
        Remove a dictionary from a cell.

        Args:
            cell_value (Any): The dictionary to remove.

        Returns:
            Any: The updated cell with no dictionaries.
        """
        if isinstance(cell_value, dict):
            entity_name = cell_value.get("entityName")
            # If the cell value is a dictionary, check if it has an entityName key
            if entity_name:
                # If the cell value is a dictionary with an entityName key, return the entityName
                return entity_name
            entity_list = cell_value.get("items")
            if entity_list or entity_list == []:
                # If the cell value is a list of dictionaries, recursively call this function on each dictionary
                return [
                    self._remove_dict_from_cell(entity) for entity in entity_list
                ]
            return cell_value
        return cell_value

    def get_workspace_bucket(self) -> str:
        """
        Get the workspace bucket name. Does not include the `gs://` prefix.

        **Returns:**
        - str: The bucket name.
        """
        return self.get_workspace_info().json()["workspace"]["bucketName"]

    def get_workspace_entity_info(self, use_cache: bool = True) -> requests.Response:
        """
        Get workspace entity information.

        **Args:**
        - use_cache (bool, optional): Whether to use cache. Defaults to `True`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        use_cache = "true" if use_cache else "false"  # type: ignore[assignment]
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/entities?useCache={use_cache}"
        return self.request_util.run_request(uri=url, method=GET)

    def get_workspace_acl(self) -> requests.Response:
        """
        Get the workspace access control list (ACL).

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/acl"
        return self.request_util.run_request(
            uri=url,
            method=GET
        )

    def update_user_acl(
            self,
            email: str,
            access_level: str,
            can_share: bool = False,
            can_compute: bool = False,
            invite_users_not_found: bool = False,
    ) -> requests.Response:
        """
        Update the access control list (ACL) for a user in the workspace.

        **Args:**
        - email (str): The email of the user.
        - access_level (str): The access level to grant to the user.
        - can_share (bool, optional): Whether the user can share the workspace. Defaults to `False`.
        - can_compute (bool, optional): Whether the user can compute in the workspace. Defaults to `False`.
        - invite_users_not_found (bool, optional): Whether a user that's not found should still be invited to access
                the workspace. Defaults to `False`

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/acl?" + \
              f"inviteUsersNotFound={str(invite_users_not_found).lower()}"
        payload = {
            "email": email,
            "accessLevel": access_level,
            "canShare": can_share,
            "canCompute": can_compute,
        }
        logging.info(
            f"Updating user {email} to {access_level} in workspace {self.billing_project}/{self.workspace_name}")
        response = self.request_util.run_request(
            uri=url,
            method=PATCH,
            content_type=APPLICATION_JSON,
            data="[" + json.dumps(payload) + "]"
        )

        if response.json()["usersNotFound"] and not invite_users_not_found:
            # Will be a list of one user
            user_not_found = response.json()["usersNotFound"][0]
            raise Exception(
                f'The user {user_not_found["email"]} was not found and access was not updated'
            )
        return response

    @deprecated(
        """Firecloud functionality has been sunset. There is currently no support for adding library attributes in Terra."""  # noqa: E501
    )
    def put_metadata_for_library_dataset(self, library_metadata: dict, validate: bool = False) -> requests.Response:
        """
        Update the metadata for a library dataset.

        **Args:**
        - library_metadata (dict): The metadata to update.
        - validate (bool, optional): Whether to validate the metadata. Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        acl = f"{self.terra_link}/library/{self.billing_project}/{self.workspace_name}" + \
              f"/metadata?validate={str(validate).lower()}"
        return self.request_util.run_request(
            uri=acl,
            method=PUT,
            data=json.dumps(library_metadata)
        )

    def update_multiple_users_acl(
            self, acl_list: list[dict], invite_users_not_found: bool = False
    ) -> requests.Response:
        """
        Update the access control list (ACL) for multiple users in the workspace.

        **Args:**
        - acl_list (list[dict]): A list of dictionaries containing the ACL information for each user.
        - invite_users_not_found (bool, optional): Whether a user that's not found should still be invited to access
                the workspace. Defaults to `False`

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/acl?" + \
            f"inviteUsersNotFound={str(invite_users_not_found).lower()}"
        logging.info(
            f"Updating users in workspace {self.billing_project}/{self.workspace_name}")
        response = self.request_util.run_request(
            uri=url,
            method=PATCH,
            content_type=APPLICATION_JSON,
            data=json.dumps(acl_list)
        )

        if response.json()["usersNotFound"] and not invite_users_not_found:
            # Will be a list of one user
            users_not_found = [u["email"] for u in response.json()["usersNotFound"]]
            raise Exception(
                f"The following users were not found and access was not updated: {users_not_found}"
            )
        return response

    def create_workspace(
            self,
            auth_domain: list[dict] = [],
            attributes: dict = {},
            continue_if_exists: bool = False,
            enhanced_bucket_logging: Optional[bool] = None,
            direct_to_rawls: bool = False,
    ) -> requests.Response:
        """
        Create a new workspace in Terra.

        **Args:**
        - auth_domain (list[dict], optional): A list of authorization domains. Should look
                like `[{"membersGroupName": "some_auth_domain"}]`. Defaults to an empty list.
        - attributes (dict, optional): A dictionary of attributes for the workspace. Defaults to an empty dictionary.
        - continue_if_exists (bool, optional): Whether to continue if the workspace already exists. Defaults to `False`.
        - enhanced_bucket_logging (bool, optional): Turn on enhanced access logging for the workspace
                bucket. Set to `True` for a workspace that will hold controlled-access data, especially one
                created without an auth domain that gets one later (e.g. from a data import). Defaults to
                `None` (not sent, so Terra's default applies).
        - direct_to_rawls (bool, optional): Send the request straight to Rawls instead of through
                Firecloud Orchestration (which passes the same request on to Rawls). Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        payload: dict[str, Any] = {
            "namespace": self.billing_project,
            "name": self.workspace_name,
            "authorizationDomain": auth_domain,
            "attributes": attributes,
            "cloudPlatform": GCP
        }
        if enhanced_bucket_logging is not None:
            payload["enhancedBucketLogging"] = enhanced_bucket_logging
        # If workspace already exists then continue if exists
        accept_return_codes = [self.CONFLICT_STATUS_CODE] if continue_if_exists else []
        logging.info(f"Creating workspace {self.billing_project}/{self.workspace_name}")
        response = self.request_util.run_request(
            uri=f"{self.rawls_link if direct_to_rawls else self.terra_link}/workspaces",
            method=POST,
            content_type=APPLICATION_JSON,
            data=json.dumps(payload),
            accept_return_codes=accept_return_codes
        )
        if continue_if_exists and response.status_code == self.CONFLICT_STATUS_CODE:
            logging.info(f"Workspace {self.billing_project}/{self.workspace_name} already exists")
        return response

    def create_workspace_attributes_ingest_dict(self, workspace_attributes: Optional[dict] = None) -> list[dict]:
        """
        Create an ingest dictionary for workspace attributes.

        **Args:**
        - workspace_attributes (dict, optional): A dictionary of workspace attributes. Defaults to None.

        **Returns:**
        - list[dict]: A list of dictionaries containing the workspace attributes.
        """
        # If not provided then call API to get it
        workspace_attributes = (
            workspace_attributes if workspace_attributes
            else self.get_workspace_info().json()["workspace"]["attributes"]
        )

        ingest_dict = []
        for key, value in workspace_attributes.items():
            # If value is dict just use 'items' as value
            if isinstance(value, dict):
                value = value.get("items")
            # If value is list convert to comma separated string
            if isinstance(value, list):
                value = ", ".join(value)
            ingest_dict.append(
                {
                    "attribute": key,
                    "value": str(value) if value else None
                }
            )
        return ingest_dict

    def upload_metadata_to_workspace_table(self, entities_tsv: str) -> requests.Response:
        """
        Upload metadata to the workspace table.

        **Args:**
        - entities_tsv (str): The path to the TSV file containing the metadata to upload.

        **Returns:**
        - requests.Response: The response from the request.
        """
        endpoint = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/flexibleImportEntities"
        data = {"entities": open(entities_tsv, "rb")}
        return self.request_util.upload_file(
            uri=endpoint,
            data=data
        )

    def _batch_upsert(self, update_dict: list) -> requests.Response:
        """
        Run batch upsert on workspace table.

        **Args:**
        - update_dict (dict): A dictionary to update the workspace table.
        **Returns:**
        - requests.Response: The response from the request.
        """
        endpoint = f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}/entities/batchUpsert"
        return self.request_util.run_request(
            uri=endpoint,
            data=json.dumps(update_dict),
            content_type=APPLICATION_JSON,
            method=POST
        )

    def upload_metadata_with_batch_upsert(self, table_data: dict, force: bool = False) -> requests.Response:
        """
        Upload metadata to one or more workspace entity tables using batch upsert.

        Builds the Terra batch upsert payload from a structured input dictionary and calls
        `batch_upsert` with the result.

        **Args:**
        - table_data (dict): A dictionary mapping table names to their data configuration.
            Each entry should have the following structure:

            ```python
            {
                "table_name": {
                    "table_id_column": "column_that_is_the_entity_id",
                    "row_data": [
                        {"column_that_is_the_entity_id": "row1_id", "column_b": "value1", ...},
                        ...
                    ]
                },
                ...
            }
            ```

            - `table_id_column`: The name of the column whose value is used as the entity name
              (`name` field in the upsert payload). This column is **not** included as an attribute
              operation.
            - `row_data`: A list of row dictionaries. Every key except `table_id_column` becomes
              an `AddUpdateAttribute` operation.
        - force (bool, optional): Whether to force update if id column does not match table name + _id.

        **Returns:**
        - requests.Response: The response from the request.
        """
        upsert_payload = []
        table_name_failures = []
        for table_name, config in table_data.items():
            id_column = config["table_id_column"]
            if id_column != f"{table_name}_id":
                table_name_failures.append(
                    f"id column, {id_column}, does not match table {table_name}. This column will be renamed to {table_name}_id."
                    "Use force=True to force update."
                )
            rows = config["row_data"]
            for row in rows:
                entity_name = row.get(id_column)
                if entity_name is None:
                    raise Exception(f"Primary key column '{id_column}' is missing from row data - {row}")
                operations = [
                    {
                        "op": "AddUpdateAttribute",
                        "attributeName": col,
                        "addUpdateAttribute": value,
                    }
                    for col, value in row.items()
                    if col != id_column
                ]
                upsert_payload.append(
                    {
                        "name": entity_name,
                        "entityType": table_name,
                        "operations": operations,
                    }
                )
        if table_name_failures:
            for message in table_name_failures:
                if force:
                    logging.warning(message)
                else:
                    logging.error(message)
            if not force:
                raise Exception("One or more tables have id columns that do not match the expected format."
                                " See error messages above for details. Use force=True to force update.")
        return self._batch_upsert(upsert_payload)

    def get_workspace_workflows(self) -> requests.Response:
        """
        Get the workflows for the workspace.

        **Returns:**
        - requests.Response: The response from the request.
        """
        uri = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/methodconfigs?allRepos=true"
        return self.request_util.run_request(
            uri=uri,
            method=GET
        )

    def import_workflow(self, workflow_dict: dict, continue_if_exists: bool = False) -> requests.Response:
        """
        Import a workflow into the workspace.

        **Args:**
        - workflow_dict (dict): The dictionary containing the workflow information.
        - continue_if_exists (bool, optional): Whether to continue if the workflow
                already exists. Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        uri = f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/methodconfigs"
        workflow_json = json.dumps(workflow_dict)
        accept_return_codes = [self.CONFLICT_STATUS_CODE] if continue_if_exists else []
        return self.request_util.run_request(
            uri=uri,
            method=POST,
            data=workflow_json,
            content_type=APPLICATION_JSON,
            accept_return_codes=accept_return_codes
        )

    def import_job(self, url: str, filetype: str, options: Optional[dict] = None) -> requests.Response:
        """
        Start an asynchronous data import into the workspace's data tables (Firecloud `importJob`).

        **Args:**
        - url (str): The URL of the file to import, e.g. a signed PFB URL from the AnVIL Data Explorer
                or a signed TDR snapshot-export `manifest.json` URL.
        - filetype (str): The import file type, e.g. `pfb` or `tdrexport`.
        - options (dict, optional): Import options, e.g. `{"tdrSyncPermissions": False}` for a
                `tdrexport` import. Defaults to `None`.

        **Returns:**
        - requests.Response: The response from the request. Its JSON includes the import job's `jobId`.
                Poll it with `get_import_job_status`.
        """
        return self.request_util.run_request(
            uri=f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/importJob",
            method=POST,
            content_type=APPLICATION_JSON,
            data=json.dumps({"url": url, "filetype": filetype, "options": options})
        )

    def get_import_job_status(self, job_id: str) -> requests.Response:
        """
        Get the status of an import job started with `import_job`.

        **Args:**
        - job_id (str): The import job id.

        **Returns:**
        - requests.Response: The response from the request. Its JSON includes the job `status`
                (e.g. `Pending`, `Translating`, `ReadyForUpsert`, `Upserting`, `Done`, `Error`).
        """
        return self.request_util.run_request(
            uri=f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/importJob/{job_id}",
            method=GET
        )

    def delete_workspace(self) -> requests.Response:
        """
        Delete a Terra workspace.

        **Returns:**
        - requests.Response: The response from the request.
        """
        return self.request_util.run_request(
            uri=f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}",
            method=DELETE,
            # A successful delete replies 202 with a text/plain message, so a JSON-only Accept header is
            # rejected with 406 Not Acceptable even though the workspace was deleted.
            accept="*/*"
        )

    def update_workspace_attributes(self, attributes: list[dict]) -> requests.Response:
        """
        Update the attributes for the workspace.

        **Args:**
        - attributes (dict): The attributes to update.

        **Returns:**
        - requests.Response: The response from the request.
        """
        return self.request_util.run_request(
            uri=f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/updateAttributes",
            method=PATCH,
            data=json.dumps(attributes),
            content_type=APPLICATION_JSON
        )

    def leave_workspace(
            self, workspace_id: Optional[str] = None, ignore_direct_access_error: bool = False
    ) -> requests.Response:
        """
        Leave a workspace. If workspace ID not supplied, will look it up.

        **Args:**
        - workspace_id (str, optional): The workspace ID. Defaults to None.
        - ignore_direct_access_error (Optional[bool], optional): Whether to ignore direct access errors.
             Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        if not workspace_id:
            workspace_info = self.get_workspace_info().json()
            workspace_id = workspace_info['workspace']['workspaceId']
        accepted_return_code = [403] if ignore_direct_access_error else []

        res = self.request_util.run_request(
            uri=f"{self.sam_link}/resources/v2/workspace/{workspace_id}/leave",
            method=DELETE,
            accept_return_codes=accepted_return_code
        )
        if (res.status_code == 403
                and res.json()["message"] == "You can only leave a resource that you have direct access to."):
            logging.info(
                f"Did not remove user from workspace with id '{workspace_id}' as current user does not have direct"
                f"access to the workspace (they could be an owner on the billing project)"
            )
        return res

    def set_table_column_order(self, column_order: dict) -> requests.Response:
        """
        Set the column order for one or more entity tables in the workspace.

        **Args:**
        - column_order (dict): A dictionary mapping table names to their column configuration. Each table entry
            should have the following structure:

            ```
            {
                "table_name": {
                    "shown": ["col1", "col2", ...],  # Columns to display, in order
                    "hidden": ["col3", "col4", ...]  # Columns to hide
                },
                ...
            }
            ```

        **Returns:**
        - requests.Response: The response from the request.
        """
        logging.info(
            f"Setting column order for tables in workspace {self.billing_project}/{self.workspace_name}"
        )
        return self.update_workspace_attributes(
            attributes=[
                {
                    "op": "AddUpdateAttribute",
                    "attributeName": "workspace-column-defaults",
                    "addUpdateAttribute": json.dumps(column_order)
                }
            ]
        )

    def change_workspace_public_setting(self, public: bool) -> requests.Response:
        """
        Change a workspace's public setting.

        **Args:**
        - public (bool, optional): Whether the workspace should be public. Set to `True` to be made
         public, `False` otherwise.

        **Returns:**
        - requests.Response: The response from the request.
        """
        body = [
            {
                "settingType": "PubliclyReadable",
                "config": {
                    "enabled": public
                }
            }
        ]
        return self.request_util.run_request(
            uri=f"{self.rawls_link}/workspaces/v2/{self.billing_project}/{self.workspace_name}/settings",
            method=PUT,
            content_type=APPLICATION_JSON,
            data=json.dumps(body)
        )

    def check_workspace_public(self, bucket: Optional[str] = None) -> requests.Response:
        """
        Check if a workspace is public.

        **Args:**
        - bucket (str, optional): The bucket name (provided without the `gs://` prefix). Will look
        it up if not provided. Defaults to None.

        **Returns:**
        - requests.Response: The response from the request.
        """
        workspace_bucket = bucket if bucket else self.get_workspace_bucket()
        bucket_prefix_stripped = workspace_bucket.removeprefix("fc-secure-").removeprefix("fc-")
        return self.request_util.run_request(
            uri=f"{self.sam_link}/resources/v2/workspace/{bucket_prefix_stripped}/policies/reader/public",
            method=GET
        )

    def delete_entity_table(self, entity_to_delete: str) -> requests.Response:
        """Delete an entire entity table from a Terra workspace.

        **Args:**
        - entity_to_delete (str): The name of the entity table to delete.

        **Returns:**
        - requests.Response: The response from the request.
        """
        response = self.request_util.run_request(
            uri=f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/entityTypes/{entity_to_delete}",  # noqa: E501
            method=DELETE
        )
        if response.status_code == 204:
            logging.info(
                f"Successfully deleted entity table: '{entity_to_delete}' from workspace: "
                f"'{self.billing_project}/{self.workspace_name}'"
            )
        else:
            logging.error(
                f"Encountered the following error while attempting to delete '{entity_to_delete}' "
                f"table: {response.text}"
            )
        return response

    def save_entity_table_version(self, entity_type: str, version_name: str) -> None:
        """Save an entity table version in a Terra workspace.

        **Args:**
        - entity_type (str): The name of the entity table to save a new version for
        - version_name (str): The name of the new version
        """
        # Get the workspace metrics
        workspace_metrics = self.get_gcp_workspace_metrics(entity_type=entity_type)
        file_name = f"{entity_type}.json"
        # Write the workspace metrics to a JSON file
        with open(file_name, "w") as json_file:
            json.dump(workspace_metrics, json_file)

        # Create a zip file with the same naming convention that Terra backend uses
        timestamp_ms = int(time.time() * 1000)
        zip_file_name = f"{entity_type}.v{timestamp_ms}.zip"
        with zipfile.ZipFile(zip_file_name, "w", zipfile.ZIP_DEFLATED) as zipf:
            zipf.write(file_name, arcname=f"json/{file_name}")

        # Upload the zip file to subdirectory within the workspace's bucket (where Terra expects it to live)
        workspace_info = self.get_workspace_info().json()
        path_to_upload_to = os.path.join(
            "gs://", workspace_info["workspace"]["bucketName"], ".data-table-versions", entity_type, zip_file_name
        )
        gcp_util = GCPCloudFunctions(project=workspace_info["workspace"]["googleProject"])
        # Attempt to get the currently active gcloud account. Default to the workspace creator if that fails
        try:
            active_account = gcp_util.get_active_gcloud_account()
        except Exception as e:
            active_account = workspace_info["workspace"]["createdBy"]
            logging.error(
                f"Encountered the following exception while attempting to get current GCP account: {e}. "
                f"Will set the owner of the new metadata version as the workspace creator instead."
            )
        gcp_util.upload_blob(
            source_file=zip_file_name,
            destination_path=path_to_upload_to,
            custom_metadata={
                "createdBy": active_account,
                "entityType": entity_type,
                "timestamp": timestamp_ms,
                "description": version_name,
            }
        )

    def add_user_comment_to_submission(self, submission_id: str, user_comment: str) -> requests.Response:
        """
        Add a user comment to a submission in Terra.

        **Args:**
        - submission_id (str): The ID of the submission to add a comment to.
        - user_comment (str): The comment to add to the submission.

        **Returns:**
        - requests.Response: The response from the request.
        """
        logging.info(f"Attempting to add user comment: '{user_comment}' to submission: '{submission_id}'")
        return self.request_util.run_request(
            uri=f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}/submissions/{submission_id}",  # noqa: E501
            method=PATCH,
            content_type=APPLICATION_JSON,
            data=json.dumps({"userComment": user_comment}),
        )

    def initiate_submission(
            self,
            method_config_namespace: str,
            method_config_name: str,
            entity_type: str,
            entity_name: str,
            expression: str,
            user_comment: Optional[str],
            use_call_cache: bool = True
    ) -> requests.Response:
        """
        Initiate a submission within a Terra workspace.

        Note - the workflow being initiated MUST already be imported into the workspace.

        **Args:**
        - method_config_namespace (str): The namespace of the method configuration.
        - method_config_name (str): The name of the method configuration to use for the submission
        (i.e. the workflow name).
        - entity_type (str): The entity type to be used as input to the workflow (e.x. "sample", or "sample_set").
        - entity_name (str): The name of the entity to be used as input to the workflow (e.x. "sample_1", or
        "sample_set_1").
        - expression (str): The "expression" to use. For example, if the `entity_type` is `sample` and the workflow is
        launching one sample, this can be left as `this`. If the `entity_type` is `sample_set`, but one workflow should
        be launched PER SAMPLE, the expression should be `this.samples`.
        - user_comment (str, optional): The user comment to add to the submission.
        - use_call_cache (bool, optional): Whether to use the call caching. Defaults to `True`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        payload = {
            "methodConfigurationNamespace": method_config_namespace,
            "methodConfigurationName": method_config_name,
            "entityType": entity_type,
            "entityName": entity_name,
            "expression": expression,
            "useCallCache": use_call_cache,
            "deleteIntermediateOutputFiles": False,
            "useReferenceDisks": False,
            "ignoreEmptyOutputs": False,
        }
        if user_comment:
            payload["userComment"] = user_comment

        return self.request_util.run_request(
            uri=f"{self.terra_link}/workspaces/{self.billing_project}/{self.workspace_name}/submissions",
            method=POST,
            content_type=APPLICATION_JSON,
            data=json.dumps(payload),
        )

    def retry_failed_submission(self, submission_id: str) -> requests.Response:
        """
        Retry a failed submission in Terra.

        **Args:**
        - submission_id (str): The ID of the submission to retry.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}/submissions/{submission_id}/retry"  # noqa: E501
        payload = {"retryType": "Failed"}
        logging.info(
            f"Retrying failed submission: '{submission_id}' in workspace {self.billing_project}/{self.workspace_name}"
        )
        return self.request_util.run_request(
            uri=url,
            method=POST,
            content_type=APPLICATION_JSON,
            data=json.dumps(payload)
        )

    def get_submission_status(self, submission_id: str) -> requests.Response:
        """
        Get the status of a submission in Terra.

        **Args:**
        - submission_id (str): The ID of the submission.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}/submissions/{submission_id}"
        logging.info(
            f"Getting status for submission: '{submission_id}' in workspace {self.billing_project}/{self.workspace_name}"  # noqa: E501
        )
        return self.request_util.run_request(
            uri=url,
            method=GET
        )

    def get_workspace_submission_status(self) -> requests.Response:
        """
        Get the status of all submissions in a Terra workspace.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}/submissions"
        logging.info(
            f"Getting status for all submissions in workspace {self.billing_project}/{self.workspace_name}"
        )
        return self.request_util.run_request(
            uri=url,
            method=GET
        )

    def get_workflow_status(
            self,
            submission_id: str,
            workflow_id: str,
            expand_sub_workflow_metadata: bool = False) -> requests.Response:
        """
        Get the status of a workflow in a submission in Terra.

        **Args:**
        - submission_id (str): The ID of the submission.
        - workflow_id (str): The ID of the workflow.
        - expand_sub_workflow_metadata (bool, optional): Whether to expand the expand_sub workflow metadata.
          Defaults to `False`.

        **Returns:**
        - requests.Response: The response from the request.
        """
        expand_metadata = '?expandSubWorkflows=true' if expand_sub_workflow_metadata else ''
        url = f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}/submissions/{submission_id}/workflows/{workflow_id}{expand_metadata}"  # noqa: E501
        logging.info(
            f"Getting status for workflow: '{workflow_id}' in submission: '{submission_id}' "
            f"in workspace {self.billing_project}/{self.workspace_name}"
        )
        return self.request_util.run_request(
            uri=url,
            method=GET
        )

    def get_workspace_submission_stats(
            self, method_name: Optional[str] = None, retrieve_running_ids: bool = True
    ) -> dict:
        """
        Get submission statistics for a Terra workspace, optionally filtered by method name.

        **Args:**
        - method_name (str, optional): The name of the method to filter statistics by. Defaults to None.
        - retrieve_running_ids (bool, optional): Whether to retrieve the IDs of workflows that are still running.
          Defaults to `True`.

        **Returns:**
        - dict: A dictionary containing submission statistics, including counts of workflows in various states
        """
        submissions = [
            s
            for s in self.get_workspace_submission_status().json()
            # If method_name is provided, filter submissions to only those with that method name
            if (s["methodConfigurationName"] == method_name if method_name else True)
        ]
        method_append = f"with method name '{method_name}'" if method_name else ""
        logging.info(
            f"{len(submissions)} submissions in "
            f"{self.billing_project}/{self.workspace_name} {method_append}"
        )
        workflow_statuses = {
            "submitted": 0,
            "queued": 0,
            "running": 0,
            "aborting": 0,
            "aborted": 0,
            "failed": 0,
            "succeeded": 0,
            "id_still_running": [] if retrieve_running_ids else "NA"
        }
        for submission in submissions:
            wf_status = submission["workflowStatuses"]
            for status, count in wf_status.items():
                if status.lower() in workflow_statuses:
                    workflow_statuses[status.lower()] += count
            # Only look at individual submissions if retrieve running ids set to true
            # and only look at submissions that are still running
            if retrieve_running_ids and submission['status'] not in ["Done", "Aborted"]:
                submission_detailed = self.get_submission_status(submission_id=submission["submissionId"]).json()
                for workflow in submission_detailed["workflows"]:
                    if workflow["status"] in ["Running", "Submitted", "Queued"]:
                        entity_id = workflow["workflowEntity"]["entityName"]
                        workflow_statuses['id_still_running'].append(entity_id)  # type: ignore[attr-defined]
        running_count = workflow_statuses['running'] + workflow_statuses['submitted'] + workflow_statuses['queued']  # type: ignore[operator]  # noqa: E501
        if retrieve_running_ids and len(workflow_statuses['id_still_running']) != running_count:  # type: ignore[arg-type]  # noqa: E501
            logging.warning(
                f"Discrepancy found between total running/pending workflows, {running_count}, "
                f"and the count of ids still running/pending, {len(workflow_statuses['id_still_running'])}. "  # type: ignore[arg-type]  # noqa: E501
                "Workflows may have completed between API calls."
            )
        denominator = workflow_statuses['succeeded'] + workflow_statuses['failed']  # type: ignore[operator]
        if denominator > 0:
            workflow_statuses['success_rate'] = round(
                workflow_statuses['succeeded'] / denominator,
                2
            )
        else:
            workflow_statuses['success_rate'] = 0.0
        return workflow_statuses

    def get_workspace_details(self, terra_google_project_id: str) -> requests.Response:
        """
        Get details of a Terra workspace using the Google project ID.

        **Args:**
        - terra_google_project_id (str): The Google project ID of the Terra workspace.

        **Returns:**
        - requests.Response: The response from the request.
        """
        url = f"{self.rawls_link}/workspaces/{self.billing_project}/{self.workspace_name}?userProject={terra_google_project_id}"  # noqa: E501
        logging.info(
            f"Getting workspace details for workspace '{self.workspace_name}' using Terra Google"
            f" project ID: '{terra_google_project_id}'"
        )
        return self.request_util.run_request(
            uri=url,
            method=GET
        )
