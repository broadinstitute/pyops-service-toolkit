"""Utilities for working with Gen3 data commons, such as NHLBI BioData Catalyst (BDC)."""
import json
import logging
import os
import re
import stat
import threading
import time
from typing import Any, Optional

import requests

from .drs_util import ERROR, NO_SIGNED_URL, PERMISSION_DENIED, DrsReadCheck, read_first_byte

BDC_GEN3_LINK = "https://gen3.biodatacatalyst.nhlbi.nih.gov"
"""NHLBI BioData Catalyst's Gen3 commons."""
DEFAULT_GEN3_CREDENTIALS = os.path.expanduser("~/.gen3/credentials.json")
"""Where Gen3 tools look for an API key file by default."""

GEN3_GUID_IN_TEXT = re.compile(r"(dg\.[A-Za-z0-9]+/[0-9a-fA-F-]{36})")
"""@private"""
REQUEST_TIMEOUT = 120
"""@private"""
INDEX_PAGE_SIZE = 1024
"""@private"""


def gen3_guid_from_drs_uri(drs_uri: str) -> Optional[str]:
    """
    Get the Gen3 GUID out of a DRS URI.

    Works for the compact form (`drs://dg.4503:dg.4503/<uuid>`), the host form
    (`drs://<commons host>/dg.4503/<uuid>`) and a bare GUID.

    **Args:**
    - drs_uri (str): The DRS URI.

    **Returns:**
    - Optional[str]: The GUID, e.g. `dg.4503/<uuid>`, or `None` if there is none.
    """
    match = GEN3_GUID_IN_TEXT.search(drs_uri)
    return match.group(1) if match else None


class Gen3:
    """
    Read a Gen3 commons' metadata and file index, and get signed download links.

    Discovery metadata and the file index are public, so those methods need no login. Signed URLs need a
    Gen3 API key file (from the commons' profile page) and access to the data.

    Calls go out with plain `requests`, not `RunRequest`: `RunRequest` adds your Google token to every
    request, and that token should not be sent to a Gen3 commons.
    """

    TOKEN_REFRESH_SECONDS = 15 * 60
    """@private"""

    def __init__(self, base_url: str = BDC_GEN3_LINK, credentials_path: Optional[str] = None):
        """
        Initialize the Gen3 class.

        **Args:**
        - base_url (str, optional): The commons' URL. Defaults to BioData Catalyst.
        - credentials_path (str, optional): A Gen3 API key file. Only needed for signed URLs. It is
                read the first time one is requested. Defaults to `None`.
        """
        self.base_url = base_url.rstrip("/")
        """@private"""
        self.credentials_path = credentials_path
        """@private"""
        self.session = requests.Session()
        """@private"""
        self._lock = threading.Lock()
        self._access_token = ""
        self._token_time = 0.0

    def _get(self, path: str, params: Optional[dict] = None) -> requests.Response:
        return self.session.get(f"{self.base_url}{path}", params=params, timeout=REQUEST_TIMEOUT)

    def get_discovery_metadata(self, guid: str) -> requests.Response:
        """
        Get a study's Discovery page metadata from the Metadata Service (MDS).

        **Args:**
        - guid (str): The study's key, e.g. a dbGaP accession such as `phs003768.v4.p2.c1`.

        **Returns:**
        - requests.Response: The response. Its JSON's `gen3_discovery` holds the study's metadata, such as
                `authz`, `project_id`, `full_name` and `objects` (e.g. the study's PFB files). A 404 means the
                commons has no such study. An archived version has `doi_tombstone` set to `"True"`.
        """
        return self._get(f"/mds/metadata/{guid}")

    def find_discovery_guids(self, dbgap_phs: str) -> list[str]:
        """
        Find every Discovery entry for a dbGaP study, e.g. one per version and consent group.

        Archived versions are usually not returned.

        **Args:**
        - dbgap_phs (str): The study's phs, e.g. `phs003768`.

        **Returns:**
        - list[str]: The matching keys, e.g. `["phs003768.v4.p2.c1"]`, sorted.
        """
        response = self._get("/mds/metadata", params={
            "_guid_type": "discovery_metadata", "gen3_discovery.dbgap_phs": dbgap_phs, "data": "false", "limit": 1000,
        })
        response.raise_for_status()
        return sorted(response.json())

    def list_index_records(self, authz: str) -> list[dict]:
        """
        List every file the commons' index (indexd) holds under an authz resource, including earlier releases.

        **Args:**
        - authz (str): The resource, e.g. `/programs/RECOVER/projects/RC_Autopsy_GRU` (a study's `authz`).

        **Returns:**
        - list[dict]: The index records: `did` (the GUID), `file_name`, `size`, `hashes`, `urls`,
                `created_date` and more. `file_name` can be empty; the last part of a URL in `urls` names the file.
        """
        records: list[dict] = []
        start: Optional[str] = None
        while True:
            params: dict[str, Any] = {"authz": authz, "limit": INDEX_PAGE_SIZE}
            if start:
                params["start"] = start
            response = self._get("/index/index", params=params)
            response.raise_for_status()
            page = response.json().get("records", [])
            records.extend(page)
            if len(page) < INDEX_PAGE_SIZE:
                return records
            start = page[-1]["did"]

    def _refresh_access_token(self) -> None:
        if not self.credentials_path:
            raise ValueError("A Gen3 API key file (credentials_path) is needed for signed URLs")
        if not os.path.exists(self.credentials_path):
            raise FileNotFoundError(
                f"No Gen3 API key at {self.credentials_path}. Create one on {self.base_url}/identity and save it there."
            )
        if os.stat(self.credentials_path).st_mode & (stat.S_IRGRP | stat.S_IROTH):
            logging.warning(f"{self.credentials_path} is readable by other users. Run: chmod 600 {self.credentials_path}")
        with open(self.credentials_path) as handle:
            credentials = json.load(handle)
        response = requests.post(
            f"{self.base_url}/user/credentials/api/access_token",
            json={"api_key": credentials["api_key"], "key_id": credentials.get("key_id")},
            timeout=REQUEST_TIMEOUT,
        )
        if response.status_code in (400, 401, 403):
            raise PermissionError(
                f"{self.base_url} rejected the API key in {self.credentials_path} (HTTP {response.status_code}). "
                "API keys expire after 30 days; create a new one on your profile page."
            )
        response.raise_for_status()
        self._access_token = response.json()["access_token"]
        self._token_time = time.monotonic()

    def get_access_token(self) -> str:
        """
        Get an access token for the commons from the API key file, refreshing it before it expires.

        Safe to call from several threads.

        **Returns:**
        - str: The access token.
        """
        with self._lock:
            if not self._access_token or time.monotonic() - self._token_time > self.TOKEN_REFRESH_SECONDS:
                self._refresh_access_token()
            return self._access_token

    def request_signed_url(self, guid: str, protocol: Optional[str] = None,
                           expires_in: int = 3600) -> requests.Response:
        """
        Ask the commons for a signed download link to a file.

        **Args:**
        - guid (str): The file's GUID, e.g. `dg.4503/<uuid>`.
        - protocol (str, optional): Which copy to link to: `gs` (Google Cloud) or `s3` (AWS). Defaults to the
                commons' choice.
        - expires_in (int, optional): Seconds the link stays valid. Defaults to `3600`.

        **Returns:**
        - requests.Response: The response. Its JSON's `url` is the signed link. A 401 or 403 means the API key's
                account cannot read the file.
        """
        params: dict[str, Any] = {"expires_in": expires_in}
        if protocol:
            params["protocol"] = protocol
        return requests.get(
            f"{self.base_url}/user/data/download/{guid}",
            params=params,
            headers={"Authorization": f"Bearer {self.get_access_token()}"},
            timeout=REQUEST_TIMEOUT,
        )

    def get_signed_url(self, guid: str, protocol: Optional[str] = None, expires_in: int = 3600) -> str:
        """
        Get a signed download link to a file, e.g. a PFB to pass to `TerraWorkspace.import_job`.

        The link works like a password for that file until it expires: don't log it.

        **Args:**
        - guid (str): The file's GUID, e.g. `dg.4503/<uuid>`.
        - protocol (str, optional): `gs` or `s3`. Defaults to the commons' choice.
        - expires_in (int, optional): Seconds the link stays valid. Defaults to `3600`.

        **Returns:**
        - str: The signed link.
        """
        response = self.request_signed_url(guid, protocol, expires_in)
        if response.status_code in (401, 403):
            raise PermissionError(
                f"{self.base_url} refused a download link for {guid} (HTTP {response.status_code}). "
                "The API key's account may not have access to this data."
            )
        response.raise_for_status()
        return response.json()["url"]

    def check_readable(self, guid: str, protocol: str, expected_size: Optional[int] = None) -> DrsReadCheck:
        """
        Check that the commons gives a signed link to a file's copy in one cloud, and that it can be read.

        Reads only the first byte through the link (see `ops_utils.drs_util.read_first_byte`).

        **Args:**
        - guid (str): The file's GUID, e.g. `dg.4503/<uuid>`.
        - protocol (str): `gs` (Google Cloud) or `s3` (AWS).
        - expected_size (int, optional): The size the file should have.

        **Returns:**
        - DrsReadCheck: `OK`, `NO_SIGNED_URL`, `MISSING_FILE`, `PERMISSION_DENIED`, `SIZE_MISMATCH` or `ERROR`.
        """
        try:
            response = self.request_signed_url(guid, protocol=protocol, expires_in=300)
        except requests.RequestException as error:
            return DrsReadCheck(ERROR, f"{type(error).__name__}: {error}"[:1000])
        if response.status_code in (401, 403):
            return DrsReadCheck(PERMISSION_DENIED, f"Signed URL refused (HTTP {response.status_code})")
        if response.status_code != 200:
            return DrsReadCheck(NO_SIGNED_URL, f"HTTP {response.status_code}: {response.text[:500]}")
        return read_first_byte(response.json()["url"], expected_size=expected_size)
