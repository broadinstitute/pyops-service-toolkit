"""Utilities for resolving and checking DRS URIs through Terra's DRSHub."""
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Optional

import requests

from .request_util import POST, RunRequest
from .vars import APPLICATION_JSON

DRSHUB_LINK = "https://drshub.dsde-prod.broadinstitute.org/api/v4/drs/resolve"
"""@private"""
DRSHUB_DEV_LINK = "https://drshub.dsde-dev.broadinstitute.org/api/v4/drs/resolve"
"""@private"""

OK = "ok"
"""The file was read through its signed URL."""
NO_SIGNED_URL = "no_signed_url"
"""No signed URL was returned for the file."""
MISSING_FILE = "missing_file"
"""The signed URL works, but there is no file at that location."""
PERMISSION_DENIED = "permission_denied"
"""The signed URL, or the request for it, was refused."""
SIZE_MISMATCH = "size_mismatch"
"""The file was read, but its stored size differs from the size the DRS record reports."""
ERROR = "error"
"""Any other failure, e.g. a network error or an unexpected HTTP status."""
NOT_RUN = "not_run"
"""The check was not run."""

DRS_URI_PATTERN = re.compile(r"^drs://\S+$")
"""@private"""
GEN3_GUID_PATTERN = re.compile(r"^(dg\.[A-Za-z0-9]+)/[0-9a-fA-F-]{36}$")
"""@private"""
REQUEST_TIMEOUT = 120
"""@private"""


def normalize_drs_uri(value: str, include_gen3_guids: bool = False) -> Optional[str]:
    """
    Return the DRS URI in a string value, or `None` if it is not one.

    **Args:**
    - value (str): The value to look at.
    - include_gen3_guids (bool, optional): Also treat a bare Gen3 GUID such as `dg.4503/<uuid>` (how a Gen3 PFB
            stores `object_id`) as a DRS URI, returned in compact form: `drs://dg.4503:dg.4503/<uuid>`.
            Defaults to `False`.

    **Returns:**
    - Optional[str]: The DRS URI, or `None`.
    """
    value = value.strip()
    if DRS_URI_PATTERN.match(value):
        return value
    if include_gen3_guids:
        match = GEN3_GUID_PATTERN.match(value)
        if match:
            return f"drs://{match.group(1)}:{value}"
    return None


def find_drs_uris(value: Any, include_gen3_guids: bool = False) -> list[str]:
    """
    Find every DRS URI inside a value, such as a Terra table cell.

    Looks inside lists and dictionaries, which covers Terra's list attributes
    (`{"itemsType": "AttributeValue", "items": [...]}`).

    **Args:**
    - value (Any): The value to search.
    - include_gen3_guids (bool, optional): See `normalize_drs_uri`. Defaults to `False`.

    **Returns:**
    - list[str]: The DRS URIs found, in order, possibly with repeats.
    """
    if isinstance(value, str):
        uri = normalize_drs_uri(value, include_gen3_guids)
        return [uri] if uri else []
    if isinstance(value, dict):
        return [uri for item in value.values() for uri in find_drs_uris(item, include_gen3_guids)]
    if isinstance(value, list):
        return [uri for item in value for uri in find_drs_uris(item, include_gen3_guids)]
    return []


@dataclass
class DrsReadCheck:
    """
    The outcome of trying to reach a file one way.

    `result` is one of `OK`, `NO_SIGNED_URL`, `MISSING_FILE`, `PERMISSION_DENIED`, `SIZE_MISMATCH`, `ERROR`
    or `NOT_RUN`; `detail` says why.
    """

    result: str = NOT_RUN
    detail: str = ""


@dataclass
class DrsCheckResult:
    """The outcome of `DrsHub.check_readable` for one DRS URI, with what DRSHub said about the file."""

    drs_uri: str
    file_name: str = ""
    size: Optional[int] = None
    md5: str = ""
    gs_uri: str = ""
    drshub: DrsReadCheck = field(default_factory=DrsReadCheck)

    @property
    def result(self) -> str:
        """The DRSHub check's result."""
        return self.drshub.result


def storage_error_text(text: str) -> str:
    """
    Pull the readable part out of a Google Cloud Storage or AWS S3 XML error.

    **Args:**
    - text (str): The response body.

    **Returns:**
    - str: The `<Details>` or `<Message>` text, or the body itself (at most 1000 characters).
    """
    match = re.search(r"<Details>(.*?)</Details>", text, re.S) or re.search(r"<Message>(.*?)</Message>", text, re.S)
    return (match.group(1) if match else text).strip()[:1000]


def read_first_byte(signed_url: str, headers: Optional[dict] = None,
                    expected_size: Optional[int] = None) -> DrsReadCheck:
    """
    Read only the first byte of a file through a signed URL.

    This proves the file exists and that the signed URL may read it, without downloading the file.
    No credentials are sent: a signed URL carries its own.

    **Args:**
    - signed_url (str): The signed URL.
    - headers (dict, optional): Extra headers the signed URL needs, e.g. DRSHub's `accessUrl.headers`.
    - expected_size (int, optional): The size the DRS record reports. If given, it is compared with the
            stored file's size.

    **Returns:**
    - DrsReadCheck: `OK`, `MISSING_FILE`, `PERMISSION_DENIED`, `SIZE_MISMATCH` or `ERROR`.
    """
    try:
        with requests.get(signed_url, headers={**(headers or {}), "Range": "bytes=0-0"}, stream=True,
                          timeout=REQUEST_TIMEOUT) as read:
            total = read.headers.get("Content-Range", "").rsplit("/", 1)[-1]
            stored_size = int(total) if total.isdigit() else None
            if read.status_code in (200, 206):
                if expected_size is not None and stored_size is not None and expected_size != stored_size:
                    return DrsReadCheck(SIZE_MISMATCH, f"DRS says {expected_size} bytes, storage has {stored_size}")
                return DrsReadCheck(OK)
            if read.status_code == 416 and expected_size == 0:
                return DrsReadCheck(OK, "Empty file")
            if read.status_code == 403:
                return DrsReadCheck(PERMISSION_DENIED, f"HTTP 403: {storage_error_text(read.text)}")
            if read.status_code == 404:
                return DrsReadCheck(MISSING_FILE, "HTTP 404: no file at this location")
            return DrsReadCheck(ERROR, f"HTTP {read.status_code}: {storage_error_text(read.text)}")
    except requests.RequestException as error:
        return DrsReadCheck(ERROR, f"{type(error).__name__}: {error}"[:1000])


class DrsHub:
    """Resolve DRS URIs through Terra's DRSHub, the service Terra workflows and notebooks use."""

    DEFAULT_FIELDS = ["accessUrl", "fileName", "size", "hashes", "gsUri"]
    """@private"""
    CLIENT_ERROR_CODES = [400, 401, 403, 404]
    """@private"""

    def __init__(self, request_util: RunRequest, env: str = "prod"):
        """
        Initialize the DrsHub class.

        **Args:**
        - request_util (`ops_utils.request_util.RunRequest`): An instance of a
            request utility class to handle HTTP requests.
        - env (str, optional): `prod` or `dev`. Defaults to `prod`.
        """
        if env.lower() not in ("prod", "dev"):
            raise ValueError(f"env must be prod or dev, not {env}")
        self.request_util = request_util
        """@private"""
        self.resolve_link = DRSHUB_DEV_LINK if env.lower() == "dev" else DRSHUB_LINK
        """@private"""

    def resolve(self, drs_uri: str, fields: Optional[list[str]] = None,
                cloud_platform: Optional[str] = "gs") -> requests.Response:
        """
        Resolve a DRS URI.

        Errors such as 401, 403 and 404 are returned instead of retried, so a bad URI fails fast.

        **Args:**
        - drs_uri (str): The DRS URI.
        - fields (list[str], optional): The fields to ask for, e.g. `accessUrl`, `fileName`, `size`, `hashes`,
                `gsUri`, `googleServiceAccount`. Defaults to `accessUrl`, `fileName`, `size`, `hashes`, `gsUri`.
        - cloud_platform (str, optional): The cloud the signed URL is for, `gs` or `azure`. Defaults to `gs`.

        **Returns:**
        - requests.Response: The response from DRSHub.
        """
        payload: dict[str, Any] = {"url": drs_uri, "fields": fields or self.DEFAULT_FIELDS}
        if cloud_platform:
            payload["cloudPlatform"] = cloud_platform
        return self.request_util.run_request(
            uri=self.resolve_link,
            method=POST,
            data=json.dumps(payload),
            content_type=APPLICATION_JSON,
            accept_return_codes=self.CLIENT_ERROR_CODES,
        )

    def check_readable(self, drs_uri: str) -> DrsCheckResult:
        """
        Check that a DRS URI can be read the way a Terra workflow or notebook would read it.

        DRSHub must return a signed URL, and reading the first byte through that URL must work.
        Nothing else is downloaded.

        **Args:**
        - drs_uri (str): The DRS URI.

        **Returns:**
        - DrsCheckResult: The result, with the file name, size, md5 and `gs://` path DRSHub reported.
        """
        result = DrsCheckResult(drs_uri=drs_uri)
        try:
            response = self.resolve(drs_uri)
            # DRSHub now and then resolves a file without a signed URL; ask once more before calling it a failure.
            if response.status_code == 200 and not (response.json().get("accessUrl") or {}).get("url"):
                response = self.resolve(drs_uri)
        except requests.RequestException as error:
            result.drshub = DrsReadCheck(ERROR, f"{type(error).__name__}: {error}"[:1000])
            return result
        if response.status_code != 200:
            kind = PERMISSION_DENIED if response.status_code in (401, 403) else NO_SIGNED_URL
            result.drshub = DrsReadCheck(kind, f"DRSHub HTTP {response.status_code}: {response.text[:500]}")
            return result
        body = response.json()
        result.file_name = body.get("fileName") or ""
        result.size = body.get("size")
        result.md5 = (body.get("hashes") or {}).get("md5", "")
        result.gs_uri = body.get("gsUri") or ""
        access = body.get("accessUrl") or {}
        if not access.get("url"):
            result.drshub = DrsReadCheck(NO_SIGNED_URL, "DRSHub found the file but returned no signed URL")
        else:
            result.drshub = read_first_byte(access["url"], access.get("headers"), result.size)
        return result

    def check_many(self, drs_uris: list[str], workers: int = 8) -> list[DrsCheckResult]:
        """
        Run `check_readable` on many DRS URIs at the same time.

        **Args:**
        - drs_uris (list[str]): The DRS URIs.
        - workers (int, optional): How many to check at once. Defaults to `8`.

        **Returns:**
        - list[DrsCheckResult]: One result per DRS URI, in the same order.
        """
        results: list[DrsCheckResult] = []
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for count, result in enumerate(pool.map(self.check_readable, drs_uris), start=1):
                results.append(result)
                if count % 100 == 0:
                    logging.info(f"Checked {count}/{len(drs_uris)} DRS URIs")
        return results
