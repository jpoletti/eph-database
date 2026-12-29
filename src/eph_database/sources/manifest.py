"""Per-quarter upstream fingerprinting and INDEC revision detection."""

from __future__ import annotations

import hashlib
from io import BytesIO
import json
import logging
from pathlib import Path
import time
import zipfile

import requests

from eph_database.http import build_http_session
from eph_database.models import (
    Quarter,
    QuarterFingerprint,
    RevisedQuarter,
    RevisionCheckResult,
)
from eph_database.sources.discovery import (
    DEFAULT_HEADERS,
    _is_zip_response,
    build_quarter_urls,
)
from eph_database.sources.download import extract_txt_from_zip

logger = logging.getLogger(__name__)


def sha256_bytes(data: bytes | bytearray | memoryview) -> str:
    """Return the lowercase hex SHA-256 digest of ``data``."""
    return hashlib.sha256(data).hexdigest()

def _parse_content_length(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        parsed = int(value.strip())
        return parsed if parsed >= 0 else None
    except ValueError:
        return None

def _extract_http_validators(
    headers: dict[str, str] | requests.structures.CaseInsensitiveDict[str],
) -> tuple[str | None, str | None, int | None]:
    etag = headers.get("ETag") or headers.get("etag")
    last_modified = headers.get("Last-Modified") or headers.get("last-modified")
    raw_len = headers.get("Content-Length") or headers.get("content-length")
    return (
        etag.strip() if etag else None,
        last_modified.strip() if last_modified else None,
        _parse_content_length(raw_len),
    )

def fingerprint_zip(
    archive: BytesIO,
    *,
    url: str,
    etag: str | None = None,
    last_modified: str | None = None,
    content_length: int | None = None,
    quarter: Quarter | None = None,
) -> QuarterFingerprint:
    """Compute SHA-256 fingerprints for an in-memory INDEC ZIP and its TXT members."""
    archive.seek(0)
    try:
        zip_view = archive.getbuffer()
        zip_hash = sha256_bytes(zip_view)
        actual_len = zip_view.nbytes
        zip_view.release()

        hogar_buf = extract_txt_from_zip(archive, "hogar", quarter=quarter)
        hogar_view = hogar_buf.getbuffer()
        hogar_hash = sha256_bytes(hogar_view)
        hogar_view.release()
        del hogar_buf

        ind_buf = extract_txt_from_zip(archive, "individual", quarter=quarter)
        ind_view = ind_buf.getbuffer()
        ind_hash = sha256_bytes(ind_view)
        ind_view.release()
        del ind_buf
    finally:
        archive.seek(0)

    return QuarterFingerprint(
        url=url,
        etag=etag,
        last_modified=last_modified,
        content_length=content_length if content_length is not None else actual_len,
        zip_sha256=zip_hash,
        hogar_txt_sha256=hogar_hash,
        individual_txt_sha256=ind_hash,
    )

def read_manifest(
    path: str | Path = "quarters_manifest.json",
) -> dict[Quarter, QuarterFingerprint]:
    """Read the per-quarter manifest JSON file, returning ``{}`` if absent."""
    manifest_path = Path(path)
    if not manifest_path.is_file():
        return {}
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(
            f"Invalid manifest format in {manifest_path}: expected JSON object."
        )
    parsed: dict[Quarter, QuarterFingerprint] = {}
    for code, entry in raw.items():
        if not isinstance(entry, dict):
            raise ValueError(
                f"Invalid manifest entry for {code!r} in {manifest_path}."
            )
        parsed[Quarter.parse(code)] = QuarterFingerprint.from_dict(entry)
    return dict(sorted(parsed.items()))

def write_manifest(
    manifest: dict[Quarter, QuarterFingerprint],
    path: str | Path = "quarters_manifest.json",
) -> Path:
    """Persist the per-quarter manifest JSON sorted chronologically by quarter."""
    manifest_path = Path(path)
    ordered = {
        quarter.code: fp.to_dict()
        for quarter, fp in sorted(manifest.items(), key=lambda item: item[0])
    }
    manifest_path.write_text(
        json.dumps(ordered, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    return manifest_path

def fetch_zip_with_fingerprint(
    url: str,
    *,
    quarter: Quarter,
    session: requests.Session | None = None,
    timeout: int = 120,
) -> tuple[BytesIO, QuarterFingerprint]:
    """Download a single INDEC ZIP into memory and compute its fingerprint."""
    client = session or requests
    logger.info("Downloading INDEC ZIP for %s from %s", quarter.code, url)
    response = client.get(url, headers=DEFAULT_HEADERS, timeout=timeout)
    if not _is_zip_response(response):
        content_type = response.headers.get("Content-Type", "unknown")
        raise RuntimeError(
            f"Failed to download EPH data for {quarter.code} ({url}): "
            f"HTTP {response.status_code} (Content-Type: {content_type})"
        )
    etag, last_modified, content_length = _extract_http_validators(
        response.headers
    )
    archive = BytesIO(response.content)
    fp = fingerprint_zip(
        archive,
        url=url,
        etag=etag,
        last_modified=last_modified,
        content_length=content_length,
        quarter=quarter,
    )
    return archive, fp

def _probe_remote_validators(
    url: str,
    *,
    previous: QuarterFingerprint | None,
    session: requests.Session | None,
    timeout: int,
) -> tuple[int, str | None, str | None, int | None, bool]:
    """Probe ``url`` via conditional ``HEAD`` (falling back to streaming ``GET``).

    Returns:
        Tuple of ``(status_code, etag, last_modified, content_length, is_zip)``.
    """
    client = session or requests
    req_headers = dict(DEFAULT_HEADERS)
    if previous is not None and previous.url == url:
        if previous.etag:
            req_headers["If-None-Match"] = previous.etag
        if previous.last_modified:
            req_headers["If-Modified-Since"] = previous.last_modified

    response = client.head(
        url,
        headers=req_headers,
        timeout=timeout,
        allow_redirects=True,
    )
    if response.status_code == 304:
        etag, last_modified, content_length = _extract_http_validators(
            response.headers
        )
        return 304, etag, last_modified, content_length, True
    if response.status_code not in (403, 405):
        etag, last_modified, content_length = _extract_http_validators(
            response.headers
        )
        return (
            response.status_code,
            etag,
            last_modified,
            content_length,
            _is_zip_response(response),
        )

    with client.get(
        url,
        headers=req_headers,
        timeout=timeout,
        allow_redirects=True,
        stream=True,
    ) as fallback:
        if fallback.status_code == 304:
            etag, last_modified, content_length = _extract_http_validators(
                fallback.headers
            )
            return 304, etag, last_modified, content_length, True
        etag, last_modified, content_length = _extract_http_validators(
            fallback.headers
        )
        return (
            fallback.status_code,
            etag,
            last_modified,
            content_length,
            _is_zip_response(fallback),
        )

def _header_change_reasons(
    previous: QuarterFingerprint,
    *,
    target_url: str,
    etag: str | None,
    last_modified: str | None,
    content_length: int | None,
) -> list[str]:
    """Compare remote URL and HTTP validators against ``previous``."""
    reasons: list[str] = []
    if target_url != previous.url:
        reasons.append("URL changed")
    if etag is not None and previous.etag is not None and etag != previous.etag:
        reasons.append(f"ETag changed ({previous.etag} -> {etag})")
    if (
        last_modified is not None
        and previous.last_modified is not None
        and last_modified != previous.last_modified
    ):
        reasons.append(
            f"Last-Modified changed ({previous.last_modified} -> {last_modified})"
        )
    if (
        content_length is not None
        and previous.content_length is not None
        and content_length != previous.content_length
    ):
        reasons.append(
            f"Content-Length changed ({previous.content_length} -> {content_length})"
        )

    # If the server gave no overlapping validators at all, force hash verification
    compared_any = any(
        (
            etag is not None and previous.etag is not None,
            last_modified is not None and previous.last_modified is not None,
            content_length is not None and previous.content_length is not None,
        )
    )
    if not reasons and not compared_any:
        reasons.append("No comparable HTTP validators returned")
    return reasons

def check_for_revisions(
    manifest: dict[Quarter, QuarterFingerprint],
    *,
    catalog: dict[Quarter, str] | None = None,
    session: requests.Session | None = None,
    timeout: int = 20,
    download_timeout: int = 120,
    delay: float = 0.0,
) -> RevisionCheckResult:
    """Detect upstream INDEC revisions for previously ingested quarters.

    Stage A (cheap): checks whether the INDEC HTML catalog changed a quarter's
    URL and sends a conditional ``HEAD`` request (``If-None-Match`` /
    ``If-Modified-Since``). Unchanged quarters return ``304`` (or matching
    validators) with zero body bytes downloaded.

    Stage B (hash confirmation): only for quarters whose URL or HTTP validators
    changed, downloads that single ZIP (~3 MB) and compares the SHA-256 hashes
    of the extracted ``hogar`` and ``individual`` ``.txt`` files against the
    manifest. If the `.txt` contents are identical, the quarter is recorded in
    ``metadata_refreshed`` (and its buffer is discarded immediately) rather
    than triggering a false-positive release.
    """
    result = RevisionCheckResult()
    if not manifest:
        return result

    own_session = session is None
    client = session or build_http_session()
    catalog_map = catalog or {}

    try:
        items = list(sorted(manifest.items(), key=lambda item: item[0]))
        for idx, (quarter, previous) in enumerate(items):
            result.checked_count += 1
            target_url = catalog_map.get(quarter, previous.url)
            url_changed = target_url != previous.url

            try:
                status, etag, last_modified, content_length, is_zip = (
                    _probe_remote_validators(
                        target_url,
                        previous=None if url_changed else previous,
                        session=client,
                        timeout=timeout,
                    )
                )
            except requests.exceptions.RequestException as exc:
                msg = f"HEAD check failed: {exc}"
                logger.warning(
                    "Revision check skipped for %s (%s): %s",
                    quarter.code,
                    target_url,
                    msg,
                )
                result.failed_checks[quarter] = msg
                continue

            if status == 304 and not url_changed:
                result.unchanged_count += 1
                continue

            if status != 200 or not is_zip:
                msg = f"Unexpected HTTP {status} (is_zip={is_zip})"
                logger.warning(
                    "Revision check skipped for %s (%s): %s",
                    quarter.code,
                    target_url,
                    msg,
                )
                result.failed_checks[quarter] = msg
                continue

            reasons = _header_change_reasons(
                previous,
                target_url=target_url,
                etag=etag,
                last_modified=last_modified,
                content_length=content_length,
            )
            if not reasons:
                result.unchanged_count += 1
                continue

            logger.info(
                "Candidate upstream revision detected for %s (%s); "
                "downloading ZIP to confirm content hash.",
                quarter.code,
                "; ".join(reasons),
            )
            try:
                archive, current = fetch_zip_with_fingerprint(
                    target_url,
                    quarter=quarter,
                    session=client,
                    timeout=download_timeout,
                )
            except (
                requests.exceptions.RequestException,
                RuntimeError,
                ValueError,
                zipfile.BadZipFile,
            ) as exc:
                msg = f"Confirmation download failed: {exc}"
                logger.warning(
                    "Could not verify candidate revision for %s: %s",
                    quarter.code,
                    msg,
                )
                result.failed_checks[quarter] = msg
                continue

            content_reasons: list[str] = []
            if current.hogar_txt_sha256 != previous.hogar_txt_sha256:
                content_reasons.append("hogar .txt SHA-256 changed")
            if current.individual_txt_sha256 != previous.individual_txt_sha256:
                content_reasons.append("individual .txt SHA-256 changed")

            if not content_reasons:
                logger.info(
                    "Quarter %s metadata changed (%s) but extracted .txt "
                    "hashes are identical; refreshing manifest metadata only.",
                    quarter.code,
                    "; ".join(reasons),
                )
                del archive
                result.unchanged_count += 1
                result.metadata_refreshed[quarter] = current
            else:
                all_reasons = tuple(reasons + content_reasons)
                logger.warning(
                    "Confirmed upstream revision for %s: %s",
                    quarter.code,
                    "; ".join(all_reasons),
                )
                result.revised[quarter] = RevisedQuarter(
                    quarter=quarter,
                    url=target_url,
                    reasons=all_reasons,
                    previous=previous,
                    current=current,
                )
                result.downloaded_zips[quarter] = archive

            if delay > 0 and idx < len(items) - 1:
                time.sleep(delay)
    finally:
        if own_session:
            client.close()

    return result

def populate_manifest(
    end_quarter: Quarter | str,
    *,
    start_quarter: Quarter | str = "16-2T",
    manifest_path: str | Path = "quarters_manifest.json",
    use_catalog: bool = True,
    delay: float = 0.2,
    timeout: int = 120,
    show_progress: bool = False,
    session: requests.Session | None = None,
) -> dict[Quarter, QuarterFingerprint]:
    """Bootstrap ``quarters_manifest.json`` by fingerprinting one ZIP at a time.

    Streams through ``start_quarter`` .. ``end_quarter``, downloading and
    hashing each quarter's ZIP sequentially and discarding its buffer
    immediately so peak RAM stays around one ZIP (~3 MB).
    """
    start_q = (
        start_quarter
        if isinstance(start_quarter, Quarter)
        else Quarter.parse(start_quarter)
    )
    end_q = (
        end_quarter
        if isinstance(end_quarter, Quarter)
        else Quarter.parse(end_quarter)
    )
    if start_q > end_q:
        raise ValueError(
            f"start_quarter ({start_q.code}) must not be after "
            f"end_quarter ({end_q.code})."
        )

    own_session = session is None
    client = session or build_http_session()
    try:
        quarter_urls = build_quarter_urls(
            end_q,
            start_quarter=start_q,
            use_catalog=use_catalog,
            session=client,
        )
        items = list(quarter_urls.items())
        iterator: object = items
        if show_progress:
            try:
                from tqdm import tqdm

                iterator = tqdm(items, desc="Fingerprinting INDEC ZIPs")
            except ImportError:
                pass

        manifest: dict[Quarter, QuarterFingerprint] = {}
        total = len(items)
        for idx, (quarter, url) in enumerate(iterator):  # type: ignore[arg-type]
            archive, fp = fetch_zip_with_fingerprint(
                url,
                quarter=quarter,
                session=client,
                timeout=timeout,
            )
            del archive
            manifest[quarter] = fp
            if delay > 0 and idx < total - 1:
                time.sleep(delay)

        write_manifest(manifest, manifest_path)
        logger.info(
            "Populated %s with %d quarter fingerprint(s) (%s -> %s).",
            manifest_path,
            len(manifest),
            items[0][0].code if items else "none",
            items[-1][0].code if items else "none",
        )
        return manifest
    finally:
        if own_session:
            client.close()
