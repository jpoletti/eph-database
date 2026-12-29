"""Publish merged EPH datasets to a GitHub Release."""

from __future__ import annotations

from datetime import UTC, date, datetime
import hashlib
import io
import json
import logging
import os
from pathlib import Path
import time

import requests

from eph_database.http import DEFAULT_RETRY_STATUS_CODES, build_http_session
from eph_database.models import (
    DatasetSummary,
    DiscoveredQuarter,
    QualityReport,
    Quarter,
    QuarterFingerprint,
    RevisedQuarter,
)

logger = logging.getLogger(__name__)

GITHUB_API_URL = "https://api.github.com"

_ASSET_CONTENT_TYPES: dict[str, str] = {
    ".zip": "application/zip",
    ".parquet": "application/vnd.apache.parquet",
    ".json": "application/json",
    ".txt": "text/plain; charset=utf-8",
}


def guess_asset_content_type(asset_name: str) -> str:
    """Return an appropriate HTTP Content-Type header for a release asset."""
    suffix = Path(asset_name).suffix.lower()
    return _ASSET_CONTENT_TYPES.get(suffix, "application/octet-stream")


def compute_asset_info(
    source: str | Path | bytes | bytearray | io.BytesIO,
    name: str | None = None,
) -> dict[str, object]:
    """Compute ``{name, size_bytes, sha256}`` for a local file or in-memory buffer."""
    hasher = hashlib.sha256()
    if isinstance(source, (str, Path)):
        path = Path(source)
        asset_name = name or path.name
        size_bytes = 0
        with path.open("rb") as fh:
            while chunk := fh.read(1024 * 1024):
                hasher.update(chunk)
                size_bytes += len(chunk)
        return {
            "name": asset_name,
            "size_bytes": size_bytes,
            "sha256": hasher.hexdigest(),
        }

    if not name:
        raise ValueError("name is required when hashing an in-memory buffer.")

    if isinstance(source, io.BytesIO):
        view = source.getbuffer()
        try:
            hasher.update(view)
            size_bytes = view.nbytes
        finally:
            view.release()
    elif isinstance(source, (bytes, bytearray)):
        hasher.update(source)
        size_bytes = len(source)
    else:
        raise TypeError(
            f"Unsupported asset source type {type(source).__name__}."
        )

    return {
        "name": name,
        "size_bytes": size_bytes,
        "sha256": hasher.hexdigest(),
    }


def build_sha256sums(asset_infos: list[dict[str, object]]) -> str:
    """Format standard ``sha256sum`` output for release data assets."""
    ordered = sorted(asset_infos, key=lambda item: str(item["name"]))
    return "".join(f"{item['sha256']}  {item['name']}\n" for item in ordered)


def write_sha256sums(
    asset_paths: list[str | Path],
    output_path: str | Path = "SHA256SUMS.txt",
) -> tuple[Path, list[dict[str, object]]]:
    """Hash ``asset_paths``, write ``SHA256SUMS.txt``, and return ``(path, infos)``."""
    infos = [compute_asset_info(Path(p)) for p in asset_paths]
    infos.sort(key=lambda item: str(item["name"]))
    target = Path(output_path)
    target.write_text(build_sha256sums(infos), encoding="utf-8")
    logger.info("Wrote checksums for %d asset(s) to %s", len(infos), target)
    return target, infos


def build_release_metadata(
    *,
    repo: str,
    tag: str,
    latest_quarter: Quarter,
    datasets: dict[str, DatasetSummary],
    assets: list[dict[str, object]],
    new_quarters: list[Quarter] | None = None,
    revised_quarters: list[Quarter] | None = None,
    manifest: dict[Quarter, QuarterFingerprint] | None = None,
    generated_at: datetime | None = None,
    is_rebuild: bool = False,
) -> dict[str, object]:
    """Build a structured, JSON-serializable metadata payload for a release."""
    timestamp = (generated_at or datetime.now(UTC)).astimezone(UTC)
    added = sorted(set(new_quarters or []))
    revised = sorted(set(revised_quarters or []))

    if is_rebuild:
        release_type = "rebuild"
    elif revised and not added:
        release_type = "revision"
    else:
        release_type = "update"

    covered_quarters: set[Quarter] = set()
    for summary in datasets.values():
        for code in summary.quarters:
            covered_quarters.add(Quarter.parse(code))
    ordered_covered = [q.code for q in sorted(covered_quarters)]

    payload: dict[str, object] = {
        "schema_version": 1,
        "repo": repo,
        "release_tag": tag,
        "release_type": release_type,
        "generated_at_utc": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latest_quarter": latest_quarter.code,
        "quarters_covered": ordered_covered,
        "quarters_count": len(ordered_covered),
        "newly_added_quarters": [q.code for q in added],
        "revised_quarters": [q.code for q in revised],
        "assets": sorted(assets, key=lambda item: str(item["name"])),
        "datasets": {
            name: summary.to_dict() for name, summary in sorted(datasets.items())
        },
    }
    if manifest:
        payload["indec_sources"] = {
            q.code: fp.to_dict() for q, fp in sorted(manifest.items())
        }
    return payload


def serialize_release_metadata(metadata: dict[str, object]) -> bytes:
    """Serialize release metadata dict to UTF-8 JSON bytes with a trailing newline."""
    return (json.dumps(metadata, indent=2, sort_keys=False) + "\n").encode("utf-8")


def write_release_metadata(
    metadata: dict[str, object],
    output_path: str | Path = "metadata.json",
) -> Path:
    """Write ``metadata.json`` to disk."""
    target = Path(output_path)
    target.write_bytes(serialize_release_metadata(metadata))
    logger.info("Wrote release metadata to %s", target)
    return target


def build_rebuild_release_tag(
    latest_quarter: Quarter,
    *,
    as_of: date | None = None,
    tag_override: str | None = None,
) -> str:
    """Build the GitHub Release tag name for a full database rebuild.

    Uses ``tag_override`` when explicitly provided, otherwise appends a UTC
    date suffix (e.g. ``'26-2T-20261225'``) so full rebuilds never collide
    with an existing quarter tag while still advancing ``releases/latest``.
    """
    if tag_override:
        return tag_override.strip()
    stamp = (as_of or datetime.now(UTC).date()).strftime("%Y%m%d")
    return f"{latest_quarter.code}-{stamp}"


def build_release_tag(
    latest_quarter: Quarter,
    *,
    has_new_quarters: bool,
    revised_quarters: list[Quarter] | None = None,
    as_of: date | None = None,
) -> str:
    """Build the GitHub Release tag name for an update or revision release.

    When new quarters are added, uses ``latest_quarter.code`` (e.g. ``'26-3T'``).
    When only previously ingested quarters were revised by INDEC, appends the
    UTC date suffix (e.g. ``'26-2T-20261225'``) so earlier release tags remain
    immutable while ``releases/latest`` advances to the corrected data.
    """
    if has_new_quarters or not revised_quarters:
        return latest_quarter.code
    stamp = (as_of or datetime.now(UTC).date()).strftime("%Y%m%d")
    return f"{latest_quarter.code}-{stamp}"


def _format_assets_section(assets: list[dict[str, object]]) -> list[str]:
    """Format a Markdown table summarizing uploaded release data assets."""
    lines = [
        "",
        "### Release Assets",
        "",
        "| Asset | Size | SHA-256 |",
        "| --- | ---: | --- |",
    ]
    for item in sorted(assets, key=lambda entry: str(entry["name"])):
        size_mb = int(item["size_bytes"]) / (1024 * 1024)
        sha_short = str(item["sha256"])[:12]
        lines.append(f"| `{item['name']}` | {size_mb:.2f} MB | `{sha_short}...` |")
    lines.append("")
    lines.append("Full checksums and schema metadata are attached in `SHA256SUMS.txt` and `metadata.json`.")
    return lines


def build_release_notes(
    new_quarters: list[Quarter],
    reports: list[QualityReport] | None = None,
    discovered: dict[Quarter, DiscoveredQuarter] | None = None,
    revised: dict[Quarter, RevisedQuarter] | None = None,
    revised_quarters: list[Quarter] | None = None,
    latest_quarter: Quarter | None = None,
    assets: list[dict[str, object]] | None = None,
) -> str:
    """Format human-readable GitHub Release notes for an update or revision."""
    revised_map = revised or {}
    all_revised = sorted(set(revised_map) | set(revised_quarters or []))
    if latest_quarter is not None:
        latest = latest_quarter.code
    elif new_quarters:
        latest = new_quarters[-1].code
    elif all_revised:
        latest = all_revised[-1].code
    else:
        raise ValueError(
            "At least one of new_quarters, revised, revised_quarters, or "
            "latest_quarter must be provided."
        )

    lines = [f"EPH data updated through **{latest}**."]

    if new_quarters:
        added = ", ".join(q.code for q in new_quarters)
        lines.extend(["", f"Newly added quarter(s): {added}."])

    if all_revised:
        revised_codes = ", ".join(q.code for q in all_revised)
        lines.extend(
            [
                "",
                f"Revised quarter(s) (upstream INDEC corrections): {revised_codes}.",
            ]
        )

    if discovered and new_quarters:
        source_lines = [
            f"- `{quarter.code}`: {discovered[quarter].layer_label} — `{discovered[quarter].url}`"
            for quarter in new_quarters
            if quarter in discovered
        ]
        if source_lines:
            lines.append("")
            lines.append("### Discovery Sources")
            lines.extend(source_lines)

    if revised_map:
        lines.append("")
        lines.append("### Upstream Revisions Replaced")
        for quarter in sorted(revised_map):
            rev = revised_map[quarter]
            reason_text = "; ".join(rev.reasons)
            lines.append(f"- `{quarter.code}`: {reason_text} — `{rev.url}`")

    if assets:
        lines.extend(_format_assets_section(assets))

    if reports:
        lines.append("")
        lines.append("### Data Quality Summary")
        for report in reports:
            lines.append("```text")
            lines.append(report.summary())
            lines.append("```")
    return "\n".join(lines)


def build_rebuild_release_notes(
    quarters: list[Quarter],
    reports: list[QualityReport] | None = None,
    assets: list[dict[str, object]] | None = None,
) -> str:
    """Format human-readable GitHub Release notes for a full database rebuild."""
    if not quarters:
        raise ValueError("quarters must not be empty.")
    first = quarters[0].code
    latest = quarters[-1].code
    lines = [
        f"Full EPH database rebuild covering **{first}** through "
        f"**{latest}** ({len(quarters)} quarters).",
    ]
    if assets:
        lines.extend(_format_assets_section(assets))
    if reports:
        passed = sum(1 for r in reports if r.passed)
        failed = len(reports) - passed
        status = (
            f"{passed}/{len(reports)} passed, {failed} failed"
            if failed
            else f"{passed}/{len(reports)} passed"
        )
        lines.extend(
            [
                "",
                f"### Data Quality Summary ({status})",
                "<details>",
                "<summary>Per-quarter quality reports</summary>",
                "",
                "```text",
                *(report.summary() for report in reports),
                "```",
                "</details>",
            ]
        )
    return "\n".join(lines)


def resolve_github_token(token: str | None = None) -> str:
    """Resolve a GitHub token from ``token``, ``GITHUB_TOKEN``, or ``GH_TOKEN``."""
    resolved = token or os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not resolved:
        raise RuntimeError(
            "GitHub authentication token is required. Pass `token=...` or set "
            "the GITHUB_TOKEN (or GH_TOKEN) environment variable."
        )
    return resolved


def _github_api_headers(auth_token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {auth_token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def resolve_available_release_tag(
    repo: str,
    base_tag: str,
    *,
    token: str | None = None,
    session: requests.Session | None = None,
    timeout: int = 30,
    max_attempts: int = 20,
) -> str:
    """Return ``base_tag`` or a numeric suffix (``-2``, ``-3``, ...) not yet used on GitHub.

    Prevents same-day tag collisions when multiple revision or rebuild releases
    are cut on the same UTC date.
    """
    auth_token = resolve_github_token(token)
    api_headers = _github_api_headers(auth_token)
    own_session = session is None
    client = session or build_http_session()
    try:
        for attempt in range(1, max_attempts + 1):
            candidate = base_tag if attempt == 1 else f"{base_tag}-{attempt}"
            url = f"{GITHUB_API_URL}/repos/{repo}/releases/tags/{candidate}"
            resp = client.get(url, headers=api_headers, timeout=timeout)
            if resp.status_code == 404:
                if candidate != base_tag:
                    logger.info(
                        "Release tag '%s' already exists on %s; using '%s'.",
                        base_tag,
                        repo,
                        candidate,
                    )
                return candidate
            if resp.status_code == 200:
                continue
            raise RuntimeError(
                f"Failed to check availability of release tag '{candidate}': "
                f"HTTP {resp.status_code} - {resp.text}"
            )
    finally:
        if own_session:
            client.close()

    raise RuntimeError(
        f"Could not find an unused release tag derived from '{base_tag}' "
        f"after {max_attempts} attempts."
    )


def _strip_upload_template(upload_url: str) -> str:
    """Convert GitHub's RFC 6570 upload_url template into a plain URL."""
    return upload_url.split("{", 1)[0]


def _delete_stale_draft_asset(
    client: requests.Session,
    *,
    repo: str,
    release_id: int | str,
    asset_name: str,
    api_headers: dict[str, str],
    timeout: int,
) -> bool:
    """Best-effort removal of a partial/conflicting asset on a draft release."""
    assets_url = f"{GITHUB_API_URL}/repos/{repo}/releases/{release_id}/assets"
    try:
        resp = client.get(assets_url, headers=api_headers, timeout=timeout)
        if resp.status_code != 200:
            return False
        assets = resp.json()
        if not isinstance(assets, list):
            return False
        deleted = False
        for item in assets:
            if isinstance(item, dict) and item.get("name") == asset_name and item.get("id"):
                del_url = f"{GITHUB_API_URL}/repos/{repo}/releases/assets/{item['id']}"
                del_resp = client.delete(del_url, headers=api_headers, timeout=timeout)
                if del_resp.status_code in (200, 204):
                    logger.info(
                        "Deleted stale partial asset '%s' (id=%s) before retry.",
                        asset_name,
                        item["id"],
                    )
                    deleted = True
        return deleted
    except Exception as exc:
        logger.warning(
            "Failed to clean up stale asset '%s' on draft release %s: %s",
            asset_name,
            release_id,
            exc,
        )
        return False


def _delete_draft_release(
    client: requests.Session,
    *,
    repo: str,
    release_id: int | str,
    api_headers: dict[str, str],
    timeout: int,
) -> None:
    """Best-effort cleanup of an incomplete draft release after an upload failure."""
    delete_url = f"{GITHUB_API_URL}/repos/{repo}/releases/{release_id}"
    try:
        resp = client.delete(delete_url, headers=api_headers, timeout=timeout)
        if resp.status_code in (200, 204):
            logger.info(
                "Cleaned up incomplete draft release id=%s on %s.",
                release_id,
                repo,
            )
        else:
            logger.warning(
                "Could not delete incomplete draft release id=%s on %s: HTTP %s",
                release_id,
                repo,
                resp.status_code,
            )
    except Exception as exc:
        logger.warning(
            "Could not delete incomplete draft release id=%s on %s: %s",
            release_id,
            repo,
            exc,
        )


def _request_json_with_retries(
    client: requests.Session,
    method: str,
    url: str,
    *,
    json_payload: dict[str, object],
    headers: dict[str, str],
    timeout: int,
    max_retries: int,
    retry_backoff: float,
    description: str,
) -> requests.Response:
    """Execute a GitHub API JSON ``POST``/``PATCH`` with transient retries."""
    request_fn = getattr(client, method.lower())
    attempts = max(1, max_retries + 1)

    for attempt in range(attempts):
        try:
            resp = request_fn(
                url,
                json=json_payload,
                headers=headers,
                timeout=timeout,
            )
        except requests.exceptions.RequestException as exc:
            if attempt < attempts - 1:
                wait = retry_backoff * (2**attempt)
                logger.warning(
                    "%s failed (%s); retrying in %.1fs (%d/%d).",
                    description,
                    exc,
                    wait,
                    attempt + 1,
                    attempts - 1,
                )
                if wait > 0:
                    time.sleep(wait)
                continue
            raise RuntimeError(
                f"{description} failed after {attempts} attempt(s): {exc}"
            ) from exc

        if (
            resp.status_code in DEFAULT_RETRY_STATUS_CODES
            and attempt < attempts - 1
        ):
            wait = retry_backoff * (2**attempt)
            logger.warning(
                "%s returned HTTP %s; retrying in %.1fs (%d/%d).",
                description,
                resp.status_code,
                wait,
                attempt + 1,
                attempts - 1,
            )
            if wait > 0:
                time.sleep(wait)
            continue

        return resp

    raise RuntimeError(f"{description} failed after {attempts} attempt(s).")


def _upload_single_asset(
    client: requests.Session,
    *,
    repo: str,
    release_id: int | str | None,
    upload_base: str,
    asset_name: str,
    api_headers: dict[str, str],
    asset_path: Path | None = None,
    asset_buffer: bytes | bytearray | io.BytesIO | None = None,
    timeout: int = 120,
    max_retries: int = 3,
    retry_backoff: float = 1.0,
) -> None:
    """Upload one release asset with retries, stream rewind, and 422 cleanup."""
    upload_headers = {
        **api_headers,
        "Content-Type": guess_asset_content_type(asset_name),
    }
    attempts = max(1, max_retries + 1)
    last_error: Exception | None = None

    for attempt in range(attempts):
        try:
            if asset_path is not None:
                with asset_path.open("rb") as fh:
                    upload_resp = client.post(
                        upload_base,
                        params={"name": asset_name},
                        headers=upload_headers,
                        data=fh,
                        timeout=timeout,
                    )
            else:
                if isinstance(asset_buffer, io.BytesIO):
                    asset_buffer.seek(0)
                try:
                    upload_resp = client.post(
                        upload_base,
                        params={"name": asset_name},
                        headers=upload_headers,
                        data=asset_buffer,
                        timeout=timeout,
                    )
                finally:
                    if isinstance(asset_buffer, io.BytesIO):
                        asset_buffer.seek(0)
        except requests.exceptions.RequestException as exc:
            last_error = exc
            if attempt < attempts - 1:
                wait = retry_backoff * (2**attempt)
                logger.warning(
                    "Upload of '%s' failed (%s); retrying in %.1fs (%d/%d).",
                    asset_name,
                    exc,
                    wait,
                    attempt + 1,
                    attempts - 1,
                )
                if wait > 0:
                    time.sleep(wait)
                continue
            raise RuntimeError(
                f"Failed to upload asset '{asset_name}' after {attempts} attempt(s): {exc}"
            ) from exc

        if upload_resp.status_code in (200, 201):
            return

        if (
            upload_resp.status_code == 422
            and attempt > 0
            and release_id is not None
            and attempt < attempts - 1
            and _delete_stale_draft_asset(
                client,
                repo=repo,
                release_id=release_id,
                asset_name=asset_name,
                api_headers=api_headers,
                timeout=timeout,
            )
        ):
            continue

        if (
            upload_resp.status_code in DEFAULT_RETRY_STATUS_CODES
            and attempt < attempts - 1
        ):
            wait = retry_backoff * (2**attempt)
            logger.warning(
                "Upload of '%s' returned HTTP %s; retrying in %.1fs (%d/%d).",
                asset_name,
                upload_resp.status_code,
                wait,
                attempt + 1,
                attempts - 1,
            )
            if wait > 0:
                time.sleep(wait)
            continue

        raise RuntimeError(
            f"Failed to upload asset '{asset_name}': "
            f"HTTP {upload_resp.status_code} - {upload_resp.text}"
        )

    if last_error is not None:
        raise RuntimeError(
            f"Failed to upload asset '{asset_name}': {last_error}"
        ) from last_error


def publish_release(
    *,
    repo: str,
    tag: str,
    asset_paths: list[str | Path] | None = None,
    asset_buffers: dict[str, bytes | io.BytesIO] | None = None,
    title: str | None = None,
    notes: str = "",
    token: str | None = None,
    draft: bool = False,
    make_latest: bool = True,
    dry_run: bool = False,
    session: requests.Session | None = None,
    timeout: int = 120,
    upload_retries: int = 3,
    retry_backoff: float = 1.0,
) -> dict:
    """Create a GitHub Release atomically (draft -> upload all -> publish).

    Always creates the release initially as a draft so that a mid-upload
    failure can never leave a half-uploaded release published as ``latest``.
    If an upload fails after retries, the incomplete draft is deleted on a
    best-effort basis. Once all assets upload cleanly, non-draft releases are
    published via ``PATCH``.

    Assets may be supplied as local file paths (``asset_paths``), in-memory
    buffers (``asset_buffers`` mapping ``asset_name -> bytes | io.BytesIO``),
    or both.

    Args:
        repo: Repository in ``'owner/repo'`` format.
        tag: Release tag name (e.g. ``'25-4T'``).
        asset_paths: Local file paths to upload as release assets.
        asset_buffers: In-memory asset buffers keyed by filename.
        title: Release title; defaults to ``f'EPH Data {tag}'``.
        notes: Release description body (Markdown).
        token: GitHub PAT / Actions token. Falls back to ``GITHUB_TOKEN`` or
            ``GH_TOKEN`` environment variables.
        draft: If True, keep the release as a draft (handy for manual testing).
        make_latest: Mark the created release as the repository's latest.
        dry_run: Validate assets and log the planned release without making any
            GitHub API requests.
        session: Optional ``requests.Session`` for connection reuse or testing.
        timeout: HTTP timeout in seconds.
        upload_retries: Retry attempts per asset on transient upload errors.
        retry_backoff: Base backoff seconds between asset upload retries.

    Returns:
        Dictionary with release metadata and uploaded asset names.
    """
    paths = [Path(p) for p in (asset_paths or [])]
    buffers = dict(asset_buffers or {})
    if not paths and not buffers:
        raise ValueError(
            "At least one release asset (asset_paths or asset_buffers) "
            "must be provided."
        )

    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        raise FileNotFoundError(f"Release asset(s) not found: {missing}")

    empty_files = [str(p) for p in paths if p.stat().st_size == 0]
    if empty_files:
        raise ValueError(f"Release asset file(s) are empty: {empty_files}")

    asset_names: list[str] = [p.name for p in paths]
    seen_names: set[str] = set(asset_names)
    if len(seen_names) != len(asset_names):
        raise ValueError(
            f"Duplicate release asset names in asset_paths: {asset_names}"
        )

    for asset_name, buf in buffers.items():
        if not asset_name or not asset_name.strip():
            raise ValueError("In-memory release asset name must be non-empty.")
        if asset_name in seen_names:
            raise ValueError(f"Duplicate release asset name: '{asset_name}'")
        if isinstance(buf, io.BytesIO):
            size = buf.getbuffer().nbytes
        elif isinstance(buf, (bytes, bytearray)):
            size = len(buf)
        else:
            raise TypeError(
                f"Release asset '{asset_name}' must be bytes or io.BytesIO, "
                f"got {type(buf).__name__}."
            )
        if size == 0:
            raise ValueError(f"Release asset buffer '{asset_name}' is empty.")
        seen_names.add(asset_name)
        asset_names.append(asset_name)

    release_title = title or f"EPH Data {tag}"
    final_make_latest = "true" if (make_latest and not draft) else "false"
    planned_payload = {
        "tag_name": tag,
        "name": release_title,
        "body": notes,
        "draft": draft,
        "make_latest": final_make_latest,
    }

    if dry_run:
        logger.info(
            "[DRY RUN] Would create GitHub release '%s' (tag=%s, draft=%s) on %s "
            "with assets: %s",
            release_title,
            tag,
            draft,
            repo,
            asset_names,
        )
        return {
            "dry_run": True,
            "repo": repo,
            "payload": planned_payload,
            "assets": asset_names,
        }

    auth_token = resolve_github_token(token)
    api_headers = _github_api_headers(auth_token)
    own_session = session is None
    client = session or build_http_session()

    try:
        create_url = f"{GITHUB_API_URL}/repos/{repo}/releases"
        draft_payload = {
            "tag_name": tag,
            "name": release_title,
            "body": notes,
            "draft": True,
            "make_latest": "false",
        }
        logger.info(
            "Creating draft GitHub release '%s' (tag=%s) on %s",
            release_title,
            tag,
            repo,
        )
        response = _request_json_with_retries(
            client,
            "POST",
            create_url,
            json_payload=draft_payload,
            headers=api_headers,
            timeout=timeout,
            max_retries=upload_retries,
            retry_backoff=retry_backoff,
            description=f"Create draft GitHub release '{tag}'",
        )
        if response.status_code not in (200, 201):
            raise RuntimeError(
                f"Failed to create GitHub release '{tag}': "
                f"HTTP {response.status_code} - {response.text}"
            )

        release_data = response.json()
        release_id = release_data.get("id")
        upload_base = _strip_upload_template(release_data["upload_url"])
        uploaded_assets: list[str] = []

        try:
            for asset_path in paths:
                logger.info("Uploading release asset %s", asset_path.name)
                _upload_single_asset(
                    client,
                    repo=repo,
                    release_id=release_id,
                    upload_base=upload_base,
                    asset_name=asset_path.name,
                    api_headers=api_headers,
                    asset_path=asset_path,
                    timeout=timeout,
                    max_retries=upload_retries,
                    retry_backoff=retry_backoff,
                )
                uploaded_assets.append(asset_path.name)

            for asset_name, buf in buffers.items():
                logger.info("Uploading in-memory release asset %s", asset_name)
                _upload_single_asset(
                    client,
                    repo=repo,
                    release_id=release_id,
                    upload_base=upload_base,
                    asset_name=asset_name,
                    api_headers=api_headers,
                    asset_buffer=buf,
                    timeout=timeout,
                    max_retries=upload_retries,
                    retry_backoff=retry_backoff,
                )
                uploaded_assets.append(asset_name)
        except Exception:
            if release_id is not None:
                _delete_draft_release(
                    client,
                    repo=repo,
                    release_id=release_id,
                    api_headers=api_headers,
                    timeout=timeout,
                )
            raise

        if not draft:
            if release_id is None:
                raise RuntimeError(
                    f"GitHub release creation response for '{tag}' omitted 'id'; "
                    "cannot publish draft."
                )
            publish_url = f"{GITHUB_API_URL}/repos/{repo}/releases/{release_id}"
            logger.info(
                "Publishing GitHub release '%s' (id=%s, make_latest=%s)",
                tag,
                release_id,
                final_make_latest,
            )
            patch_resp = _request_json_with_retries(
                client,
                "PATCH",
                publish_url,
                json_payload={"draft": False, "make_latest": final_make_latest},
                headers=api_headers,
                timeout=timeout,
                max_retries=upload_retries,
                retry_backoff=retry_backoff,
                description=f"Publish GitHub release '{tag}' (draft id={release_id})",
            )
            if patch_resp.status_code not in (200, 201):
                raise RuntimeError(
                    f"Uploaded all assets for '{tag}' (draft id={release_id}), "
                    f"but failed to publish release: "
                    f"HTTP {patch_resp.status_code} - {patch_resp.text}"
                )
            published_data = patch_resp.json()
            if isinstance(published_data, dict):
                release_data = published_data

        return {
            "dry_run": False,
            "id": release_data.get("id", release_id),
            "html_url": release_data.get("html_url"),
            "tag_name": release_data.get("tag_name", tag),
            "draft": release_data.get("draft", draft),
            "assets": uploaded_assets,
        }
    finally:
        if own_session:
            client.close()
