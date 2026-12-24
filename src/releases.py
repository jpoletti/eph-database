"""Publish merged EPH datasets to a GitHub Release."""

from __future__ import annotations

import io
import logging
import os
from pathlib import Path

import requests

from src.models import DiscoveredQuarter, QualityReport, Quarter

logger = logging.getLogger(__name__)

GITHUB_API_URL = "https://api.github.com"


def build_release_notes(
    new_quarters: list[Quarter],
    reports: list[QualityReport] | None = None,
    discovered: dict[Quarter, DiscoveredQuarter] | None = None,
) -> str:
    """Format human-readable GitHub Release notes for an update."""
    latest = new_quarters[-1].code
    added = ", ".join(q.code for q in new_quarters)
    lines = [
        f"EPH data updated through **{latest}**.",
        "",
        f"Newly added quarter(s): {added}.",
    ]
    if discovered:
        source_lines = [
            f"- `{quarter.code}`: {discovered[quarter].layer_label} — `{discovered[quarter].url}`"
            for quarter in new_quarters
            if quarter in discovered
        ]
        if source_lines:
            lines.append("")
            lines.append("### Discovery Sources")
            lines.extend(source_lines)
    if reports:
        lines.append("")
        lines.append("### Data Quality Summary")
        for report in reports:
            lines.append("```text")
            lines.append(report.summary())
            lines.append("```")
    return "\n".join(lines)


def build_initial_release_notes(
    quarters: list[Quarter],
    reports: list[QualityReport] | None = None,
) -> str:
    """Format human-readable GitHub Release notes for an initial full backfill."""
    if not quarters:
        raise ValueError("quarters must not be empty.")
    first = quarters[0].code
    latest = quarters[-1].code
    lines = [
        f"Initial EPH database release covering **{first}** through "
        f"**{latest}** ({len(quarters)} quarters).",
    ]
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


def _resolve_token(token: str | None) -> str:
    resolved = token or os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not resolved:
        raise RuntimeError(
            "GitHub authentication token is required. Pass `token=...` or set "
            "the GITHUB_TOKEN (or GH_TOKEN) environment variable."
        )
    return resolved


def _strip_upload_template(upload_url: str) -> str:
    """Convert GitHub's RFC 6570 upload_url template into a plain URL."""
    return upload_url.split("{", 1)[0]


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
) -> dict:
    """Create a GitHub Release and upload the given ZIP assets.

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
        draft: If True, create the release as a draft (handy for manual testing).
        make_latest: Mark the created release as the repository's latest.
        dry_run: Validate assets and log the planned release without making any
            GitHub API requests.
        session: Optional ``requests.Session`` for connection reuse or testing.
        timeout: HTTP timeout in seconds.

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
    payload = {
        "tag_name": tag,
        "name": release_title,
        "body": notes,
        "draft": draft,
        "make_latest": "true" if (make_latest and not draft) else "false",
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
            "payload": payload,
            "assets": asset_names,
        }

    auth_token = _resolve_token(token)
    client = session or requests
    api_headers = {
        "Authorization": f"Bearer {auth_token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }

    create_url = f"{GITHUB_API_URL}/repos/{repo}/releases"
    logger.info("Creating GitHub release '%s' (tag=%s) on %s", release_title, tag, repo)
    response = client.post(
        create_url,
        json=payload,
        headers=api_headers,
        timeout=timeout,
    )
    if response.status_code not in (200, 201):
        raise RuntimeError(
            f"Failed to create GitHub release '{tag}': "
            f"HTTP {response.status_code} - {response.text}"
        )

    release_data = response.json()
    upload_base = _strip_upload_template(release_data["upload_url"])
    uploaded_assets: list[str] = []

    for asset_path in paths:
        logger.info("Uploading release asset %s", asset_path.name)
        upload_headers = {
            **api_headers,
            "Content-Type": "application/zip",
        }
        with asset_path.open("rb") as fh:
            upload_resp = client.post(
                upload_base,
                params={"name": asset_path.name},
                headers=upload_headers,
                data=fh,
                timeout=timeout,
            )
        if upload_resp.status_code not in (200, 201):
            raise RuntimeError(
                f"Failed to upload asset '{asset_path.name}': "
                f"HTTP {upload_resp.status_code} - {upload_resp.text}"
            )
        uploaded_assets.append(asset_path.name)

    for asset_name, buf in buffers.items():
        logger.info("Uploading in-memory release asset %s", asset_name)
        upload_headers = {
            **api_headers,
            "Content-Type": "application/zip",
        }
        if isinstance(buf, io.BytesIO):
            buf.seek(0)
        try:
            upload_resp = client.post(
                upload_base,
                params={"name": asset_name},
                headers=upload_headers,
                data=buf,
                timeout=timeout,
            )
        finally:
            if isinstance(buf, io.BytesIO):
                buf.seek(0)
        if upload_resp.status_code not in (200, 201):
            raise RuntimeError(
                f"Failed to upload asset '{asset_name}': "
                f"HTTP {upload_resp.status_code} - {upload_resp.text}"
            )
        uploaded_assets.append(asset_name)

    return {
        "dry_run": False,
        "id": release_data.get("id"),
        "html_url": release_data.get("html_url"),
        "tag_name": release_data.get("tag_name", tag),
        "draft": release_data.get("draft", draft),
        "assets": uploaded_assets,
    }
