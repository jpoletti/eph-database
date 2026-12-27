"""Publish merged EPH datasets to a GitHub Release."""

from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import io
import json
import logging
import os
from pathlib import Path

import requests

from src.models import (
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
    timestamp = (generated_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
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
    stamp = (as_of or datetime.now(timezone.utc).date()).strftime("%Y%m%d")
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
    stamp = (as_of or datetime.now(timezone.utc).date()).strftime("%Y%m%d")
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
    latest_quarter: Quarter | None = None,
    assets: list[dict[str, object]] | None = None,
) -> str:
    """Format human-readable GitHub Release notes for an update or revision."""
    revised_map = revised or {}
    if latest_quarter is not None:
        latest = latest_quarter.code
    elif new_quarters:
        latest = new_quarters[-1].code
    elif revised_map:
        latest = max(revised_map).code
    else:
        raise ValueError(
            "At least one of new_quarters, revised, or latest_quarter must be provided."
        )

    lines = [f"EPH data updated through **{latest}**."]

    if new_quarters:
        added = ", ".join(q.code for q in new_quarters)
        lines.extend(["", f"Newly added quarter(s): {added}."])

    if revised_map:
        revised_codes = ", ".join(q.code for q in sorted(revised_map))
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


def build_initial_release_notes(
    quarters: list[Quarter],
    reports: list[QualityReport] | None = None,
    assets: list[dict[str, object]] | None = None,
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
            "Content-Type": guess_asset_content_type(asset_path.name),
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
            "Content-Type": guess_asset_content_type(asset_name),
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
