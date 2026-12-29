"""High-level orchestration for EPH discovery, update, rebuild, and upload flows."""

from __future__ import annotations

from dataclasses import dataclass
from io import BytesIO
import json
import logging
import os
from pathlib import Path
import time

import polars as pl
import requests

from eph_database.data.backfill import (
    build_dataset_from_zips,
    validate_zip_archives,
)
from eph_database.data.merge import (
    merge_dataframe,
    read_release_parquet,
    save_dataframe_as_parquet,
    save_dataframe_as_zip,
    summarize_dataset,
)
from eph_database.data.quality import (
    CROSS_TABLE_JOIN_KEYS,
    QualityCheckError,
    read_and_validate_eph_table,
    read_eph_table,
    validate_cross_table_by_quarter,
    validate_merged_dataset,
    validate_quarter_pair,
    verify_parquet_file,
)
from eph_database.data.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA
from eph_database.github.releases import (
    build_rebuild_release_notes,
    build_rebuild_release_tag,
    build_release_metadata,
    build_release_notes,
    build_release_tag,
    compute_asset_info,
    publish_release,
    resolve_available_release_tag,
    resolve_github_token,
    serialize_release_metadata,
    write_release_metadata,
    write_sha256sums,
)
from eph_database.http import build_http_session
from eph_database.models import (
    DatasetSummary,
    DiscoveryResult,
    ParquetFallbackEvent,
    PipelineConfig,
    QualityReport,
    Quarter,
    QuarterFingerprint,
    RevisionCheckResult,
)
from eph_database.sources.discovery import (
    build_quarter_urls,
    discover_new_quarters,
    read_last_known_quarter,
    write_last_known_quarter,
)
from eph_database.sources.download import (
    download_release_parquet,
    download_release_zip,
    extract_new_zips,
    extract_release_csv,
)
from eph_database.sources.manifest import (
    check_for_revisions,
    fetch_zip_with_fingerprint,
    read_manifest,
    write_manifest,
)

logger = logging.getLogger(__name__)


def _detect_indec_outage(
    discovery: DiscoveryResult,
    revisions: RevisionCheckResult | None,
) -> str | None:
    """Return an outage diagnostic when INDEC appears completely unreachable."""
    reasons: list[str] = []
    if (
        not discovery.catalog_succeeded
        and discovery.probed_quarters
        and len(discovery.probe_errors) == len(discovery.probed_quarters)
    ):
        reasons.append(
            f"Layer 1 catalog failed and all {len(discovery.probe_errors)} "
            f"Layer 2 lookahead probe(s) errored"
        )
    if (
        revisions is not None
        and revisions.checked_count > 0
        and len(revisions.failed_checks) == revisions.checked_count
    ):
        reasons.append(
            f"all {revisions.checked_count} tracked revision check(s) failed"
        )
    if not reasons:
        return None
    return "; ".join(reasons)


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a read-only ``check`` run against INDEC."""

    last_known: Quarter
    discovery: DiscoveryResult
    revisions: RevisionCheckResult | None = None

    @property
    def has_updates(self) -> bool:
        """True when new quarters or upstream revisions were detected."""
        revised = self.revisions.revised if self.revisions is not None else {}
        return bool(self.discovery.discovered or revised)

    @property
    def indec_outage_reason(self) -> str | None:
        """Diagnostic string when INDEC appears completely unreachable."""
        if self.has_updates:
            return None
        return _detect_indec_outage(self.discovery, self.revisions)

    @property
    def indec_unreachable(self) -> bool:
        """True when all discovery/revision checks failed to reach INDEC."""
        return self.indec_outage_reason is not None

    def to_dict(self) -> dict[str, object]:
        """Serialize to a JSON-friendly dictionary."""
        revised = self.revisions.revised if self.revisions is not None else {}
        return {
            "last_known_quarter": self.last_known.code,
            "has_updates": self.has_updates,
            "indec_unreachable": self.indec_unreachable,
            "catalog_succeeded": self.discovery.catalog_succeeded,
            "catalog_count": self.discovery.catalog_count,
            "catalog_latest": (
                self.discovery.catalog_latest.code
                if self.discovery.catalog_latest is not None
                else None
            ),
            "probe_errors": {
                q.code: err for q, err in sorted(self.discovery.probe_errors.items())
            },
            "new_quarters": [
                {
                    "quarter": q.code,
                    "layer": item.layer,
                    "url": item.url,
                }
                for q, item in self.discovery.discovered.items()
            ],
            "revised_quarters": [
                {
                    "quarter": q.code,
                    "reasons": list(rev.reasons),
                    "url": rev.url,
                }
                for q, rev in sorted(revised.items())
            ],
            "checked_tracked_quarters": (
                self.revisions.checked_count
                if self.revisions is not None
                else 0
            ),
            "failed_revision_checks": (
                {q.code: err for q, err in self.revisions.failed_checks.items()}
                if self.revisions is not None
                else {}
            ),
        }


def _emit_github_annotation(level: str, title: str, message: str) -> None:
    """Emit a GitHub Actions workflow command annotation when running in CI."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    escaped = (
        message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    )
    print(f"::{level} title={title}::{escaped}", flush=True)


def _format_revision_summary_line(revisions: RevisionCheckResult) -> str:
    parts = [f"{revisions.checked_count} tracked quarter(s) checked"]
    if revisions.revised:
        parts.append(f"{len(revisions.revised)} revised")
    else:
        parts.append("0 revised")
    if revisions.metadata_refreshed:
        parts.append(f"{len(revisions.metadata_refreshed)} metadata refreshed")
    if revisions.failed_checks:
        parts.append(f"{len(revisions.failed_checks)} check(s) failed")
    return ", ".join(parts)


def format_step_summary(
    last_known: Quarter,
    discovery: DiscoveryResult,
    *,
    revisions: RevisionCheckResult | None = None,
    reports: list[QualityReport] | None = None,
    parquet_fallbacks: list[ParquetFallbackEvent] | None = None,
    assets: list[dict[str, object]] | None = None,
    release_url: str | None = None,
    dry_run: bool = False,
    draft: bool = False,
    skip_upload: bool = False,
) -> str:
    """Build a Markdown summary of discovery, revisions, and pipeline results."""
    if discovery.catalog_succeeded:
        latest_str = (
            f"`{discovery.catalog_latest.code}`"
            if discovery.catalog_latest is not None
            else "none"
        )
        catalog_status = (
            f"OK — {discovery.catalog_count} quarter(s) indexed (latest: {latest_str})"
        )
    else:
        catalog_status = (
            "Unavailable or 0 quarters parsed (fell back to Layer 2 URL probing)"
        )

    probed_str = (
        ", ".join(f"`{q.code}`" for q in discovery.probed_quarters)
        if discovery.probed_quarters
        else "none"
    )

    revised_map = revisions.revised if revisions is not None else {}

    if not discovery.discovered and not revised_map:
        outage_reason = _detect_indec_outage(discovery, revisions)
        heading = (
            "## EPH Discovery: Failed — INDEC unreachable"
            if outage_reason is not None
            else "## EPH Discovery: No new `.zip` files found"
        )
        probe_status = (
            f"Probed {probed_str} — {len(discovery.probe_errors)} network/HTTP error(s)"
            if discovery.probe_errors
            else f"Probed {probed_str} — none available"
        )
        lines = [
            heading,
            "",
            f"- **Last known quarter**: `{last_known.code}`",
            f"- **Layer 1 (INDEC HTML catalog)**: {catalog_status}",
            f"- **Layer 2 (fallback URL probe)**: {probe_status}",
        ]
        if revisions is not None:
            lines.append(
                f"- **Upstream revision check**: {_format_revision_summary_line(revisions)}"
            )
        if outage_reason is not None:
            lines.extend(
                [
                    "",
                    f"> **Error:** INDEC appears unreachable ({outage_reason}).",
                ]
            )
        return "\n".join(lines)

    lines: list[str] = []
    used_fallback = False

    if discovery.discovered and revised_map:
        lines.append(
            f"## EPH Discovery: Found {len(discovery.discovered)} new quarter(s) "
            f"and {len(revised_map)} upstream revision(s)"
        )
    elif discovery.discovered:
        lines.append(
            f"## EPH Discovery: Found {len(discovery.discovered)} new quarter(s)"
        )
    else:
        lines.append(
            f"## EPH Revision Check: Found {len(revised_map)} revised quarter(s)"
        )

    if discovery.discovered:
        lines.extend(
            [
                "",
                "| Quarter | Discovery Layer | Source URL |",
                "| --- | --- | --- |",
            ]
        )
        for quarter, item in discovery.discovered.items():
            if item.layer == "fallback_probe":
                used_fallback = True
            lines.append(f"| `{quarter.code}` | {item.layer_label} | `{item.url}` |")

    if revised_map:
        lines.extend(
            [
                "",
                "### Upstream Revisions Detected",
                "",
                "| Quarter | Change Details | Source URL |",
                "| --- | --- | --- |",
            ]
        )
        for quarter in sorted(revised_map):
            rev = revised_map[quarter]
            lines.append(
                f"| `{quarter.code}` | {'; '.join(rev.reasons)} | `{rev.url}` |"
            )

    lines.append("")
    lines.append(f"- **Previous last known quarter**: `{last_known.code}`")
    lines.append(f"- **Layer 1 (INDEC HTML catalog)**: {catalog_status}")
    if revisions is not None:
        lines.append(
            f"- **Upstream revision check**: {_format_revision_summary_line(revisions)}"
        )

    if used_fallback:
        lines.extend(
            [
                "",
                "> **Warning:** One or more quarters were found via "
                "**Layer 2 (fallback URL probe)** instead of "
                "**Layer 1 (INDEC HTML catalog)**. Check whether INDEC changed "
                "the Bases de Datos page markup or delayed updating the page.",
            ]
        )

    if parquet_fallbacks:
        lines.extend(
            [
                "",
                "> **Warning:** Failed to fetch or read previous release "
                "Parquet asset(s) and fell back to legacy CSV ZIP(s):",
            ]
        )
        for fb in parquet_fallbacks:
            lines.append(f"> - `{fb.asset_name}` ({fb.dataset}): {fb.reason}")

    if release_url:
        lines.append(f"- **GitHub Release**: {release_url}")
    elif dry_run:
        lines.append("- **Run mode**: `dry-run` (no release uploaded or state updated)")
    elif draft:
        lines.append("- **Run mode**: `draft` (state file not updated)")
    elif skip_upload:
        lines.append("- **Run mode**: `skip-upload` (built local release assets only)")

    if reports:
        failed = [r for r in reports if not r.passed]
        status_text = (
            f"FAILED ({len(failed)}/{len(reports)} check(s) failed)"
            if failed
            else f"PASSED ({len(reports)}/{len(reports)} check(s))"
        )
        lines.append(f"- **Data quality checks**: {status_text}")

    if assets:
        lines.extend(
            [
                "",
                "### Release Assets",
                "",
                "| Asset | Size | SHA-256 |",
                "| --- | ---: | --- |",
            ]
        )
        for item in sorted(assets, key=lambda entry: str(entry["name"])):
            size_mb = int(item["size_bytes"]) / (1024 * 1024)
            sha_short = str(item["sha256"])[:12]
            lines.append(
                f"| `{item['name']}` | {size_mb:.2f} MB | `{sha_short}...` |"
            )

    return "\n".join(lines)


def format_rebuild_step_summary(
    start_q: Quarter,
    end_q: Quarter,
    quarters_count: int,
    *,
    reports: list[QualityReport],
    release_tag: str | None = None,
    assets: list[dict[str, object]] | None = None,
    release_url: str | None = None,
    dry_run: bool = False,
    draft: bool = False,
    skip_upload: bool = False,
) -> str:
    """Build a Markdown summary for a full rebuild run."""
    failed = [r for r in reports if not r.passed]
    status_text = (
        f"FAILED ({len(failed)}/{len(reports)} check(s) failed)"
        if failed
        else f"PASSED ({len(reports)}/{len(reports)} check(s))"
    )
    lines = [
        f"## EPH Full Rebuild: `{start_q.code}` -> `{end_q.code}` ({quarters_count} quarters)",
        "",
    ]
    if release_tag:
        lines.append(f"- **Release tag**: `{release_tag}`")
    lines.append(f"- **Data quality checks**: {status_text}")

    if release_url:
        lines.append(f"- **GitHub Release**: {release_url}")
    elif dry_run:
        lines.append(
            "- **Run mode**: `dry-run` (no release uploaded or state updated)"
        )
    elif draft:
        lines.append("- **Run mode**: `draft` (state file not updated)")
    elif skip_upload:
        lines.append(
            "- **Run mode**: `skip-upload` (built local release assets only)"
        )

    if assets:
        lines.extend(
            [
                "",
                "### Release Assets",
                "",
                "| Asset | Size | SHA-256 |",
                "| --- | ---: | --- |",
            ]
        )
        for item in sorted(assets, key=lambda entry: str(entry["name"])):
            size_mb = int(item["size_bytes"]) / (1024 * 1024)
            sha_short = str(item["sha256"])[:12]
            lines.append(
                f"| `{item['name']}` | {size_mb:.2f} MB | `{sha_short}...` |"
            )

    return "\n".join(lines)


def write_github_step_summary(
    markdown: str,
    *,
    summary_path: str | Path | None = None,
) -> bool:
    """Append ``markdown`` to ``GITHUB_STEP_SUMMARY`` when available."""
    target = (
        summary_path
        if summary_path is not None
        else os.environ.get("GITHUB_STEP_SUMMARY")
    )
    if not target:
        return False
    path = Path(target)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(markdown.rstrip() + "\n\n")
    return True


def _load_previous_release_dataframe(
    dataset: str,
    *,
    parquet_name: str,
    zip_name: str,
    schema: dict[str, pl.DataType],
    repo: str,
    session: requests.Session,
) -> tuple[pl.DataFrame, ParquetFallbackEvent | None]:
    """Load the previous release's DataFrame from Parquet, falling back to CSV ZIP."""
    try:
        parquet_buf = download_release_parquet(
            parquet_name, repo=repo, session=session
        )
        try:
            df = read_release_parquet(
                parquet_buf,
                schema=schema,
                source_name=parquet_name,
            )
        finally:
            del parquet_buf
        return df, None
    except (
        requests.exceptions.RequestException,
        RuntimeError,
        ValueError,
        pl.exceptions.PolarsError,
        OSError,
    ) as exc:
        reason = str(exc)
        logger.warning(
            "Failed to fetch/read previous release Parquet '%s' for %s (%s); "
            "falling back to legacy CSV ZIP '%s'.",
            parquet_name,
            dataset,
            reason,
            zip_name,
        )
        _emit_github_annotation(
            "warning",
            f"Parquet Fallback ({dataset})",
            f"Failed to fetch/read {parquet_name} ({reason}); fell back to {zip_name}.",
        )
        fallback_event = ParquetFallbackEvent(
            dataset=dataset,
            asset_name=parquet_name,
            reason=reason,
        )

    rel_zip = download_release_zip(zip_name, repo=repo, session=session)
    release_csv = extract_release_csv(rel_zip)
    del rel_zip
    df = read_eph_table(
        release_csv,
        schema=schema,
        separator=",",
        decimal_comma=False,
        source_name="release_csv",
    )
    del release_csv
    return df, fallback_event


def _write_release_artifacts(
    cfg: PipelineConfig,
    *,
    tag: str,
    latest_quarter: Quarter,
    dataset_summaries: dict[str, DatasetSummary],
    new_quarters: list[Quarter] | None = None,
    revised_quarters: list[Quarter] | None = None,
    manifest: dict[Quarter, QuarterFingerprint] | None = None,
    is_rebuild: bool = False,
) -> tuple[list[Path], list[dict[str, object]]]:
    """Write ``SHA256SUMS.txt`` and ``metadata.json`` for the 4 built data assets."""
    data_asset_paths = [
        cfg.hogar_parquet,
        cfg.hogar_zip,
        cfg.individual_parquet,
        cfg.individual_zip,
    ]
    checksums_path, asset_infos = write_sha256sums(
        data_asset_paths, cfg.checksums_file
    )
    metadata = build_release_metadata(
        repo=cfg.repo,
        tag=tag,
        latest_quarter=latest_quarter,
        datasets=dataset_summaries,
        assets=asset_infos,
        new_quarters=new_quarters,
        revised_quarters=revised_quarters,
        manifest=manifest,
        is_rebuild=is_rebuild,
    )
    metadata_path = write_release_metadata(metadata, cfg.metadata_file)
    return [*data_asset_paths, checksums_path, metadata_path], asset_infos


def _assert_reports_passed(
    reports: list[QualityReport], *, context: str
) -> None:
    """Raise ``QualityCheckError`` if any report in ``reports`` failed."""
    failed = [r for r in reports if not r.passed]
    if failed:
        summary = "\n".join(r.summary() for r in failed)
        raise QualityCheckError(
            f"Aborting {context} because {len(failed)} data quality "
            f"check(s) failed:\n{summary}"
        )


def run_check(
    config: PipelineConfig | None = None,
    *,
    check_revisions: bool = True,
) -> CheckResult:
    """Check INDEC for new quarters and revisions without modifying state or files."""
    cfg = config or PipelineConfig()
    last_known = read_last_known_quarter(cfg.state_file)
    logger.info("Last known quarter: %s", last_known.code)

    manifest = read_manifest(cfg.manifest_file)
    if check_revisions and not manifest:
        logger.warning(
            "Manifest file %s is missing or empty; skipping historical "
            "revision check. Run `eph-db populate-manifest` to bootstrap it.",
            cfg.manifest_file,
        )

    with build_http_session() as session:
        discovery = discover_new_quarters(
            last_known,
            n_quarters=cfg.lookahead_quarters,
            session=session,
        )
        revisions: RevisionCheckResult | None = None
        if check_revisions and manifest:
            tracked = {
                q: fp for q, fp in manifest.items() if q <= last_known
            }
            revisions = check_for_revisions(
                tracked,
                catalog=discovery.catalog,
                session=session,
            )
            revisions.downloaded_zips.clear()

    write_github_step_summary(
        format_step_summary(last_known, discovery, revisions=revisions)
    )
    return CheckResult(
        last_known=last_known,
        discovery=discovery,
        revisions=revisions,
    )


def run_pipeline(
    config: PipelineConfig | None = None,
    *,
    dry_run: bool = False,
    draft: bool = False,
    skip_upload: bool = False,
    check_revisions: bool = True,
) -> Quarter | None:
    """Execute the full EPH update and revision-detection pipeline.

    Returns:
        The latest covered ``Quarter`` when new or revised data was processed,
        or ``None`` if everything was already up to date.
    """
    cfg = config or PipelineConfig()
    persist_state = not dry_run and not draft and not skip_upload

    # 1. Check if there are new quarters or upstream revisions to past quarters
    last_known = read_last_known_quarter(cfg.state_file)
    logger.info("Last known quarter: %s", last_known.code)

    manifest = read_manifest(cfg.manifest_file)
    if check_revisions and not manifest:
        logger.warning(
            "Manifest file %s is missing or empty; skipping historical "
            "revision check. Run `eph-db populate-manifest` to bootstrap it.",
            cfg.manifest_file,
        )

    with build_http_session() as session:
        discovery = discover_new_quarters(
            last_known,
            n_quarters=cfg.lookahead_quarters,
            session=session,
        )

        revisions: RevisionCheckResult | None = None
        if check_revisions and manifest:
            tracked = {
                q: fp for q, fp in manifest.items() if q <= last_known
            }
            revisions = check_for_revisions(
                tracked,
                catalog=discovery.catalog,
                session=session,
            )

        revised_map = revisions.revised if revisions is not None else {}

        if not discovery.discovered and not revised_map:
            outage_reason = _detect_indec_outage(discovery, revisions)
            if outage_reason is not None:
                msg = (
                    f"INDEC appears unreachable ({outage_reason}); aborting "
                    f"rather than treating this run as up to date."
                )
                logger.error("%s", msg)
                _emit_github_annotation("error", "EPH Discovery Outage", msg)
                write_github_step_summary(
                    format_step_summary(
                        last_known, discovery, revisions=revisions
                    )
                )
                raise RuntimeError(msg)

            if (
                revisions is not None
                and revisions.metadata_refreshed
                and persist_state
            ):
                manifest.update(revisions.metadata_refreshed)
                write_manifest(manifest, cfg.manifest_file)
                logger.info(
                    "Refreshed HTTP metadata in %s for %d quarter(s) with "
                    "unchanged content.",
                    cfg.manifest_file,
                    len(revisions.metadata_refreshed),
                )

            if discovery.catalog_succeeded:
                latest_code = (
                    discovery.catalog_latest.code
                    if discovery.catalog_latest is not None
                    else "none"
                )
                msg = (
                    f"No new EPH .zip files or revisions found (last known: "
                    f"{last_known.code}; Layer 1 catalog OK with "
                    f"{discovery.catalog_count} quarters through {latest_code}; "
                    f"Layer 2 probed "
                    f"{', '.join(q.code for q in discovery.probed_quarters)})."
                )
                logger.info("%s", msg)
                _emit_github_annotation("notice", "EPH Discovery", msg)
            else:
                msg = (
                    f"No new EPH .zip files or revisions found (last known: "
                    f"{last_known.code}; Layer 1 catalog unavailable; Layer 2 "
                    f"probed {', '.join(q.code for q in discovery.probed_quarters)})."
                )
                logger.warning("%s", msg)
                _emit_github_annotation("warning", "EPH Discovery", msg)

            write_github_step_summary(
                format_step_summary(last_known, discovery, revisions=revisions)
            )
            return None

        new_quarter_urls = discovery.urls
        new_quarters = list(new_quarter_urls.keys())
        revised_quarters = sorted(revised_map.keys())
        target_latest = max([last_known, *new_quarters])

        if not dry_run and not skip_upload:
            resolve_github_token()

        if new_quarters:
            logger.info(
                "Found %d new quarter(s): %s",
                len(new_quarters),
                ", ".join(
                    f"{q.code} [{discovery.discovered[q].layer_label}]"
                    for q in new_quarters
                ),
            )
            for quarter in new_quarters:
                item = discovery.discovered[quarter]
                level = "warning" if item.layer == "fallback_probe" else "notice"
                _emit_github_annotation(
                    level,
                    f"EPH Discovery ({quarter.code})",
                    f"Found {quarter.code} via {item.layer_label}: {item.url}",
                )

        if revised_quarters:
            logger.warning(
                "Confirmed %d upstream revision(s): %s",
                len(revised_quarters),
                ", ".join(q.code for q in revised_quarters),
            )
            for quarter in revised_quarters:
                rev = revised_map[quarter]
                _emit_github_annotation(
                    "warning",
                    f"EPH Revision ({quarter.code})",
                    f"Upstream revision for {quarter.code}: {'; '.join(rev.reasons)}",
                )

        # 2. Download newly discovered INDEC ZIPs and collect fingerprints
        #    (revised ZIPs were already downloaded during hash confirmation)
        incoming_zips: dict[Quarter, BytesIO] = {}
        updated_fingerprints: dict[Quarter, QuarterFingerprint] = {}

        if revisions is not None:
            updated_fingerprints.update(revisions.metadata_refreshed)
            for quarter, rev in revised_map.items():
                updated_fingerprints[quarter] = rev.current
                incoming_zips[quarter] = revisions.downloaded_zips[quarter]
            revisions.downloaded_zips.clear()

        for quarter, url in new_quarter_urls.items():
            archive, fp = fetch_zip_with_fingerprint(
                url, quarter=quarter, session=session
            )
            incoming_zips[quarter] = archive
            updated_fingerprints[quarter] = fp

        incoming_zips = dict(sorted(incoming_zips.items()))
        incoming_quarters = list(incoming_zips.keys())
        new_hogar_txts, new_ind_txts = extract_new_zips(incoming_zips)
        del incoming_zips

        # 3. Parse and run pre-merge + cross-table quality checks on incoming quarters
        reports: list[QualityReport] = []
        new_hogar_by_quarter: dict[Quarter, pl.DataFrame] = {}
        for quarter, txt_buf in new_hogar_txts.items():
            df, report = read_and_validate_eph_table(
                txt_buf,
                schema=HOGAR_SCHEMA,
                dataset="hogar",
                expected_quarter=quarter,
                source_name=f"{quarter.code}-hogar.txt",
                min_rows=cfg.min_hogar_rows,
            )
            logger.info("\n%s", report.summary())
            reports.append(report)
            new_hogar_by_quarter[quarter] = df
        del new_hogar_txts

        new_ind_by_quarter: dict[Quarter, pl.DataFrame] = {}
        for quarter, txt_buf in new_ind_txts.items():
            df, report = read_and_validate_eph_table(
                txt_buf,
                schema=INDIVIDUAL_SCHEMA,
                dataset="individual",
                expected_quarter=quarter,
                source_name=f"{quarter.code}-individual.txt",
                min_rows=cfg.min_individual_rows,
            )
            logger.info("\n%s", report.summary())
            reports.append(report)
            new_ind_by_quarter[quarter] = df
        del new_ind_txts

        for quarter in incoming_quarters:
            cross_report = validate_quarter_pair(
                new_hogar_by_quarter[quarter],
                new_ind_by_quarter[quarter],
                quarter=quarter,
                max_orphan_ratio=cfg.max_orphan_ratio,
            )
            logger.info("\n%s", cross_report.summary())
            reports.append(cross_report)

        if any(not r.passed for r in reports):
            write_github_step_summary(
                format_step_summary(
                    last_known,
                    discovery,
                    revisions=revisions,
                    reports=reports,
                    dry_run=dry_run,
                    draft=draft,
                    skip_upload=skip_upload,
                )
            )
            _assert_reports_passed(reports, context="update")

        new_hogar_dfs = [new_hogar_by_quarter[q] for q in incoming_quarters]
        new_ind_dfs = [new_ind_by_quarter[q] for q in incoming_quarters]
        del new_hogar_by_quarter, new_ind_by_quarter

        # 4. Merge one dataset at a time (Parquet-first with CSV fallback) + post-merge gates
        parquet_fallbacks: list[ParquetFallbackEvent] = []
        dataset_summaries: dict[str, DatasetSummary] = {}

        base_hogar, hogar_fallback = _load_previous_release_dataframe(
            "hogar",
            parquet_name=cfg.hogar_parquet.name,
            zip_name=cfg.hogar_zip.name,
            schema=HOGAR_SCHEMA,
            repo=cfg.repo,
            session=session,
        )
        if hogar_fallback is not None:
            parquet_fallbacks.append(hogar_fallback)
        base_hogar_summary = summarize_dataset(base_hogar, dataset="hogar")
        hogar_already_in_base = [
            q for q in new_quarters if q.code in base_hogar_summary.quarters
        ]
        if hogar_already_in_base:
            logger.warning(
                "Base hogar release already contains incoming quarter(s) %s; "
                "replacing existing rows to prevent duplicates (state file may "
                "be behind the latest release).",
                ", ".join(q.code for q in hogar_already_in_base),
            )
        hogar_replace_quarters = sorted(
            set(revised_quarters) | set(hogar_already_in_base)
        )
        hogar_dropped = sum(
            base_hogar_summary.rows_per_quarter.get(q.code, 0)
            for q in hogar_replace_quarters
        )
        hogar_expected_rows = (
            base_hogar.height
            - hogar_dropped
            + sum(df.height for df in new_hogar_dfs)
        )
        hogar_expected_quarters = (
            set(base_hogar_summary.quarters)
            - {q.code for q in hogar_replace_quarters}
        ) | {q.code for q in incoming_quarters}

        merged_hogar = merge_dataframe(
            base_hogar,
            new_hogar_dfs,
            schema=HOGAR_SCHEMA,
            replace_quarters=hogar_replace_quarters,
        )
        del base_hogar, new_hogar_dfs
        hogar_post_report = validate_merged_dataset(
            merged_hogar,
            dataset="hogar",
            expected_quarters=hogar_expected_quarters,
            expected_row_count=hogar_expected_rows,
        )
        logger.info("\n%s", hogar_post_report.summary())
        reports.append(hogar_post_report)
        if not hogar_post_report.passed:
            write_github_step_summary(
                format_step_summary(
                    last_known,
                    discovery,
                    revisions=revisions,
                    reports=reports,
                    parquet_fallbacks=parquet_fallbacks,
                    dry_run=dry_run,
                    draft=draft,
                    skip_upload=skip_upload,
                )
            )
            _assert_reports_passed([hogar_post_report], context="update")

        dataset_summaries["hogar"] = summarize_dataset(
            merged_hogar, dataset="hogar"
        )
        save_dataframe_as_parquet(merged_hogar, cfg.hogar_parquet)
        verify_parquet_file(
            cfg.hogar_parquet,
            expected_rows=merged_hogar.height,
            expected_columns=merged_hogar.columns,
        )
        save_dataframe_as_zip(merged_hogar, cfg.hogar_zip, cfg.hogar_csv)
        del merged_hogar

        base_ind, ind_fallback = _load_previous_release_dataframe(
            "individual",
            parquet_name=cfg.individual_parquet.name,
            zip_name=cfg.individual_zip.name,
            schema=INDIVIDUAL_SCHEMA,
            repo=cfg.repo,
            session=session,
        )
        if ind_fallback is not None:
            parquet_fallbacks.append(ind_fallback)
        base_ind_summary = summarize_dataset(base_ind, dataset="individual")
        ind_already_in_base = [
            q for q in new_quarters if q.code in base_ind_summary.quarters
        ]
        if ind_already_in_base:
            logger.warning(
                "Base individual release already contains incoming quarter(s) %s; "
                "replacing existing rows to prevent duplicates (state file may "
                "be behind the latest release).",
                ", ".join(q.code for q in ind_already_in_base),
            )
        ind_replace_quarters = sorted(
            set(revised_quarters) | set(ind_already_in_base)
        )
        ind_dropped = sum(
            base_ind_summary.rows_per_quarter.get(q.code, 0)
            for q in ind_replace_quarters
        )
        ind_expected_rows = (
            base_ind.height - ind_dropped + sum(df.height for df in new_ind_dfs)
        )
        ind_expected_quarters = (
            set(base_ind_summary.quarters)
            - {q.code for q in ind_replace_quarters}
        ) | {q.code for q in incoming_quarters}

        merged_ind = merge_dataframe(
            base_ind,
            new_ind_dfs,
            schema=INDIVIDUAL_SCHEMA,
            replace_quarters=ind_replace_quarters,
        )
        del base_ind, new_ind_dfs
        ind_post_report = validate_merged_dataset(
            merged_ind,
            dataset="individual",
            expected_quarters=ind_expected_quarters,
            expected_row_count=ind_expected_rows,
        )
        logger.info("\n%s", ind_post_report.summary())
        reports.append(ind_post_report)
        if not ind_post_report.passed:
            write_github_step_summary(
                format_step_summary(
                    last_known,
                    discovery,
                    revisions=revisions,
                    reports=reports,
                    parquet_fallbacks=parquet_fallbacks,
                    dry_run=dry_run,
                    draft=draft,
                    skip_upload=skip_upload,
                )
            )
            _assert_reports_passed([ind_post_report], context="update")

        dataset_summaries["individual"] = summarize_dataset(
            merged_ind, dataset="individual"
        )
        save_dataframe_as_parquet(merged_ind, cfg.individual_parquet)
        verify_parquet_file(
            cfg.individual_parquet,
            expected_rows=merged_ind.height,
            expected_columns=merged_ind.columns,
        )
        save_dataframe_as_zip(merged_ind, cfg.individual_zip, cfg.individual_csv)
        del merged_ind

        # 5. Generate checksums & metadata, then upload all assets to GitHub Releases
        release_tag = build_release_tag(
            target_latest,
            has_new_quarters=bool(new_quarters),
            revised_quarters=revised_quarters,
        )
        if (
            not new_quarters
            and revised_quarters
            and not dry_run
            and not skip_upload
        ):
            release_tag = resolve_available_release_tag(
                cfg.repo, release_tag, session=session
            )
        updated_manifest = {**manifest, **updated_fingerprints}
        all_asset_paths, asset_infos = _write_release_artifacts(
            cfg,
            tag=release_tag,
            latest_quarter=target_latest,
            dataset_summaries=dataset_summaries,
            new_quarters=new_quarters,
            revised_quarters=revised_quarters,
            manifest=updated_manifest,
        )

        release_url: str | None = None
        if not skip_upload:
            notes = build_release_notes(
                new_quarters,
                reports=reports,
                discovered=discovery.discovered,
                revised=revised_map,
                latest_quarter=target_latest,
                assets=asset_infos,
            )
            result = publish_release(
                repo=cfg.repo,
                tag=release_tag,
                asset_paths=all_asset_paths,
                notes=notes,
                draft=draft,
                make_latest=not draft,
                dry_run=dry_run,
                session=session,
            )
            if result.get("html_url"):
                release_url = result["html_url"]
                logger.info("Published GitHub release: %s", release_url)

    # 6. Persist updated state only on real (non-dry-run, non-draft) runs
    if persist_state:
        if target_latest > last_known:
            write_last_known_quarter(target_latest, cfg.state_file)
            logger.info("Updated %s to %s", cfg.state_file, target_latest.code)
        manifest.update(updated_fingerprints)
        write_manifest(manifest, cfg.manifest_file)
        logger.info(
            "Updated %s (%d quarter(s) tracked).",
            cfg.manifest_file,
            len(manifest),
        )

    write_github_step_summary(
        format_step_summary(
            last_known,
            discovery,
            revisions=revisions,
            reports=reports,
            parquet_fallbacks=parquet_fallbacks,
            assets=asset_infos,
            release_url=release_url,
            dry_run=dry_run,
            draft=draft,
            skip_upload=skip_upload,
        )
    )

    return target_latest


def run_rebuild(
    config: PipelineConfig | None = None,
    *,
    start_quarter: Quarter | str = "16-2T",
    end_quarter: Quarter | str | None = None,
    tag_override: str | None = None,
    dry_run: bool = False,
    draft: bool = False,
    skip_upload: bool = False,
    delay: float = 0.2,
    show_progress: bool = False,
) -> Quarter:
    """Rebuild the complete EPH database from INDEC ZIPs and publish all release assets."""
    cfg = config or PipelineConfig()
    persist_state = not dry_run and not draft and not skip_upload

    start_q = (
        start_quarter
        if isinstance(start_quarter, Quarter)
        else Quarter.parse(start_quarter)
    )
    if end_quarter is not None:
        end_q = (
            end_quarter
            if isinstance(end_quarter, Quarter)
            else Quarter.parse(end_quarter)
        )
    else:
        end_q = read_last_known_quarter(cfg.state_file)

    if start_q > end_q:
        raise ValueError(
            f"start_quarter ({start_q.code}) must not be after "
            f"end_quarter ({end_q.code})."
        )

    if not dry_run and not skip_upload:
        resolve_github_token()

    logger.info(
        "Rebuilding EPH database from %s through %s", start_q.code, end_q.code
    )

    with build_http_session() as session:
        quarter_urls = build_quarter_urls(
            end_q,
            start_quarter=start_q,
            use_catalog=True,
            session=session,
        )
        quarters = list(quarter_urls.keys())
        items = list(quarter_urls.items())
        iterator: object = items
        if show_progress:
            try:
                from tqdm import tqdm

                iterator = tqdm(items, desc="Downloading INDEC ZIPs")
            except ImportError:
                pass

        zip_files: dict[Quarter, BytesIO] = {}
        fingerprints: dict[Quarter, QuarterFingerprint] = {}
        total = len(items)
        for idx, (quarter, url) in enumerate(iterator):  # type: ignore[arg-type]
            archive, fp = fetch_zip_with_fingerprint(
                url, quarter=quarter, session=session
            )
            zip_files[quarter] = archive
            fingerprints[quarter] = fp
            if delay > 0 and idx < total - 1:
                time.sleep(delay)

        zip_errors = validate_zip_archives(zip_files, expected_quarters=quarters)
        if zip_errors:
            raise ValueError("ZIP validation failed:\n" + "\n".join(zip_errors))

        dataset_summaries: dict[str, DatasetSummary] = {}
        reports: list[QualityReport] = []

        def _fail_if_any_failed(
            stage_reports: list[QualityReport], *, context: str
        ) -> None:
            if any(not r.passed for r in stage_reports):
                write_github_step_summary(
                    format_rebuild_step_summary(
                        start_q,
                        end_q,
                        len(quarters),
                        reports=reports,
                        dry_run=dry_run,
                        draft=draft,
                        skip_upload=skip_upload,
                    )
                )
                _assert_reports_passed(stage_reports, context=context)

        hogar_df, hogar_reports = build_dataset_from_zips(
            zip_files,
            dataset="hogar",
            schema=HOGAR_SCHEMA,
            min_rows=cfg.min_hogar_rows,
        )
        reports.extend(hogar_reports)
        _fail_if_any_failed(hogar_reports, context="rebuild (hogar)")
        hogar_post = validate_merged_dataset(
            hogar_df,
            dataset="hogar",
            expected_quarters=quarters,
            expected_row_count=sum(r.row_count for r in hogar_reports),
        )
        logger.info("\n%s", hogar_post.summary())
        reports.append(hogar_post)
        _fail_if_any_failed([hogar_post], context="rebuild (hogar post-merge)")

        hogar_keys = hogar_df.select(list(CROSS_TABLE_JOIN_KEYS)).unique()
        dataset_summaries["hogar"] = summarize_dataset(hogar_df, dataset="hogar")
        save_dataframe_as_parquet(hogar_df, cfg.hogar_parquet)
        verify_parquet_file(
            cfg.hogar_parquet,
            expected_rows=hogar_df.height,
            expected_columns=hogar_df.columns,
        )
        save_dataframe_as_zip(hogar_df, cfg.hogar_zip, cfg.hogar_csv)
        del hogar_df

        ind_df, ind_reports = build_dataset_from_zips(
            zip_files,
            dataset="individual",
            schema=INDIVIDUAL_SCHEMA,
            min_rows=cfg.min_individual_rows,
        )
        del zip_files
        reports.extend(ind_reports)
        _fail_if_any_failed(ind_reports, context="rebuild (individual)")
        ind_post = validate_merged_dataset(
            ind_df,
            dataset="individual",
            expected_quarters=quarters,
            expected_row_count=sum(r.row_count for r in ind_reports),
        )
        logger.info("\n%s", ind_post.summary())
        reports.append(ind_post)
        _fail_if_any_failed(
            [ind_post], context="rebuild (individual post-merge)"
        )

        cross_report = validate_cross_table_by_quarter(
            hogar_keys,
            ind_df,
            hogar_rows_per_quarter=dataset_summaries["hogar"].rows_per_quarter,
            source_name="rebuild-cross-table",
            max_orphan_ratio=cfg.max_orphan_ratio,
        )
        del hogar_keys
        logger.info("\n%s", cross_report.summary())
        reports.append(cross_report)
        _fail_if_any_failed([cross_report], context="rebuild (cross-table)")

        dataset_summaries["individual"] = summarize_dataset(
            ind_df, dataset="individual"
        )
        save_dataframe_as_parquet(ind_df, cfg.individual_parquet)
        verify_parquet_file(
            cfg.individual_parquet,
            expected_rows=ind_df.height,
            expected_columns=ind_df.columns,
        )
        save_dataframe_as_zip(ind_df, cfg.individual_zip, cfg.individual_csv)
        del ind_df

        release_tag = build_rebuild_release_tag(end_q, tag_override=tag_override)
        if not tag_override and not dry_run and not skip_upload:
            release_tag = resolve_available_release_tag(
                cfg.repo, release_tag, session=session
            )
        all_asset_paths, asset_infos = _write_release_artifacts(
            cfg,
            tag=release_tag,
            latest_quarter=end_q,
            dataset_summaries=dataset_summaries,
            manifest=fingerprints,
            is_rebuild=True,
        )

        release_url: str | None = None
        if not skip_upload:
            notes = build_rebuild_release_notes(
                quarters, reports=reports, assets=asset_infos
            )
            result = publish_release(
                repo=cfg.repo,
                tag=release_tag,
                asset_paths=all_asset_paths,
                notes=notes,
                draft=draft,
                make_latest=not draft,
                dry_run=dry_run,
                session=session,
            )
            if result.get("html_url"):
                release_url = result["html_url"]
                logger.info("Published GitHub release: %s", release_url)

    if persist_state:
        write_last_known_quarter(end_q, cfg.state_file)
        logger.info("Updated %s to %s", cfg.state_file, end_q.code)
        write_manifest(fingerprints, cfg.manifest_file)
        logger.info(
            "Updated %s (%d quarter(s) tracked).",
            cfg.manifest_file,
            len(fingerprints),
        )

    write_github_step_summary(
        format_rebuild_step_summary(
            start_q,
            end_q,
            len(quarters),
            reports=reports,
            release_tag=release_tag,
            assets=asset_infos,
            release_url=release_url,
            dry_run=dry_run,
            draft=draft,
            skip_upload=skip_upload,
        )
    )

    return end_q


def run_upload(
    config: PipelineConfig | None = None,
    *,
    metadata_file: str | Path | None = None,
    repo_override: str | None = None,
    tag_override: str | None = None,
    draft: bool = False,
    dry_run: bool = False,
    verify_checksums: bool = True,
) -> dict[str, object]:
    """Upload already-built local release assets described by ``metadata.json``."""
    cfg = config or PipelineConfig()
    meta_path = Path(metadata_file) if metadata_file is not None else cfg.metadata_file
    if not meta_path.is_file():
        raise FileNotFoundError(
            f"Metadata file not found: {meta_path}. Run `eph-db rebuild --skip-upload` "
            "or `eph-db update --skip-upload` first."
        )

    if not dry_run:
        resolve_github_token()

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    base_dir = meta_path.parent
    repo = repo_override or str(meta.get("repo") or cfg.repo)
    tag = tag_override or str(meta["release_tag"])
    assets_meta: list[dict[str, object]] = list(meta.get("assets", []))
    if not assets_meta:
        raise ValueError(f"No assets listed in {meta_path}.")

    asset_paths: list[Path] = []
    for entry in assets_meta:
        name = str(entry["name"])
        candidate = base_dir / name
        if not candidate.is_file():
            raise FileNotFoundError(f"Listed release asset not found: {candidate}")
        if verify_checksums and entry.get("sha256"):
            actual = compute_asset_info(candidate)
            if actual["sha256"] != entry["sha256"]:
                raise QualityCheckError(
                    f"Checksum mismatch for '{candidate}': expected "
                    f"{entry['sha256']}, got {actual['sha256']}."
                )
        asset_paths.append(candidate)

    checksums_path = base_dir / cfg.checksums_file.name
    if checksums_path.is_file():
        asset_paths.append(checksums_path)

    asset_buffers: dict[str, bytes] = {}
    if repo != meta.get("repo") or tag != meta.get("release_tag"):
        effective_meta = {**meta, "repo": repo, "release_tag": tag}
        asset_buffers[meta_path.name] = serialize_release_metadata(
            effective_meta
        )
    else:
        asset_paths.append(meta_path)

    quarters_covered = [
        Quarter.parse(code) for code in meta.get("quarters_covered", [])
    ]
    latest_quarter = Quarter.parse(str(meta["latest_quarter"]))
    if meta.get("release_type") == "rebuild":
        notes = build_rebuild_release_notes(
            quarters_covered, assets=assets_meta
        )
    else:
        new_quarters = [
            Quarter.parse(code)
            for code in meta.get("newly_added_quarters", [])
        ]
        revised_quarters = [
            Quarter.parse(code)
            for code in meta.get("revised_quarters", [])
        ]
        notes = build_release_notes(
            new_quarters,
            revised_quarters=revised_quarters,
            latest_quarter=latest_quarter,
            assets=assets_meta,
        )

    with build_http_session() as session:
        result = publish_release(
            repo=repo,
            tag=tag,
            asset_paths=asset_paths,
            asset_buffers=asset_buffers or None,
            notes=notes,
            draft=draft,
            make_latest=not draft,
            dry_run=dry_run,
            session=session,
        )
    if result.get("html_url"):
        logger.info("Published GitHub release: %s", result["html_url"])
    return result
