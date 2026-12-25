"""CLI entrypoint orchestrating the EPH database update pipeline."""

from __future__ import annotations

import argparse
from io import BytesIO
import logging
import os
from pathlib import Path

import requests

from src.discovery import (
    discover_new_quarters,
    read_last_known_quarter,
    write_last_known_quarter,
)
from src.download import (
    download_release_zip,
    extract_new_zips,
    extract_release_csv,
)
from src.manifest import (
    check_for_revisions,
    fetch_zip_with_fingerprint,
    populate_manifest,
    read_manifest,
    write_manifest,
)
from src.merge import merge_dataset, save_dataframe_as_zip
from src.models import (
    DiscoveryResult,
    PipelineConfig,
    QualityReport,
    Quarter,
    QuarterFingerprint,
    RevisionCheckResult,
)
from src.quality import QualityCheckError, read_and_validate_eph_table
from src.releases import build_release_notes, build_release_tag, publish_release
from src.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA

logger = logging.getLogger(__name__)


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
        lines = [
            "## EPH Discovery: No new `.zip` files found",
            "",
            f"- **Last known quarter**: `{last_known.code}`",
            f"- **Layer 1 (INDEC HTML catalog)**: {catalog_status}",
            f"- **Layer 2 (fallback URL probe)**: Probed {probed_str} — none available",
        ]
        if revisions is not None:
            lines.append(
                f"- **Upstream revision check**: {_format_revision_summary_line(revisions)}"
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

    if release_url:
        lines.append(f"- **GitHub Release**: {release_url}")
    elif dry_run:
        lines.append("- **Run mode**: `dry-run` (no release uploaded or state updated)")
    elif draft:
        lines.append("- **Run mode**: `draft` (state file not updated)")
    elif skip_upload:
        lines.append("- **Run mode**: `skip-upload` (built local ZIPs only)")

    if reports:
        failed = [r for r in reports if not r.passed]
        status_text = (
            f"FAILED ({len(failed)}/{len(reports)} check(s) failed)"
            if failed
            else f"PASSED ({len(reports)}/{len(reports)} table(s))"
        )
        lines.append(f"- **Data quality checks**: {status_text}")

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
            "revision check. Run `python main.py --populate-manifest` to "
            "bootstrap it.",
            cfg.manifest_file,
        )

    with requests.Session() as session:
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
        new_hogar_txts, new_ind_txts = extract_new_zips(incoming_zips)
        del incoming_zips

        # 3. Parse and run data quality checks on all incoming (new + revised) quarters
        reports: list[QualityReport] = []
        new_hogar_dfs = []
        for quarter, txt_buf in new_hogar_txts.items():
            df, report = read_and_validate_eph_table(
                txt_buf,
                schema=HOGAR_SCHEMA,
                dataset="hogar",
                expected_quarter=quarter,
                source_name=f"{quarter.code}-hogar.txt",
            )
            logger.info("\n%s", report.summary())
            reports.append(report)
            new_hogar_dfs.append(df)
        del new_hogar_txts

        new_ind_dfs = []
        for quarter, txt_buf in new_ind_txts.items():
            df, report = read_and_validate_eph_table(
                txt_buf,
                schema=INDIVIDUAL_SCHEMA,
                dataset="individual",
                expected_quarter=quarter,
                source_name=f"{quarter.code}-individual.txt",
            )
            logger.info("\n%s", report.summary())
            reports.append(report)
            new_ind_dfs.append(df)
        del new_ind_txts

        failed_reports = [r for r in reports if not r.passed]
        if failed_reports:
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
            summary = "\n".join(r.summary() for r in failed_reports)
            raise QualityCheckError(
                f"Aborting update because {len(failed_reports)} data quality "
                f"check(s) failed:\n{summary}"
            )

        # 4. Merge one dataset at a time to keep peak RAM low
        hogar_rel_zip = download_release_zip(
            cfg.hogar_zip.name, repo=cfg.repo, session=session
        )
        hogar_release_csv = extract_release_csv(hogar_rel_zip)
        del hogar_rel_zip
        merged_hogar = merge_dataset(
            hogar_release_csv,
            new_hogar_dfs,
            schema=HOGAR_SCHEMA,
            replace_quarters=revised_quarters,
        )
        del hogar_release_csv, new_hogar_dfs
        save_dataframe_as_zip(merged_hogar, cfg.hogar_zip, cfg.hogar_csv)
        del merged_hogar

        ind_rel_zip = download_release_zip(
            cfg.individual_zip.name, repo=cfg.repo, session=session
        )
        ind_release_csv = extract_release_csv(ind_rel_zip)
        del ind_rel_zip
        merged_ind = merge_dataset(
            ind_release_csv,
            new_ind_dfs,
            schema=INDIVIDUAL_SCHEMA,
            replace_quarters=revised_quarters,
        )
        del ind_release_csv, new_ind_dfs
        save_dataframe_as_zip(merged_ind, cfg.individual_zip, cfg.individual_csv)
        del merged_ind

        # 5. Upload merged ZIPs to a GitHub Release
        release_url: str | None = None
        if not skip_upload:
            release_tag = build_release_tag(
                target_latest,
                has_new_quarters=bool(new_quarters),
                revised_quarters=revised_quarters,
            )
            notes = build_release_notes(
                new_quarters,
                reports=reports,
                discovered=discovery.discovered,
                revised=revised_map,
                latest_quarter=target_latest,
            )
            result = publish_release(
                repo=cfg.repo,
                tag=release_tag,
                asset_paths=[cfg.hogar_zip, cfg.individual_zip],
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
            release_url=release_url,
            dry_run=dry_run,
            draft=draft,
            skip_upload=skip_upload,
        )
    )

    return target_latest


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Check INDEC for new or revised EPH quarters, validate, merge, "
            "and publish."
        )
    )
    parser.add_argument(
        "--repo",
        default="jpoletti/eph-database",
        help="Target GitHub repository in 'owner/repo' format.",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=Path("last_known_quarter.txt"),
        help="Path to the file storing the last known quarter.",
    )
    parser.add_argument(
        "--manifest-file",
        type=Path,
        default=Path("quarters_manifest.json"),
        help="Path to the JSON manifest tracking per-quarter INDEC fingerprints.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run discovery, revision check, download, quality checks, and merge without uploading or updating state.",
    )
    parser.add_argument(
        "--draft",
        action="store_true",
        help="Create a draft GitHub release (does not mark as latest or update state).",
    )
    parser.add_argument(
        "--skip-upload",
        action="store_true",
        help="Build merged ZIP files locally without calling GitHub Releases.",
    )
    parser.add_argument(
        "--skip-revision-check",
        action="store_true",
        help="Skip checking previously ingested quarters in the manifest for INDEC revisions.",
    )
    parser.add_argument(
        "--populate-manifest",
        action="store_true",
        help=(
            "Bootstrap quarters_manifest.json by streaming and hashing one "
            "INDEC ZIP at a time from --start-quarter through the state file's "
            "last known quarter."
        ),
    )
    parser.add_argument(
        "--start-quarter",
        default="16-2T",
        help="First quarter to include when running --populate-manifest (default: 16-2T).",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    args = _parse_args()
    config = PipelineConfig(
        repo=args.repo,
        state_file=args.state_file,
        manifest_file=args.manifest_file,
    )
    if args.populate_manifest:
        end_quarter = read_last_known_quarter(config.state_file)
        populate_manifest(
            end_quarter,
            start_quarter=args.start_quarter,
            manifest_path=config.manifest_file,
            show_progress=True,
        )
        return

    run_pipeline(
        config,
        dry_run=args.dry_run,
        draft=args.draft,
        skip_upload=args.skip_upload,
        check_revisions=not args.skip_revision_check,
    )


if __name__ == "__main__":
    main()
