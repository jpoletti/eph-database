"""CLI entrypoint orchestrating the EPH database update pipeline."""

from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path

from src.discovery import (
    discover_new_quarters,
    read_last_known_quarter,
    write_last_known_quarter,
)
from src.download import (
    download_new_zips,
    download_release_zips,
    extract_new_zips,
    extract_release_csvs,
)
from src.merge import merge_dataset, save_dataframe_as_zip
from src.models import DiscoveryResult, PipelineConfig, QualityReport, Quarter
from src.quality import QualityCheckError, read_and_validate_eph_table
from src.releases import build_release_notes, publish_release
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


def format_step_summary(
    last_known: Quarter,
    discovery: DiscoveryResult,
    *,
    reports: list[QualityReport] | None = None,
    release_url: str | None = None,
    dry_run: bool = False,
    draft: bool = False,
    skip_upload: bool = False,
) -> str:
    """Build a Markdown summary of discovery and pipeline results for GitHub Actions."""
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

    if not discovery.discovered:
        lines = [
            "## EPH Discovery: No new `.zip` files found",
            "",
            f"- **Last known quarter**: `{last_known.code}`",
            f"- **Layer 1 (INDEC HTML catalog)**: {catalog_status}",
            f"- **Layer 2 (fallback URL probe)**: Probed {probed_str} — none available",
        ]
        return "\n".join(lines)

    count = len(discovery.discovered)
    lines = [
        f"## EPH Discovery: Found {count} new quarter(s)",
        "",
        "| Quarter | Discovery Layer | Source URL |",
        "| --- | --- | --- |",
    ]
    used_fallback = False
    for quarter, item in discovery.discovered.items():
        if item.layer == "fallback_probe":
            used_fallback = True
        lines.append(f"| `{quarter.code}` | {item.layer_label} | `{item.url}` |")

    lines.append("")
    lines.append(f"- **Previous last known quarter**: `{last_known.code}`")
    lines.append(f"- **Layer 1 (INDEC HTML catalog)**: {catalog_status}")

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
    target = summary_path if summary_path is not None else os.environ.get("GITHUB_STEP_SUMMARY")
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
) -> Quarter | None:
    """Execute the full EPH update pipeline.

    Returns:
        The newest processed ``Quarter``, or ``None`` if no new data was found.
    """
    cfg = config or PipelineConfig()

    # 1. Check if there is new data
    last_known = read_last_known_quarter(cfg.state_file)
    logger.info("Last known quarter: %s", last_known.code)

    discovery = discover_new_quarters(
        last_known, n_quarters=cfg.lookahead_quarters
    )
    if not discovery.discovered:
        if discovery.catalog_succeeded:
            latest_code = (
                discovery.catalog_latest.code
                if discovery.catalog_latest is not None
                else "none"
            )
            msg = (
                f"No new EPH .zip files found (last known: {last_known.code}; "
                f"Layer 1 catalog OK with {discovery.catalog_count} quarters "
                f"through {latest_code}; Layer 2 probed "
                f"{', '.join(q.code for q in discovery.probed_quarters)})."
            )
            logger.info("%s", msg)
            _emit_github_annotation("notice", "EPH Discovery", msg)
        else:
            msg = (
                f"No new EPH .zip files found (last known: {last_known.code}; "
                f"Layer 1 catalog unavailable; Layer 2 probed "
                f"{', '.join(q.code for q in discovery.probed_quarters)})."
            )
            logger.warning("%s", msg)
            _emit_github_annotation("warning", "EPH Discovery", msg)
        write_github_step_summary(format_step_summary(last_known, discovery))
        return None

    new_quarter_urls = discovery.urls
    new_quarters = list(new_quarter_urls.keys())
    latest_quarter = new_quarters[-1]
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

    # 2. Download previous release and new INDEC ZIPs
    hogar_rel_zip, ind_rel_zip = download_release_zips(repo=cfg.repo)
    hogar_release_csv, ind_release_csv = extract_release_csvs(
        hogar_rel_zip, ind_rel_zip
    )
    del hogar_rel_zip, ind_rel_zip

    new_zips = download_new_zips(new_quarter_urls)
    new_hogar_txts, new_ind_txts = extract_new_zips(new_zips)
    del new_zips

    # 3. Parse and run data quality checks on the new data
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

    # 4. Merge old and new data and save compressed ZIPs
    merged_hogar = merge_dataset(
        hogar_release_csv, new_hogar_dfs, schema=HOGAR_SCHEMA
    )
    del hogar_release_csv, new_hogar_dfs
    save_dataframe_as_zip(merged_hogar, cfg.hogar_zip, cfg.hogar_csv)
    del merged_hogar

    merged_ind = merge_dataset(
        ind_release_csv, new_ind_dfs, schema=INDIVIDUAL_SCHEMA
    )
    del ind_release_csv, new_ind_dfs
    save_dataframe_as_zip(merged_ind, cfg.individual_zip, cfg.individual_csv)
    del merged_ind

    # 5. Upload merged ZIPs to a GitHub Release
    release_url: str | None = None
    if not skip_upload:
        notes = build_release_notes(
            new_quarters, reports=reports, discovered=discovery.discovered
        )
        result = publish_release(
            repo=cfg.repo,
            tag=latest_quarter.code,
            asset_paths=[cfg.hogar_zip, cfg.individual_zip],
            notes=notes,
            draft=draft,
            make_latest=not draft,
            dry_run=dry_run,
        )
        if result.get("html_url"):
            release_url = result["html_url"]
            logger.info("Published GitHub release: %s", release_url)

    # 6. Persist updated state only on real (non-dry-run, non-draft) runs
    if not dry_run and not draft and not skip_upload:
        write_last_known_quarter(latest_quarter, cfg.state_file)
        logger.info("Updated %s to %s", cfg.state_file, latest_quarter.code)

    write_github_step_summary(
        format_step_summary(
            last_known,
            discovery,
            reports=reports,
            release_url=release_url,
            dry_run=dry_run,
            draft=draft,
            skip_upload=skip_upload,
        )
    )

    return latest_quarter


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Check INDEC for new EPH quarters, validate, merge, and publish."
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
        "--dry-run",
        action="store_true",
        help="Run discovery, download, quality checks, and merge, but do not upload or update state.",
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
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    args = _parse_args()
    config = PipelineConfig(repo=args.repo, state_file=args.state_file)
    run_pipeline(
        config,
        dry_run=args.dry_run,
        draft=args.draft,
        skip_upload=args.skip_upload,
    )


if __name__ == "__main__":
    main()
