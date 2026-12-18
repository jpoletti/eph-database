"""CLI entrypoint orchestrating the EPH database update pipeline."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from src.discovery import (
    find_new_quarters,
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
from src.models import PipelineConfig, QualityReport, Quarter
from src.quality import QualityCheckError, read_and_validate_eph_table
from src.releases import build_release_notes, publish_release
from src.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA

logger = logging.getLogger(__name__)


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

    new_quarter_urls = find_new_quarters(
        last_known, n_quarters=cfg.lookahead_quarters
    )
    if not new_quarter_urls:
        logger.info("There's no new data.")
        return None

    new_quarters = list(new_quarter_urls.keys())
    latest_quarter = new_quarters[-1]
    logger.info(
        "Found %d new quarter(s): %s",
        len(new_quarters),
        ", ".join(q.code for q in new_quarters),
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
    if not skip_upload:
        notes = build_release_notes(new_quarters, reports=reports)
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
            logger.info("Published GitHub release: %s", result["html_url"])

    # 6. Persist updated state only on real (non-dry-run, non-draft) runs
    if not dry_run and not draft and not skip_upload:
        write_last_known_quarter(latest_quarter, cfg.state_file)
        logger.info("Updated %s to %s", cfg.state_file, latest_quarter.code)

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
