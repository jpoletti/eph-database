"""Command-line interface for the EPH database pipeline (``eph-db``)."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from eph_database import __version__
from eph_database.models import PipelineConfig
from eph_database.pipeline import (
    run_check,
    run_pipeline,
    run_rebuild,
    run_upload,
)
from eph_database.sources.discovery import read_last_known_quarter
from eph_database.sources.manifest import populate_manifest


def _add_common_state_args(parser: argparse.ArgumentParser) -> None:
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


def _add_common_publish_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--repo",
        default="jpoletti/eph-database",
        help="Target GitHub repository in 'owner/repo' format.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run pipeline without uploading a release or updating state.",
    )
    parser.add_argument(
        "--draft",
        action="store_true",
        help="Create a draft GitHub release (does not mark as latest or update state).",
    )
    parser.add_argument(
        "--skip-upload",
        action="store_true",
        help="Build release assets locally without calling GitHub Releases.",
    )


def _add_verbose_arg(
    parser: argparse.ArgumentParser, *, suppress_default: bool = False
) -> None:
    kwargs: dict[str, object] = {
        "action": "store_true",
        "help": "Enable debug logging.",
    }
    if suppress_default:
        kwargs["default"] = argparse.SUPPRESS
    parser.add_argument("-v", "--verbose", **kwargs)


def build_parser() -> argparse.ArgumentParser:
    """Construct the ``eph-db`` CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="eph-db",
        description=(
            "Maintain Argentina's INDEC EPH microdata database as GitHub Releases."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    _add_verbose_arg(parser)

    subparsers = parser.add_subparsers(dest="command", required=True)

    # 1. update (incremental discovery + revision check + merge + publish)
    update_p = subparsers.add_parser(
        "update",
        help="Check INDEC for new/revised quarters, validate, merge, and publish.",
    )
    _add_common_state_args(update_p)
    _add_common_publish_args(update_p)
    _add_verbose_arg(update_p, suppress_default=True)
    update_p.add_argument(
        "--skip-revision-check",
        action="store_true",
        help="Skip checking previously ingested quarters in the manifest for INDEC revisions.",
    )

    # 2. rebuild (full historical backfill from INDEC ZIPs)
    rebuild_p = subparsers.add_parser(
        "rebuild",
        help="Rebuild the full database from INDEC ZIPs and publish all release assets.",
    )
    _add_common_state_args(rebuild_p)
    _add_common_publish_args(rebuild_p)
    _add_verbose_arg(rebuild_p, suppress_default=True)
    rebuild_p.add_argument(
        "--start-quarter",
        default="16-2T",
        help="First quarter to include (default: 16-2T).",
    )
    rebuild_p.add_argument(
        "--end-quarter",
        default=None,
        help="Last quarter to include (default: value in --state-file).",
    )
    rebuild_p.add_argument(
        "--tag",
        default=None,
        help="Explicit GitHub Release tag override (default: <end-quarter>-YYYYMMDD).",
    )
    rebuild_p.add_argument(
        "--delay",
        type=float,
        default=0.2,
        help="Seconds to pause between INDEC downloads (default: 0.2).",
    )

    # 3. check (read-only discovery + revision check)
    check_p = subparsers.add_parser(
        "check",
        help="Read-only check for new INDEC quarters and historical revisions.",
    )
    _add_common_state_args(check_p)
    _add_verbose_arg(check_p, suppress_default=True)
    check_p.add_argument(
        "--skip-revision-check",
        action="store_true",
        help="Skip checking previously ingested quarters for revisions.",
    )
    check_p.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Print structured JSON output to stdout.",
    )

    # 4. populate-manifest (stream-hash historical INDEC ZIPs)
    pop_p = subparsers.add_parser(
        "populate-manifest",
        help="Bootstrap quarters_manifest.json by streaming and hashing historical INDEC ZIPs.",
    )
    _add_common_state_args(pop_p)
    _add_verbose_arg(pop_p, suppress_default=True)
    pop_p.add_argument(
        "--start-quarter",
        default="16-2T",
        help="First quarter to include (default: 16-2T).",
    )
    pop_p.add_argument(
        "--end-quarter",
        default=None,
        help="Last quarter to include (default: value in --state-file).",
    )
    pop_p.add_argument(
        "--delay",
        type=float,
        default=0.2,
        help="Seconds to pause between INDEC downloads (default: 0.2).",
    )

    # 5. upload (publish already-built local release assets via metadata.json)
    upload_p = subparsers.add_parser(
        "upload",
        help="Upload already-built local release assets using metadata.json.",
    )
    _add_verbose_arg(upload_p, suppress_default=True)
    upload_p.add_argument(
        "--metadata-file",
        type=Path,
        default=Path("metadata.json"),
        help="Path to metadata.json generated by a prior build (default: metadata.json).",
    )
    upload_p.add_argument(
        "--repo",
        default=None,
        help="Optional GitHub repository override ('owner/repo').",
    )
    upload_p.add_argument(
        "--tag",
        default=None,
        help="Optional GitHub Release tag override.",
    )
    upload_p.add_argument(
        "--draft",
        action="store_true",
        help="Publish as a draft release without marking as latest.",
    )
    upload_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Verify local assets and print release payload without calling GitHub.",
    )
    upload_p.add_argument(
        "--skip-checksum-verify",
        action="store_true",
        help="Skip verifying local asset SHA-256 hashes against metadata.json.",
    )

    return parser


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    return build_parser().parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Entrypoint for ``eph-db`` and ``python -m eph_database``."""
    args = parse_args(argv)
    log_level = logging.DEBUG if getattr(args, "verbose", False) else logging.INFO
    logging.basicConfig(level=log_level, format="%(levelname)s: %(message)s")

    if args.command == "check":
        config = PipelineConfig(
            state_file=args.state_file,
            manifest_file=args.manifest_file,
        )
        result = run_check(
            config, check_revisions=not args.skip_revision_check
        )
        if args.as_json:
            print(json.dumps(result.to_dict(), indent=2))
        else:
            new_codes = [q.code for q in result.discovery.discovered]
            rev_codes = (
                [q.code for q in sorted(result.revisions.revised)]
                if result.revisions is not None
                else []
            )
            print(f"Last known quarter: {result.last_known.code}")
            print(
                f"New quarters ({len(new_codes)}): "
                f"{', '.join(new_codes) if new_codes else 'none'}"
            )
            print(
                f"Revised quarters ({len(rev_codes)}): "
                f"{', '.join(rev_codes) if rev_codes else 'none'}"
            )
            if result.indec_outage_reason is not None:
                print(
                    f"Warning: INDEC appears unreachable "
                    f"({result.indec_outage_reason})."
                )
        return

    if args.command == "populate-manifest":
        config = PipelineConfig(
            state_file=args.state_file,
            manifest_file=args.manifest_file,
        )
        end_quarter = (
            args.end_quarter
            if args.end_quarter is not None
            else read_last_known_quarter(config.state_file)
        )
        populate_manifest(
            end_quarter,
            start_quarter=args.start_quarter,
            manifest_path=config.manifest_file,
            delay=args.delay,
            show_progress=True,
        )
        return

    if args.command == "upload":
        result = run_upload(
            metadata_file=args.metadata_file,
            repo_override=args.repo,
            tag_override=args.tag,
            draft=args.draft,
            dry_run=args.dry_run,
            verify_checksums=not args.skip_checksum_verify,
        )
        if args.dry_run:
            print(json.dumps(result, indent=2, default=str))
        return

    config = PipelineConfig(
        repo=args.repo,
        state_file=args.state_file,
        manifest_file=args.manifest_file,
    )

    if args.command == "rebuild":
        run_rebuild(
            config,
            start_quarter=args.start_quarter,
            end_quarter=args.end_quarter,
            tag_override=args.tag,
            dry_run=args.dry_run,
            draft=args.draft,
            skip_upload=args.skip_upload,
            delay=args.delay,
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
