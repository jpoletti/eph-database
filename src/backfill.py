"""In-memory backfill helpers for building the initial EPH database release."""

from __future__ import annotations

from io import BytesIO
import logging
import zipfile

import polars as pl
import requests

from src.discovery import fetch_indec_catalog_urls
from src.download import DatasetName, _find_dataset_member, iter_dataset_txts
from src.merge import align_and_concat, sort_eph_dataframe
from src.models import QualityReport, Quarter
from src.quality import read_and_validate_eph_table, read_eph_table

logger = logging.getLogger(__name__)

def _coerce_quarter(value: Quarter | str) -> Quarter:
    return value if isinstance(value, Quarter) else Quarter.parse(value)

def build_quarter_urls(
    last_quarter: Quarter | str,
    start_quarter: Quarter | str = "16-2T",
    *,
    use_catalog: bool = True,
    session: requests.Session | None = None,
) -> dict[Quarter, str]:
    """Build chronological INDEC TXT ZIP URLs for an initial backfill range."""
    start = _coerce_quarter(start_quarter)
    end = _coerce_quarter(last_quarter)
    quarters = start.range_to(end)
    catalog = fetch_indec_catalog_urls(session=session) if use_catalog else {}
    return {q: catalog.get(q, q.indec_url()) for q in quarters}

def validate_zip_archives(
    zip_files: dict[Quarter, BytesIO],
    *,
    expected_quarters: list[Quarter] | None = None,
) -> list[str]:
    """Verify in-memory INDEC ZIP integrity and expected dataset TXT members.

    Checks:
      - Every quarter in ``expected_quarters`` (when provided) was downloaded.
      - Every archive is a valid ZIP passing CRC integrity (``testzip()``).
      - Every archive contains both a ``hogar`` and an ``individual``/``personas``
        ``.txt`` member.

    Returns:
        List of error messages (empty list when all archives are valid).
    """
    errors: list[str] = []

    if expected_quarters is not None:
        missing = [q.code for q in expected_quarters if q not in zip_files]
        if missing:
            errors.append(f"Missing downloaded ZIP archive(s) for: {missing}")

    for quarter, archive in zip_files.items():
        archive.seek(0)
        try:
            with zipfile.ZipFile(archive, "r") as zf:
                bad_member = zf.testzip()
                if bad_member is not None:
                    errors.append(
                        f"{quarter.code}: corrupted ZIP member '{bad_member}'"
                    )
                    continue
                if _find_dataset_member(zf, "hogar") is None:
                    errors.append(f"{quarter.code}: missing hogar .txt file")
                if _find_dataset_member(zf, "individual") is None:
                    errors.append(
                        f"{quarter.code}: missing individual .txt file"
                    )
        except zipfile.BadZipFile:
            errors.append(f"{quarter.code}: not a valid ZIP archive")
        finally:
            archive.seek(0)

    if not errors:
        logger.info(
            "All %d in-memory ZIP archive(s) passed integrity and member checks.",
            len(zip_files),
        )
    else:
        for err in errors:
            logger.error("ZIP validation error: %s", err)

    return errors

def build_dataset_from_zips(
    zip_files: dict[Quarter, BytesIO],
    *,
    dataset: DatasetName,
    schema: dict[str, pl.DataType],
    schema_overrides: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
    validate: bool = True,
) -> tuple[pl.DataFrame, list[QualityReport]]:
    """Stream-extract, parse, optionally validate, and merge one dataset in memory.

    Extracts one quarter's ``.txt`` file at a time from ``zip_files`` and
    discards each raw buffer immediately after parsing so peak RAM remains low
    during multi-year backfills.
    """
    if not zip_files:
        raise ValueError("zip_files must not be empty.")

    effective_schema = dict(schema)
    if schema_overrides:
        effective_schema.update(schema_overrides)

    final_df: pl.DataFrame | None = None
    reports: list[QualityReport] = []

    for quarter, txt_buf in iter_dataset_txts(zip_files, dataset):
        source_name = f"{quarter.code}-{dataset}.txt"
        if validate:
            current_df, report = read_and_validate_eph_table(
                txt_buf,
                schema=schema,
                dataset=dataset,
                expected_quarter=quarter,
                separator=";",
                decimal_comma=True,
                source_name=source_name,
                schema_overrides=schema_overrides,
                strict_columns=strict_columns,
            )
            reports.append(report)
            logger.info("%s", report.summary())
        else:
            current_df = read_eph_table(
                txt_buf,
                schema=schema,
                separator=";",
                decimal_comma=True,
                source_name=source_name,
                schema_overrides=schema_overrides,
                strict_columns=strict_columns,
            )
            logger.info(
                "Processed %s: shape=%s", source_name, current_df.shape
            )

        del txt_buf

        if final_df is None:
            final_df = current_df
        else:
            final_df = align_and_concat(
                final_df, current_df, schema=effective_schema
            )
        del current_df

    assert final_df is not None
    return sort_eph_dataframe(final_df), reports