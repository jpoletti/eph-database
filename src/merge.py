"""Merge existing and new EPH tables and write compressed ZIP outputs."""

from __future__ import annotations

from collections.abc import Iterable
import io
import logging
from pathlib import Path
import zipfile

import polars as pl

from src.models import Quarter
from src.quality import normalize_column_name, read_eph_table

logger = logging.getLogger(__name__)


def _normalize_df_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Return DataFrame with normalized column names."""
    rename_map = {
        col: normalize_column_name(col)
        for col in df.columns
        if col != normalize_column_name(col)
    }
    return df.rename(rename_map) if rename_map else df


def align_and_concat(
    old_df: pl.DataFrame,
    new_df: pl.DataFrame,
    schema: dict[str, pl.DataType] | None = None,
) -> pl.DataFrame:
    """Check column dtype matches, align by column name, and concatenate.

    Ensures shared columns have matching dtypes (reconciling mismatches
    against ``schema`` with ``strict=False`` so invalid rows become null),
    backfills added/removed columns with typed nulls, and concatenates
    strictly by column name rather than position.
    """
    old_df = _normalize_df_columns(old_df)
    new_df = _normalize_df_columns(new_df)
    norm_schema = (
        {normalize_column_name(k): v for k, v in schema.items()}
        if schema
        else {}
    )

    # 1. Check if shared column dtypes match between old_df and new_df
    old_casts = []
    new_casts = []
    for col in old_df.columns:
        if col not in new_df.columns:
            continue
        old_type = old_df.schema[col]
        new_type = new_df.schema[col]
        if old_type != new_type:
            target = norm_schema.get(col)
            if target is None:
                # Unknown column: widen numeric pair to Float64, else String
                numeric_types = {
                    pl.Int8, pl.Int16, pl.Int32, pl.Int64,
                    pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64,
                    pl.Float32, pl.Float64,
                }
                if old_type in numeric_types and new_type in numeric_types:
                    target = pl.Float64
                else:
                    target = pl.String
            logger.warning(
                "Dtype mismatch on column '%s' (old=%s, new=%s); "
                "reconciling both to %s.",
                col,
                old_type,
                new_type,
                target,
            )
            if old_type != target:
                old_casts.append(pl.col(col).cast(target, strict=False))
            if new_type != target:
                new_casts.append(pl.col(col).cast(target, strict=False))

    if old_casts:
        old_df = old_df.with_columns(old_casts)
    if new_casts:
        new_df = new_df.with_columns(new_casts)

    # 2. Add columns missing from new_df (e.g. legacy columns removed in newer quarters)
    missing_in_new = [
        pl.lit(None).cast(old_df.schema[col]).alias(col)
        for col in old_df.columns
        if col not in new_df.columns
    ]
    if missing_in_new:
        new_df = new_df.with_columns(missing_in_new)

    # 3. Add columns missing from old_df (e.g. new columns added in newer quarters)
    missing_in_old = [
        pl.lit(None).cast(new_df.schema[col]).alias(col)
        for col in new_df.columns
        if col not in old_df.columns
    ]
    if missing_in_old:
        old_df = old_df.with_columns(missing_in_old)

    # 4. Align column order by name and concatenate
    new_df = new_df.select(old_df.columns)
    return pl.concat([old_df, new_df], how="vertical")


def drop_quarters(
    df: pl.DataFrame, quarters: Iterable[Quarter]
) -> pl.DataFrame:
    """Remove all rows matching any ``(ANO4, TRIMESTRE)`` in ``quarters``."""
    target_quarters = sorted(set(quarters))
    if not target_quarters:
        return df

    missing_keys = [
        col for col in ("ANO4", "TRIMESTRE") if col not in df.columns
    ]
    if missing_keys:
        raise ValueError(
            f"Cannot replace quarters without columns {missing_keys}."
        )

    mask = pl.lit(False)
    for q in target_quarters:
        mask = mask | ((pl.col("ANO4") == q.year) & (pl.col("TRIMESTRE") == q.quarter))

    before = df.height
    filtered = df.filter(~mask)
    removed = before - filtered.height
    logger.info(
        "Dropped %d existing row(s) for revised quarter(s): %s",
        removed,
        ", ".join(q.code for q in target_quarters),
    )
    return filtered


def merge_dataset(
    old_csv,
    new_dfs: list[pl.DataFrame],
    *,
    schema: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
    replace_quarters: Iterable[Quarter] | None = None,
) -> pl.DataFrame:
    """Read the existing release CSV, optionally drop revised quarters, and merge."""
    effective_schema = schema or {}
    merged = read_eph_table(
        old_csv,
        schema=effective_schema,
        separator=",",
        decimal_comma=False,
        source_name="release_csv",
        strict_columns=strict_columns,
    )
    to_replace = sorted(set(replace_quarters)) if replace_quarters else []
    if to_replace:
        merged = drop_quarters(merged, to_replace)

    for new_df in new_dfs:
        merged = align_and_concat(merged, new_df, schema=effective_schema)

    if to_replace and "ANO4" in merged.columns and "TRIMESTRE" in merged.columns:
        merged = merged.sort(["ANO4", "TRIMESTRE"], maintain_order=True)

    return merged


def read_text_and_merge(
    old_csv,
    new_txt: list,
    schema: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
) -> pl.DataFrame:
    """Read the existing release CSV and new INDEC TXT files and merge safely."""
    effective_schema = schema or {}
    new_dfs = [
        read_eph_table(
            file,
            schema=effective_schema,
            separator=";",
            decimal_comma=True,
            source_name=f"new_txt[{idx}]",
            strict_columns=strict_columns,
        )
        for idx, file in enumerate(new_txt)
    ]
    return merge_dataset(
        old_csv,
        new_dfs,
        schema=effective_schema,
        strict_columns=strict_columns,
    )


def dataframe_to_zip_bytes(
    df: pl.DataFrame,
    csv_filename: str,
) -> io.BytesIO:
    """Serialize a Polars DataFrame as a CSV inside an in-memory ZIP archive."""
    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(
        zip_buffer, mode="w", compression=zipfile.ZIP_DEFLATED
    ) as zf:
        with zf.open(csv_filename, mode="w", force_zip64=True) as member:
            df.write_csv(member)

    zip_buffer.seek(0)
    size_mb = zip_buffer.getbuffer().nbytes / (1024 * 1024)
    logger.info("Compressed %s in memory (%.2f MB)", csv_filename, size_mb)
    return zip_buffer


def save_dataframe_as_zip(
    df: pl.DataFrame,
    zip_filepath: str | Path,
    csv_filename: str,
) -> Path:
    """Save a Polars DataFrame as a CSV compressed inside a ZIP archive."""
    output_path = Path(zip_filepath)
    with zipfile.ZipFile(
        output_path, mode="w", compression=zipfile.ZIP_DEFLATED
    ) as zf:
        with zf.open(csv_filename, mode="w", force_zip64=True) as member:
            df.write_csv(member)

    logger.info("Saved compressed dataset to %s", output_path)
    return output_path
