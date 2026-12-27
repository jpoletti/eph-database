"""Merge existing and new EPH tables and write compressed ZIP outputs."""

from __future__ import annotations

from collections.abc import Iterable
import io
import logging
from pathlib import Path
import zipfile

import polars as pl

from src.models import DatasetSummary, Quarter
from src.quality import (
    UnexpectedColumnsError,
    normalize_column_name,
    read_eph_table,
)

logger = logging.getLogger(__name__)

PARQUET_COMPRESSION = "zstd"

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

def sort_eph_dataframe(df: pl.DataFrame) -> pl.DataFrame:
    """Sort an EPH DataFrame chronologically by ``(ANO4, TRIMESTRE)`` when present.

    Sorting ensures deterministic output order and clean Parquet row-group
    min/max statistics for predicate pushdown queries on year/quarter.
    """
    if "ANO4" in df.columns and "TRIMESTRE" in df.columns:
        return df.sort(["ANO4", "TRIMESTRE"], maintain_order=True)
    return df


def summarize_dataset(df: pl.DataFrame, *, dataset: str) -> DatasetSummary:
    """Build a machine-readable metadata summary for a merged EPH DataFrame."""
    rows_per_quarter: dict[str, int] = {}
    if "ANO4" in df.columns and "TRIMESTRE" in df.columns and df.height > 0:
        grouped = (
            df.select(["ANO4", "TRIMESTRE"])
            .drop_nulls()
            .group_by(["ANO4", "TRIMESTRE"])
            .len()
            .sort(["ANO4", "TRIMESTRE"])
        )
        for year, quarter_num, count in grouped.iter_rows():
            q = Quarter(year=int(year), quarter=int(quarter_num))
            rows_per_quarter[q.code] = int(count)

    return DatasetSummary(
        dataset=dataset,
        row_count=df.height,
        column_count=df.width,
        quarters=tuple(rows_per_quarter.keys()),
        rows_per_quarter=rows_per_quarter,
        schema={col: str(dtype) for col, dtype in df.schema.items()},
    )


def read_release_parquet(
    source: io.BytesIO | str | Path,
    *,
    schema: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
    source_name: str = "release_parquet",
) -> pl.DataFrame:
    """Read a typed EPH Parquet file and reconcile column names/dtypes with ``schema``."""
    if isinstance(source, io.BytesIO):
        source.seek(0)

    df = pl.read_parquet(source)
    df = _normalize_df_columns(df)

    if not schema:
        return df

    norm_schema = {normalize_column_name(k): v for k, v in schema.items()}
    unknown = [col for col in df.columns if col not in norm_schema]
    if unknown and strict_columns:
        raise UnexpectedColumnsError(
            f"Unrecognized column(s) in '{source_name}': {unknown}."
        )

    casts = []
    for col in df.columns:
        target = norm_schema.get(col)
        if target is not None and df.schema[col] != target:
            logger.warning(
                "Column '%s' in '%s' had dtype %s; casting to schema dtype %s.",
                col,
                source_name,
                df.schema[col],
                target,
            )
            casts.append(pl.col(col).cast(target, strict=False))
    if casts:
        df = df.with_columns(casts)

    return df


def merge_dataframe(
    base_df: pl.DataFrame,
    new_dfs: list[pl.DataFrame],
    *,
    schema: dict[str, pl.DataType] | None = None,
    replace_quarters: Iterable[Quarter] | None = None,
) -> pl.DataFrame:
    """Drop optional revised quarters from ``base_df``, align & concat ``new_dfs``, and sort."""
    effective_schema = schema or {}
    merged = base_df
    to_replace = sorted(set(replace_quarters)) if replace_quarters else []
    if to_replace:
        merged = drop_quarters(merged, to_replace)

    for new_df in new_dfs:
        merged = align_and_concat(merged, new_df, schema=effective_schema)

    return sort_eph_dataframe(merged)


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
    base_df = read_eph_table(
        old_csv,
        schema=effective_schema,
        separator=",",
        decimal_comma=False,
        source_name="release_csv",
        strict_columns=strict_columns,
    )
    return merge_dataframe(
        base_df,
        new_dfs,
        schema=effective_schema,
        replace_quarters=replace_quarters,
    )


def merge_dataset_from_parquet(
    old_parquet: io.BytesIO | str | Path,
    new_dfs: list[pl.DataFrame],
    *,
    schema: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
    replace_quarters: Iterable[Quarter] | None = None,
) -> pl.DataFrame:
    """Read the existing release Parquet, optionally drop revised quarters, and merge."""
    effective_schema = schema or {}
    base_df = read_release_parquet(
        old_parquet,
        schema=effective_schema,
        strict_columns=strict_columns,
        source_name="release_parquet",
    )
    return merge_dataframe(
        base_df,
        new_dfs,
        schema=effective_schema,
        replace_quarters=replace_quarters,
    )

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

def dataframe_to_parquet_bytes(
    df: pl.DataFrame,
    *,
    compression: str = PARQUET_COMPRESSION,
    label: str = "dataset.parquet",
) -> io.BytesIO:
    """Serialize a Polars DataFrame as Parquet inside an in-memory buffer."""
    buf = io.BytesIO()
    df.write_parquet(buf, compression=compression, statistics=True)
    buf.seek(0)
    size_mb = buf.getbuffer().nbytes / (1024 * 1024)
    logger.info("Serialized %s in memory (%.2f MB, %s)", label, size_mb, compression)
    return buf


def save_dataframe_as_parquet(
    df: pl.DataFrame,
    parquet_filepath: str | Path,
    *,
    compression: str = PARQUET_COMPRESSION,
) -> Path:
    """Save a Polars DataFrame to disk as a compressed Parquet file."""
    output_path = Path(parquet_filepath)
    df.write_parquet(output_path, compression=compression, statistics=True)
    size_mb = output_path.stat().st_size / (1024 * 1024)
    logger.info(
        "Saved Parquet dataset to %s (%.2f MB, %s)",
        output_path,
        size_mb,
        compression,
    )
    return output_path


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