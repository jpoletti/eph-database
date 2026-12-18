"""Safe EPH table parsing, schema enforcement, and data quality checks."""

from __future__ import annotations

import difflib
import io
import logging
import re

import polars as pl

from src.models import QualityReport, Quarter
from src.schemas import COLUMN_ALIASES

logger = logging.getLogger(__name__)

_NULL_TOKENS = {"", "NA", "N/A", "NS/NR", "NULL", "NONE"}

REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "hogar": ("CODUSU", "NRO_HOGAR", "ANO4", "TRIMESTRE"),
    "individual": ("CODUSU", "NRO_HOGAR", "COMPONENTE", "ANO4", "TRIMESTRE"),
}


class UnexpectedColumnsError(ValueError):
    """Raised when an EPH file contains columns not in the official schema."""


class QualityCheckError(ValueError):
    """Raised when one or more blocking data quality checks fail."""


def _strip_key(name: str) -> str:
    """Return an uppercase alphanumeric-only key for separator-free lookup."""
    return re.sub(r"[^A-Z0-9]", "", name.upper())


def _build_stripped_lookup(schema: dict[str, pl.DataType]) -> dict[str, str]:
    """Map unambiguous stripped keys to their canonical schema column names."""
    counts: dict[str, int] = {}
    first_seen: dict[str, str] = {}
    for canonical in schema:
        key = _strip_key(canonical)
        counts[key] = counts.get(key, 0) + 1
        first_seen.setdefault(key, canonical)
    return {key: col for key, col in first_seen.items() if counts[key] == 1}


def _resolve_header_typos(
    columns: list[str],
    effective_schema: dict[str, pl.DataType],
    *,
    source_name: str,
) -> tuple[dict[str, str], list[str]]:
    """Resolve unrecognized headers via separator-stripped and fuzzy matching.

    Layer 1: Deterministic match ignoring all spaces/underscores/punctuation
             for unambiguous schema keys (e.g. ``"IX-TOT"`` or ``"IXTOT"``
             -> ``"IX_TOT"``).
    Layer 2: Constrained fuzzy match (``difflib``, cutoff 0.85) strictly
             against *missing* expected columns, requiring length >= 4 and
             an identical digit sequence so coded fields like ``PP07F1`` and
             ``PP07F2`` can never cross-match.

    Returns:
        Tuple of ``(rename_map, still_unknown_columns)``.
    """
    present = {col for col in columns if col in effective_schema}
    unknown = [col for col in columns if col not in effective_schema]
    if not unknown or not effective_schema:
        return {}, unknown

    rename_map: dict[str, str] = {}
    stripped_lookup = _build_stripped_lookup(effective_schema)
    after_layer1: list[str] = []

    # Layer 1: separator-stripped deterministic lookup
    for col in unknown:
        target = stripped_lookup.get(_strip_key(col))
        if target is not None and target not in present:
            rename_map[col] = target
            present.add(target)
            logger.warning(
                "Column '%s' in '%s' matched canonical '%s' via "
                "separator-stripped lookup.",
                col,
                source_name,
                target,
            )
        else:
            after_layer1.append(col)

    # Layer 2: constrained fuzzy match against missing schema columns only
    missing = [col for col in effective_schema if col not in present]
    still_unknown: list[str] = []
    for col in after_layer1:
        if len(col) < 4:
            still_unknown.append(col)
            continue

        col_digits = re.findall(r"\d+", col)
        candidates = [
            cand
            for cand in missing
            if len(cand) >= 4 and re.findall(r"\d+", cand) == col_digits
        ]
        matches = difflib.get_close_matches(col, candidates, n=1, cutoff=0.85)
        if matches:
            target = matches[0]
            rename_map[col] = target
            present.add(target)
            missing.remove(target)
            logger.warning(
                "Column '%s' in '%s' appears to be a typo of missing "
                "canonical column '%s'; auto-renaming.",
                col,
                source_name,
                target,
            )
        else:
            still_unknown.append(col)

    return rename_map, still_unknown


def normalize_column_name(name: str) -> str:
    """Normalize an INDEC column name to canonical UPPER_SNAKE form.

    Handles casing differences, leading/trailing spaces, and spaces in place
    of underscores (e.g., ``"IX TOT"``, ``"IX _Tot"``, ``"ix_tot"`` all map
    to ``"IX_TOT"``), plus known INDEC header aliases (e.g., ``"VII 1_1"``
    maps to ``"VII1_1"``).
    """
    cleaned = re.sub(r"[\s_]+", "_", name.strip().upper()).strip("_")
    return COLUMN_ALIASES.get(cleaned, cleaned)


def _clean_string_expr(col_name: str, *, is_numeric: bool) -> pl.Expr:
    """Return a Polars expression that trims whitespace and maps null tokens."""
    cleaned = pl.col(col_name).cast(pl.String).str.strip_chars()
    if is_numeric:
        return (
            pl.when(cleaned.str.to_uppercase().is_in(list(_NULL_TOKENS)))
            .then(None)
            .otherwise(cleaned)
        )
    return pl.when(cleaned == "").then(None).otherwise(cleaned)


def _cast_column_safely(
    df: pl.DataFrame,
    col_name: str,
    target_dtype: pl.DataType,
    *,
    decimal_comma: bool,
    source_name: str,
) -> tuple[pl.Series, int]:
    """Cast a DataFrame column to ``target_dtype``, coercing bad rows to null.

    Returns:
        Tuple of ``(casted_series, coerced_count)``.
    """
    if target_dtype == pl.String:
        series = df.select(
            _clean_string_expr(col_name, is_numeric=False).alias(col_name)
        ).to_series()
        return series, 0

    cleaned_expr = _clean_string_expr(col_name, is_numeric=True)
    if decimal_comma:
        cleaned_expr = cleaned_expr.str.replace(",", ".", literal=True)
    cleaned = df.select(cleaned_expr.alias(col_name)).to_series()

    tmp = pl.DataFrame({col_name: cleaned})
    if target_dtype in (pl.Int8, pl.Int16, pl.Int32, pl.Int64):
        as_int = pl.col(col_name).cast(target_dtype, strict=False)
        as_float = pl.col(col_name).cast(pl.Float64, strict=False)
        casted_expr = (
            pl.when(as_int.is_not_null())
            .then(as_int)
            .when(as_float.is_not_null() & (as_float == as_float.floor()))
            .then(as_float.cast(target_dtype, strict=False))
            .otherwise(None)
            .alias(col_name)
        )
    else:
        casted_expr = (
            pl.col(col_name).cast(target_dtype, strict=False).alias(col_name)
        )

    casted = tmp.select(casted_expr).to_series()

    bad_mask = cleaned.is_not_null() & casted.is_null()
    coerced_count = int(bad_mask.sum())
    if coerced_count > 0:
        samples = cleaned.filter(bad_mask).unique().head(5).to_list()
        label = f" in '{source_name}'" if source_name else ""
        logger.warning(
            "Column '%s'%s: converted %d invalid value(s) to null while "
            "casting to %s (samples: %s)",
            col_name,
            label,
            coerced_count,
            target_dtype,
            samples,
        )

    return casted, coerced_count


def _infer_unknown_column_dtype(
    df: pl.DataFrame, col_name: str, *, decimal_comma: bool
) -> pl.DataType:
    """Infer a dtype across all non-null values of an unlisted column."""
    cleaned_expr = _clean_string_expr(col_name, is_numeric=True)
    if decimal_comma:
        cleaned_expr = cleaned_expr.str.replace(",", ".", literal=True)
    cleaned = df.select(cleaned_expr.alias(col_name)).to_series()

    non_null = cleaned.drop_nulls()
    if len(non_null) == 0:
        return pl.String
    if non_null.cast(pl.Int64, strict=False).null_count() == 0:
        return pl.Int64
    if non_null.cast(pl.Float64, strict=False).null_count() == 0:
        return pl.Float64
    return pl.String


def _read_eph_table_with_stats(
    source,
    schema: dict[str, pl.DataType],
    *,
    separator: str = ";",
    decimal_comma: bool = True,
    source_name: str = "",
    schema_overrides: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
) -> tuple[pl.DataFrame, dict[str, str], dict[str, int]]:
    """Internal reader returning ``(df, renamed_columns, coerced_nulls)``."""
    if isinstance(source, io.BytesIO):
        source.seek(0)

    df = pl.read_csv(
        source,
        separator=separator,
        infer_schema=False,
        truncate_ragged_lines=True,
    )

    # Drop unnamed columns (e.g. trailing delimiter artifacts)
    unnamed = [col for col in df.columns if col.strip() == ""]
    if unnamed:
        df = df.drop(unnamed)

    # Normalize column names to canonical UPPER_SNAKE form
    rename_map: dict[str, str] = {}
    seen: set[str] = set()
    for col in df.columns:
        norm = normalize_column_name(col)
        if norm in seen:
            logger.warning(
                "Duplicate column '%s' (normalized to '%s') in '%s'; keeping first.",
                col,
                norm,
                source_name,
            )
            df = df.drop(col)
            continue
        seen.add(norm)
        if col != norm:
            rename_map[col] = norm
    if rename_map:
        df = df.rename(rename_map)

    # Build normalized effective schema
    effective_schema = {
        normalize_column_name(k): v for k, v in schema.items()
    }
    if schema_overrides:
        for k, v in schema_overrides.items():
            effective_schema[normalize_column_name(k)] = v

    # Layers 1 & 2: resolve separator-stripped and constrained fuzzy typos
    typo_renames, still_unknown = _resolve_header_typos(
        df.columns, effective_schema, source_name=source_name
    )
    if typo_renames:
        df = df.rename(typo_renames)

    # Layer 3 (fail-safe): abort if unrecognized columns remain in strict mode
    if still_unknown and strict_columns and effective_schema:
        label = f" in '{source_name}'" if source_name else ""
        raise UnexpectedColumnsError(
            f"Unrecognized column(s){label}: {still_unknown}. "
            "Add them to COLUMN_ALIASES (if an INDEC typo) or to "
            "HOGAR_SCHEMA / INDIVIDUAL_SCHEMA in src/schemas.py (if INDEC added "
            "new variables), or pass strict_columns=False to infer them."
        )

    # Cast each column safely according to the official schema
    casted_series = []
    coerced_nulls: dict[str, int] = {}
    for col in df.columns:
        target_dtype = effective_schema.get(col)
        if target_dtype is None:
            target_dtype = _infer_unknown_column_dtype(
                df, col, decimal_comma=decimal_comma
            )
            logger.warning(
                "Column '%s' in '%s' is not in the INDEC schema; "
                "inferred as %s.",
                col,
                source_name,
                target_dtype,
            )
        series, coerced = _cast_column_safely(
            df,
            col,
            target_dtype,
            decimal_comma=decimal_comma,
            source_name=source_name,
        )
        if coerced > 0:
            coerced_nulls[col] = coerced
        casted_series.append(series)

    all_renames = {**rename_map, **typo_renames}
    return pl.DataFrame(casted_series), all_renames, coerced_nulls


def read_eph_table(
    source,
    schema: dict[str, pl.DataType],
    *,
    separator: str = ";",
    decimal_comma: bool = True,
    source_name: str = "",
    schema_overrides: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
) -> pl.DataFrame:
    """Read an EPH CSV/TXT file safely as strings first, then enforce schema.

    Reading with ``infer_schema=False`` prevents Polars from crashing on
    mixed-type columns from INDEC. Headers are normalized and checked against
    ``schema`` using:
      1. Separator-stripped deterministic matching,
      2. Constrained fuzzy matching against missing expected columns, and
      3. Fail-safe error (``UnexpectedColumnsError``) when ``strict_columns``
         is True and unrecognized columns remain.

    Any row whose value does not match the official INDEC dtype is converted
    to ``null`` (N/A) with a warning logged.
    """
    df, _, _ = _read_eph_table_with_stats(
        source,
        schema=schema,
        separator=separator,
        decimal_comma=decimal_comma,
        source_name=source_name,
        schema_overrides=schema_overrides,
        strict_columns=strict_columns,
    )
    return df


def validate_new_table(
    df: pl.DataFrame,
    *,
    dataset: str,
    expected_quarter: Quarter | None = None,
    source_name: str = "",
    renamed_columns: dict[str, str] | None = None,
    coerced_nulls: dict[str, int] | None = None,
    max_coercion_ratio: float = 0.05,
) -> QualityReport:
    """Run data quality checks on a newly ingested EPH table.

    Checks performed:
      - Blocking error if the table is empty (0 rows).
      - Blocking error if required identifier columns are missing.
      - Blocking error if ``expected_quarter`` is provided and rows contain
        different ``(ANO4, TRIMESTRE)`` pairs.
      - Warning if duplicate primary keys are present.
      - Warning if any column had more than ``max_coercion_ratio`` of rows
        coerced to null during type casting.
    """
    report = QualityReport(
        dataset=dataset,
        source_name=source_name or dataset,
        row_count=df.height,
        column_count=df.width,
        renamed_columns=dict(renamed_columns or {}),
        coerced_nulls=dict(coerced_nulls or {}),
    )

    if df.height == 0:
        report.errors.append("Table has 0 rows.")
        return report

    required = REQUIRED_COLUMNS.get(dataset, ())
    missing_req = [col for col in required if col not in df.columns]
    if missing_req:
        report.errors.append(f"Missing required key column(s): {missing_req}")
        return report

    if expected_quarter is not None:
        observed_pairs = (
            df.select(["ANO4", "TRIMESTRE"])
            .drop_nulls()
            .unique()
            .iter_rows()
        )
        expected_pair = (expected_quarter.year, expected_quarter.quarter)
        unexpected = sorted(
            (int(y), int(q))
            for y, q in observed_pairs
            if (int(y), int(q)) != expected_pair
        )
        if unexpected:
            report.unexpected_quarters = unexpected
            report.errors.append(
                f"Expected only quarter {expected_pair}, found {unexpected}."
            )

    if required:
        dup_count = int(df.select(list(required)).is_duplicated().sum())
        if dup_count > 0:
            report.duplicate_key_rows = dup_count
            report.warnings.append(
                f"Found {dup_count} row(s) with duplicate primary keys {required}."
            )

    for col, count in report.coerced_nulls.items():
        ratio = count / df.height
        if ratio > max_coercion_ratio:
            report.warnings.append(
                f"High coercion rate in column '{col}': {count}/{df.height} "
                f"({ratio:.1%}) values converted to null."
            )

    return report


def read_and_validate_eph_table(
    source,
    schema: dict[str, pl.DataType],
    *,
    dataset: str,
    expected_quarter: Quarter | None = None,
    separator: str = ";",
    decimal_comma: bool = True,
    source_name: str = "",
    schema_overrides: dict[str, pl.DataType] | None = None,
    strict_columns: bool = True,
) -> tuple[pl.DataFrame, QualityReport]:
    """Read an EPH table safely and run data quality checks on it."""
    df, renamed_columns, coerced_nulls = _read_eph_table_with_stats(
        source,
        schema=schema,
        separator=separator,
        decimal_comma=decimal_comma,
        source_name=source_name,
        schema_overrides=schema_overrides,
        strict_columns=strict_columns,
    )
    report = validate_new_table(
        df,
        dataset=dataset,
        expected_quarter=expected_quarter,
        source_name=source_name,
        renamed_columns=renamed_columns,
        coerced_nulls=coerced_nulls,
    )
    return df, report
