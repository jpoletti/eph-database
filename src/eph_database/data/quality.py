"""Safe EPH table parsing, schema enforcement, and data quality checks."""

from __future__ import annotations

from collections.abc import Iterable
import difflib
import io
import logging
from pathlib import Path
import re

import polars as pl

from eph_database.data.schemas import COLUMN_ALIASES
from eph_database.models import QualityReport, Quarter

logger = logging.getLogger(__name__)

_NULL_TOKENS: tuple[str, ...] = ("", "NA", "N/A", "NS/NR", "NULL", "NONE", "NAN")
_INTEGER_DTYPES: frozenset[pl.DataType] = frozenset(
    {pl.Int8, pl.Int16, pl.Int32, pl.Int64}
)
_FLOAT_DTYPES: frozenset[pl.DataType] = frozenset({pl.Float32, pl.Float64})

REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "hogar": ("CODUSU", "NRO_HOGAR", "ANO4", "TRIMESTRE"),
    "individual": ("CODUSU", "NRO_HOGAR", "COMPONENTE", "ANO4", "TRIMESTRE"),
}

CROSS_TABLE_JOIN_KEYS: tuple[str, ...] = (
    "CODUSU",
    "NRO_HOGAR",
    "ANO4",
    "TRIMESTRE",
)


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


def _clean_string_expr(
    col_name: str, *, is_numeric: bool, decimal_comma: bool = False
) -> pl.Expr:
    """Return a Polars expression that trims whitespace and maps null tokens."""
    cleaned = pl.col(col_name).cast(pl.String).str.strip_chars()
    if is_numeric:
        expr = (
            pl.when(cleaned.str.to_uppercase().is_in(_NULL_TOKENS))
            .then(None)
            .otherwise(cleaned)
        )
        if decimal_comma:
            expr = expr.str.replace(",", ".", literal=True)
        return expr
    return pl.when(cleaned == "").then(None).otherwise(cleaned)


def _cast_cleaned_expr(col_name: str, target_dtype: pl.DataType) -> pl.Expr:
    """Return a Polars expression casting an already-cleaned string column."""
    if target_dtype == pl.String:
        return pl.col(col_name)
    if target_dtype in _INTEGER_DTYPES:
        as_int = pl.col(col_name).cast(target_dtype, strict=False)
        as_float = pl.col(col_name).cast(pl.Float64, strict=False)
        return (
            pl.when(as_int.is_not_null())
            .then(as_int)
            .when(
                as_float.is_not_null()
                & as_float.is_finite()
                & (as_float == as_float.floor())
            )
            .then(as_float.cast(target_dtype, strict=False))
            .otherwise(None)
            .alias(col_name)
        )
    if target_dtype in _FLOAT_DTYPES:
        as_float = pl.col(col_name).cast(target_dtype, strict=False)
        return (
            pl.when(as_float.is_finite())
            .then(as_float)
            .otherwise(None)
            .alias(col_name)
        )
    return pl.col(col_name).cast(target_dtype, strict=False).alias(col_name)


def _infer_unknown_column_dtype(
    df: pl.DataFrame, col_name: str, *, decimal_comma: bool
) -> pl.DataType:
    """Infer a dtype across all non-null values of an unlisted column."""
    cleaned = df.select(
        _clean_string_expr(
            col_name, is_numeric=True, decimal_comma=decimal_comma
        ).alias(col_name)
    ).to_series()

    non_null = cleaned.drop_nulls()
    if len(non_null) == 0:
        return pl.String
    if non_null.cast(pl.Int64, strict=False).null_count() == 0:
        return pl.Int64
    as_float = non_null.cast(pl.Float64, strict=False)
    if as_float.null_count() == 0 and bool(as_float.is_finite().all()):
        return pl.Float64
    return pl.String


def _cast_dataframe_safely(
    df: pl.DataFrame,
    target_dtypes: dict[str, pl.DataType],
    *,
    decimal_comma: bool,
    source_name: str,
) -> tuple[pl.DataFrame, dict[str, int]]:
    """Vectorized multi-column cleaning and casting with coercion reporting.

    Cleans all string columns in one parallel Polars pass, casts all columns in
    a second parallel pass, and computes per-column coercion counts via O(1)
    null-count differences (only scanning values to extract sample strings for
    columns where coercion actually occurred).
    """
    columns = list(df.columns)
    clean_exprs = [
        _clean_string_expr(
            col,
            is_numeric=target_dtypes[col] != pl.String,
            decimal_comma=decimal_comma,
        ).alias(col)
        for col in columns
    ]
    cleaned_df = df.select(clean_exprs)

    cast_exprs = [_cast_cleaned_expr(col, target_dtypes[col]) for col in columns]
    casted_df = cleaned_df.select(cast_exprs)

    coerced_nulls: dict[str, int] = {}
    label = f" in '{source_name}'" if source_name else ""
    for col in columns:
        target_dtype = target_dtypes[col]
        if target_dtype == pl.String:
            continue
        cleaned_col = cleaned_df[col]
        casted_col = casted_df[col]
        coerced_count = casted_col.null_count() - cleaned_col.null_count()
        if coerced_count > 0:
            coerced_nulls[col] = coerced_count
            bad_mask = cleaned_col.is_not_null() & casted_col.is_null()
            samples = cleaned_col.filter(bad_mask).unique().head(5).to_list()
            logger.warning(
                "Column '%s'%s: converted %d invalid value(s) to null while "
                "casting to %s (samples: %s)",
                col,
                label,
                coerced_count,
                target_dtype,
                samples,
            )

    del cleaned_df
    return casted_df, coerced_nulls


def _read_csv_with_encoding_fallback(
    source,
    *,
    separator: str,
    source_name: str,
) -> pl.DataFrame:
    """Read a CSV/TXT source as UTF-8, falling back to Windows-1252 on invalid UTF-8."""
    if isinstance(source, io.BytesIO):
        source.seek(0)
    try:
        return pl.read_csv(
            source,
            separator=separator,
            infer_schema=False,
            truncate_ragged_lines=True,
        )
    except pl.exceptions.ComputeError as exc:
        err_text = str(exc).lower()
        if "utf-8" not in err_text and "utf8" not in err_text:
            raise
        if isinstance(source, io.BytesIO):
            source.seek(0)
            raw_bytes = source.getvalue()
        elif isinstance(source, (bytes, bytearray)):
            raw_bytes = bytes(source)
        elif isinstance(source, (str, Path)):
            raw_bytes = Path(source).read_bytes()
        else:
            raise

        label = f" '{source_name}'" if source_name else ""
        logger.warning(
            "Source%s is not valid UTF-8 (%s); retrying with Windows-1252 "
            "(cp1252) decoding.",
            label,
            exc,
        )
        decoded = raw_bytes.decode("cp1252", errors="replace")
        return pl.read_csv(
            io.BytesIO(decoded.encode("utf-8")),
            separator=separator,
            infer_schema=False,
            truncate_ragged_lines=True,
        )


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
    df = _read_csv_with_encoding_fallback(
        source,
        separator=separator,
        source_name=source_name,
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
    effective_schema = {normalize_column_name(k): v for k, v in schema.items()}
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
            "HOGAR_SCHEMA / INDIVIDUAL_SCHEMA in eph_database/data/schemas.py "
            "(if INDEC added new variables), or pass strict_columns=False to "
            "infer them."
        )

    # Resolve target dtypes for every column, then cast in a single vectorized pass
    target_dtypes: dict[str, pl.DataType] = {}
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
        target_dtypes[col] = target_dtype

    casted_df, coerced_nulls = _cast_dataframe_safely(
        df,
        target_dtypes,
        decimal_comma=decimal_comma,
        source_name=source_name,
    )

    all_renames = {**rename_map, **typo_renames}
    return casted_df, all_renames, coerced_nulls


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
    min_rows: int = 1,
    check_key_nulls: bool = True,
    check_weights: bool = True,
) -> QualityReport:
    """Run data quality checks on a newly ingested EPH table.

    Checks performed:
      - Blocking error if the table is empty (0 rows) or below ``min_rows``.
      - Blocking error if required identifier columns are missing or contain
        null values (when ``check_key_nulls=True``).
      - Blocking error if ``expected_quarter`` is provided and rows contain
        different ``(ANO4, TRIMESTRE)`` pairs.
      - Blocking error if expansion weight ``PONDERA`` contains negative values
        or has no positive values (when ``check_weights=True``); warning if
        ``PONDERA`` contains nulls.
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

    if min_rows > 1 and df.height < min_rows:
        report.errors.append(
            f"Table has {df.height:,} row(s), below minimum plausible "
            f"threshold of {min_rows:,}."
        )

    required = REQUIRED_COLUMNS.get(dataset, ())
    missing_req = [col for col in required if col not in df.columns]
    if missing_req:
        report.errors.append(f"Missing required key column(s): {missing_req}")
        return report

    if check_key_nulls:
        for col in required:
            nulls = df[col].null_count()
            if nulls > 0:
                report.errors.append(
                    f"Required key column '{col}' contains {nulls:,} null value(s)."
                )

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

    if check_weights and "PONDERA" in df.columns:
        pondera = df["PONDERA"]
        null_weights = pondera.null_count()
        if null_weights > 0:
            report.warnings.append(
                f"Expansion weight 'PONDERA' contains {null_weights:,} null value(s)."
            )
        neg_weights = int((pondera < 0).sum())
        if neg_weights > 0:
            report.errors.append(
                f"Expansion weight 'PONDERA' contains {neg_weights:,} negative value(s)."
            )
        pos_weights = int((pondera > 0).sum())
        if pos_weights == 0:
            report.errors.append(
                "Expansion weight 'PONDERA' has no positive values."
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


def validate_quarter_pair(
    hogar_df: pl.DataFrame,
    individual_df: pl.DataFrame,
    *,
    quarter: Quarter | None = None,
    source_name: str = "",
    max_orphan_ratio: float = 0.01,
) -> QualityReport:
    """Validate cross-table referential integrity between hogar and individual tables.

    Checks performed:
      - Blocking error if ``individual_df`` has fewer rows than ``hogar_df``.
      - Blocking error if required join keys are missing from either table.
      - Anti-join of ``individual_df`` against ``hogar_df`` on
        ``(CODUSU, NRO_HOGAR, ANO4, TRIMESTRE)``: warns when any orphan
        individual rows exist and records a blocking error when the orphan
        ratio exceeds ``max_orphan_ratio``.
    """
    label = source_name or (f"{quarter.code}-cross-table" if quarter else "cross-table")
    report = QualityReport(
        dataset="cross_table",
        source_name=label,
        row_count=individual_df.height,
        column_count=individual_df.width,
    )

    if individual_df.height < hogar_df.height:
        report.errors.append(
            f"Individual table ({individual_df.height:,} rows) has fewer rows "
            f"than hogar table ({hogar_df.height:,} rows)."
        )

    missing_hogar = [k for k in CROSS_TABLE_JOIN_KEYS if k not in hogar_df.columns]
    missing_ind = [k for k in CROSS_TABLE_JOIN_KEYS if k not in individual_df.columns]
    if missing_hogar or missing_ind:
        report.errors.append(
            f"Missing join key(s) for cross-table check "
            f"(hogar missing={missing_hogar}, individual missing={missing_ind})."
        )
        return report

    if individual_df.height == 0 or hogar_df.height == 0:
        return report

    hogar_keys = hogar_df.select(list(CROSS_TABLE_JOIN_KEYS)).unique()
    orphans = individual_df.select(list(CROSS_TABLE_JOIN_KEYS)).join(
        hogar_keys, on=list(CROSS_TABLE_JOIN_KEYS), how="anti"
    )
    orphan_count = orphans.height
    if orphan_count > 0:
        ratio = orphan_count / individual_df.height
        msg = (
            f"{orphan_count:,}/{individual_df.height:,} ({ratio:.2%}) "
            f"individual row(s) have no matching household in hogar."
        )
        if ratio > max_orphan_ratio:
            report.errors.append(
                f"Cross-table referential integrity failed: {msg} "
                f"(threshold: {max_orphan_ratio:.2%})."
            )
        else:
            report.warnings.append(msg)

    return report


def validate_cross_table_by_quarter(
    hogar_df: pl.DataFrame,
    individual_df: pl.DataFrame,
    *,
    hogar_rows_per_quarter: dict[str, int] | None = None,
    source_name: str = "cross-table",
    max_orphan_ratio: float = 0.01,
) -> QualityReport:
    """Validate hogar/individual cross-table integrity separately for each quarter.

    Computes orphan individual rows in a single vectorized anti-join and
    evaluates both row-count invariants (``individual >= hogar``) and the
    orphan threshold (``max_orphan_ratio``) independently per
    ``(ANO4, TRIMESTRE)`` so a single corrupted quarter cannot be masked by
    other clean quarters.
    """
    report = QualityReport(
        dataset="cross_table",
        source_name=source_name,
        row_count=individual_df.height,
        column_count=individual_df.width,
    )

    missing_hogar = [k for k in CROSS_TABLE_JOIN_KEYS if k not in hogar_df.columns]
    missing_ind = [k for k in CROSS_TABLE_JOIN_KEYS if k not in individual_df.columns]
    if missing_hogar or missing_ind:
        report.errors.append(
            f"Missing join key(s) for cross-table check "
            f"(hogar missing={missing_hogar}, individual missing={missing_ind})."
        )
        return report

    if individual_df.height == 0 and hogar_df.height == 0:
        return report

    if hogar_rows_per_quarter is not None:
        hogar_counts: dict[Quarter, int] = {
            Quarter.parse(code): int(count)
            for code, count in hogar_rows_per_quarter.items()
        }
    else:
        hogar_counts = {}
        for year, q_num, count in (
            hogar_df.select(["ANO4", "TRIMESTRE"])
            .drop_nulls()
            .group_by(["ANO4", "TRIMESTRE"])
            .len()
            .iter_rows()
        ):
            hogar_counts[Quarter(year=int(year), quarter=int(q_num))] = int(count)

    ind_counts: dict[Quarter, int] = {}
    for year, q_num, count in (
        individual_df.select(["ANO4", "TRIMESTRE"])
        .drop_nulls()
        .group_by(["ANO4", "TRIMESTRE"])
        .len()
        .iter_rows()
    ):
        ind_counts[Quarter(year=int(year), quarter=int(q_num))] = int(count)

    hogar_keys = hogar_df.select(list(CROSS_TABLE_JOIN_KEYS)).unique()
    orphans = individual_df.select(list(CROSS_TABLE_JOIN_KEYS)).join(
        hogar_keys, on=list(CROSS_TABLE_JOIN_KEYS), how="anti"
    )
    orphan_counts: dict[Quarter, int] = {}
    if orphans.height > 0:
        for year, q_num, count in (
            orphans.select(["ANO4", "TRIMESTRE"])
            .drop_nulls()
            .group_by(["ANO4", "TRIMESTRE"])
            .len()
            .iter_rows()
        ):
            orphan_counts[Quarter(year=int(year), quarter=int(q_num))] = int(count)

    all_quarters = sorted(set(hogar_counts) | set(ind_counts))
    for q in all_quarters:
        h_rows = hogar_counts.get(q, 0)
        i_rows = ind_counts.get(q, 0)
        if i_rows < h_rows:
            report.errors.append(
                f"Quarter {q.code}: individual table ({i_rows:,} rows) has fewer "
                f"rows than hogar table ({h_rows:,} rows)."
            )
        o_rows = orphan_counts.get(q, 0)
        if o_rows > 0 and i_rows > 0:
            ratio = o_rows / i_rows
            msg = (
                f"Quarter {q.code}: {o_rows:,}/{i_rows:,} ({ratio:.2%}) "
                f"individual row(s) have no matching household in hogar."
            )
            if ratio > max_orphan_ratio:
                report.errors.append(
                    f"Cross-table referential integrity failed: {msg} "
                    f"(threshold: {max_orphan_ratio:.2%})."
                )
            else:
                report.warnings.append(msg)

    return report


def validate_merged_dataset(
    merged_df: pl.DataFrame,
    *,
    dataset: str,
    expected_quarters: Iterable[Quarter | str] | None = None,
    expected_row_count: int | None = None,
    source_name: str = "",
) -> QualityReport:
    """Run post-merge integrity checks on a consolidated EPH DataFrame.

    Checks performed:
      - Blocking error if the merged dataset is empty.
      - Blocking error if ``expected_row_count`` is provided and does not match
        ``merged_df.height`` (exact row accounting).
      - Blocking error if ``ANO4`` or ``TRIMESTRE`` is missing or contains nulls.
      - Blocking error if any quarter in ``expected_quarters`` is missing or if
        unexpected quarters appeared in ``merged_df``.
    """
    report = QualityReport(
        dataset=f"{dataset}_merged",
        source_name=source_name or f"{dataset}_merged",
        row_count=merged_df.height,
        column_count=merged_df.width,
    )

    if merged_df.height == 0:
        report.errors.append("Merged dataset has 0 rows.")
        return report

    if expected_row_count is not None and merged_df.height != expected_row_count:
        report.errors.append(
            f"Post-merge row count mismatch: expected {expected_row_count:,} "
            f"rows, got {merged_df.height:,}."
        )

    missing_time_cols = [
        col for col in ("ANO4", "TRIMESTRE") if col not in merged_df.columns
    ]
    if missing_time_cols:
        report.errors.append(
            f"Merged dataset is missing required time column(s): {missing_time_cols}"
        )
        return report

    for col in ("ANO4", "TRIMESTRE"):
        nulls = merged_df[col].null_count()
        if nulls > 0:
            report.errors.append(
                f"Merged dataset has {nulls:,} null value(s) in '{col}'."
            )

    if expected_quarters is not None:
        expected_set = {
            q.code if isinstance(q, Quarter) else Quarter.parse(q).code
            for q in expected_quarters
        }
        observed_pairs = (
            merged_df.select(["ANO4", "TRIMESTRE"])
            .drop_nulls()
            .unique()
            .iter_rows()
        )
        observed_set = {
            Quarter(year=int(y), quarter=int(q)).code for y, q in observed_pairs
        }
        missing_q = sorted(expected_set - observed_set)
        extra_q = sorted(observed_set - expected_set)
        if missing_q:
            report.errors.append(
                f"Merged dataset is missing expected quarter(s): {missing_q}"
            )
        if extra_q:
            report.errors.append(
                f"Merged dataset contains unexpected quarter(s): {extra_q}"
            )

    return report


def verify_parquet_file(
    parquet_path: str | Path,
    *,
    expected_rows: int,
    expected_columns: Iterable[str] | None = None,
) -> None:
    """Verify a written Parquet file is readable and matches expected shape."""
    path = Path(parquet_path)
    try:
        lf = pl.scan_parquet(path)
        schema_names = list(lf.collect_schema().names())
        actual_rows = int(lf.select(pl.len()).collect().item())
    except Exception as exc:
        raise QualityCheckError(
            f"Parquet verification failed for '{path}': {exc}"
        ) from exc

    if actual_rows != expected_rows:
        raise QualityCheckError(
            f"Parquet verification failed for '{path}': expected "
            f"{expected_rows:,} row(s), found {actual_rows:,}."
        )
    if expected_columns is not None:
        expected_list = list(expected_columns)
        if schema_names != expected_list:
            raise QualityCheckError(
                f"Parquet verification failed for '{path}': column mismatch "
                f"(expected {len(expected_list)} columns, found {len(schema_names)})."
            )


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
    min_rows: int = 1,
    check_key_nulls: bool = True,
    check_weights: bool = True,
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
        min_rows=min_rows,
        check_key_nulls=check_key_nulls,
        check_weights=check_weights,
    )
    return df, report
