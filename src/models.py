"""Lightweight domain models and configuration for the EPH pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import re

_QUARTER_RE = re.compile(r"^(\d{2})-([1-4])T$")

INDEC_BASE_URL = "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph"


@dataclass(frozen=True, order=True)
class Quarter:
    """Represents an INDEC EPH calendar quarter (e.g. 2024 Q1 -> ``'24-1T'``)."""

    year: int
    quarter: int

    def __post_init__(self) -> None:
        if not 1 <= self.quarter <= 4:
            raise ValueError(f"Quarter must be between 1 and 4, got {self.quarter}")
        if self.year < 2000 or self.year > 2099:
            raise ValueError(f"Year must be in 2000..2099, got {self.year}")

    @classmethod
    def parse(cls, text: str) -> Quarter:
        """Parse a quarter string like ``'24-1T'`` into a ``Quarter``."""
        cleaned = text.strip()
        match = _QUARTER_RE.match(cleaned)
        if not match:
            raise ValueError(
                f"Invalid quarter format {text!r}; expected 'YY-QT' (e.g. '24-1T')."
            )
        year = 2000 + int(match.group(1))
        quarter = int(match.group(2))
        return cls(year=year, quarter=quarter)

    @property
    def code(self) -> str:
        """Return the canonical short string form, e.g. ``'24-1T'``."""
        return f"{self.year % 100:02d}-{self.quarter}T"

    def next(self, steps: int = 1) -> Quarter:
        """Return the quarter ``steps`` quarters ahead (or behind if negative)."""
        total = self.year * 4 + (self.quarter - 1) + steps
        year, q_zero = divmod(total, 4)
        return Quarter(year=year, quarter=q_zero + 1)

    def range_to(self, end: Quarter) -> list[Quarter]:
        """Return inclusive chronological list of quarters from ``self`` to ``end``."""
        if self > end:
            return []
        quarters: list[Quarter] = []
        current = self
        while current <= end:
            quarters.append(current)
            current = current.next()
        return quarters

    def indec_url(self) -> str:
        """Build the official INDEC EPH TXT ZIP URL for this quarter."""
        if self.year == 2016:
            ordinals = {1: "er", 2: "do", 3: "er", 4: "to"}
            ordinal = ordinals[self.quarter]
            filename = f"EPH_usu_{self.quarter}{ordinal}Trim_{self.year}_txt.zip"
        elif self.year == 2017 and self.quarter == 1:
            filename = "EPH_usu_1er_Trim_2017_txt.zip"
        else:
            filename = f"EPH_usu_{self.quarter}_Trim_{self.year}_txt.zip"
        return f"{INDEC_BASE_URL}/{filename}"

    def __str__(self) -> str:
        return self.code


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration for a pipeline run."""

    repo: str = "jpoletti/eph-database"
    state_file: Path = Path("last_known_quarter.txt")
    lookahead_quarters: int = 4
    hogar_zip: Path = Path("hogar_data.zip")
    hogar_csv: str = "hogar_data.csv"
    individual_zip: Path = Path("individual_data.zip")
    individual_csv: str = "individual_data.csv"


@dataclass
class QualityReport:
    """Summary of data quality checks performed on a single EPH table."""

    dataset: str
    source_name: str
    row_count: int
    column_count: int
    renamed_columns: dict[str, str] = field(default_factory=dict)
    coerced_nulls: dict[str, int] = field(default_factory=dict)
    duplicate_key_rows: int = 0
    unexpected_quarters: list[tuple[int, int]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        """True when no blocking quality errors were recorded."""
        return len(self.errors) == 0

    def summary(self) -> str:
        """Return a concise human-readable summary of this quality report."""
        status = "PASS" if self.passed else "FAIL"
        lines = [
            f"[{status}] {self.dataset} ({self.source_name}): "
            f"{self.row_count:,} rows, {self.column_count} columns"
        ]
        if self.renamed_columns:
            lines.append(f"  - Auto-renamed columns: {self.renamed_columns}")
        if self.coerced_nulls:
            total_coerced = sum(self.coerced_nulls.values())
            lines.append(
                f"  - Coerced invalid values to null: {total_coerced} "
                f"across {len(self.coerced_nulls)} column(s)"
            )
        if self.duplicate_key_rows:
            lines.append(f"  - Duplicate key rows: {self.duplicate_key_rows}")
        if self.unexpected_quarters:
            lines.append(f"  - Unexpected quarters: {self.unexpected_quarters}")
        for warning in self.warnings:
            lines.append(f"  - WARNING: {warning}")
        for error in self.errors:
            lines.append(f"  - ERROR: {error}")
        return "\n".join(lines)
