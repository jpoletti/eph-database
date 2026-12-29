"""Lightweight domain models and configuration for the EPH pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
import re
from typing import Literal

_QUARTER_RE = re.compile(r"^(\d{2})-([1-4])T$")

_SPANISH_ORDINALS: dict[int, str] = {1: "er", 2: "do", 3: "er", 4: "to"}

INDEC_SITE_URL = "https://www.indec.gob.ar"
INDEC_BASE_URL = f"{INDEC_SITE_URL}/ftp/cuadros/menusuperior/eph"
INDEC_BASES_PARTIAL_URL = f"{INDEC_SITE_URL}/Institucional/Indec/BasesDeDatos"
INDEC_BASES_SHELL_URL = (
    f"{INDEC_SITE_URL}/indec/web/Institucional-Indec-BasesDeDatos"
)

DiscoveryLayer = Literal["catalog", "fallback_probe"]

_LAYER_LABELS: dict[DiscoveryLayer, str] = {
    "catalog": "Layer 1 (INDEC HTML catalog)",
    "fallback_probe": "Layer 2 (fallback URL probe)",
}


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
            ordinal = _SPANISH_ORDINALS[self.quarter]
            filename = f"EPH_usu_{self.quarter}{ordinal}Trim_{self.year}_txt.zip"
        elif self.year == 2017 and self.quarter == 1:
            filename = "EPH_usu_1er_Trim_2017_txt.zip"
        else:
            filename = f"EPH_usu_{self.quarter}_Trim_{self.year}_txt.zip"
        return f"{INDEC_BASE_URL}/{filename}"

    def indec_candidate_urls(self) -> list[str]:
        """Return deduplicated candidate INDEC TXT ZIP URLs in priority order.

        Starts with ``indec_url()`` (preserving exact historical URLs), then
        includes common INDEC naming variants (ordinals with/without
        underscores, lowercase ``trim``, and compact ``T{q}`` / ``{q}T`` forms)
        for fallback probing when the HTML catalog is unavailable or lags
        behind FTP uploads.
        """
        ordinal = _SPANISH_ORDINALS[self.quarter]
        candidates = [
            self.indec_url(),
            f"{INDEC_BASE_URL}/EPH_usu_{self.quarter}_Trim_{self.year}_txt.zip",
            f"{INDEC_BASE_URL}/EPH_usu_{self.quarter}{ordinal}_Trim_{self.year}_txt.zip",
            f"{INDEC_BASE_URL}/EPH_usu_{self.quarter}{ordinal}Trim_{self.year}_txt.zip",
            f"{INDEC_BASE_URL}/EPH_usu_{self.quarter}_trim_{self.year}_txt.zip",
            f"{INDEC_BASE_URL}/EPH_usu_{self.quarter}{ordinal}_trim_{self.year}_txt.zip",
            f"{INDEC_BASE_URL}/EPH_usu_T{self.quarter}_{self.year}_txt.zip",
            f"{INDEC_BASE_URL}/EPH_usu_{self.quarter}T_{self.year}_txt.zip",
        ]
        return list(dict.fromkeys(candidates))

    def __str__(self) -> str:
        return self.code


@dataclass(frozen=True)
class DiscoveredQuarter:
    """A newly discovered INDEC EPH quarter and which discovery layer found it."""

    quarter: Quarter
    url: str
    layer: DiscoveryLayer

    @property
    def layer_label(self) -> str:
        """Return a human-readable description of the discovery layer."""
        return _LAYER_LABELS[self.layer]


@dataclass(frozen=True)
class DiscoveryResult:
    """Full outcome of an INDEC discovery check, including layer diagnostics."""

    discovered: dict[Quarter, DiscoveredQuarter] = field(default_factory=dict)
    catalog_succeeded: bool = False
    catalog_count: int = 0
    catalog_latest: Quarter | None = None
    probed_quarters: list[Quarter] = field(default_factory=list)
    catalog: dict[Quarter, str] = field(default_factory=dict)
    probe_errors: dict[Quarter, str] = field(default_factory=dict)

    @property
    def urls(self) -> dict[Quarter, str]:
        """Ordered mapping of ``{Quarter: url}`` for discovered quarters."""
        return {q: item.url for q, item in self.discovered.items()}


@dataclass(frozen=True)
class QuarterFingerprint:
    """Upstream metadata and content hashes recorded for an ingested quarter."""

    url: str
    zip_sha256: str
    hogar_txt_sha256: str
    individual_txt_sha256: str
    etag: str | None = None
    last_modified: str | None = None
    content_length: int | None = None

    def to_dict(self) -> dict[str, str | int | None]:
        """Serialize to a JSON-friendly dictionary."""
        return {
            "url": self.url,
            "etag": self.etag,
            "last_modified": self.last_modified,
            "content_length": self.content_length,
            "zip_sha256": self.zip_sha256,
            "hogar_txt_sha256": self.hogar_txt_sha256,
            "individual_txt_sha256": self.individual_txt_sha256,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> QuarterFingerprint:
        """Deserialize a ``QuarterFingerprint`` from a manifest JSON entry."""
        raw_len = data.get("content_length")
        content_length = int(raw_len) if raw_len is not None else None
        etag = data.get("etag")
        last_modified = data.get("last_modified")
        return cls(
            url=str(data["url"]),
            etag=str(etag) if etag is not None else None,
            last_modified=str(last_modified) if last_modified is not None else None,
            content_length=content_length,
            zip_sha256=str(data["zip_sha256"]),
            hogar_txt_sha256=str(data["hogar_txt_sha256"]),
            individual_txt_sha256=str(data["individual_txt_sha256"]),
        )


@dataclass(frozen=True)
class RevisedQuarter:
    """A previously ingested quarter whose upstream INDEC data changed."""

    quarter: Quarter
    url: str
    reasons: tuple[str, ...]
    previous: QuarterFingerprint
    current: QuarterFingerprint


@dataclass
class RevisionCheckResult:
    """Outcome of checking tracked quarters in the manifest for INDEC revisions."""

    checked_count: int = 0
    unchanged_count: int = 0
    metadata_refreshed: dict[Quarter, QuarterFingerprint] = field(
        default_factory=dict
    )
    revised: dict[Quarter, RevisedQuarter] = field(default_factory=dict)
    downloaded_zips: dict[Quarter, BytesIO] = field(default_factory=dict)
    failed_checks: dict[Quarter, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ParquetFallbackEvent:
    """Recorded when fetching/reading a previous release's Parquet asset fails."""

    dataset: str
    asset_name: str
    reason: str


@dataclass(frozen=True)
class DatasetSummary:
    """Machine-readable metadata summary for a single merged EPH dataset."""

    dataset: str
    row_count: int
    column_count: int
    quarters: tuple[str, ...]
    rows_per_quarter: dict[str, int]
    schema: dict[str, str]

    def to_dict(self) -> dict[str, object]:
        """Serialize to a JSON-friendly dictionary."""
        return {
            "dataset": self.dataset,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "quarters": list(self.quarters),
            "rows_per_quarter": dict(self.rows_per_quarter),
            "schema": dict(self.schema),
        }


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration for a pipeline run."""

    repo: str = "jpoletti/eph-database"
    state_file: Path = Path("last_known_quarter.txt")
    manifest_file: Path = Path("quarters_manifest.json")
    lookahead_quarters: int = 4
    hogar_zip: Path = Path("hogar_data.zip")
    hogar_csv: str = "hogar_data.csv"
    hogar_parquet: Path = Path("hogar_data.parquet")
    individual_zip: Path = Path("individual_data.zip")
    individual_csv: str = "individual_data.csv"
    individual_parquet: Path = Path("individual_data.parquet")
    checksums_file: Path = Path("SHA256SUMS.txt")
    metadata_file: Path = Path("metadata.json")
    min_hogar_rows: int = 5_000
    min_individual_rows: int = 10_000
    max_orphan_ratio: float = 0.01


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
