# Data Guide

This guide explains the structure, formatting, schema conventions, revision behavior, and verification files for the datasets published in [GitHub Releases](https://github.com/jpoletti/eph-database/releases).

---

## Tables & Coverage

Each release provides two consolidated tables covering Argentina's continuous **Encuesta Permanente de Hogares (EPH)** from **2016 Q2 (`16-2T`)** through the latest quarter published by INDEC:

| Table | Level of Observation | Primary Key |
| --- | --- | --- |
| `hogar` | Household (*Hogar*) | `CODUSU`, `NRO_HOGAR`, `ANO4`, `TRIMESTRE` |
| `individual` | Person (*Personas*) | `CODUSU`, `NRO_HOGAR`, `COMPONENTE`, `ANO4`, `TRIMESTRE` |

Quarters are identified in metadata and release tags using the `YY-QT` convention (for example, `24-1T` for Q1 2024). Inside the tables, the year and quarter are stored in `ANO4` (`Int16`) and `TRIMESTRE` (`Int8`).

Rows in both datasets are sorted chronologically by `(ANO4, TRIMESTRE)`.

---

## Joining `hogar` and `individual`

To enrich person-level records with household attributes, join on the four-column composite key `CODUSU`, `NRO_HOGAR`, `ANO4`, and `TRIMESTRE`.

```python
# Using Polars
import polars as pl

KEYS = ["CODUSU", "NRO_HOGAR", "ANO4", "TRIMESTRE"]
merged = individual.join(hogar, on=KEYS, how="left", suffix="_hogar")

# Using pandas
import pandas as pd

KEYS = ["CODUSU", "NRO_HOGAR", "ANO4", "TRIMESTRE"]
merged = individual.merge(hogar, on=KEYS, how="left", suffixes=("", "_hogar"))
```

> **Note on shared columns and weights:** Several variables (such as `REGION`, `AGLOMERADO`, `PONDERA`, `ITF`, `IPCF`, and `PONDIH`) appear in both tables; use a suffix when joining or select only the household columns you need. Remember to apply the appropriate INDEC expansion weight (`PONDERA`, `PONDIH`, `PONDII`, or `PONDIIO`) depending on the variable you are analyzing—see INDEC's official *Diseño de registros* for guidance.

Before publishing, the pipeline verifies cross-table referential integrity per quarter (checking that orphan `individual` rows without a matching `hogar` record do not exceed 1%).

---

## Formats: Parquet vs. CSV ZIP

### Parquet (`hogar_data.parquet`, `individual_data.parquet`) — Recommended

- **Compression & statistics:** Written with Zstd compression and Parquet column statistics enabled.
- **Typed columns:** Preserves exact integer widths, floating-point values, and string codes (including leading zeros) without re-inferring types on load.
- **Fast filtering:** Because rows are sorted by `(ANO4, TRIMESTRE)` with row-group statistics, lazy engines like Polars or DuckDB can skip irrelevant quarters and columns without loading the whole file into memory.

```python
import polars as pl

URL = "https://github.com/jpoletti/eph-database/releases/latest/download/individual_data.parquet"

# Read only specific columns and years using predicate & projection pushdown
subset = (
    pl.scan_parquet(URL)
    .filter(pl.col("ANO4") >= 2024)
    .select(["ANO4", "TRIMESTRE", "AGLOMERADO", "CH04", "CH06", "P21", "PONDERA"])
    .collect()
)
```

### CSV ZIP (`hogar_data.zip`, `individual_data.zip`)

Provided for legacy workflows and tools without Parquet support (such as older Stata/SPSS scripts or spreadsheets).

- Each archive contains a single UTF-8 CSV file (`hogar_data.csv` or `individual_data.csv`).
- Unlike INDEC's raw `.txt` files (which use `;` separators and decimal commas `,`), the consolidated CSVs use **standard comma separators (`,`) and dot decimals (`.`)**.
- Because CSV does not store column types, make sure your reader treats code columns with leading zeros (such as `PP04D_COD` and `PP11D_COD`) as strings.

---

## Schema Alignment & Cleaning

INDEC occasionally introduces new variables, renames/splits existing ones, or changes formatting across quarters. The pipeline normalizes every quarter against the official schema derived from INDEC's *Diseño de registros y estructura para las bases preliminares Hogar y Personas*:

- **Cross-quarter column union:** Historical variables that were later split or retired (for example, pre-`23-4T` non-labor income fields like `V2_M`, `V5_M`, `V11_M`, and `V21_M`, which INDEC later disaggregated into `V2_01_M`, `V2_02_M`, etc.) are retained alongside newer columns. Quarters where a given column did not exist contain typed `null` values.
- **Canonical column names:** Headers are normalized to `UPPER_SNAKE_CASE`, and known INDEC header spacing typos are mapped to canonical names (for example, `VII 1_1` / `VII_1_1` → `VII1_1`).
- **Whitespace, decimals, and missing values:** Leading/trailing whitespace is stripped, INDEC decimal commas are converted to `.`, and missing-value tokens in numeric fields (`""`, `"NA"`, `"N/A"`, `"NS/NR"`, `"NULL"`, `"NONE"`, `"NAN"`) are standardized to `null`.

### Notable Data Type Choices

A few columns are typed intentionally to avoid subtle data-loss issues present in raw INDEC files:

| Columns | Type | Why |
| --- | --- | --- |
| Monetary amounts (`ITF`, `P21`, `P47T`, `TOT_P12`, `T_VI`, `V*_M`, etc.) | `Int64` | Prevents 32-bit integer overflow on nominal Argentine peso values. |
| `IPCF` | `Float64` | Typed consistently as float across both `hogar` and `individual`. |
| `PONDERA`, `PONDIH`, `PONDII`, `PONDIIO` | `Int32` | Expansion weights typed consistently across both tables (resolving minor type inconsistencies in INDEC's codebook). |
| `PP3E_TOT`, `PP3F_TOT` | `Float64` | Preserves fractional weekly hours present in 2020–2021 microdata (e.g. `47.5`, `22.4`) instead of coercing them to `null`. |
| `PP04D_COD`, `PP11D_COD` | `String` | Preserves significant leading zeros in 5-digit CNO occupation codes (e.g. `"01001"`). |
| `CH05` | `String` | Preserves INDEC's `dd/mm/yyyy` birth-date strings and placeholder dates without lossy date parsing. |

The full column-by-column schema for any release is recorded in its `metadata.json` file under `datasets.<dataset>.schema` (and defined in [`src/eph_database/data/schemas.py`](../src/eph_database/data/schemas.py)).

---

## Upstream INDEC Revisions & Release Tags

INDEC occasionally updates historical EPH ZIP files without changing their filename or announcing a new quarter. The pipeline tracks fingerprints of every ingested quarter in `quarters_manifest.json` and automatically re-ingests any revised quarter, replacing all rows for that `(ANO4, TRIMESTRE)`.

Release tags follow a predictable convention so past snapshots remain immutable:

| Release Type | Tag Format | Example | When It Happens |
| --- | --- | --- | --- |
| `update` | `<latest_quarter>` | `26-2T` | One or more new quarters were added (may also include revisions). |
| `revision` | `<latest_quarter>-YYYYMMDD` | `26-2T-20261227` | Only previously ingested quarters were revised by INDEC. |
| `rebuild` | `<latest_quarter>-YYYYMMDD` | `26-2T-20261227` | Full historical rebuild from all INDEC source ZIPs (unless overridden). |

In all cases, `releases/latest` points to the newest published snapshot, while older tags remain accessible for reproducibility.

---

## Reproducibility & Integrity Verification

### Pinning a Specific Snapshot

For papers, reports, or reproducible pipelines, pin a specific release tag instead of `latest`:

```text
https://github.com/jpoletti/eph-database/releases/download/<TAG>/hogar_data.parquet
https://github.com/jpoletti/eph-database/releases/download/<TAG>/individual_data.parquet
```

### Verifying Checksums (`SHA256SUMS.txt`)

Download the data assets alongside `SHA256SUMS.txt` and verify them locally:

```bash
# Linux
sha256sum -c SHA256SUMS.txt

# macOS
shasum -a 256 -c SHA256SUMS.txt
```

If you only downloaded the Parquet files (not the ZIPs), pass `--ignore-missing` (Linux) or filter the checksum file before verifying:

```bash
grep '\.parquet$' SHA256SUMS.txt | sha256sum -c -
```

### Inspecting `metadata.json`

Every release includes a `metadata.json` file (schema version `1`) containing:

- `release_tag`, `release_type` (`update`, `revision`, or `rebuild`), and `generated_at_utc`
- `latest_quarter`, `quarters_covered`, `quarters_count`, `newly_added_quarters`, and `revised_quarters`
- `assets`: filename, byte size, and SHA-256 hash for each of the four data files
- `datasets.hogar` and `datasets.individual`: total `row_count`, `column_count`, `rows_per_quarter`, and exact Polars `schema`
- `indec_sources`: source URL, SHA-256 hash, size, and HTTP metadata (`ETag` / `Last-Modified`) for every upstream INDEC ZIP archive included in the release

---

## Official INDEC Documentation

For variable definitions, coding tables, survey methodology, and sampling weights, refer to INDEC's official documentation (in Spanish) on the [INDEC Bases de Datos portal](https://www.indec.gob.ar/indec/web/Institucional-Indec-BasesDeDatos), specifically the *Diseño de registros y estructura para las bases preliminares Hogar y Personas*.
