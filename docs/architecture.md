# Architecture

This document describes the internal design of the `eph-database` pipeline, its module layout, and the safeguards that keep published releases accurate and resilient to upstream INDEC quirks.

---

## Pipeline Overview

```mermaid
flowchart TD
    A["Load state files<br/>(last_known_quarter.txt + quarters_manifest.json)"] --> B["Layer 1: Fetch INDEC HTML catalog<br/>Layer 2: Probe lookahead URLs"]
    B --> C["Revision check on tracked quarters<br/>(Stage A: conditional HEAD -> Stage B: hash confirm)"]
    C --> D{"New or revised<br/>quarters?"}
    D -- "No" --> E{"INDEC<br/>unreachable?"}
    E -- "Yes" --> F["Abort with RuntimeError<br/>(triggers failure alert)"]
    E -- "No" --> G["Refresh manifest metadata if needed & exit"]
    D -- "Yes" --> H["Download new ZIPs & extract .txt files"]
    H --> I["Pre-merge & cross-table quality gates<br/>(schemas, keys, weights, orphan ratio)"]
    I --> J["Merge hogar (Parquet-first, CSV fallback)<br/>Post-merge gate -> Write & verify Parquet + ZIP"]
    J --> K["Merge individual (Parquet-first, CSV fallback)<br/>Post-merge gate -> Write & verify Parquet + ZIP"]
    K --> L["Write SHA256SUMS.txt & metadata.json"]
    L --> M["Publish GitHub Release"]
    M --> N["Persist last_known_quarter.txt & quarters_manifest.json"]
```

Full historical rebuilds (`eph-db rebuild`) follow the same quality gates and publishing steps, but stream-extract all quarters (`16-2T` through `--end-quarter`) directly from INDEC ZIPs via `data/backfill.py` instead of merging against a previous release.

---

## Package Layout

```text
src/eph_database/
├── cli.py                 # `eph-db` argparse CLI (check, update, rebuild, populate-manifest, upload)
├── __main__.py            # `python -m eph_database` entrypoint
├── pipeline.py            # High-level orchestration (run_check, run_pipeline, run_rebuild, run_upload)
├── models.py              # Domain models (Quarter, PipelineConfig, QualityReport, manifests, results)
├── http.py                # Shared requests.Session with exponential backoff retries
├── sources/
│   ├── discovery.py       # Two-layer INDEC quarter discovery + state file I/O
│   ├── manifest.py        # Per-quarter SHA-256 fingerprinting & two-stage revision detection
│   └── download.py        # INDEC ZIP extraction + previous GitHub Release Parquet/ZIP downloads
├── data/
│   ├── schemas.py         # Official INDEC schemas (HOGAR_SCHEMA, INDIVIDUAL_SCHEMA, COLUMN_ALIASES)
│   ├── quality.py         # Safe string-first CSV/TXT parsing + pre/post-merge & Parquet gates
│   ├── merge.py           # Schema-aligned concatenation, quarter replacement, sorting, Parquet/ZIP I/O
│   └── backfill.py        # In-memory ZIP validation and streaming multi-quarter rebuild helpers
└── github/
    ├── releases.py        # Release tags, checksums, metadata.json, release notes, GitHub Releases API
    └── alerts.py          # Stdlib-only GitHub Issue failure alerting & auto-recovery for scheduled runs
```

Repository state files tracked in Git:
- [`last_known_quarter.txt`](../last_known_quarter.txt) — Canonical code of the latest published quarter (e.g. `26-2T`).
- [`quarters_manifest.json`](../quarters_manifest.json) — Chronological map of every ingested quarter's source URL, HTTP validators (`ETag`, `Last-Modified`, `Content-Length`), and SHA-256 hashes (ZIP archive, `hogar` `.txt`, and `individual` `.txt`).

---

## Two-Layer INDEC Discovery & Outage Detection

INDEC's website occasionally changes URL naming conventions or lags behind FTP uploads. [`sources/discovery.py`](../src/eph_database/sources/discovery.py) uses a browserless two-layer strategy with no extra dependencies:

1. **Layer 1 — INDEC HTML catalog:** Fetches INDEC's server-rendered partial view (`/Institucional/Indec/BasesDeDatos`, self-healing via `#VistaCarga` on the public shell page if the internal route changes). Parses quarterly EPH TXT ZIP links using both filename patterns and surrounding Spanish headings (e.g. *"Segundo trimestre 2026"*), while filtering out non-TXT assets (`.xls`, `.sav`, `.dta`, TIC, Total Urbano).
2. **Layer 2 — Fallback URL probe:** For up to 4 lookahead quarters (`PipelineConfig.lookahead_quarters`) after `last_known_quarter.txt` not already resolved by Layer 1, probes `Quarter.indec_candidate_urls()` via `HEAD` (falling back to streaming `GET`). When a quarter is discovered via Layer 2, the pipeline emits a GitHub Actions warning annotation so potential INDEC markup changes can be investigated.

### Outage Detection

If no updates are detected, `run_pipeline` checks whether INDEC was actually reachable rather than blindly reporting "up to date". It raises a `RuntimeError` (failing the workflow and triggering a failure alert) if:
- Layer 1 failed **and** every Layer 2 lookahead probe errored, **or**
- Every tracked quarter in the revision check failed to connect or returned an unexpected HTTP error.

---

## Two-Stage Upstream Revision Detection

To catch silent INDEC updates to historical quarters without downloading ~40+ ZIPs every weekday, [`sources/manifest.py`](../src/eph_database/sources/manifest.py) splits revision checks into two stages:

- **Stage A (lightweight HTTP validation):** Checks whether the Layer 1 catalog changed a quarter's URL and sends a conditional `HEAD` request (`If-None-Match` / `If-Modified-Since`, falling back to streaming `GET` if `HEAD` is unsupported). Unchanged quarters return `304 Not Modified` or matching `ETag`/`Last-Modified`/`Content-Length` headers with zero body bytes downloaded.
- **Stage B (content hash confirmation):** Only for quarters whose URL or HTTP validators changed, downloads that single ZIP (~3 MB) and hashes the extracted `hogar` and `individual` `.txt` files.
  - If either `.txt` SHA-256 changed, the quarter is confirmed as revised, its downloaded ZIP buffer is reused directly for ingestion, and its rows will replace the previous quarter's rows during merge.
  - If the `.txt` contents are identical (for example, INDEC re-hosted or re-compressed the same data), the pipeline refreshes only the HTTP metadata in `quarters_manifest.json` without cutting a false-positive release.

---

## Safe Parsing & Data Quality Gates

All ingestion goes through [`data/quality.py`](../src/eph_database/data/quality.py) and [`data/schemas.py`](../src/eph_database/data/schemas.py):

### String-First Parsing & Column Resolution
1. Raw INDEC files (`;` separator, `,` decimal) are read with `infer_schema=False` so mixed-type values never crash Polars during CSV scanning.
2. Headers are normalized (`UPPER_SNAKE_CASE` + `COLUMN_ALIASES`) and matched against the official schema in three steps:
   - Exact normalized match
   - Unambiguous separator-stripped match (e.g. ignoring stray underscores/spaces)
   - Constrained fuzzy match (`difflib`, cutoff `0.85`) only against *missing* canonical columns
   - Fail-fast `UnexpectedColumnsError` if unrecognized columns remain (`strict_columns=True`)
3. All columns are cleaned (whitespace trimmed, null tokens mapped, decimal commas replaced) and cast to their target dtypes in two vectorized Polars passes, logging any values coerced to `null`.

### Validation Gates

Any **blocking error** aborts the run before publishing a release or updating state files:

| Stage | Blocking Errors | Non-Blocking Warnings |
| --- | --- | --- |
| **Per-quarter table** (`validate_new_table`) | Empty table; below `min_rows` (5,000 `hogar` / 10,000 `individual`); missing or null primary key columns; unexpected `(ANO4, TRIMESTRE)` values; negative or all-zero `PONDERA` | Duplicate primary keys; null `PONDERA` values; >5% coercion rate in any column |
| **Cross-table integrity** (`validate_quarter_pair` / `validate_cross_table_by_quarter`) | `individual` has fewer rows than `hogar` in any quarter; missing join keys; orphan `individual` rows without a matching `hogar` exceed `1%` (`max_orphan_ratio`) in any quarter | Any orphan `individual` rows within the `1%` threshold |
| **Post-merge** (`validate_merged_dataset`) | Empty merged dataset; exact row-count mismatch (`base - dropped + added`); missing or null `ANO4`/`TRIMESTRE`; missing or unexpected quarters | — |
| **Parquet verification** (`verify_parquet_file`) | Unreadable Parquet file; row-count or column-list mismatch on lazy re-scan | — |

---

## Memory Management & Merging

To run comfortably inside standard GitHub Actions runners:

- **One dataset at a time:** Both `run_pipeline` and `run_rebuild` load, merge, validate, write, verify, and free `hogar` completely before processing `individual`.
- **Parquet-first base loading:** Incremental updates download the previous release's `.parquet` asset first (faster, smaller, already typed). If fetching or reading Parquet fails, the pipeline emits a warning annotation and falls back to the legacy CSV `.zip`.
- **Duplicate protection:** Before concatenating, `drop_quarters` removes any revised quarters—and also removes any incoming quarter that is already present in the base release (for example, if `last_known_quarter.txt` ever lagged behind a release).
- **Single-pass concatenation & sorting:** `concat_aligned` aligns all column orders and dtypes once and calls `pl.concat(..., how="vertical")` in a single pass (avoiding `O(N^2)` copies during 40+ quarter rebuilds), then `sort_eph_dataframe` sorts chronologically by `(ANO4, TRIMESTRE)` for deterministic output and Parquet row-group statistics.

---

## HTTP Resilience, Releases & Alerting

- **HTTP retries ([`http.py`](../src/eph_database/http.py)):** All network calls share `build_http_session()`, configured with `urllib3.Retry` (3 retries, exponential backoff, `Retry-After` support) on connection/read errors, HTTP `429`, and `5xx` for idempotent methods (`GET`, `HEAD`, `OPTIONS`).
- **Release publishing ([`github/releases.py`](../src/eph_database/github/releases.py)):** Generates `SHA256SUMS.txt` and `metadata.json`, resolves same-day tag collisions (`-2`, `-3`, …) for revision/rebuild releases, uploads all six assets, and writes a Markdown run summary to `GITHUB_STEP_SUMMARY`.
- **Failure alerting ([`github/alerts.py`](../src/eph_database/github/alerts.py)):** Uses only the Python standard library (`urllib.request`) so scheduled workflow failure notifications still run even if `setup-python` or `pip install` fails. Deduplicates alerts into a single open `pipeline-failure` issue (maintaining a rolling history of the last 10 failures) and auto-closes it when a scheduled run recovers.
