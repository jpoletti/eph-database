# CLI & Operations

This guide covers running the EPH pipeline locally, operating the GitHub Actions workflows, using the walkthrough notebooks, and handling common maintenance tasks.

---

## Local Environment Setup

Requires **Python 3.12+**.

Create a virtual environment and install the repository's local dependencies from [`pyproject.toml`](../pyproject.toml):

```bash
python -m venv .venv
source .venv/bin/activate

# Core dependencies only (polars, requests) + registers the `eph-db` command
pip install -e .

# Recommended for development/operations: adds pytest, ruff (`dev`) and tqdm (`progress`)
pip install -e ".[dev,progress]"
```

> **Note:** `pip install -e .` is strictly for local environment setup—it links your virtual environment directly to `src/eph_database/` (so edits take effect immediately) and wires up the `eph-db` command. You can also invoke the CLI via `python -m eph_database <command>`.

### GitHub Authentication

A GitHub token with `contents: write` permission is required **only** when publishing releases (or resolving same-day tag collisions against GitHub). Set either `GITHUB_TOKEN` or `GH_TOKEN`:

```bash
export GITHUB_TOKEN="ghp_..."
```

Read-only and local commands (`check`, `populate-manifest`, `--dry-run`, and `--skip-upload`) do not require a GitHub token.

---

## CLI Reference (`eph-db`)

Global flags available on all commands:
- `--version` — Print the pipeline version and exit.
- `-v`, `--verbose` — Enable `DEBUG` logging (accepted before or after the subcommand).

### Subcommand Overview

| Command | Purpose | Modifies Local Files / State? | Calls GitHub Releases? |
| --- | --- | --- | --- |
| `eph-db check` | Read-only check for new quarters and upstream INDEC revisions | No | No |
| `eph-db update` | Incremental discovery, revision check, validation, merge, and publish | Yes (unless `--dry-run`) | Yes (unless `--dry-run` / `--skip-upload`) |
| `eph-db rebuild` | Full historical backfill from INDEC ZIPs and publish | Yes (unless `--dry-run`) | Yes (unless `--dry-run` / `--skip-upload`) |
| `eph-db populate-manifest` | Stream-hash historical INDEC ZIPs to bootstrap `quarters_manifest.json` | Writes manifest file | No |
| `eph-db upload` | Publish previously built local assets described by `metadata.json` | No | Yes (unless `--dry-run`) |

### Run Modes (`update` & `rebuild`)

| Flag | Builds Local Assets? | Uploads to GitHub? | Marks as `latest`? | Updates `last_known_quarter.txt` & `quarters_manifest.json`? |
| --- | --- | --- | --- | --- |
| *(default)* | Yes | Yes | Yes | Yes |
| `--dry-run` | Yes | No | No | No |
| `--draft` | Yes | Yes (as draft) | No | No |
| `--skip-upload` | Yes | No | No | No |

---

### `eph-db check`

Checks INDEC for new quarters beyond `last_known_quarter.txt` and checks tracked quarters in `quarters_manifest.json` for upstream revisions without modifying any files.

```bash
eph-db check
eph-db check --json
eph-db check --skip-revision-check
```

Options:
- `--state-file PATH` — Path to last known quarter file (default: `last_known_quarter.txt`).
- `--manifest-file PATH` — Path to manifest JSON (default: `quarters_manifest.json`).
- `--skip-revision-check` — Skip checking historical quarters in the manifest.
- `--json` — Print structured JSON output to stdout.

---

### `eph-db update`

Runs the incremental update pipeline: discovers new quarters, checks for upstream revisions, validates incoming data, merges into the previous release's Parquet files (falling back to CSV ZIPs if needed), writes local release artifacts, publishes a GitHub Release, and updates state files.

```bash
# Test the full merge and quality gates locally without uploading or touching state
eph-db update --dry-run

# Build local release files (Parquet, ZIP, SHA256SUMS.txt, metadata.json) without uploading
eph-db update --skip-upload

# Publish a draft release to inspect on GitHub before going live
eph-db update --draft

# Standard incremental update
eph-db update --repo jpoletti/eph-database
```

Options:
- `--repo OWNER/REPO` — Target GitHub repository (default: `jpoletti/eph-database`).
- `--state-file PATH` / `--manifest-file PATH` — State and manifest paths.
- `--skip-revision-check` — Only check for new quarters; skip historical revision checks.
- `--dry-run`, `--draft`, `--skip-upload` — Control publishing and state persistence (see Run Modes table above).

---

### `eph-db rebuild`

Rebuilds the entire database from scratch directly from INDEC source ZIPs (`16-2T` through `--end-quarter`), runs all quality gates, writes release assets, and optionally publishes a release.

```bash
# Full local rebuild without uploading (useful before calling `eph-db upload`)
eph-db rebuild --skip-upload

# Rebuild a specific range as a draft release with a custom tag
eph-db rebuild --start-quarter 16-2T --end-quarter 26-2T --tag 26-2T-rebuild --draft
```

Options:
- `--start-quarter YY-QT` — First quarter to include (default: `16-2T`).
- `--end-quarter YY-QT` — Last quarter to include (default: value in `--state-file`).
- `--tag TAG` — Explicit GitHub Release tag override (default: `<end-quarter>-YYYYMMDD`, auto-suffixed `-2`, `-3`, … if the tag already exists).
- `--delay SECONDS` — Pause between INDEC ZIP downloads (default: `0.2`).
- `--repo`, `--state-file`, `--manifest-file`, `--dry-run`, `--draft`, `--skip-upload`.

---

### `eph-db populate-manifest`

Bootstraps or refreshes `quarters_manifest.json` by streaming and hashing historical INDEC ZIPs without building the merged Parquet/CSV datasets.

```bash
eph-db populate-manifest --start-quarter 16-2T --end-quarter 26-2T
```

Options:
- `--start-quarter YY-QT` (default: `16-2T`)
- `--end-quarter YY-QT` (default: value in `--state-file`)
- `--delay SECONDS` (default: `0.2`)
- `--state-file PATH`, `--manifest-file PATH`

---

### `eph-db upload`

Uploads already-built local release assets (`hogar_data.parquet`, `individual_data.parquet`, `hogar_data.zip`, `individual_data.zip`, `SHA256SUMS.txt`, and `metadata.json`) produced by a prior `--skip-upload` run. By default, verifies every asset's SHA-256 hash against `metadata.json` before uploading.

```bash
# Preview the release payload and verify local checksums
eph-db upload --dry-run

# Publish as a draft release
eph-db upload --draft

# Publish to a different repo or tag
eph-db upload --repo jpoletti/eph-database --tag 26-2T-20261229
```

Options:
- `--metadata-file PATH` — Path to `metadata.json` (default: `metadata.json`).
- `--repo OWNER/REPO` — Override target repository recorded in `metadata.json`.
- `--tag TAG` — Override release tag recorded in `metadata.json`.
- `--draft`, `--dry-run` — Publish as draft or verify locally without calling GitHub.
- `--skip-checksum-verify` — Skip verifying local file SHA-256 hashes before uploading.

---

## GitHub Actions Workflows

### Update Data ([`.github/workflows/update-data.yml`](../.github/workflows/update-data.yml))

- **Schedule:** Runs Monday–Friday at `03:00 UTC` (`0 3 * * 1-5`), with a 45-minute timeout and a non-cancelling concurrency group (`eph-update-data`).
- **State commits:** On successful real runs (not `dry_run` or `draft`), commits and pushes updated `last_known_quarter.txt` and `quarters_manifest.json` to `main` (with up to 3 pull-rebase-push retries).
- **50-day keepalive:** GitHub disables scheduled workflows after 60 days of repository inactivity. If a scheduled run succeeds without new data and the latest commit is ≥50 days old, the workflow pushes an empty keepalive commit (`chore: keep scheduled workflow active`).
- **Failure alerts & auto-recovery:** On scheduled runs, [`eph_database.github.alerts`](../src/eph_database/github/alerts.py) (stdlib-only, so it works even if `pip install` fails) opens or updates a single deduplicated GitHub Issue labeled `pipeline-failure` with the failing log tail. On the next successful scheduled run, it automatically closes that issue with a recovery comment.

#### Manual Trigger (`workflow_dispatch`) Inputs

From GitHub's **Actions → Update Data → Run workflow** menu:

| Input | Type | Default | Description |
| --- | --- | --- | --- |
| `dry_run` | boolean | `false` | Run without uploading a release or committing state. |
| `draft` | boolean | `false` | Publish as a draft release without updating state. |
| `skip_revision_check` | boolean | `false` | Skip checking historical quarters for INDEC revisions (incremental mode only). |
| `rebuild` | boolean | `false` | Run `eph-db rebuild` instead of `eph-db update`. |
| `start_quarter` | string | `16-2T` | First quarter for full rebuild. |
| `end_quarter` | string | `""` | Optional end quarter for full rebuild (defaults to `last_known_quarter.txt`). |
| `tag` | string | `""` | Optional release tag override for full rebuild. |

### Continuous Integration ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml))

Runs on every push to `main` and every pull request across Python **3.12** and **3.14**:
1. `ruff check .`
2. `pytest -v`

---

## Walkthrough Notebooks

The [`notebooks/`](../notebooks/) directory contains two interactive Jupyter notebooks mirroring the CLI pipelines for exploration and debugging:

- [`notebooks/update-data.ipynb`](../notebooks/update-data.ipynb) — Step-by-step walkthrough of `eph-db update` (discovery, revision check, validation, merge, and optional release publish).
- [`notebooks/download-data.ipynb`](../notebooks/download-data.ipynb) — Step-by-step in-memory walkthrough of `eph-db rebuild` (full historical download, validation, serialization, and optional release publish).

---

## Development & Testing

Run linting and unit tests locally before opening a PR or pushing to `main`:

```bash
ruff check .
pytest -v
```

---

## Common Runbooks

### 1. Rebuilding after a schema change
If you update `HOGAR_SCHEMA` or `INDIVIDUAL_SCHEMA` in [`src/eph_database/data/schemas.py`](../src/eph_database/data/schemas.py) and want historical quarters re-parsed with the new types:
- Trigger **Actions → Update Data → Run workflow** with `rebuild: true` (optionally test with `draft: true` first), **or**
- Run `eph-db rebuild --skip-upload` locally, inspect `metadata.json` and the Parquet files, and publish with `eph-db upload`.

### 2. Inspecting local build output before uploading
```bash
eph-db update --skip-upload
# Inspect metadata.json, SHA256SUMS.txt, and Parquet schemas locally
eph-db upload
```
*(Remember to commit `last_known_quarter.txt` and `quarters_manifest.json` manually if you build and upload outside GitHub Actions—`--skip-upload` intentionally does not overwrite state files.)*

### 3. Handling a `pipeline-failure` issue
1. Open the failing Actions run linked in the issue and check the **Job Summary** and log tail.
2. **INDEC outage:** If both the Layer 1 HTML catalog and all Layer 2 fallback probes failed, the pipeline aborts intentionally rather than silently reporting "up to date". Usually no action is needed—the issue will auto-close on the next successful scheduled run once INDEC is reachable again.
3. **Schema or quality gate failure:** If INDEC introduced a new column name, renamed a header, or shipped a malformed file, inspect the quality report in the log, update [`src/eph_database/data/schemas.py`](../src/eph_database/data/schemas.py) (or `COLUMN_ALIASES`), add a regression test in [`tests/`](../tests/), and re-run the workflow.
