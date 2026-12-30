# eph-database

**Español** | [English](#english)

---

## Español

Base de datos actualizada automáticamente con los microdatos de la **Encuesta Permanente de Hogares (EPH)** de Argentina, publicados por el [INDEC](https://www.indec.gob.ar/indec/web/Institucional-Indec-BasesDeDatos).

Todos los trimestres disponibles desde el **segundo trimestre de 2016 (`16-2T`) hasta el último trimestre publicado** se limpian, homogenizan en su esquema, validan y consolidan en dos bases unificadas —hogares (*Hogar*) y personas (*Individual*)— distribuidas a través de [GitHub Releases](https://github.com/jpoletti/eph-database/releases).

### Inicio rápido: descargar y cargar los datos

Se recomienda utilizar los archivos **Parquet** en lugar de los ZIP con CSV: ocupan menos espacio, se cargan mucho más rápido y preservan los tipos de datos exactos de cada columna.

#### Python

```python
BASE_URL = "https://github.com/jpoletti/eph-database/releases/latest/download"

# Con Polars
import polars as pl

hogar = pl.read_parquet(f"{BASE_URL}/hogar_data.parquet")
individual = pl.read_parquet(f"{BASE_URL}/individual_data.parquet")

# Con pandas
import pandas as pd

hogar = pd.read_parquet(f"{BASE_URL}/hogar_data.parquet")
individual = pd.read_parquet(f"{BASE_URL}/individual_data.parquet")
```

#### R (`arrow`)

```r
library(arrow)

base_url <- "https://github.com/jpoletti/eph-database/releases/latest/download"

hogar <- read_parquet(paste0(base_url, "/hogar_data.parquet"))
individual <- read_parquet(paste0(base_url, "/individual_data.parquet"))
```

> **Consejo para reproducibilidad:** Reemplazá `releases/latest/download` por un tag específico (por ejemplo, `releases/download/26-2T`) para que tu análisis lea siempre exactamente la misma versión de los datos.

Para unir las tablas de hogares y personas, utilizá las claves `CODUSU`, `NRO_HOGAR`, `ANO4` y `TRIMESTRE`.

### Qué incluye cada release

Cada [GitHub Release](https://github.com/jpoletti/eph-database/releases) contiene seis archivos:

| Archivo | Descripción |
| --- | --- |
| `hogar_data.parquet` | Microdatos a nivel hogar (*Hogar*) en Parquet comprimido con Zstd y tipos de datos validados (**recomendado**). |
| `individual_data.parquet` | Microdatos a nivel persona (*Personas*) en Parquet comprimido con Zstd y tipos de datos validados (**recomendado**). |
| `hogar_data.zip` | Microdatos a nivel hogar en CSV (`hogar_data.csv`, separado por comas, UTF-8) para herramientas tradicionales. |
| `individual_data.zip` | Microdatos a nivel persona en CSV (`individual_data.csv`, separado por comas, UTF-8) para herramientas tradicionales. |
| `metadata.json` | Metadatos legibles por máquina con los trimestres cubiertos, cantidad de filas por trimestre, esquemas y huellas de los archivos del INDEC. |
| `SHA256SUMS.txt` | Sumas de verificación SHA-256 para validar la integridad de los archivos descargados (`sha256sum -c SHA256SUMS.txt`). |

### Fuente de datos y licencia

- **Microdatos:** Producidos y publicados por el **Instituto Nacional de Estadística y Censos (INDEC)** de la República Argentina. La documentación oficial, los cuestionarios y el *Diseño de registros* (diccionario de variables) están disponibles en el portal de [Bases de Datos del INDEC](https://www.indec.gob.ar/indec/web/Institucional-Indec-BasesDeDatos).
- **Código:** El código y la infraestructura del pipeline en este repositorio están bajo la [Licencia MIT](LICENSE).

---

## English

An automatically maintained, ready-to-analyze database of Argentina's **Encuesta Permanente de Hogares (EPH)** microdata published by [INDEC](https://www.indec.gob.ar/indec/web/Institucional-Indec-BasesDeDatos).

All available quarters from **2016 Q2 (`16-2T`) to the latest published quarter** are cleaned, schema-aligned, validated, and merged into single household (*Hogar*) and individual (*Personas*) datasets distributed via [GitHub Releases](https://github.com/jpoletti/eph-database/releases).

### Quickstart: Download & Load the Data

**Parquet** files are strongly recommended over CSV ZIPs—they are smaller, much faster to load, and preserve exact column data types.

#### Python

```python
BASE_URL = "https://github.com/jpoletti/eph-database/releases/latest/download"

# Using Polars
import polars as pl

hogar = pl.read_parquet(f"{BASE_URL}/hogar_data.parquet")
individual = pl.read_parquet(f"{BASE_URL}/individual_data.parquet")

# Using pandas
import pandas as pd

hogar = pd.read_parquet(f"{BASE_URL}/hogar_data.parquet")
individual = pd.read_parquet(f"{BASE_URL}/individual_data.parquet")
```

#### R (`arrow`)

```r
library(arrow)

base_url <- "https://github.com/jpoletti/eph-database/releases/latest/download"

hogar <- read_parquet(paste0(base_url, "/hogar_data.parquet"))
individual <- read_parquet(paste0(base_url, "/individual_data.parquet"))
```

> **Tip for reproducible research:** Replace `releases/latest/download` with a specific release tag (for example, `releases/download/26-2T`) so your analysis always reads the exact same snapshot.

To join household and individual records, match on `CODUSU`, `NRO_HOGAR`, `ANO4`, and `TRIMESTRE`.

### What's in Each Release

Every [GitHub Release](https://github.com/jpoletti/eph-database/releases) includes six files:

| Asset | Description |
| --- | --- |
| `hogar_data.parquet` | Household-level (*Hogar*) microdata, Zstd-compressed Parquet with enforced types (**recommended**). |
| `individual_data.parquet` | Person-level (*Personas*) microdata, Zstd-compressed Parquet with enforced types (**recommended**). |
| `hogar_data.zip` | Household-level CSV (`hogar_data.csv`, comma-separated, UTF-8) for legacy tools. |
| `individual_data.zip` | Person-level CSV (`individual_data.csv`, comma-separated, UTF-8) for legacy tools. |
| `metadata.json` | Machine-readable manifest with covered quarters, per-quarter row counts, column schemas, and upstream INDEC fingerprints. |
| `SHA256SUMS.txt` | SHA-256 checksums for verifying downloaded data assets (`sha256sum -c SHA256SUMS.txt`). |

### How It Stays Up to Date

- **Automated weekday checks:** A scheduled GitHub Actions workflow checks INDEC every weekday for newly published quarters using INDEC's Bases de Datos catalog with a fallback URL probe.
- **Historical revision tracking:** Previously ingested quarters are fingerprinted in `quarters_manifest.json`. If INDEC silently revises an older quarter's ZIP archive, the pipeline automatically re-ingests it and publishes an updated release.
- **Schema normalization & quality gates:** Before any release is published, the pipeline normalizes column names and decimal formats, enforces official INDEC data types, checks row counts and cross-table join integrity, and verifies Parquet readability.
- **Monitoring:** Failed scheduled runs or INDEC outages automatically open (and later auto-close upon recovery) a deduplicated GitHub Issue.

### Documentation

- [**Data Guide**](docs/data-guide.md) — Detailed guide to the `hogar` and `individual` tables, joining keys, Parquet vs. CSV formats, schema handling, upstream revisions, and checksum verification.
- [**CLI & Operations**](docs/cli-and-operations.md) — Full `eph-db` CLI reference, local setup, GitHub Actions workflow inputs (including full historical rebuilds), notebooks, and troubleshooting runbooks.
- [**Architecture**](docs/architecture.md) — Pipeline design, package structure, two-layer INDEC discovery, manifest-based revision detection, and data quality gates.

### Data Source & License

- **Microdata:** Produced and published by Argentina's **Instituto Nacional de Estadística y Censos (INDEC)**. Official documentation, questionnaires, and the *Diseño de registros* (variable codebook) are available on the [INDEC Bases de Datos portal](https://www.indec.gob.ar/indec/web/Institucional-Indec-BasesDeDatos) (in Spanish).
- **Code:** The pipeline scripts and packaging in this repository are licensed under the [MIT License](LICENSE).
