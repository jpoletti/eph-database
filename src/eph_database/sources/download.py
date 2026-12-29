"""Download and extract new INDEC ZIPs and existing GitHub Release ZIPs."""

from __future__ import annotations

from collections.abc import Iterator
from io import BytesIO
import logging
import os
import re
from typing import Literal
import zipfile

import requests

from eph_database.models import Quarter
from eph_database.sources.discovery import DEFAULT_HEADERS

logger = logging.getLogger(__name__)

DatasetName = Literal["hogar", "individual"]

_HOGAR_RE = re.compile(r"hogar", re.IGNORECASE)
_INDIVIDUAL_RE = re.compile(r"individual|personas", re.IGNORECASE)
_PARQUET_MAGIC = b"PAR1"


def download_release_asset(
    filename: str,
    *,
    repo: str = "jpoletti/eph-database",
    session: requests.Session | None = None,
    timeout: int = 120,
) -> BytesIO:
    """Download a single asset from the latest GitHub Release."""
    url = f"https://github.com/{repo}/releases/latest/download/{filename}"
    client = session or requests
    logger.info("Downloading previous release asset %s", url)
    response = client.get(url, headers=DEFAULT_HEADERS, timeout=timeout)
    if response.status_code != 200:
        raise RuntimeError(
            f"Failed to download {filename} from release: "
            f"HTTP {response.status_code}"
        )
    return BytesIO(response.content)


def download_release_parquet(
    filename: str,
    *,
    repo: str = "jpoletti/eph-database",
    session: requests.Session | None = None,
    timeout: int = 120,
) -> BytesIO:
    """Download a Parquet asset from the latest GitHub Release and verify magic bytes."""
    buf = download_release_asset(
        filename, repo=repo, session=session, timeout=timeout
    )
    view = buf.getbuffer()
    try:
        is_valid = (
            view.nbytes >= 8
            and view[:4].tobytes() == _PARQUET_MAGIC
            and view[-4:].tobytes() == _PARQUET_MAGIC
        )
    finally:
        view.release()
    if not is_valid:
        raise ValueError(
            f"Downloaded release asset '{filename}' is not a valid Parquet file."
        )
    buf.seek(0)
    return buf


def download_release_zip(
    filename: str,
    *,
    repo: str = "jpoletti/eph-database",
    session: requests.Session | None = None,
    timeout: int = 120,
) -> BytesIO:
    """Download a single ZIP asset from the latest GitHub Release."""
    return download_release_asset(
        filename, repo=repo, session=session, timeout=timeout
    )

def extract_release_csv(archive: BytesIO) -> BytesIO:
    """Extract the CSV file from a single release ZIP into memory."""
    archive.seek(0)
    try:
        with zipfile.ZipFile(archive) as zf:
            names = [
                n
                for n in zf.namelist()
                if not n.endswith(("/", "\\"))
                and "__MACOSX" not in n.replace("\\", "/").split("/")
                and os.path.basename(n)
                and not os.path.basename(n).startswith(".")
            ]
            if not names:
                raise ValueError("Release ZIP archive is empty.")
            return BytesIO(zf.read(names[0]))
    finally:
        archive.seek(0)


def _find_dataset_member(
    zf: zipfile.ZipFile, dataset: DatasetName
) -> str | None:
    """Return the ZIP member path for ``dataset`` ('hogar' or 'individual')."""
    if dataset not in ("hogar", "individual"):
        raise ValueError(
            f"Unsupported dataset {dataset!r}; expected 'hogar' or 'individual'."
        )
    matched: str | None = None
    for member in zf.namelist():
        if member.endswith(("/", "\\")):
            continue
        parts = [p for p in member.replace("\\", "/").split("/") if p]
        if not parts or "__MACOSX" in parts:
            continue
        filename = parts[-1]
        if filename.startswith(".") or not filename.lower().endswith(".txt"):
            continue
        if _HOGAR_RE.search(filename):
            if dataset == "hogar":
                matched = member
        elif _INDIVIDUAL_RE.search(filename):
            if dataset == "individual":
                matched = member
    return matched

def extract_txt_from_zip(
    archive: BytesIO,
    dataset: DatasetName,
    *,
    quarter: Quarter | None = None,
) -> BytesIO:
    """Extract a single dataset's ``.txt`` file from an in-memory INDEC ZIP."""
    if dataset not in ("hogar", "individual"):
        raise ValueError(
            f"Unsupported dataset {dataset!r}; expected 'hogar' or 'individual'."
        )
    archive.seek(0)
    try:
        with zipfile.ZipFile(archive) as zf:
            member = _find_dataset_member(zf, dataset)
            if member is None:
                suffix = f" for {quarter.code}" if quarter is not None else ""
                raise ValueError(
                    f"No {dataset} .txt file found inside INDEC ZIP{suffix}."
                )
            return BytesIO(zf.read(member))
    finally:
        archive.seek(0)

def iter_dataset_txts(
    zip_files: dict[Quarter, BytesIO],
    dataset: DatasetName,
) -> Iterator[tuple[Quarter, BytesIO]]:
    """Yield ``(quarter, txt_buffer)`` one quarter at a time from in-memory ZIPs."""
    for quarter, archive in zip_files.items():
        yield quarter, extract_txt_from_zip(archive, dataset, quarter=quarter)

def extract_new_zips(
    zip_files: dict[Quarter, BytesIO],
) -> tuple[dict[Quarter, BytesIO], dict[Quarter, BytesIO]]:
    """Extract hogar and individual TXT files from downloaded INDEC ZIPs.

    Returns:
        Tuple of ``(hogar_txts, individual_txts)``, each mapping
        ``Quarter -> BytesIO``.
    """
    hogar_txts: dict[Quarter, BytesIO] = {}
    individual_txts: dict[Quarter, BytesIO] = {}

    for quarter, archive in zip_files.items():
        hogar_txts[quarter] = extract_txt_from_zip(
            archive, "hogar", quarter=quarter
        )
        individual_txts[quarter] = extract_txt_from_zip(
            archive, "individual", quarter=quarter
        )

    return hogar_txts, individual_txts
