"""Download and extract new INDEC ZIPs and existing GitHub Release ZIPs."""

from __future__ import annotations

from io import BytesIO
import logging
import os
import re
import zipfile

import requests

from src.discovery import DEFAULT_HEADERS
from src.models import Quarter

logger = logging.getLogger(__name__)

_HOGAR_RE = re.compile(r"hogar", re.IGNORECASE)
_INDIVIDUAL_RE = re.compile(r"individual|personas", re.IGNORECASE)


def download_release_zips(
    repo: str = "jpoletti/eph-database",
    *,
    hogar_filename: str = "hogar_data.zip",
    individual_filename: str = "individual_data.zip",
    session: requests.Session | None = None,
    timeout: int = 120,
) -> tuple[BytesIO, BytesIO]:
    """Download the hogar and individual ZIPs from the latest GitHub Release."""
    base_url = f"https://github.com/{repo}/releases/latest/download"
    client = session or requests
    downloaded: dict[str, BytesIO] = {}

    for filename in (hogar_filename, individual_filename):
        url = f"{base_url}/{filename}"
        logger.info("Downloading previous release asset %s", url)
        response = client.get(url, headers=DEFAULT_HEADERS, timeout=timeout)
        if response.status_code != 200:
            raise RuntimeError(
                f"Failed to download {filename} from release: "
                f"HTTP {response.status_code}"
            )
        downloaded[filename] = BytesIO(response.content)

    return downloaded[hogar_filename], downloaded[individual_filename]


def extract_release_csvs(
    hogar_zip: BytesIO, individual_zip: BytesIO
) -> tuple[BytesIO, BytesIO]:
    """Extract the CSV file from each release ZIP into memory."""
    extracted: list[BytesIO] = []
    for archive in (hogar_zip, individual_zip):
        archive.seek(0)
        with zipfile.ZipFile(archive) as zf:
            names = [n for n in zf.namelist() if os.path.basename(n)]
            if not names:
                raise ValueError("Release ZIP archive is empty.")
            extracted.append(BytesIO(zf.read(names[0])))
    return extracted[0], extracted[1]


def download_new_zips(
    quarter_urls: dict[Quarter, str],
    *,
    session: requests.Session | None = None,
    timeout: int = 120,
) -> dict[Quarter, BytesIO]:
    """Download new INDEC quarter ZIP files into memory."""
    client = session or requests
    zip_files: dict[Quarter, BytesIO] = {}
    for quarter, url in quarter_urls.items():
        logger.info("Downloading INDEC ZIP for %s from %s", quarter.code, url)
        response = client.get(url, headers=DEFAULT_HEADERS, timeout=timeout)
        if response.status_code != 200:
            raise RuntimeError(
                f"Failed to download EPH data for {quarter.code} ({url}): "
                f"HTTP {response.status_code}"
            )
        zip_files[quarter] = BytesIO(response.content)
    return zip_files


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
        archive.seek(0)
        with zipfile.ZipFile(archive) as zf:
            for member in zf.namelist():
                filename = os.path.basename(member)
                if not filename or not filename.lower().endswith(".txt"):
                    continue

                if _HOGAR_RE.search(filename):
                    hogar_txts[quarter] = BytesIO(zf.read(member))
                elif _INDIVIDUAL_RE.search(filename):
                    individual_txts[quarter] = BytesIO(zf.read(member))

        if quarter not in hogar_txts:
            raise ValueError(
                f"No hogar .txt file found inside INDEC ZIP for {quarter.code}."
            )
        if quarter not in individual_txts:
            raise ValueError(
                f"No individual .txt file found inside INDEC ZIP for {quarter.code}."
            )

    return hogar_txts, individual_txts
