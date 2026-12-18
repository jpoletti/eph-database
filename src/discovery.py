"""Check INDEC for newly published EPH quarters."""

from __future__ import annotations

import logging
from pathlib import Path

import requests

from src.models import Quarter

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}


def read_last_known_quarter(path: str | Path = "last_known_quarter.txt") -> Quarter:
    """Read and parse the last processed quarter from ``path``."""
    text = Path(path).read_text(encoding="utf-8").strip()
    return Quarter.parse(text)


def write_last_known_quarter(
    quarter: Quarter, path: str | Path = "last_known_quarter.txt"
) -> None:
    """Persist the latest processed quarter code to ``path``."""
    Path(path).write_text(quarter.code, encoding="utf-8")


def candidate_quarters(
    last_known: Quarter, n_quarters: int = 4
) -> list[Quarter]:
    """Return the next ``n_quarters`` after ``last_known`` in chronological order."""
    if n_quarters <= 0:
        return []
    first = last_known.next(1)
    last = last_known.next(n_quarters)
    return first.range_to(last)


def _is_zip_response(response: requests.Response) -> bool:
    if response.status_code != 200:
        return False
    content_type = response.headers.get("Content-Type", "").lower()
    return "zip" in content_type or "octet-stream" in content_type


def is_zip_available(
    url: str,
    *,
    session: requests.Session | None = None,
    timeout: int = 20,
) -> bool:
    """Check whether ``url`` serves a ZIP archive without downloading its body.

    Tries an HTTP ``HEAD`` request first. If the server rejects ``HEAD``
    (e.g. 405 Method Not Allowed), falls back to a streaming ``GET`` and
    immediately closes the connection after inspecting headers.
    """
    client = session or requests
    try:
        response = client.head(
            url,
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            allow_redirects=True,
        )
        if _is_zip_response(response):
            return True
        if response.status_code not in (403, 405):
            return False
    except requests.exceptions.RequestException:
        return False

    try:
        with client.get(
            url,
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            allow_redirects=True,
            stream=True,
        ) as response:
            return _is_zip_response(response)
    except requests.exceptions.RequestException:
        return False


def find_new_quarters(
    last_known: Quarter,
    n_quarters: int = 4,
    *,
    session: requests.Session | None = None,
    timeout: int = 20,
) -> dict[Quarter, str]:
    """Probe INDEC for newly published quarters after ``last_known``.

    Returns:
        Ordered mapping of ``{Quarter: indec_zip_url}`` for every available
        new quarter.
    """
    available: dict[Quarter, str] = {}
    for quarter in candidate_quarters(last_known, n_quarters=n_quarters):
        url = quarter.indec_url()
        if is_zip_available(url, session=session, timeout=timeout):
            logger.info("Found new EPH quarter %s at %s", quarter.code, url)
            available[quarter] = url
    return available
