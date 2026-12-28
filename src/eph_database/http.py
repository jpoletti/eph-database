"""Shared resilient HTTP session configuration with retries and backoff."""

from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DEFAULT_RETRY_STATUS_CODES: tuple[int, ...] = (429, 500, 502, 503, 504)
DEFAULT_RETRY_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS"})


def build_http_session(
    *,
    total_retries: int = 3,
    backoff_factor: float = 1.0,
    status_forcelist: tuple[int, ...] = DEFAULT_RETRY_STATUS_CODES,
    allowed_methods: frozenset[str] = DEFAULT_RETRY_METHODS,
) -> requests.Session:
    """Return a ``requests.Session`` with automatic retries for transient errors.

    Retries idempotent requests (``GET``, ``HEAD``, ``OPTIONS``) on connection
    errors, timeouts, rate limits (HTTP 429), and transient 5xx responses using
    exponential backoff. Sets ``raise_on_status=False`` so callers can still
    inspect final HTTP status codes directly after retries are exhausted.
    """
    retry = Retry(
        total=total_retries,
        connect=total_retries,
        read=total_retries,
        status=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        allowed_methods=allowed_methods,
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session
