"""Check INDEC for newly published EPH quarters.

Discovery uses a two-layer browserless strategy with zero extra dependencies:
  - Layer 1 (INDEC HTML catalog): fetches INDEC's server-rendered partial view
    (``/Institucional/Indec/BasesDeDatos``, self-healing via ``#VistaCarga`` on
    the public shell if the route ever changes) and parses quarterly EPH TXT
    ZIP links using both filename patterns and HTML heading context.
  - Layer 2 (fallback URL probe): probes ``Quarter.indec_candidate_urls()`` via
    ``HEAD`` (falling back to streaming ``GET``) for any lookahead quarter not
    yet resolved by Layer 1.
"""

from __future__ import annotations

from html.parser import HTMLParser
import logging
from pathlib import Path
import re
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

import requests

from eph_database.models import (
    INDEC_BASES_PARTIAL_URL,
    INDEC_BASES_SHELL_URL,
    INDEC_SITE_URL,
    DiscoveredQuarter,
    DiscoveryResult,
    Quarter,
)

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}

_EPH_DIR_FRAGMENT = "/ftp/cuadros/menusuperior/eph/"

_SPANISH_QUARTER_WORDS: dict[str, int] = {
    "primer": 1,
    "primero": 1,
    "1": 1,
    "1er": 1,
    "1ro": 1,
    "segundo": 2,
    "2": 2,
    "2do": 2,
    "tercer": 3,
    "tercero": 3,
    "3": 3,
    "3er": 3,
    "3ro": 3,
    "cuarto": 4,
    "4": 4,
    "4to": 4,
}

_HEADING_EPH_RE = re.compile(r"\bbases?\s+individual\s+y\s+hogar\b", re.IGNORECASE)
_HEADING_QUARTER_RE = re.compile(
    r"\b(primer(?:o)?|segundo|tercer(?:o)?|cuarto|[1-4](?:er|ro|do|to)?)"
    r"\s+trim(?:estre)?\.?\s+(?:de\s+)?(20\d{2})\b",
    re.IGNORECASE,
)

# Filename quarter patterns (ordered from most explicit to most compact)
_FILENAME_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"(?:^|[_\-\s])([1-4])(?:er|ro|do|to)?[_\-\s]*trim(?:estre)?"
            r"[_\-\s]*(20\d{2})(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "qy",
    ),
    (
        re.compile(
            r"(?:^|[_\-\s])(primer(?:o)?|segundo|tercer(?:o)?|cuarto)"
            r"[_\-\s]*trim(?:estre)?[_\-\s]*(20\d{2})(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "qy",
    ),
    (
        re.compile(
            r"(?:^|[_\-\s])T([1-4])[_\-\s]*(20\d{2})(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "qy",
    ),
    (
        re.compile(
            r"(?:^|[_\-\s])([1-4])T[_\-\s]*(20\d{2})(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "qy",
    ),
    (
        re.compile(
            r"(?:^|[_\-\s])(20\d{2})[_\-\s]*(?:T([1-4])|([1-4])T|"
            r"trim(?:estre)?[_\-\s]*([1-4]))(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "yq",
    ),
    (
        re.compile(
            r"(?:^|[_\-\s])T([1-4])[_\-\s]*(\d{2})(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "qy2",
    ),
    (
        re.compile(
            r"(?:^|[_\-\s])([1-4])T[_\-\s]*(\d{2})(?=$|[_\-\s.])",
            re.IGNORECASE,
        ),
        "qy2",
    ),
)

_EXCLUDED_FILENAME_RE = re.compile(
    r"(?:^|[_\-\.])(xls|xlsx|sav|dta|dbf|tic|tot_?urbano|total_?urbano)"
    r"(?:$|[_\-\.])",
    re.IGNORECASE,
)
_EXCLUDED_ANCHOR_RE = re.compile(
    r"\b(xls|xlsx|spss|stata|dbf|sav|dta)\b",
    re.IGNORECASE,
)
_TXT_ANCHOR_RE = re.compile(r"\btxt\b", re.IGNORECASE)
_TXT_FILENAME_RE = re.compile(r"(?:^|[_\-\.])txt(?:$|[_\-\.])", re.IGNORECASE)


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

def parse_quarter_from_heading(text: str) -> Quarter | None:
    """Extract a ``Quarter`` from an INDEC Spanish heading like ``'Segundo trimestre 2026.'``."""
    match = _HEADING_QUARTER_RE.search(text)
    if not match:
        return None
    q_token = match.group(1).lower()
    year = int(match.group(2))
    quarter_num = _SPANISH_QUARTER_WORDS.get(q_token)
    if quarter_num is None:
        return None
    return Quarter(year=year, quarter=quarter_num)

def parse_quarter_from_filename(filename_or_url: str) -> Quarter | None:
    """Extract a ``Quarter`` from an INDEC EPH filename or URL.

    Handles canonical (``EPH_usu_2_Trim_2026_txt.zip``), historical
    (``EPH_usu_2doTrim_2016_txt.zip``, ``EPH_usu_1er_Trim_2017_txt.zip``),
    and compact/variant naming conventions (``T3_2026``, ``3T2026``,
    ``2026_3T``, ``3er_trimestre_2026``, etc.).
    """
    parsed_path = urlsplit(filename_or_url).path
    filename = Path(parsed_path).name
    stem = Path(filename).stem if filename.lower().endswith(".zip") else filename

    for pattern, kind in _FILENAME_PATTERNS:
        match = pattern.search(stem)
        if not match:
            continue
        if kind == "qy":
            q_token = match.group(1).lower()
            quarter_num = _SPANISH_QUARTER_WORDS.get(q_token)
            year = int(match.group(2))
        elif kind == "yq":
            year = int(match.group(1))
            q_digit = next(g for g in match.groups()[1:] if g is not None)
            quarter_num = int(q_digit)
        else:  # "qy2"
            quarter_num = int(match.group(1))
            year = 2000 + int(match.group(2))

        if quarter_num is not None and 2000 <= year <= 2099:
            return Quarter(year=year, quarter=quarter_num)

    return None

class _VistaCargaParser(HTMLParser):
    """Extract ``value`` from ``<input id="VistaCarga" value="...">``."""

    def __init__(self) -> None:
        super().__init__()
        self.vista_carga: str | None = None

    def handle_starttag(
        self, tag: str, attrs: list[tuple[str, str | None]]
    ) -> None:
        if tag.lower() != "input":
            return
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        if attr_map.get("id", "").lower() == "vistacarga":
            value = attr_map.get("value", "").strip()
            if value:
                self.vista_carga = value

class _IndecBasesParser(HTMLParser):
    """Parse anchor links and their preceding EPH quarter headings from INDEC HTML."""

    _HEADING_TAGS = frozenset({"strong", "b", "h1", "h2", "h3", "h4", "h5", "h6"})

    def __init__(self) -> None:
        super().__init__()
        self._in_heading = False
        self._heading_parts: list[str] = []
        self._current_heading_quarter: Quarter | None = None
        self._current_href: str | None = None
        self._link_parts: list[str] = []
        self.links: list[tuple[str, str, Quarter | None]] = []

    def handle_starttag(
        self, tag: str, attrs: list[tuple[str, str | None]]
    ) -> None:
        lower = tag.lower()
        if lower in self._HEADING_TAGS:
            self._in_heading = True
            self._heading_parts = []
        elif lower == "a":
            if self._current_href is not None:
                self._flush_link()
            attr_map = {k.lower(): v for k, v in attrs}
            href = attr_map.get("href")
            if href is not None:
                self._current_href = href
                self._link_parts = []

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower in self._HEADING_TAGS and self._in_heading:
            self._in_heading = False
            heading_text = " ".join("".join(self._heading_parts).split())
            self._heading_parts = []
            if _HEADING_EPH_RE.search(heading_text):
                self._current_heading_quarter = parse_quarter_from_heading(
                    heading_text
                )
            elif any(
                kw in heading_text.lower()
                for kw in ("trimestre", "total urbano", "cuadros", "eanna", "tic")
            ):
                self._current_heading_quarter = None
        elif lower == "a" and self._current_href is not None:
            self._flush_link()

    def handle_data(self, data: str) -> None:
        if self._in_heading:
            self._heading_parts.append(data)
        if self._current_href is not None:
            self._link_parts.append(data)

    def _flush_link(self) -> None:
        if self._current_href is None:
            return
        anchor_text = " ".join("".join(self._link_parts).split())
        self.links.append(
            (self._current_href, anchor_text, self._current_heading_quarter)
        )
        self._current_href = None
        self._link_parts = []


def _extract_vista_carga(html: str) -> str | None:
    parser = _VistaCargaParser()
    parser.feed(html)
    return parser.vista_carga

def _normalize_catalog_url(raw_href: str, base_url: str) -> str:
    joined = urljoin(base_url, raw_href.strip())
    parts = urlsplit(joined)
    quoted_path = quote(parts.path, safe="/%:@!$&'()*+,;=-._~")
    return urlunsplit(
        (parts.scheme, parts.netloc, quoted_path, parts.query, parts.fragment)
    )

def parse_indec_catalog_html(
    html: str,
    *,
    base_url: str = INDEC_SITE_URL,
) -> dict[Quarter, str]:
    """Extract quarterly EPH Continua TXT ZIP URLs from INDEC's Bases de Datos HTML.

    Links are scoped strictly to ``/ftp/cuadros/menusuperior/eph/*.zip`` in TXT
    format so other surveys on the page (EPH Total Urbano, Módulo TIC,
    Geoestadística, XLS/SAV/DTA/DBF archives) are excluded. Each link's
    ``Quarter`` is resolved from both the filename and its preceding HTML
    heading, allowing arbitrarily named future ZIPs to be discovered as long
    as they appear under a standard quarterly heading.
    """
    parser = _IndecBasesParser()
    parser.feed(html)
    parser._flush_link()

    catalog: dict[Quarter, str] = {}
    for raw_href, anchor_text, heading_quarter in parser.links:
        href = raw_href.strip()
        if not href or href.startswith(("#", "javascript:")):
            continue

        normalized_url = _normalize_catalog_url(href, base_url)
        path = urlsplit(normalized_url).path
        path_lower = path.lower()
        if _EPH_DIR_FRAGMENT not in path_lower or not path_lower.endswith(".zip"):
            continue

        filename = Path(path).name
        if _EXCLUDED_FILENAME_RE.search(filename) or _EXCLUDED_ANCHOR_RE.search(
            anchor_text
        ):
            continue

        is_txt = bool(
            _TXT_ANCHOR_RE.search(anchor_text)
            or _TXT_FILENAME_RE.search(filename)
        )
        if not is_txt:
            continue

        filename_quarter = parse_quarter_from_filename(filename)
        if (
            filename_quarter is not None
            and heading_quarter is not None
            and filename_quarter != heading_quarter
        ):
            logger.warning(
                "INDEC catalog quarter mismatch for '%s': heading says %s, "
                "filename says %s.",
                filename,
                heading_quarter.code,
                filename_quarter.code,
            )
            quarter = (
                filename_quarter
                if filename_quarter not in catalog
                else heading_quarter
            )
        else:
            quarter = filename_quarter or heading_quarter

        if quarter is None:
            logger.warning(
                "Could not determine EPH quarter for catalog link '%s' "
                "(anchor=%r); skipping.",
                normalized_url,
                anchor_text,
            )
            continue

        catalog.setdefault(quarter, normalized_url)

    return dict(sorted(catalog.items()))

def _fetch_catalog_with_status(
    *,
    session: requests.Session | None = None,
    timeout: int = 20,
    partial_url: str = INDEC_BASES_PARTIAL_URL,
    shell_url: str = INDEC_BASES_SHELL_URL,
) -> tuple[dict[Quarter, str], bool]:
    """Fetch and parse INDEC's Bases de Datos catalog, returning ``(urls, ok)``."""
    client = session or requests

    try:
        response = client.get(
            partial_url,
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            allow_redirects=True,
        )
        if response.status_code == 200 and isinstance(response.text, str):
            catalog = parse_indec_catalog_html(response.text)
            if catalog:
                return catalog, True
            logger.warning(
                "INDEC partial view (%s) returned 200 but yielded 0 EPH TXT "
                "links; checking shell page for updated VistaCarga route.",
                partial_url,
            )
        else:
            logger.warning(
                "INDEC partial view (%s) returned HTTP %s; checking shell page.",
                partial_url,
                response.status_code,
            )
    except requests.exceptions.RequestException as exc:
        logger.warning(
            "Failed to fetch INDEC partial view (%s): %s; checking shell page.",
            partial_url,
            exc,
        )

    # Self-heal if INDEC renamed the MVC partial view path in #VistaCarga
    try:
        shell_resp = client.get(
            shell_url,
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            allow_redirects=True,
        )
        if shell_resp.status_code != 200 or not isinstance(shell_resp.text, str):
            return {}, False
        vista_carga = _extract_vista_carga(shell_resp.text)
        if not vista_carga:
            return {}, False
        resolved_url = urljoin(f"{INDEC_SITE_URL}/", vista_carga.lstrip("/"))
        if resolved_url == partial_url:
            return {}, False

        logger.info("Resolved updated INDEC VistaCarga route: %s", resolved_url)
        retry_resp = client.get(
            resolved_url,
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            allow_redirects=True,
        )
        if retry_resp.status_code == 200 and isinstance(retry_resp.text, str):
            catalog = parse_indec_catalog_html(retry_resp.text)
            if catalog:
                return catalog, True
    except requests.exceptions.RequestException as exc:
        logger.warning("Failed to resolve INDEC shell page (%s): %s", shell_url, exc)

    return {}, False

def fetch_indec_catalog_urls(
    *,
    session: requests.Session | None = None,
    timeout: int = 20,
    partial_url: str = INDEC_BASES_PARTIAL_URL,
    shell_url: str = INDEC_BASES_SHELL_URL,
) -> dict[Quarter, str]:
    """Fetch all published EPH Continua TXT ZIP URLs from INDEC's website.

    Returns an empty dictionary if INDEC's catalog page cannot be reached or
    parsed.
    """
    catalog, _ = _fetch_catalog_with_status(
        session=session,
        timeout=timeout,
        partial_url=partial_url,
        shell_url=shell_url,
    )
    return catalog

def _is_zip_response(response: requests.Response) -> bool:
    if response.status_code != 200:
        return False
    content_type = response.headers.get("Content-Type", "").lower()
    return "zip" in content_type or "octet-stream" in content_type

def _probe_zip_availability(
    url: str,
    *,
    session: requests.Session | None = None,
    timeout: int = 20,
) -> tuple[bool, str | None]:
    """Check whether ``url`` serves a ZIP archive and distinguish errors from 404s.

    Returns:
        Tuple of ``(available, error_reason)``. ``error_reason`` is ``None`` for
        clean availability hits (HTTP 200 ZIP) and clean misses (e.g. HTTP 404),
        and non-empty for network failures or transient HTTP 429/5xx responses.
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
            return True, None
        if response.status_code == 429 or response.status_code >= 500:
            return False, f"HTTP {response.status_code}"
        if response.status_code not in (403, 405):
            return False, None
    except requests.exceptions.RequestException as exc:
        return False, str(exc)

    try:
        with client.get(
            url,
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            allow_redirects=True,
            stream=True,
        ) as response:
            if _is_zip_response(response):
                return True, None
            if response.status_code == 429 or response.status_code >= 500:
                return False, f"HTTP {response.status_code}"
            return False, None
    except requests.exceptions.RequestException as exc:
        return False, str(exc)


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
    available, _ = _probe_zip_availability(
        url, session=session, timeout=timeout
    )
    return available

def discover_new_quarters(
    last_known: Quarter,
    n_quarters: int = 4,
    *,
    session: requests.Session | None = None,
    timeout: int = 20,
    use_catalog: bool = True,
) -> DiscoveryResult:
    """Discover newly published INDEC EPH quarters after ``last_known``.

    Runs Layer 1 (INDEC HTML catalog scraping) first, then Layer 2
    (multi-pattern URL probing) for any lookahead quarter not yet resolved.
    Returns a ``DiscoveryResult`` capturing which layer found each quarter.
    """
    discovered: dict[Quarter, DiscoveredQuarter] = {}
    catalog: dict[Quarter, str] = {}
    catalog_succeeded = False

    if use_catalog:
        catalog, catalog_succeeded = _fetch_catalog_with_status(
            session=session,
            timeout=timeout,
        )
        for quarter, url in catalog.items():
            if quarter <= last_known:
                continue
            if is_zip_available(url, session=session, timeout=timeout):
                item = DiscoveredQuarter(
                    quarter=quarter, url=url, layer="catalog"
                )
                discovered[quarter] = item
                logger.info(
                    "Found new EPH quarter %s via %s at %s",
                    quarter.code,
                    item.layer_label,
                    url,
                )
            else:
                logger.warning(
                    "Catalog listed %s at %s, but URL did not serve a valid ZIP; "
                    "will try Layer 2 fallback probing.",
                    quarter.code,
                    url,
                )

    probed_quarters = [
        q
        for q in candidate_quarters(last_known, n_quarters=n_quarters)
        if q not in discovered
    ]
    probe_errors: dict[Quarter, str] = {}
    for quarter in probed_quarters:
        quarter_errors: list[str] = []
        had_clean_miss = False
        for url in quarter.indec_candidate_urls():
            available, error = _probe_zip_availability(
                url, session=session, timeout=timeout
            )
            if available:
                item = DiscoveredQuarter(
                    quarter=quarter, url=url, layer="fallback_probe"
                )
                discovered[quarter] = item
                logger.warning(
                    "Found new EPH quarter %s via %s at %s (Layer 1 catalog "
                    "did not resolve it).",
                    quarter.code,
                    item.layer_label,
                    url,
                )
                break
            if error is not None:
                quarter_errors.append(error)
            else:
                had_clean_miss = True
        if quarter not in discovered and quarter_errors and not had_clean_miss:
            probe_errors[quarter] = quarter_errors[-1]

    ordered = dict(sorted(discovered.items()))
    return DiscoveryResult(
        discovered=ordered,
        catalog_succeeded=catalog_succeeded,
        catalog_count=len(catalog),
        catalog_latest=max(catalog) if catalog else None,
        probed_quarters=probed_quarters,
        catalog=catalog,
        probe_errors=probe_errors,
    )


def build_quarter_urls(
    last_quarter: Quarter | str,
    start_quarter: Quarter | str = "16-2T",
    *,
    use_catalog: bool = True,
    session: requests.Session | None = None,
) -> dict[Quarter, str]:
    """Build chronological INDEC TXT ZIP URLs for a historical range."""
    start = (
        start_quarter
        if isinstance(start_quarter, Quarter)
        else Quarter.parse(start_quarter)
    )
    end = (
        last_quarter
        if isinstance(last_quarter, Quarter)
        else Quarter.parse(last_quarter)
    )
    if start > end:
        raise ValueError(
            f"start_quarter ({start.code}) must not be after "
            f"end_quarter ({end.code})."
        )
    quarters = start.range_to(end)
    catalog = fetch_indec_catalog_urls(session=session) if use_catalog else {}
    return {q: catalog.get(q, q.indec_url()) for q in quarters}
