from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, date, datetime
import io
import json
import logging
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import MagicMock, patch
import zipfile

import polars as pl
import requests

from eph_database.cli import parse_args
from eph_database.data.backfill import (
    build_dataset_from_zips,
    build_quarter_urls,
    validate_zip_archives,
)
from eph_database.data.merge import (
    dataframe_to_parquet_bytes,
    dataframe_to_zip_bytes,
    drop_quarters,
    merge_dataframe,
    summarize_dataset,
)
from eph_database.data.quality import QualityCheckError, read_eph_table
from eph_database.data.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA
from eph_database.github.alerts import (
    GitHubApiError,
    close_failure_issues_on_recovery,
    report_scheduled_failure,
)
from eph_database.github.releases import (
    build_rebuild_release_notes,
    build_rebuild_release_tag,
    build_release_metadata,
    build_release_notes,
    build_release_tag,
    build_sha256sums,
    guess_asset_content_type,
    publish_release,
    resolve_available_release_tag,
    write_release_metadata,
    write_sha256sums,
)
from eph_database.http import DEFAULT_RETRY_STATUS_CODES, build_http_session
from eph_database.models import (
    INDEC_BASES_PARTIAL_URL,
    INDEC_BASES_SHELL_URL,
    DiscoveredQuarter,
    DiscoveryResult,
    ParquetFallbackEvent,
    PipelineConfig,
    QualityReport,
    Quarter,
    QuarterFingerprint,
    RevisedQuarter,
    RevisionCheckResult,
)
from eph_database.pipeline import (
    format_step_summary,
    run_check,
    run_pipeline,
    run_rebuild,
    run_upload,
    write_github_step_summary,
)
from eph_database.sources.discovery import (
    candidate_quarters,
    discover_new_quarters,
    fetch_indec_catalog_urls,
    is_zip_available,
    parse_indec_catalog_html,
    parse_quarter_from_filename,
    read_last_known_quarter,
)
from eph_database.sources.download import (
    download_release_parquet,
    extract_new_zips,
    extract_txt_from_zip,
    iter_dataset_txts,
)
from eph_database.sources.manifest import (
    check_for_revisions,
    fetch_zip_with_fingerprint,
    fingerprint_zip,
    populate_manifest,
    read_manifest,
    write_manifest,
)


def _make_response(
    status_code: int, *, headers=None, json_data=None, text="", content=b""
):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    resp.content = content
    if json_data is not None:
        resp.json.return_value = json_data
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    return resp


def _make_indec_zip_bytes(
    hogar_content: bytes | None = b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH1;1;2025;4\n",
    ind_content: bytes | None = b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH1;1;1;2025;4\n",
    *,
    hogar_name: str = "EPH/usu_hogar_T425.txt",
    ind_name: str = "EPH/usu_individual_T425.txt",
) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        if hogar_content is not None:
            zf.writestr(hogar_name, hogar_content)
        if ind_content is not None:
            zf.writestr(ind_name, ind_content)
    return buf.getvalue()


SAMPLE_BASES_HTML = """
<div id="elc_5_a">
  <strong>
    Base individual y hogar. Total aglomerados EPH.<br />Tercer trimestre 2026.
  </strong>
  <ul>
    <a href="/ftp/cuadros/menusuperior/eph/EPH_base_preliminar_v2_txt.zip" target="_blank">
      <li class="a-color2">Formato txt</li>
    </a>
    <a href="/ftp/cuadros/menusuperior/eph/EPH_base_preliminar_v2_xls.zip" target="_blank">
      <li class="a-color2">Formato xls</li>
    </a>
  </ul>

  <strong>
    Bases individual y hogar. Total aglomerados EPH.<br />Segundo trimestre 2026.
  </strong>
  <ul>
    <a href="/ftp/cuadros/menusuperior/eph/EPH_usu_2_Trim_2026_txt.zip" target="_blank">
      <li class="a-color2">Formato txt (actualizado al 23/05/2026)</li>
    </a>
    <a href="/ftp/cuadros/menusuperior/eph/EPH_usu_2_Trim_2026_xls.zip" target="_blank">
      <li class="a-color2">Formato xls</li>
    </a>
  </ul>

  <strong>
    Base individual y hogar. Total aglomerados EPH.<br />Primer trimestre 2017.
  </strong>
  <ul>
    <a href="/ftp/cuadros/menusuperior/eph/EPH_usu_1er_Trim_2017_txt.zip" target="_blank">
      <li class="a-color2">Formato txt</li>
    </a>
  </ul>

  <strong>
    Base individual y hogar. Total aglomerados EPH.<br />Segundo trimestre 2016.
  </strong>
  <ul>
    <a href="/ftp/cuadros/menusuperior/eph/EPH_usu_2doTrim_2016_txt.zip" target="_blank">
      <li class="a-color2">Formato txt</li>
    </a>
  </ul>
</div>
<div id="other_surveys">
  <strong>EPH Total Urbano. Tercer trimestre 2025.</strong>
  <a href="/ftp/cuadros/menusuperior/eahu/EPH_Tot_Urbano_3T_2025.zip"><li>Formato TXT</li></a>
  <a href="/ftp/cuadros/menusuperior/entic/EPH_usu_Tic_4to_Trim_2017.zip"><li>Cuarto trimestre 2017 (Formato TXT)</li></a>
  <a href="/ftp/cuadros/geoestadistica/radios_eph.zip"><li>Shapefile</li></a>
  <a href="/ftp/cuadros/menusuperior/eph/t214_sav.zip"><li>SPSS</li></a>
  <a href="/ftp/cuadros/menusuperior/eph/t214_dta.zip"><li>Stata</li></a>
  <a href="/ftp/cuadros/menusuperior/eph/t214_dbf.zip"><li>DBF</li></a>
</div>
"""


class TestQuarterModel(unittest.TestCase):
    def test_parse_next_and_range(self):
        q = Quarter.parse("24-4T")
        self.assertEqual((q.year, q.quarter), (2024, 4))
        self.assertEqual(q.next().code, "25-1T")
        self.assertEqual(
            [x.code for x in candidate_quarters(q, n_quarters=3)],
            ["25-1T", "25-2T", "25-3T"],
        )

    def test_indec_urls_handle_historical_quirks(self):
        self.assertTrue(
            Quarter.parse("16-2T").indec_url().endswith("EPH_usu_2doTrim_2016_txt.zip")
        )
        self.assertTrue(
            Quarter.parse("17-1T").indec_url().endswith("EPH_usu_1er_Trim_2017_txt.zip")
        )
        self.assertTrue(
            Quarter.parse("25-4T").indec_url().endswith("EPH_usu_4_Trim_2025_txt.zip")
        )

    def test_indec_candidate_urls_cover_naming_variants(self):
        q = Quarter.parse("26-3T")
        candidates = q.indec_candidate_urls()
        self.assertEqual(candidates[0], q.indec_url())
        self.assertEqual(len(candidates), len(set(candidates)))
        filenames = [url.rsplit("/", 1)[-1] for url in candidates]
        self.assertIn("EPH_usu_3_Trim_2026_txt.zip", filenames)
        self.assertIn("EPH_usu_3er_Trim_2026_txt.zip", filenames)
        self.assertIn("EPH_usu_3erTrim_2026_txt.zip", filenames)
        self.assertIn("EPH_usu_3_trim_2026_txt.zip", filenames)
        self.assertIn("EPH_usu_T3_2026_txt.zip", filenames)
        self.assertIn("EPH_usu_3T_2026_txt.zip", filenames)


class TestCatalogParsing(unittest.TestCase):
    def test_parse_quarter_from_filename_variants(self):
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_2_Trim_2026_txt.zip"),
            Quarter(2026, 2),
        )
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_1er_Trim_2017_txt.zip"),
            Quarter(2017, 1),
        )
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_2doTrim_2016_txt.zip"),
            Quarter(2016, 2),
        )
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_T3_2026_txt.zip"),
            Quarter(2026, 3),
        )
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_3T2026_txt.zip"),
            Quarter(2026, 3),
        )
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_2026_4T_txt.zip"),
            Quarter(2026, 4),
        )
        self.assertEqual(
            parse_quarter_from_filename("EPH_usu_T1_27_txt.zip"),
            Quarter(2027, 1),
        )
        self.assertIsNone(parse_quarter_from_filename("EPH_base_preliminar_v2_txt.zip"))

    def test_parse_catalog_handles_standard_historical_and_irregular_filenames(self):
        catalog = parse_indec_catalog_html(SAMPLE_BASES_HTML)
        self.assertEqual(
            [q.code for q in catalog],
            ["16-2T", "17-1T", "26-2T", "26-3T"],
        )
        self.assertEqual(
            catalog[Quarter.parse("26-3T")],
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/EPH_base_preliminar_v2_txt.zip",
        )
        self.assertEqual(
            catalog[Quarter.parse("26-2T")],
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/EPH_usu_2_Trim_2026_txt.zip",
        )
        self.assertEqual(
            catalog[Quarter.parse("16-2T")],
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/EPH_usu_2doTrim_2016_txt.zip",
        )

    def test_parse_catalog_resolves_heading_copy_paste_mismatch(self):
        html = """
        <strong>Base individual y hogar. Segundo trimestre 2026.</strong>
        <ul>
          <a href="/ftp/cuadros/menusuperior/eph/EPH_usu_3_Trim_2026_txt.zip"><li>Formato txt</li></a>
        </ul>
        <strong>Base individual y hogar. Segundo trimestre 2026.</strong>
        <ul>
          <a href="/ftp/cuadros/menusuperior/eph/EPH_usu_2_Trim_2026_txt.zip"><li>Formato txt</li></a>
        </ul>
        """
        with self.assertLogs("eph_database.sources.discovery", level=logging.WARNING) as cm:
            catalog = parse_indec_catalog_html(html)
        self.assertEqual([q.code for q in catalog], ["26-2T", "26-3T"])
        self.assertTrue(any("mismatch" in line.lower() for line in cm.output))

    def test_fetch_catalog_self_heals_via_shell_vista_carga(self):
        shell_html = (
            '<html><body>'
            '<input type="text" id="VistaCarga" value="Institucional/Indec/BasesDeDatosV2" />'
            "</body></html>"
        )
        new_partial_url = "https://www.indec.gob.ar/Institucional/Indec/BasesDeDatosV2"

        def fake_get(url, **kwargs):
            if url == INDEC_BASES_PARTIAL_URL:
                return _make_response(404)
            if url == INDEC_BASES_SHELL_URL:
                return _make_response(200, text=shell_html)
            if url == new_partial_url:
                return _make_response(200, text=SAMPLE_BASES_HTML)
            return _make_response(404)

        session = MagicMock()
        session.get.side_effect = fake_get

        catalog = fetch_indec_catalog_urls(session=session)
        self.assertIn(Quarter.parse("26-3T"), catalog)
        self.assertEqual(session.get.call_count, 3)


class TestDiscovery(unittest.TestCase):
    def test_is_zip_available_uses_head_first(self):
        session = MagicMock()
        session.head.return_value = _make_response(
            200, headers={"Content-Type": "application/zip"}
        )

        self.assertTrue(is_zip_available("https://example.com/a.zip", session=session))
        session.head.assert_called_once()
        session.get.assert_not_called()

    def test_is_zip_available_falls_back_to_streaming_get_on_405(self):
        session = MagicMock()
        session.head.return_value = _make_response(405)
        session.get.return_value = _make_response(
            200, headers={"Content-Type": "application/octet-stream"}
        )

        self.assertTrue(is_zip_available("https://example.com/a.zip", session=session))
        session.head.assert_called_once()
        session.get.assert_called_once()
        self.assertTrue(session.get.call_args.kwargs["stream"])

    def test_discover_new_quarters_returns_available_urls_only(self):
        available_url = Quarter.parse("25-4T").indec_url()
        session = MagicMock()
        session.get.return_value = _make_response(404)
        session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url == available_url
            else _make_response(404)
        )

        found = discover_new_quarters(
            Quarter.parse("25-3T"), n_quarters=2, session=session
        ).urls
        self.assertEqual(found, {Quarter.parse("25-4T"): available_url})

    def test_discover_new_quarters_uses_layer1_catalog_for_irregular_filename(self):
        weird_url = (
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/"
            "EPH_base_preliminar_v2_txt.zip"
        )
        session = MagicMock()
        session.get.side_effect = lambda url, **kwargs: (
            _make_response(200, text=SAMPLE_BASES_HTML)
            if url == INDEC_BASES_PARTIAL_URL
            else _make_response(404)
        )
        session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url == weird_url
            else _make_response(404)
        )

        result = discover_new_quarters(
            Quarter.parse("26-2T"), n_quarters=2, session=session
        )
        self.assertTrue(result.catalog_succeeded)
        self.assertEqual(result.catalog_count, 4)
        self.assertEqual(result.catalog_latest, Quarter.parse("26-3T"))
        self.assertEqual(list(result.discovered.keys()), [Quarter.parse("26-3T")])
        item = result.discovered[Quarter.parse("26-3T")]
        self.assertEqual(item.layer, "catalog")
        self.assertEqual(item.url, weird_url)

    def test_discover_new_quarters_combines_layer1_and_layer2(self):
        layer1_url = (
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/"
            "EPH_base_preliminar_v2_txt.zip"
        )
        layer2_url = (
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/"
            "EPH_usu_4to_Trim_2026_txt.zip"
        )
        session = MagicMock()
        session.get.side_effect = lambda url, **kwargs: (
            _make_response(200, text=SAMPLE_BASES_HTML)
            if url == INDEC_BASES_PARTIAL_URL
            else _make_response(404)
        )
        session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url in (layer1_url, layer2_url)
            else _make_response(404)
        )

        result = discover_new_quarters(
            Quarter.parse("26-2T"), n_quarters=2, session=session
        )
        self.assertEqual(
            [q.code for q in result.discovered],
            ["26-3T", "26-4T"],
        )
        self.assertEqual(result.discovered[Quarter.parse("26-3T")].layer, "catalog")
        self.assertEqual(
            result.discovered[Quarter.parse("26-4T")].layer, "fallback_probe"
        )
        self.assertEqual(result.discovered[Quarter.parse("26-4T")].url, layer2_url)

    def test_discover_new_quarters_falls_back_when_catalog_request_fails(self):
        fallback_url = (
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/"
            "EPH_usu_3erTrim_2026_txt.zip"
        )
        session = MagicMock()
        session.get.side_effect = requests.exceptions.ConnectionError("offline")
        session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url == fallback_url
            else _make_response(404)
        )

        result = discover_new_quarters(
            Quarter.parse("26-2T"), n_quarters=2, session=session
        )
        self.assertFalse(result.catalog_succeeded)
        self.assertEqual(result.catalog_count, 0)
        self.assertEqual(list(result.discovered.keys()), [Quarter.parse("26-3T")])
        self.assertEqual(
            result.discovered[Quarter.parse("26-3T")].layer, "fallback_probe"
        )


class TestReporting(unittest.TestCase):
    def test_build_release_notes_includes_discovery_layer_sources(self):
        q1 = Quarter.parse("26-3T")
        q2 = Quarter.parse("26-4T")
        discovered = {
            q1: DiscoveredQuarter(
                quarter=q1,
                url="https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/a.zip",
                layer="catalog",
            ),
            q2: DiscoveredQuarter(
                quarter=q2,
                url="https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/b.zip",
                layer="fallback_probe",
            ),
        }
        notes = build_release_notes([q1, q2], discovered=discovered)
        self.assertIn("### Discovery Sources", notes)
        self.assertIn("Layer 1 (INDEC HTML catalog)", notes)
        self.assertIn("Layer 2 (fallback URL probe)", notes)

    def test_format_and_write_step_summary_when_no_new_zips_found(self):
        last_known = Quarter.parse("26-2T")
        discovery = DiscoveryResult(
            discovered={},
            catalog_succeeded=True,
            catalog_count=41,
            catalog_latest=Quarter.parse("26-2T"),
            probed_quarters=[Quarter.parse("26-3T"), Quarter.parse("26-4T")],
        )
        md = format_step_summary(last_known, discovery)
        self.assertIn("No new `.zip` files found", md)
        self.assertIn("41 quarter(s) indexed", md)
        self.assertIn("`26-3T`, `26-4T`", md)

        with tempfile.TemporaryDirectory() as tmpdir:
            summary_file = Path(tmpdir) / "summary.md"
            wrote = write_github_step_summary(md, summary_path=summary_file)
            self.assertTrue(wrote)
            self.assertIn("No new `.zip` files found", summary_file.read_text("utf-8"))

    def test_format_step_summary_when_new_zips_found_shows_layer_and_warning(self):
        last_known = Quarter.parse("26-2T")
        q = Quarter.parse("26-3T")
        discovery = DiscoveryResult(
            discovered={
                q: DiscoveredQuarter(
                    quarter=q,
                    url="https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/EPH_usu_3er_Trim_2026_txt.zip",
                    layer="fallback_probe",
                )
            },
            catalog_succeeded=True,
            catalog_count=41,
            catalog_latest=Quarter.parse("26-2T"),
            probed_quarters=[q],
        )
        report = QualityReport(
            dataset="hogar", source_name="26-3T-hogar.txt", row_count=100, column_count=98
        )
        md = format_step_summary(
            last_known,
            discovery,
            reports=[report],
            release_url="https://github.com/jpoletti/eph-database/releases/tag/26-3T",
        )
        self.assertIn("Found 1 new quarter(s)", md)
        self.assertIn("Layer 2 (fallback URL probe)", md)
        self.assertIn("Warning:", md)
        self.assertIn("PASSED (1/1 check(s))", md)


class TestDownloadExtract(unittest.TestCase):
    def test_fetch_zip_with_fingerprint_downloads_in_memory(self):
        q1 = Quarter.parse("25-3T")
        z1 = _make_indec_zip_bytes()
        session = MagicMock()
        session.get.return_value = _make_response(
            200,
            headers={
                "Content-Type": "application/zip",
                "ETag": '"z1:0"',
            },
            content=z1,
        )

        archive, fp = fetch_zip_with_fingerprint(
            q1.indec_url(), quarter=q1, session=session
        )

        self.assertEqual(archive.getvalue(), z1)
        self.assertEqual(fp.etag, '"z1:0"')
        self.assertEqual(fp.url, q1.indec_url())

    def test_fetch_zip_with_fingerprint_rejects_http_200_html_response(self):
        q = Quarter.parse("26-3T")
        session = MagicMock()
        session.get.return_value = _make_response(
            200,
            headers={"Content-Type": "text/html; charset=utf-8"},
            content=b"<html>Not Found</html>",
        )

        with self.assertRaises(RuntimeError) as ctx:
            fetch_zip_with_fingerprint(q.indec_url(), quarter=q, session=session)
        self.assertIn("text/html", str(ctx.exception))

    def test_extract_txt_from_zip_ignores_macosx_and_appledouble_entries(self):
        q = Quarter.parse("25-4T")
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("EPH/usu_hogar_T425.txt", b"CODUSU;ANO4\nH1;2025\n")
            zf.writestr("EPH/usu_individual_T425.txt", b"CODUSU;ANO4\nP1;2025\n")
            # Trailing macOS metadata entries must not overwrite real members
            zf.writestr("__MACOSX/EPH/._usu_hogar_T425.txt", b"\x00\x05\x16\x07junk")
            zf.writestr("__MACOSX/EPH/._usu_individual_T425.txt", b"\x00\x05\x16\x07junk")
            zf.writestr("EPH/._usu_hogar_T425.txt", b"hidden-dotfile")

        hogar_buf = extract_txt_from_zip(buf, "hogar", quarter=q)
        ind_buf = extract_txt_from_zip(buf, "individual", quarter=q)
        self.assertEqual(hogar_buf.getvalue(), b"CODUSU;ANO4\nH1;2025\n")
        self.assertEqual(ind_buf.getvalue(), b"CODUSU;ANO4\nP1;2025\n")
        self.assertEqual(validate_zip_archives({q: buf}, expected_quarters=[q]), [])

    def test_extract_new_zips_pairs_hogar_and_individual_by_quarter(self):
        q = Quarter.parse("25-4T")
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("EPH/usu_hogar_T425.txt", b"CODUSU;ANO4\nA1;2025\n")
            zf.writestr("EPH/usu_individual_T425.txt", b"CODUSU;ANO4\nA1;2025\n")

        hogar, ind = extract_new_zips({q: buf})
        self.assertIn(q, hogar)
        self.assertIn(q, ind)
        self.assertIn(b"CODUSU", hogar[q].getvalue())
        self.assertEqual(buf.tell(), 0)

    def test_extract_txt_from_zip_and_iter_dataset_txts(self):
        q = Quarter.parse("25-4T")
        archive = io.BytesIO(
            _make_indec_zip_bytes(
                hogar_content=b"CODUSU;ANO4\nH1;2025\n",
                ind_content=b"CODUSU;ANO4\nP1;2025\n",
                ind_name="EPH/usu_personas_T425.txt",
            )
        )

        hogar_buf = extract_txt_from_zip(archive, "hogar", quarter=q)
        self.assertEqual(archive.tell(), 0)
        self.assertIn(b"H1;2025", hogar_buf.getvalue())

        yielded = list(iter_dataset_txts({q: archive}, "individual"))
        self.assertEqual(len(yielded), 1)
        self.assertEqual(yielded[0][0], q)
        self.assertIn(b"P1;2025", yielded[0][1].getvalue())
        self.assertEqual(archive.tell(), 0)

        missing_ind = io.BytesIO(_make_indec_zip_bytes(ind_content=None))
        with self.assertRaises(ValueError):
            extract_txt_from_zip(missing_ind, "individual", quarter=q)


class TestInMemoryBackfill(unittest.TestCase):
    def test_build_quarter_urls_prefers_catalog_and_falls_back(self):
        session = MagicMock()
        session.get.return_value = _make_response(200, text=SAMPLE_BASES_HTML)

        urls = build_quarter_urls("16-3T", start_quarter="16-2T", session=session)
        self.assertEqual(
            list(urls.keys()),
            [Quarter.parse("16-2T"), Quarter.parse("16-3T")],
        )
        self.assertEqual(
            urls[Quarter.parse("16-2T")],
            "https://www.indec.gob.ar/ftp/cuadros/menusuperior/eph/EPH_usu_2doTrim_2016_txt.zip",
        )
        self.assertEqual(
            urls[Quarter.parse("16-3T")],
            Quarter.parse("16-3T").indec_url(),
        )

    def test_validate_zip_archives_passes_valid_and_reports_issues(self):
        q1 = Quarter.parse("23-3T")
        q2 = Quarter.parse("23-4T")
        valid_zips = {
            q1: io.BytesIO(_make_indec_zip_bytes()),
            q2: io.BytesIO(_make_indec_zip_bytes()),
        }
        self.assertEqual(
            validate_zip_archives(valid_zips, expected_quarters=[q1, q2]),
            [],
        )
        self.assertEqual(valid_zips[q1].tell(), 0)

        bad_zips = {
            q1: io.BytesIO(b"not a zip"),
            q2: io.BytesIO(_make_indec_zip_bytes(ind_content=None)),
        }
        q3 = Quarter.parse("24-1T")
        errors = validate_zip_archives(bad_zips, expected_quarters=[q1, q2, q3])
        self.assertEqual(len(errors), 3)
        self.assertTrue(any("24-1T" in err for err in errors))
        self.assertTrue(any("not a valid ZIP" in err for err in errors))
        self.assertTrue(any("missing individual" in err for err in errors))
        self.assertEqual(bad_zips[q1].tell(), 0)
        self.assertEqual(bad_zips[q2].tell(), 0)

    def test_end_to_end_in_memory_backfill_writes_zero_files_to_disk(self):
        q1 = Quarter.parse("23-3T")
        q2 = Quarter.parse("23-4T")
        zip_files = {
            q1: io.BytesIO(
                _make_indec_zip_bytes(
                    hogar_content=(
                        "CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;V5;ITF\n"
                        "H1;1;2023;3;1;50000\n"
                    ).encode("utf-8"),
                    ind_content=(
                        "CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\n"
                        "H1;1;1;2023;3;50000\n"
                    ).encode("utf-8"),
                )
            ),
            q2: io.BytesIO(
                _make_indec_zip_bytes(
                    hogar_content=(
                        "CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;V5_01;ITF\n"
                        "H2;1;2023;4;2;120000\n"
                    ).encode("utf-8"),
                    ind_content=(
                        "CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\n"
                        "H2;1;1;2023;4;120000\n"
                    ).encode("utf-8"),
                )
            ),
        }

        original_cwd = Path.cwd()
        with tempfile.TemporaryDirectory() as tmpdir:
            os.chdir(tmpdir)
            try:
                self.assertEqual(
                    validate_zip_archives(zip_files, expected_quarters=[q1, q2]),
                    [],
                )
                hogar_df, hogar_reports = build_dataset_from_zips(
                    zip_files, dataset="hogar", schema=HOGAR_SCHEMA
                )
                ind_df, ind_reports = build_dataset_from_zips(
                    zip_files, dataset="individual", schema=INDIVIDUAL_SCHEMA
                )
                hogar_zip_buf = dataframe_to_zip_bytes(hogar_df, "hogar_data.csv")
                ind_zip_buf = dataframe_to_zip_bytes(
                    ind_df, "individual_data.csv"
                )
                notes = build_rebuild_release_notes(
                    [q1, q2], reports=[*hogar_reports, *ind_reports]
                )
                result = publish_release(
                    repo="jpoletti/eph-database",
                    tag=q2.code,
                    asset_buffers={
                        "hogar_data.zip": hogar_zip_buf,
                        "individual_data.zip": ind_zip_buf,
                    },
                    notes=notes,
                    dry_run=True,
                )
                created_entries = list(Path(tmpdir).iterdir())
            finally:
                os.chdir(original_cwd)

        self.assertEqual(created_entries, [])
        self.assertEqual(hogar_df.height, 2)
        self.assertEqual(hogar_df["V5"].to_list(), [1, None])
        self.assertEqual(hogar_df["V5_01"].to_list(), [None, 2])
        self.assertEqual(ind_df.height, 2)
        self.assertTrue(all(r.passed for r in [*hogar_reports, *ind_reports]))
        self.assertTrue(result["dry_run"])
        self.assertEqual(
            result["assets"], ["hogar_data.zip", "individual_data.zip"]
        )

    def test_build_dataset_from_zips_can_skip_validation(self):
        q = Quarter.parse("23-3T")
        zip_files = {
            q: io.BytesIO(
                _make_indec_zip_bytes(
                    hogar_content=(
                        "CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH1;1;2023;3\n"
                    ).encode("utf-8")
                )
            )
        }
        df, reports = build_dataset_from_zips(
            zip_files, dataset="hogar", schema=HOGAR_SCHEMA, validate=False
        )
        self.assertEqual(df.height, 1)
        self.assertEqual(reports, [])


class TestReleases(unittest.TestCase):
    def test_build_rebuild_release_notes_summarizes_range_and_reports(self):
        q1 = Quarter.parse("16-2T")
        q2 = Quarter.parse("26-2T")
        report = QualityReport(
            dataset="hogar",
            source_name="16-2T-hogar.txt",
            row_count=18000,
            column_count=88,
        )
        notes = build_rebuild_release_notes([q1, q2], reports=[report])
        self.assertIn("Full EPH database rebuild covering **16-2T** through **26-2T** (2 quarters)", notes)
        self.assertIn("Data Quality Summary (1/1 passed)", notes)
        self.assertIn("[PASS] hogar (16-2T-hogar.txt)", notes)

    def test_publish_release_dry_run_makes_no_http_calls(self):
        session = MagicMock()
        with tempfile.TemporaryDirectory() as tmpdir:
            asset = Path(tmpdir) / "hogar_data.zip"
            asset.write_bytes(b"PK\x05\x06" + b"\x00" * 18)

            result = publish_release(
                repo="jpoletti/eph-database",
                tag="25-4T",
                asset_paths=[asset],
                notes=build_release_notes([Quarter.parse("25-4T")]),
                dry_run=True,
                session=session,
            )

        self.assertTrue(result["dry_run"])
        self.assertEqual(result["assets"], ["hogar_data.zip"])
        session.post.assert_not_called()

    def test_publish_release_dry_run_with_asset_buffers_makes_no_http_calls(self):
        session = MagicMock()
        buf = io.BytesIO(b"PK\x05\x06" + b"\x00" * 18)

        result = publish_release(
            repo="jpoletti/eph-database",
            tag="26-2T",
            asset_buffers={"hogar_data.zip": buf},
            dry_run=True,
            session=session,
        )

        self.assertTrue(result["dry_run"])
        self.assertEqual(result["assets"], ["hogar_data.zip"])
        session.post.assert_not_called()

    def test_publish_release_creates_release_and_uploads_assets(self):
        session = MagicMock()
        session.post.side_effect = [
            _make_response(
                201,
                json_data={
                    "id": 123,
                    "tag_name": "25-4T",
                    "draft": True,
                    "html_url": "https://github.com/jpoletti/eph-database/releases/tag/25-4T",
                    "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/123/assets{?name,label}",
                },
            ),
            _make_response(201, json_data={"name": "hogar_data.zip"}),
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            asset = Path(tmpdir) / "hogar_data.zip"
            asset.write_bytes(b"zip-bytes")

            result = publish_release(
                repo="jpoletti/eph-database",
                tag="25-4T",
                asset_paths=[asset],
                token="test-token",
                draft=True,
                session=session,
            )

        self.assertFalse(result["dry_run"])
        self.assertTrue(result["draft"])
        self.assertEqual(result["assets"], ["hogar_data.zip"])
        self.assertEqual(session.post.call_count, 2)
        session.patch.assert_not_called()

    def test_publish_release_uploads_in_memory_asset_buffers_and_resets_seek(self):
        captured_uploads: list[tuple[str, bytes, str]] = []
        create_payloads: list[dict] = []

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                create_payloads.append(kwargs["json"])
                return _make_response(
                    201,
                    json_data={
                        "id": 456,
                        "tag_name": "26-2T",
                        "draft": True,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/untagged-456",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/456/assets{?name,label}",
                    },
                )
            data = kwargs["data"]
            payload = data.read() if isinstance(data, io.BytesIO) else data
            captured_uploads.append(
                (
                    kwargs["params"]["name"],
                    payload,
                    kwargs["headers"]["Content-Type"],
                )
            )
            return _make_response(201, json_data={"name": kwargs["params"]["name"]})

        def fake_patch(url, **kwargs):
            return _make_response(
                200,
                json_data={
                    "id": 456,
                    "tag_name": "26-2T",
                    "draft": kwargs["json"]["draft"],
                    "html_url": "https://github.com/jpoletti/eph-database/releases/tag/26-2T",
                },
            )

        session = MagicMock()
        session.post.side_effect = fake_post
        session.patch.side_effect = fake_patch

        hogar_buf = io.BytesIO(b"hogar-zip-bytes")
        hogar_buf.seek(5)  # Non-zero initial cursor to verify seek(0) before upload
        ind_bytes = b"ind-zip-bytes"

        result = publish_release(
            repo="jpoletti/eph-database",
            tag="26-2T",
            asset_buffers={
                "hogar_data.zip": hogar_buf,
                "individual_data.zip": ind_bytes,
            },
            token="test-token",
            session=session,
        )

        self.assertFalse(result["dry_run"])
        self.assertFalse(result["draft"])
        self.assertEqual(create_payloads[0]["draft"], True)
        self.assertEqual(create_payloads[0]["make_latest"], "false")
        session.patch.assert_called_once()
        self.assertEqual(
            session.patch.call_args.kwargs["json"],
            {"draft": False, "make_latest": "true"},
        )
        self.assertEqual(
            result["assets"], ["hogar_data.zip", "individual_data.zip"]
        )
        self.assertEqual(
            captured_uploads,
            [
                ("hogar_data.zip", b"hogar-zip-bytes", "application/zip"),
                ("individual_data.zip", b"ind-zip-bytes", "application/zip"),
            ],
        )
        self.assertEqual(hogar_buf.tell(), 0)

    def test_publish_release_validates_assets(self):
        with self.assertRaises(ValueError):
            publish_release(repo="jpoletti/eph-database", tag="26-2T", dry_run=True)

        with self.assertRaises(ValueError):
            publish_release(
                repo="jpoletti/eph-database",
                tag="26-2T",
                asset_buffers={"hogar_data.zip": io.BytesIO()},
                dry_run=True,
            )

        with tempfile.TemporaryDirectory() as tmpdir:
            empty_asset = Path(tmpdir) / "empty.zip"
            empty_asset.write_bytes(b"")
            with self.assertRaises(ValueError):
                publish_release(
                    repo="jpoletti/eph-database",
                    tag="26-2T",
                    asset_paths=[empty_asset],
                    dry_run=True,
                )

            asset = Path(tmpdir) / "hogar_data.zip"
            asset.write_bytes(b"zip-bytes")
            with self.assertRaises(ValueError):
                publish_release(
                    repo="jpoletti/eph-database",
                    tag="26-2T",
                    asset_paths=[asset],
                    asset_buffers={"hogar_data.zip": io.BytesIO(b"dup")},
                    dry_run=True,
                )

    def test_build_release_tag_uses_date_suffix_for_revision_only_releases(self):
        q_latest = Quarter.parse("26-2T")
        q_rev = Quarter.parse("24-2T")
        self.assertEqual(
            build_release_tag(
                q_latest,
                has_new_quarters=False,
                revised_quarters=[q_rev],
                as_of=date(2026, 12, 25),
            ),
            "26-2T-20261225",
        )
        # When a new quarter is also added, use the new quarter code directly
        self.assertEqual(
            build_release_tag(
                Quarter.parse("26-3T"),
                has_new_quarters=True,
                revised_quarters=[q_rev],
                as_of=date(2026, 12, 25),
            ),
            "26-3T",
        )

    def test_build_release_notes_includes_revised_quarters(self):
        q_latest = Quarter.parse("26-2T")
        q_rev = Quarter.parse("24-2T")
        prev_fp = QuarterFingerprint(
            url=q_rev.indec_url(),
            etag='"old"',
            last_modified="Mon, 01 Jan 2025 00:00:00 GMT",
            content_length=100,
            zip_sha256="aaa",
            hogar_txt_sha256="bbb",
            individual_txt_sha256="ccc",
        )
        curr_fp = QuarterFingerprint(
            url=q_rev.indec_url(),
            etag='"new"',
            last_modified="Tue, 02 Jan 2025 00:00:00 GMT",
            content_length=105,
            zip_sha256="ddd",
            hogar_txt_sha256="eee",
            individual_txt_sha256="ccc",
        )
        rev = RevisedQuarter(
            quarter=q_rev,
            url=q_rev.indec_url(),
            reasons=("ETag changed", "hogar .txt SHA-256 changed"),
            previous=prev_fp,
            current=curr_fp,
        )
        notes = build_release_notes(
            [],
            revised={q_rev: rev},
            latest_quarter=q_latest,
        )
        self.assertIn("updated through **26-2T**", notes)
        self.assertIn("Revised quarter(s) (upstream INDEC corrections): 24-2T", notes)
        self.assertIn("### Upstream Revisions Replaced", notes)
        self.assertIn("hogar .txt SHA-256 changed", notes)


class TestManifestAndRevisionDetection(unittest.TestCase):
    def test_fingerprint_zip_and_manifest_round_trip(self):
        q1 = Quarter.parse("24-2T")
        q2 = Quarter.parse("24-1T")
        z1 = io.BytesIO(
            _make_indec_zip_bytes(
                hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH1;1;2024;2\n",
                ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH1;1;1;2024;2\n",
            )
        )
        fp1 = fingerprint_zip(
            z1,
            url=q1.indec_url(),
            etag='"abc:0"',
            last_modified="Wed, 26 Nov 2025 22:24:49 GMT",
            quarter=q1,
        )
        self.assertEqual(z1.tell(), 0)
        self.assertEqual(fp1.content_length, z1.getbuffer().nbytes)
        self.assertEqual(len(fp1.zip_sha256), 64)
        self.assertEqual(len(fp1.hogar_txt_sha256), 64)
        self.assertEqual(len(fp1.individual_txt_sha256), 64)

        fp2 = QuarterFingerprint(
            url=q2.indec_url(),
            etag='"def:0"',
            last_modified="Mon, 01 Jul 2024 12:00:00 GMT",
            content_length=123,
            zip_sha256="1" * 64,
            hogar_txt_sha256="2" * 64,
            individual_txt_sha256="3" * 64,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest_path = Path(tmpdir) / "quarters_manifest.json"
            self.assertEqual(read_manifest(manifest_path), {})

            write_manifest({q1: fp1, q2: fp2}, manifest_path)
            loaded = read_manifest(manifest_path)

        # Sorted chronologically on write and read
        self.assertEqual(list(loaded.keys()), [q2, q1])
        self.assertEqual(loaded[q1], fp1)
        self.assertEqual(loaded[q2], fp2)

    def test_check_for_revisions_handles_304_metadata_refresh_and_real_revision(self):
        q_unchanged = Quarter.parse("24-1T")
        q_meta_only = Quarter.parse("24-2T")
        q_revised = Quarter.parse("24-3T")
        q_error = Quarter.parse("24-4T")

        meta_zip_bytes = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH2;1;2024;2\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH2;1;1;2024;2\n",
        )
        orig_rev_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH3;1;2024;3;100\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH3;1;1;2024;3\n",
        )
        updated_rev_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH3;1;2024;3;999\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH3;1;1;2024;3\n",
        )

        fp_unchanged = fingerprint_zip(
            io.BytesIO(meta_zip_bytes),
            url=q_unchanged.indec_url(),
            etag='"e1:0"',
            last_modified="Mon, 01 Jan 2024 00:00:00 GMT",
            quarter=q_unchanged,
        )
        fp_meta = fingerprint_zip(
            io.BytesIO(meta_zip_bytes),
            url=q_meta_only.indec_url(),
            etag='"e2-old:0"',
            last_modified="Mon, 01 Apr 2024 00:00:00 GMT",
            quarter=q_meta_only,
        )
        fp_rev = fingerprint_zip(
            io.BytesIO(orig_rev_zip),
            url=q_revised.indec_url(),
            etag='"e3-old:0"',
            last_modified="Mon, 01 Jul 2024 00:00:00 GMT",
            quarter=q_revised,
        )
        fp_err = fingerprint_zip(
            io.BytesIO(meta_zip_bytes),
            url=q_error.indec_url(),
            etag='"e4:0"',
            last_modified="Mon, 01 Oct 2024 00:00:00 GMT",
            quarter=q_error,
        )

        manifest = {
            q_unchanged: fp_unchanged,
            q_meta_only: fp_meta,
            q_revised: fp_rev,
            q_error: fp_err,
        }

        def fake_head(url, **kwargs):
            req_headers = kwargs.get("headers", {})
            if url == q_unchanged.indec_url():
                self.assertEqual(req_headers.get("If-None-Match"), '"e1:0"')
                return _make_response(304, headers={"ETag": '"e1:0"'})
            if url == q_meta_only.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/x-zip-compressed",
                        "ETag": '"e2-new:0"',
                        "Last-Modified": "Tue, 02 Apr 2024 00:00:00 GMT",
                        "Content-Length": str(len(meta_zip_bytes)),
                    },
                )
            if url == q_revised.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/x-zip-compressed",
                        "ETag": '"e3-new:0"',
                        "Last-Modified": "Wed, 26 Nov 2025 22:24:49 GMT",
                        "Content-Length": str(len(updated_rev_zip)),
                    },
                )
            raise requests.exceptions.ConnectionError("timeout")

        def fake_get(url, **kwargs):
            if url == q_meta_only.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/x-zip-compressed",
                        "ETag": '"e2-new:0"',
                        "Last-Modified": "Tue, 02 Apr 2024 00:00:00 GMT",
                        "Content-Length": str(len(meta_zip_bytes)),
                    },
                    content=meta_zip_bytes,
                )
            if url == q_revised.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/x-zip-compressed",
                        "ETag": '"e3-new:0"',
                        "Last-Modified": "Wed, 26 Nov 2025 22:24:49 GMT",
                        "Content-Length": str(len(updated_rev_zip)),
                    },
                    content=updated_rev_zip,
                )
            return _make_response(404)

        session = MagicMock()
        session.head.side_effect = fake_head
        session.get.side_effect = fake_get

        result = check_for_revisions(manifest, session=session)

        self.assertEqual(result.checked_count, 4)
        self.assertEqual(result.unchanged_count, 2)  # q_unchanged + q_meta_only
        self.assertEqual(list(result.metadata_refreshed.keys()), [q_meta_only])
        self.assertEqual(result.metadata_refreshed[q_meta_only].etag, '"e2-new:0"')
        self.assertEqual(list(result.revised.keys()), [q_revised])
        self.assertIn(q_revised, result.downloaded_zips)
        self.assertIn(q_error, result.failed_checks)
        self.assertEqual(session.get.call_count, 2)  # never downloaded q_unchanged

    def test_populate_manifest_streams_one_quarter_at_a_time(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")
        z1 = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH1;1;2024;1\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH1;1;1;2024;1\n",
        )
        z2 = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH2;1;2024;2\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH2;1;1;2024;2\n",
        )

        def fake_get(url, **kwargs):
            if url == q1.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/zip",
                        "ETag": '"q1:0"',
                        "Last-Modified": "Mon, 01 Jul 2024 00:00:00 GMT",
                    },
                    content=z1,
                )
            if url == q2.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/zip",
                        "ETag": '"q2:0"',
                        "Last-Modified": "Tue, 01 Oct 2024 00:00:00 GMT",
                    },
                    content=z2,
                )
            return _make_response(404)

        session = MagicMock()
        session.get.side_effect = fake_get

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest_path = Path(tmpdir) / "quarters_manifest.json"
            manifest = populate_manifest(
                q2,
                start_quarter=q1,
                manifest_path=manifest_path,
                use_catalog=False,
                delay=0.0,
                session=session,
            )
            reloaded = read_manifest(manifest_path)

        self.assertEqual(list(manifest.keys()), [q1, q2])
        self.assertEqual(reloaded, manifest)
        self.assertEqual(reloaded[q1].etag, '"q1:0"')
        self.assertEqual(reloaded[q2].etag, '"q2:0"')

    def test_check_for_revisions_records_bad_zip_file_in_failed_checks(self):
        q = Quarter.parse("24-2T")
        orig_zip = _make_indec_zip_bytes()
        fp = fingerprint_zip(
            io.BytesIO(orig_zip),
            url=q.indec_url(),
            etag='"old:0"',
            quarter=q,
        )
        session = MagicMock()
        session.head.return_value = _make_response(
            200,
            headers={
                "Content-Type": "application/zip",
                "ETag": '"new:0"',
            },
        )
        session.get.return_value = _make_response(
            200,
            headers={"Content-Type": "application/zip", "ETag": '"new:0"'},
            content=b"truncated-not-a-zip",
        )

        result = check_for_revisions({q: fp}, session=session)
        self.assertEqual(result.checked_count, 1)
        self.assertEqual(result.revised, {})
        self.assertIn(q, result.failed_checks)
        self.assertIn("Confirmation download failed", result.failed_checks[q])


class TestSurgicalMergeAndRevisionPipeline(unittest.TestCase):
    def test_merge_dataframe_replaces_only_revised_quarter_and_preserves_order(self):
        old_csv = io.BytesIO(
            (
                "CODUSU,NRO_HOGAR,ANO4,TRIMESTRE,ITF\n"
                "H1,1,2024,1,100\n"
                "H2,1,2024,2,200\n"
                "H3,1,2024,3,300\n"
            ).encode("utf-8")
        )
        base_df = read_eph_table(
            old_csv,
            schema=HOGAR_SCHEMA,
            separator=",",
            decimal_comma=False,
        )
        revised_q2 = pl.DataFrame(
            {
                "CODUSU": ["H2_REV", "H2_NEW"],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([2, 2], dtype=pl.Int8),
                "ITF": pl.Series([250, 275], dtype=pl.Int64),
            }
        )

        merged = merge_dataframe(
            base_df,
            [revised_q2],
            schema=HOGAR_SCHEMA,
            replace_quarters=[Quarter.parse("24-2T")],
        )

        self.assertEqual(merged["CODUSU"].to_list(), ["H1", "H2_REV", "H2_NEW", "H3"])
        self.assertEqual(merged["TRIMESTRE"].to_list(), [1, 2, 2, 3])
        self.assertEqual(merged["ITF"].to_list(), [100, 250, 275, 300])

        dropped = drop_quarters(merged, [Quarter.parse("24-2T")])
        self.assertEqual(dropped["CODUSU"].to_list(), ["H1", "H3"])

    def test_run_pipeline_handles_revision_only_end_to_end(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        # Existing GitHub Release ZIPs containing 24-1T and old 24-2T
        old_hogar_df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2_OLD"],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1, 2], dtype=pl.Int8),
                "ITF": pl.Series([100, 200], dtype=pl.Int64),
            }
        )
        old_ind_df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2_OLD"],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1, 2], dtype=pl.Int8),
                "P47T": pl.Series([100, 200], dtype=pl.Int64),
            }
        )
        rel_hogar_bytes = dataframe_to_zip_bytes(old_hogar_df, "hogar_data.csv").getvalue()
        rel_ind_bytes = dataframe_to_zip_bytes(old_ind_df, "individual_data.csv").getvalue()

        q1_orig_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH1;1;2024;1;100\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH1;1;1;2024;1;100\n",
        )
        q2_orig_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH2_OLD;1;2024;2;200\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH2_OLD;1;1;2024;2;200\n",
        )
        q2_revised_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH2_FIXED;1;2024;2;999\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH2_FIXED;1;1;2024;2;999\n",
        )

        fp1 = fingerprint_zip(
            io.BytesIO(q1_orig_zip),
            url=q1.indec_url(),
            etag='"q1:0"',
            last_modified="Mon, 01 Jul 2024 00:00:00 GMT",
            quarter=q1,
        )
        fp2 = fingerprint_zip(
            io.BytesIO(q2_orig_zip),
            url=q2.indec_url(),
            etag='"q2-old:0"',
            last_modified="Tue, 01 Oct 2024 00:00:00 GMT",
            quarter=q2,
        )

        posted_tags: list[str] = []

        def fake_head(url, **kwargs):
            if url == q1.indec_url():
                return _make_response(304, headers={"ETag": '"q1:0"'})
            if url == q2.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/x-zip-compressed",
                        "ETag": '"q2-new:0"',
                        "Last-Modified": "Wed, 26 Nov 2025 22:24:49 GMT",
                        "Content-Length": str(len(q2_revised_zip)),
                    },
                )
            return _make_response(404)

        def fake_get(url, **kwargs):
            if url == q2.indec_url():
                return _make_response(
                    200,
                    headers={
                        "Content-Type": "application/x-zip-compressed",
                        "ETag": '"q2-new:0"',
                        "Last-Modified": "Wed, 26 Nov 2025 22:24:49 GMT",
                        "Content-Length": str(len(q2_revised_zip)),
                    },
                    content=q2_revised_zip,
                )
            if url.endswith("/hogar_data.zip"):
                return _make_response(200, content=rel_hogar_bytes)
            if url.endswith("/individual_data.zip"):
                return _make_response(200, content=rel_ind_bytes)
            return _make_response(404)

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                posted_tags.append(kwargs["json"]["tag_name"])
                return _make_response(
                    201,
                    json_data={
                        "id": 999,
                        "tag_name": kwargs["json"]["tag_name"],
                        "draft": False,
                        "html_url": f"https://github.com/jpoletti/eph-database/releases/tag/{kwargs['json']['tag_name']}",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/999/assets{?name,label}",
                    },
                )
            return _make_response(201, json_data={"name": kwargs["params"]["name"]})

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = fake_head
        mock_session.get.side_effect = fake_get
        mock_session.post.side_effect = fake_post
        mock_session.patch.side_effect = lambda url, **kwargs: _make_response(
            200,
            json_data={
                "id": 999,
                "tag_name": posted_tags[-1],
                "draft": False,
                "html_url": f"https://github.com/jpoletti/eph-database/releases/tag/{posted_tags[-1]}",
            },
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            manifest_file = tmp / "quarters_manifest.json"
            hogar_zip = tmp / "hogar_data.zip"
            ind_zip = tmp / "individual_data.zip"
            hogar_parquet = tmp / "hogar_data.parquet"
            ind_parquet = tmp / "individual_data.parquet"
            checksums_file = tmp / "SHA256SUMS.txt"
            metadata_file = tmp / "metadata.json"

            state_file.write_text("24-2T", encoding="utf-8")
            write_manifest({q1: fp1, q2: fp2}, manifest_file)

            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=manifest_file,
                hogar_zip=hogar_zip,
                hogar_parquet=hogar_parquet,
                individual_zip=ind_zip,
                individual_parquet=ind_parquet,
                checksums_file=checksums_file,
                metadata_file=metadata_file,
                lookahead_quarters=1,
                min_hogar_rows=1,
                min_individual_rows=1,
            )

            with (
                patch("eph_database.pipeline.build_http_session", return_value=mock_session),
                patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}),
            ):
                result_quarter = run_pipeline(cfg)

            self.assertEqual(result_quarter, q2)
            self.assertEqual(len(posted_tags), 1)
            self.assertRegex(posted_tags[0], r"^24-2T-\d{8}$")
            self.assertEqual(state_file.read_text(encoding="utf-8"), "24-2T")

            updated_manifest = read_manifest(manifest_file)
            self.assertEqual(updated_manifest[q1], fp1)
            self.assertEqual(updated_manifest[q2].etag, '"q2-new:0"')
            self.assertNotEqual(
                updated_manifest[q2].hogar_txt_sha256, fp2.hogar_txt_sha256
            )

            with zipfile.ZipFile(hogar_zip, "r") as zf:
                merged_hogar = pl.read_csv(io.BytesIO(zf.read("hogar_data.csv")))
            self.assertEqual(merged_hogar["CODUSU"].to_list(), ["H1", "H2_FIXED"])
            self.assertEqual(merged_hogar["ITF"].to_list(), [100, 999])

            merged_hogar_pq = pl.read_parquet(hogar_parquet)
            self.assertEqual(merged_hogar_pq["CODUSU"].to_list(), ["H1", "H2_FIXED"])
            self.assertEqual(merged_hogar_pq["ITF"].to_list(), [100, 999])
            self.assertTrue(checksums_file.is_file())
            self.assertTrue(metadata_file.is_file())
            meta = json.loads(metadata_file.read_text(encoding="utf-8"))
            self.assertEqual(meta["release_type"], "revision")
            self.assertEqual(meta["revised_quarters"], ["24-2T"])
            self.assertEqual(meta["datasets"]["hogar"]["row_count"], 2)

    def test_format_step_summary_renders_revision_only_table(self):
        last_known = Quarter.parse("26-2T")
        q_rev = Quarter.parse("24-2T")
        discovery = DiscoveryResult(
            discovered={},
            catalog_succeeded=True,
            catalog_count=41,
            catalog_latest=last_known,
            probed_quarters=[Quarter.parse("26-3T")],
        )
        fp = QuarterFingerprint(
            url=q_rev.indec_url(),
            zip_sha256="a",
            hogar_txt_sha256="b",
            individual_txt_sha256="c",
        )
        revisions = RevisionCheckResult(
            checked_count=41,
            unchanged_count=40,
            revised={
                q_rev: RevisedQuarter(
                    quarter=q_rev,
                    url=q_rev.indec_url(),
                    reasons=("Last-Modified changed", "hogar .txt SHA-256 changed"),
                    previous=fp,
                    current=fp,
                )
            },
        )
        md = format_step_summary(last_known, discovery, revisions=revisions)
        self.assertIn("Found 1 revised quarter(s)", md)
        self.assertIn("Upstream Revisions Detected", md)
        self.assertIn("`24-2T`", md)
        self.assertIn("41 tracked quarter(s) checked, 1 revised", md)


class TestParquetAssetsFallbackAndRebuild(unittest.TestCase):
    def test_download_release_parquet_validates_status_and_magic_bytes(self):
        session = MagicMock()
        session.get.return_value = _make_response(404)
        with self.assertRaises(RuntimeError):
            download_release_parquet("hogar_data.parquet", session=session)

        session.get.return_value = _make_response(
            200, content=b"<html>Not Found</html>"
        )
        with self.assertRaises(ValueError):
            download_release_parquet("hogar_data.parquet", session=session)

        df = pl.DataFrame({"CODUSU": ["H1"], "ANO4": pl.Series([2025], dtype=pl.Int16)})
        pq_bytes = dataframe_to_parquet_bytes(df).getvalue()
        session.get.return_value = _make_response(200, content=pq_bytes)
        buf = download_release_parquet("hogar_data.parquet", session=session)
        self.assertEqual(buf.getvalue(), pq_bytes)

    def test_guess_content_type_and_publish_release_headers(self):
        self.assertEqual(
            guess_asset_content_type("hogar_data.parquet"),
            "application/vnd.apache.parquet",
        )
        self.assertEqual(guess_asset_content_type("hogar_data.zip"), "application/zip")
        self.assertEqual(guess_asset_content_type("metadata.json"), "application/json")
        self.assertEqual(
            guess_asset_content_type("SHA256SUMS.txt"), "text/plain; charset=utf-8"
        )

        captured_types: dict[str, str] = {}

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                return _make_response(
                    201,
                    json_data={
                        "id": 77,
                        "tag_name": "26-2T-20261225",
                        "draft": False,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/26-2T-20261225",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/77/assets{?name,label}",
                    },
                )
            captured_types[kwargs["params"]["name"]] = kwargs["headers"]["Content-Type"]
            return _make_response(201, json_data={"name": kwargs["params"]["name"]})

        session = MagicMock()
        session.post.side_effect = fake_post
        session.patch.return_value = _make_response(
            200,
            json_data={
                "id": 77,
                "tag_name": "26-2T-20261225",
                "draft": False,
                "html_url": "https://github.com/jpoletti/eph-database/releases/tag/26-2T-20261225",
            },
        )

        publish_release(
            repo="jpoletti/eph-database",
            tag="26-2T-20261225",
            asset_buffers={
                "hogar_data.parquet": b"PAR1dataPAR1",
                "hogar_data.zip": b"PK\x05\x06",
                "SHA256SUMS.txt": b"abc  hogar_data.parquet\n",
                "metadata.json": b"{}\n",
            },
            token="test-token",
            session=session,
        )
        self.assertEqual(
            captured_types,
            {
                "hogar_data.parquet": "application/vnd.apache.parquet",
                "hogar_data.zip": "application/zip",
                "SHA256SUMS.txt": "text/plain; charset=utf-8",
                "metadata.json": "application/json",
            },
        )

    def test_summarize_dataset_checksums_and_metadata_builders(self):
        df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2", "H3"],
                "ANO4": pl.Series([2024, 2024, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4, 1], dtype=pl.Int8),
                "DECIFR": ["04", "00", "10"],
            }
        )
        summary = summarize_dataset(df, dataset="hogar")
        self.assertEqual(summary.row_count, 3)
        self.assertEqual(summary.column_count, 4)
        self.assertEqual(summary.quarters, ("24-4T", "25-1T"))
        self.assertEqual(summary.rows_per_quarter, {"24-4T": 2, "25-1T": 1})
        self.assertEqual(summary.schema["DECIFR"], "String")

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            f1 = tmp / "hogar_data.parquet"
            f2 = tmp / "hogar_data.zip"
            f1.write_bytes(b"parquet-content")
            f2.write_bytes(b"zip-content")

            sums_path, infos = write_sha256sums([f2, f1], tmp / "SHA256SUMS.txt")
            text = sums_path.read_text(encoding="utf-8")
            self.assertEqual(text, build_sha256sums(infos))
            lines = text.strip().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertTrue(lines[0].endswith("  hogar_data.parquet"))
            self.assertTrue(lines[1].endswith("  hogar_data.zip"))

            meta = build_release_metadata(
                repo="jpoletti/eph-database",
                tag="25-1T",
                latest_quarter=Quarter.parse("25-1T"),
                datasets={"hogar": summary},
                assets=infos,
                new_quarters=[Quarter.parse("25-1T")],
                generated_at=datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC),
            )
            self.assertEqual(meta["schema_version"], 1)
            self.assertEqual(meta["release_type"], "update")
            self.assertEqual(meta["generated_at_utc"], "2026-12-25T12:00:00Z")
            self.assertEqual(meta["quarters_covered"], ["24-4T", "25-1T"])
            self.assertEqual(meta["newly_added_quarters"], ["25-1T"])
            self.assertEqual(len(meta["assets"]), 2)

        self.assertEqual(
            build_rebuild_release_tag(
                Quarter.parse("26-2T"), as_of=date(2026, 12, 25)
            ),
            "26-2T-20261225",
        )
        self.assertEqual(
            build_rebuild_release_tag(
                Quarter.parse("26-2T"), tag_override="26-2T-parquet"
            ),
            "26-2T-parquet",
        )

    def test_run_pipeline_prefers_parquet_and_skips_legacy_zip_downloads(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        prev_hogar = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1], dtype=pl.Int8),
                "DECIFR": ["04"],
                "ITF": pl.Series([100], dtype=pl.Int64),
            }
        )
        prev_ind = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1], dtype=pl.Int8),
                "P47T": pl.Series([100], dtype=pl.Int64),
            }
        )
        prev_hogar_pq = dataframe_to_parquet_bytes(prev_hogar).getvalue()
        prev_ind_pq = dataframe_to_parquet_bytes(prev_ind).getvalue()

        q2_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;DECIFR;ITF\nH2;1;2024;2;08;250\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH2;1;1;2024;2;250\n",
        )

        requested_urls: list[str] = []
        uploaded_assets: list[str] = []

        def fake_head(url, **kwargs):
            if url == q2.indec_url():
                return _make_response(200, headers={"Content-Type": "application/zip"})
            return _make_response(404)

        def fake_get(url, **kwargs):
            requested_urls.append(url)
            if url == q2.indec_url():
                return _make_response(
                    200, headers={"Content-Type": "application/zip"}, content=q2_zip
                )
            if url.endswith("/hogar_data.parquet"):
                return _make_response(200, content=prev_hogar_pq)
            if url.endswith("/individual_data.parquet"):
                return _make_response(200, content=prev_ind_pq)
            return _make_response(404)

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                return _make_response(
                    201,
                    json_data={
                        "id": 101,
                        "tag_name": kwargs["json"]["tag_name"],
                        "draft": False,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/24-2T",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/101/assets{?name,label}",
                    },
                )
            uploaded_assets.append(kwargs["params"]["name"])
            return _make_response(201, json_data={"name": kwargs["params"]["name"]})

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = fake_head
        mock_session.get.side_effect = fake_get
        mock_session.post.side_effect = fake_post
        mock_session.patch.return_value = _make_response(
            200,
            json_data={
                "id": 101,
                "tag_name": "24-2T",
                "draft": False,
                "html_url": "https://github.com/jpoletti/eph-database/releases/tag/24-2T",
            },
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            manifest_file = tmp / "quarters_manifest.json"
            summary_file = tmp / "step_summary.md"
            state_file.write_text(q1.code, encoding="utf-8")

            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=manifest_file,
                hogar_zip=tmp / "hogar_data.zip",
                hogar_parquet=tmp / "hogar_data.parquet",
                individual_zip=tmp / "individual_data.zip",
                individual_parquet=tmp / "individual_data.parquet",
                checksums_file=tmp / "SHA256SUMS.txt",
                metadata_file=tmp / "metadata.json",
                lookahead_quarters=1,
                min_hogar_rows=1,
                min_individual_rows=1,
            )

            stdout_buf = io.StringIO()
            with (
                patch("eph_database.pipeline.build_http_session", return_value=mock_session),
                patch.dict(
                    os.environ,
                    {
                        "GITHUB_TOKEN": "test-token",
                        "GITHUB_ACTIONS": "true",
                        "GITHUB_STEP_SUMMARY": str(summary_file),
                    },
                ),
                redirect_stdout(stdout_buf),
            ):
                result_q = run_pipeline(cfg, check_revisions=False)

            self.assertEqual(result_q, q2)
            self.assertFalse(
                any(u.endswith("/hogar_data.zip") or u.endswith("/individual_data.zip") for u in requested_urls)
            )
            self.assertEqual(
                set(uploaded_assets),
                {
                    "hogar_data.parquet",
                    "hogar_data.zip",
                    "individual_data.parquet",
                    "individual_data.zip",
                    "SHA256SUMS.txt",
                    "metadata.json",
                },
            )
            self.assertNotIn("Parquet Fallback", stdout_buf.getvalue())
            summary_md = summary_file.read_text(encoding="utf-8")
            self.assertNotIn("fell back to legacy CSV ZIP", summary_md)
            self.assertIn("### Release Assets", summary_md)

            merged_hogar = pl.read_parquet(cfg.hogar_parquet)
            self.assertEqual(merged_hogar["DECIFR"].to_list(), ["04", "08"])

    def test_run_pipeline_emits_warning_notifications_on_parquet_fallback(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        old_hogar_df = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1], dtype=pl.Int8),
                "ITF": pl.Series([100], dtype=pl.Int64),
            }
        )
        old_ind_df = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1], dtype=pl.Int8),
                "P47T": pl.Series([100], dtype=pl.Int64),
            }
        )
        rel_hogar_zip = dataframe_to_zip_bytes(old_hogar_df, "hogar_data.csv").getvalue()
        rel_ind_zip = dataframe_to_zip_bytes(old_ind_df, "individual_data.csv").getvalue()
        q2_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH2;1;2024;2;250\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH2;1;1;2024;2;250\n",
        )

        def fake_head(url, **kwargs):
            if url == q2.indec_url():
                return _make_response(200, headers={"Content-Type": "application/zip"})
            return _make_response(404)

        def fake_get(url, **kwargs):
            if url == q2.indec_url():
                return _make_response(
                    200, headers={"Content-Type": "application/zip"}, content=q2_zip
                )
            if url.endswith("/hogar_data.parquet"):
                return _make_response(404)
            if url.endswith("/individual_data.parquet"):
                return _make_response(200, content=b"not-a-parquet")
            if url.endswith("/hogar_data.zip"):
                return _make_response(200, content=rel_hogar_zip)
            if url.endswith("/individual_data.zip"):
                return _make_response(200, content=rel_ind_zip)
            return _make_response(404)

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = fake_head
        mock_session.get.side_effect = fake_get

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            manifest_file = tmp / "quarters_manifest.json"
            summary_file = tmp / "step_summary.md"
            state_file.write_text(q1.code, encoding="utf-8")

            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=manifest_file,
                hogar_zip=tmp / "hogar_data.zip",
                hogar_parquet=tmp / "hogar_data.parquet",
                individual_zip=tmp / "individual_data.zip",
                individual_parquet=tmp / "individual_data.parquet",
                checksums_file=tmp / "SHA256SUMS.txt",
                metadata_file=tmp / "metadata.json",
                lookahead_quarters=1,
                min_hogar_rows=1,
                min_individual_rows=1,
            )

            stdout_buf = io.StringIO()
            with (
                patch("eph_database.pipeline.build_http_session", return_value=mock_session),
                patch.dict(
                    os.environ,
                    {
                        "GITHUB_ACTIONS": "true",
                        "GITHUB_STEP_SUMMARY": str(summary_file),
                    },
                ),
                self.assertLogs("eph_database.pipeline", level=logging.WARNING) as log_cm,
                redirect_stdout(stdout_buf),
            ):
                result_q = run_pipeline(
                    cfg, skip_upload=True, check_revisions=False
                )

            self.assertEqual(result_q, q2)
            logs = "\n".join(log_cm.output)
            self.assertIn("hogar_data.parquet", logs)
            self.assertIn("individual_data.parquet", logs)

            annotations = stdout_buf.getvalue()
            self.assertIn("::warning title=Parquet Fallback (hogar)::", annotations)
            self.assertIn("::warning title=Parquet Fallback (individual)::", annotations)

            summary_md = summary_file.read_text(encoding="utf-8")
            self.assertIn("fell back to legacy CSV ZIP", summary_md)
            self.assertIn("`hogar_data.parquet` (hogar)", summary_md)
            self.assertIn("`individual_data.parquet` (individual)", summary_md)

    def test_format_step_summary_renders_parquet_fallback_warning(self):
        last_known = Quarter.parse("26-2T")
        q = Quarter.parse("26-3T")
        discovery = DiscoveryResult(
            discovered={
                q: DiscoveredQuarter(
                    quarter=q,
                    url=q.indec_url(),
                    layer="catalog",
                )
            },
            catalog_succeeded=True,
            catalog_count=42,
            catalog_latest=q,
        )
        md = format_step_summary(
            last_known,
            discovery,
            parquet_fallbacks=[
                ParquetFallbackEvent(
                    dataset="hogar",
                    asset_name="hogar_data.parquet",
                    reason="HTTP 404",
                )
            ],
        )
        self.assertIn("fell back to legacy CSV ZIP", md)
        self.assertIn("`hogar_data.parquet` (hogar): HTTP 404", md)

    def test_run_rebuild_builds_all_six_assets_and_updates_manifest(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")
        z1 = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;DECIFR;ITF\nH1;1;2024;1;04;100\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH1;1;1;2024;1;100\n",
        )
        z2 = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;DECIFR;ITF\nH2;1;2024;2;09;200\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH2;1;1;2024;2;200\n",
        )

        posted_tags: list[str] = []
        uploaded_assets: list[str] = []

        def fake_get(url, **kwargs):
            if url == q1.indec_url():
                return _make_response(
                    200,
                    headers={"Content-Type": "application/zip", "ETag": '"q1"'},
                    content=z1,
                )
            if url == q2.indec_url():
                return _make_response(
                    200,
                    headers={"Content-Type": "application/zip", "ETag": '"q2"'},
                    content=z2,
                )
            return _make_response(404)

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                posted_tags.append(kwargs["json"]["tag_name"])
                return _make_response(
                    201,
                    json_data={
                        "id": 500,
                        "tag_name": kwargs["json"]["tag_name"],
                        "draft": False,
                        "html_url": f"https://github.com/jpoletti/eph-database/releases/tag/{kwargs['json']['tag_name']}",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/500/assets{?name,label}",
                    },
                )
            uploaded_assets.append(kwargs["params"]["name"])
            return _make_response(201, json_data={"name": kwargs["params"]["name"]})

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.get.side_effect = fake_get
        mock_session.post.side_effect = fake_post
        mock_session.patch.side_effect = lambda url, **kwargs: _make_response(
            200,
            json_data={
                "id": 500,
                "tag_name": posted_tags[-1],
                "draft": False,
                "html_url": f"https://github.com/jpoletti/eph-database/releases/tag/{posted_tags[-1]}",
            },
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            manifest_file = tmp / "quarters_manifest.json"
            state_file.write_text("24-2T", encoding="utf-8")

            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=manifest_file,
                hogar_zip=tmp / "hogar_data.zip",
                hogar_parquet=tmp / "hogar_data.parquet",
                individual_zip=tmp / "individual_data.zip",
                individual_parquet=tmp / "individual_data.parquet",
                checksums_file=tmp / "SHA256SUMS.txt",
                metadata_file=tmp / "metadata.json",
                min_hogar_rows=1,
                min_individual_rows=1,
            )

            with (
                patch("eph_database.pipeline.build_http_session", return_value=mock_session),
                patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}),
            ):
                end_q = run_rebuild(
                    cfg,
                    start_quarter="24-1T",
                    end_quarter="24-2T",
                    delay=0.0,
                )

            self.assertEqual(end_q, q2)
            self.assertEqual(len(posted_tags), 1)
            self.assertRegex(posted_tags[0], r"^24-2T-\d{8}$")
            self.assertEqual(
                set(uploaded_assets),
                {
                    "hogar_data.parquet",
                    "hogar_data.zip",
                    "individual_data.parquet",
                    "individual_data.zip",
                    "SHA256SUMS.txt",
                    "metadata.json",
                },
            )
            rebuilt_manifest = read_manifest(manifest_file)
            self.assertEqual(list(rebuilt_manifest.keys()), [q1, q2])

            hogar_pq = pl.read_parquet(cfg.hogar_parquet)
            self.assertEqual(hogar_pq["DECIFR"].to_list(), ["04", "09"])

            meta = json.loads(cfg.metadata_file.read_text(encoding="utf-8"))
            self.assertEqual(meta["release_type"], "rebuild")
            self.assertEqual(meta["quarters_covered"], ["24-1T", "24-2T"])
            self.assertEqual(len(meta["assets"]), 4)
            self.assertEqual(set(meta["indec_sources"].keys()), {"24-1T", "24-2T"})


class TestActionsReliabilityAndHardening(unittest.TestCase):
    def test_build_http_session_configures_retry_adapter(self):
        session = build_http_session(total_retries=4, backoff_factor=0.5)
        try:
            for prefix in ("https://", "http://"):
                adapter = session.get_adapter(prefix)
                retry = adapter.max_retries
                self.assertEqual(retry.total, 4)
                self.assertEqual(retry.backoff_factor, 0.5)
                self.assertEqual(
                    tuple(retry.status_forcelist), DEFAULT_RETRY_STATUS_CODES
                )
                self.assertFalse(retry.raise_on_status)
                self.assertIn("GET", retry.allowed_methods)
                self.assertIn("HEAD", retry.allowed_methods)
                self.assertNotIn("POST", retry.allowed_methods)
        finally:
            session.close()

    def test_publish_release_deletes_incomplete_draft_when_upload_fails(self):
        post_calls: list[str] = []

        def fake_post(url, **kwargs):
            post_calls.append(url)
            if url.endswith("/releases"):
                return _make_response(
                    201,
                    json_data={
                        "id": 888,
                        "tag_name": "26-3T",
                        "draft": True,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/untagged-888",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/888/assets{?name,label}",
                    },
                )
            if kwargs["params"]["name"] == "hogar_data.parquet":
                return _make_response(201, json_data={"name": "hogar_data.parquet"})
            return _make_response(400, text="Bad Request")

        session = MagicMock()
        session.post.side_effect = fake_post
        session.delete.return_value = _make_response(204)

        with self.assertRaises(RuntimeError):
            publish_release(
                repo="jpoletti/eph-database",
                tag="26-3T",
                asset_buffers={
                    "hogar_data.parquet": b"PAR1okPAR1",
                    "individual_data.parquet": b"PAR1failPAR1",
                },
                token="test-token",
                session=session,
                upload_retries=1,
                retry_backoff=0.0,
            )

        session.patch.assert_not_called()
        session.delete.assert_called_once()
        self.assertTrue(
            session.delete.call_args.args[0].endswith("/releases/888")
        )

    def test_publish_release_retries_upload_with_buffer_rewind_and_422_cleanup(self):
        seen_payloads: list[bytes] = []
        attempt_counter = {"n": 0}

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                return _make_response(
                    201,
                    json_data={
                        "id": 901,
                        "tag_name": "26-3T",
                        "draft": True,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/untagged-901",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/901/assets{?name,label}",
                    },
                )
            attempt_counter["n"] += 1
            buf = kwargs["data"]
            seen_payloads.append(buf.read() if isinstance(buf, io.BytesIO) else buf)
            if attempt_counter["n"] == 1:
                raise requests.exceptions.ConnectionError("reset by peer")
            if attempt_counter["n"] == 2:
                return _make_response(422, text="already_exists")
            if attempt_counter["n"] == 3:
                return _make_response(503, text="service unavailable")
            return _make_response(201, json_data={"name": "hogar_data.parquet"})

        session = MagicMock()
        session.post.side_effect = fake_post
        session.get.return_value = _make_response(
            200, json_data=[{"id": 55, "name": "hogar_data.parquet"}]
        )
        session.delete.return_value = _make_response(204)
        session.patch.return_value = _make_response(
            200,
            json_data={
                "id": 901,
                "tag_name": "26-3T",
                "draft": False,
                "html_url": "https://github.com/jpoletti/eph-database/releases/tag/26-3T",
            },
        )

        buf = io.BytesIO(b"PAR1fullpayloadPAR1")
        result = publish_release(
            repo="jpoletti/eph-database",
            tag="26-3T",
            asset_buffers={"hogar_data.parquet": buf},
            token="test-token",
            session=session,
            upload_retries=4,
            retry_backoff=0.0,
        )

        self.assertEqual(result["assets"], ["hogar_data.parquet"])
        self.assertFalse(result["draft"])
        self.assertEqual(seen_payloads, [b"PAR1fullpayloadPAR1"] * 4)
        self.assertEqual(buf.tell(), 0)
        session.delete.assert_called_once()
        self.assertTrue(
            session.delete.call_args.args[0].endswith("/releases/assets/55")
        )
        session.patch.assert_called_once()

    def test_publish_release_retries_draft_creation_and_publish_patch(self):
        post_create_calls = {"n": 0}
        patch_calls = {"n": 0}

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                post_create_calls["n"] += 1
                if post_create_calls["n"] == 1:
                    return _make_response(503, text="service unavailable")
                return _make_response(
                    201,
                    json_data={
                        "id": 902,
                        "tag_name": "26-3T",
                        "draft": True,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/untagged-902",
                        "upload_url": "https://uploads.github.com/repos/jpoletti/eph-database/releases/902/assets{?name,label}",
                    },
                )
            return _make_response(201, json_data={"name": kwargs["params"]["name"]})

        def fake_patch(url, **kwargs):
            patch_calls["n"] += 1
            if patch_calls["n"] == 1:
                raise requests.exceptions.ConnectionError("transient drop")
            if patch_calls["n"] == 2:
                return _make_response(502, text="bad gateway")
            return _make_response(
                200,
                json_data={
                    "id": 902,
                    "tag_name": "26-3T",
                    "draft": False,
                    "html_url": "https://github.com/jpoletti/eph-database/releases/tag/26-3T",
                },
            )

        session = MagicMock()
        session.post.side_effect = fake_post
        session.patch.side_effect = fake_patch

        result = publish_release(
            repo="jpoletti/eph-database",
            tag="26-3T",
            asset_buffers={"hogar_data.parquet": b"PAR1okPAR1"},
            token="test-token",
            session=session,
            upload_retries=3,
            retry_backoff=0.0,
        )
        self.assertFalse(result["draft"])
        self.assertEqual(post_create_calls["n"], 2)
        self.assertEqual(patch_calls["n"], 3)

    def test_resolve_available_release_tag_increments_on_collision(self):
        session = MagicMock()
        session.get.side_effect = [
            _make_response(200, json_data={"tag_name": "26-2T-20261227"}),
            _make_response(200, json_data={"tag_name": "26-2T-20261227-2"}),
            _make_response(404),
        ]

        chosen = resolve_available_release_tag(
            "jpoletti/eph-database",
            "26-2T-20261227",
            token="test-token",
            session=session,
        )
        self.assertEqual(chosen, "26-2T-20261227-3")
        self.assertEqual(session.get.call_count, 3)

    def test_run_rebuild_fails_fast_without_github_token(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            state_file.write_text("24-2T", encoding="utf-8")
            cfg = PipelineConfig(state_file=state_file)

            clean_env = {
                k: v
                for k, v in os.environ.items()
                if k not in ("GITHUB_TOKEN", "GH_TOKEN")
            }
            with (
                patch.dict(os.environ, clean_env, clear=True),
                patch("eph_database.pipeline.build_http_session") as mock_session_factory,
            ):
                with self.assertRaises(RuntimeError):
                    run_rebuild(cfg, start_quarter="24-1T", end_quarter="24-2T")
                mock_session_factory.assert_not_called()

    def test_run_pipeline_fails_fast_without_token_before_downloading_zips(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        def fake_head(url, **kwargs):
            if url == q2.indec_url():
                return _make_response(200, headers={"Content-Type": "application/zip"})
            return _make_response(404)

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = fake_head
        mock_session.get.return_value = _make_response(404)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            state_file.write_text(q1.code, encoding="utf-8")
            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=tmp / "quarters_manifest.json",
                lookahead_quarters=1,
            )

            clean_env = {
                k: v
                for k, v in os.environ.items()
                if k not in ("GITHUB_TOKEN", "GH_TOKEN")
            }
            with (
                patch.dict(os.environ, clean_env, clear=True),
                patch("eph_database.pipeline.build_http_session", return_value=mock_session),
            ):
                with self.assertRaises(RuntimeError):
                    run_pipeline(cfg, check_revisions=False)

            # Should never have attempted to download INDEC ZIP or release assets
            downloaded_urls = [
                call.args[0] for call in mock_session.get.call_args_list
            ]
            self.assertNotIn(q2.indec_url(), downloaded_urls)
            self.assertFalse(
                any(u.endswith(".parquet") or u.endswith(".zip") for u in downloaded_urls)
            )


class TestScheduledFailureAlerts(unittest.TestCase):
    def test_report_scheduled_failure_opens_new_issue_and_updates_in_place(self):
        calls: list[tuple[str, str, dict | None]] = []
        created_issue: dict[str, object] = {}

        def fake_request(method, url, *, token, payload=None, timeout=30):
            calls.append((method, url, payload))
            if method == "POST" and url.endswith("/labels"):
                raise GitHubApiError(422, "already_exists")
            if method == "GET" and "/issues?" in url:
                if created_issue:
                    return 200, [
                        {"number": 99, "pull_request": {}},  # PR must be ignored
                        created_issue,
                    ]
                return 200, [{"number": 99, "pull_request": {}}]
            if method == "POST" and url.endswith("/issues"):
                created_issue.update(
                    {
                        "number": 7,
                        "html_url": "https://github.com/jpoletti/eph-database/issues/7",
                        "body": payload["body"],
                    }
                )
                return 201, dict(created_issue)
            if method == "PATCH" and url.endswith("/issues/7"):
                created_issue["body"] = payload["body"]
                return 200, dict(created_issue)
            raise AssertionError(f"Unexpected API call: {method} {url}")

        with tempfile.TemporaryDirectory() as tmpdir:
            log_file = Path(tmpdir) / "pipeline.log"
            log_file.write_text(
                "INFO: checking INDEC\nUnexpectedColumnsError: NEW_COL\n",
                encoding="utf-8",
            )

            first = report_scheduled_failure(
                repo="jpoletti/eph-database",
                run_url="https://github.com/jpoletti/eph-database/actions/runs/1001",
                token="tok",
                log_path=log_file,
                now=datetime(2026, 12, 27, 3, 5, 0, tzinfo=UTC),
                request_fn=fake_request,
            )
            self.assertEqual(first["action"], "created")
            self.assertEqual(first["number"], 7)
            self.assertEqual(first["failure_count"], 1)
            self.assertIn("UnexpectedColumnsError: NEW_COL", str(created_issue["body"]))
            self.assertIn("Consecutive failures**: 1", str(created_issue["body"]))

            second = report_scheduled_failure(
                repo="jpoletti/eph-database",
                run_url="https://github.com/jpoletti/eph-database/actions/runs/1002",
                token="tok",
                log_path=log_file,
                now=datetime(2026, 12, 28, 3, 5, 0, tzinfo=UTC),
                request_fn=fake_request,
            )
            self.assertEqual(second["action"], "updated")
            self.assertEqual(second["number"], 7)
            self.assertEqual(second["failure_count"], 2)
            body2 = str(created_issue["body"])
            self.assertIn("Consecutive failures**: 2", body2)
            self.assertIn("/actions/runs/1002", body2)
            self.assertIn("/actions/runs/1001", body2)

            # Verify no duplicate issue was created
            issue_creates = [
                c for c in calls if c[0] == "POST" and c[1].endswith("/issues")
            ]
            self.assertEqual(len(issue_creates), 1)

    def test_close_failure_issues_on_recovery_comments_and_closes(self):
        calls: list[tuple[str, str, dict | None]] = []

        def fake_request(method, url, *, token, payload=None, timeout=30):
            calls.append((method, url, payload))
            if method == "GET" and "/issues?" in url:
                return 200, [
                    {"number": 7, "title": "Scheduled EPH data update failed"},
                    {"number": 8, "pull_request": {}},
                ]
            if method == "POST" and url.endswith("/issues/7/comments"):
                return 201, {"id": 1}
            if method == "PATCH" and url.endswith("/issues/7"):
                return 200, {"number": 7, "state": "closed"}
            raise AssertionError(f"Unexpected API call: {method} {url}")

        closed = close_failure_issues_on_recovery(
            repo="jpoletti/eph-database",
            run_url="https://github.com/jpoletti/eph-database/actions/runs/1003",
            token="tok",
            now=datetime(2026, 12, 29, 3, 5, 0, tzinfo=UTC),
            request_fn=fake_request,
        )
        self.assertEqual(closed, [7])
        self.assertEqual(calls[1][0], "POST")
        self.assertIn("/actions/runs/1003", calls[1][2]["body"])
        self.assertEqual(calls[2][0], "PATCH")
        self.assertEqual(
            calls[2][2], {"state": "closed", "state_reason": "completed"}
        )

    def test_close_failure_issues_on_recovery_noop_when_none_open(self):
        def fake_request(method, url, *, token, payload=None, timeout=30):
            self.assertEqual(method, "GET")
            return 200, []

        closed = close_failure_issues_on_recovery(
            repo="jpoletti/eph-database",
            run_url="https://github.com/jpoletti/eph-database/actions/runs/1004",
            token="tok",
            request_fn=fake_request,
        )
        self.assertEqual(closed, [])


class TestCliAndNewSubcommands(unittest.TestCase):
    def test_parse_args_supports_all_subcommands_and_requires_subcommand(self):
        update_args = parse_args(["update", "--dry-run", "--skip-revision-check"])
        self.assertEqual(update_args.command, "update")
        self.assertTrue(update_args.dry_run)
        self.assertTrue(update_args.skip_revision_check)

        rebuild_args = parse_args(
            ["rebuild", "--start-quarter", "24-1T", "--end-quarter", "24-2T", "--draft"]
        )
        self.assertEqual(rebuild_args.command, "rebuild")
        self.assertEqual(rebuild_args.start_quarter, "24-1T")
        self.assertEqual(rebuild_args.end_quarter, "24-2T")
        self.assertTrue(rebuild_args.draft)

        check_args = parse_args(["check", "--json", "--skip-revision-check"])
        self.assertEqual(check_args.command, "check")
        self.assertTrue(check_args.as_json)
        self.assertTrue(check_args.skip_revision_check)

        pop_args = parse_args(
            ["populate-manifest", "--start-quarter", "20-1T", "--end-quarter", "24-2T"]
        )
        self.assertEqual(pop_args.command, "populate-manifest")
        self.assertEqual(pop_args.start_quarter, "20-1T")
        self.assertEqual(pop_args.end_quarter, "24-2T")

        upload_args = parse_args(["upload", "--tag", "26-2T-manual", "--dry-run"])
        self.assertEqual(upload_args.command, "upload")
        self.assertEqual(upload_args.tag, "26-2T-manual")
        self.assertTrue(upload_args.dry_run)

        with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
            parse_args([])

        with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
            parse_args(["--rebuild"])

    def test_parse_args_preserves_verbose_before_and_after_subcommand(self):
        self.assertFalse(parse_args(["check"]).verbose)
        self.assertTrue(parse_args(["-v", "check"]).verbose)
        self.assertTrue(parse_args(["check", "-v"]).verbose)
        self.assertTrue(parse_args(["--verbose", "update", "--dry-run"]).verbose)
        self.assertTrue(parse_args(["update", "--dry-run", "--verbose"]).verbose)
        self.assertTrue(parse_args(["-v", "rebuild", "--dry-run"]).verbose)
        self.assertTrue(parse_args(["-v", "populate-manifest"]).verbose)
        self.assertTrue(parse_args(["-v", "upload", "--dry-run"]).verbose)

    def test_run_check_is_read_only_and_serializes_summary(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        def fake_head(url, **kwargs):
            if url == q2.indec_url():
                return _make_response(200, headers={"Content-Type": "application/zip"})
            return _make_response(404)

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = fake_head
        mock_session.get.return_value = _make_response(404)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            state_file.write_text(q1.code, encoding="utf-8")
            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=tmp / "quarters_manifest.json",
                lookahead_quarters=1,
            )
            with patch("eph_database.pipeline.build_http_session", return_value=mock_session):
                res = run_check(cfg, check_revisions=False)

            self.assertTrue(res.has_updates)
            payload = res.to_dict()
            self.assertEqual(payload["last_known_quarter"], "24-1T")
            self.assertEqual(len(payload["new_quarters"]), 1)
            self.assertEqual(payload["new_quarters"][0]["quarter"], "24-2T")
            self.assertEqual(state_file.read_text(encoding="utf-8"), "24-1T")

    def test_run_upload_verifies_checksums_and_publishes_local_assets(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            hogar_pq = tmp / "hogar_data.parquet"
            hogar_zip = tmp / "hogar_data.zip"
            hogar_pq.write_bytes(b"PAR1fake-hogarPAR1")
            hogar_zip.write_bytes(b"PK-hogar")

            checksums_path, infos = write_sha256sums(
                [hogar_pq, hogar_zip], tmp / "SHA256SUMS.txt"
            )
            meta = build_release_metadata(
                repo="jpoletti/eph-database",
                tag="24-2T-20261228",
                latest_quarter=Quarter.parse("24-2T"),
                datasets={},
                assets=infos,
                is_rebuild=True,
            )
            meta["quarters_covered"] = ["24-1T", "24-2T"]
            meta_path = write_release_metadata(meta, tmp / "metadata.json")

            # Dry-run succeeds with matching checksums
            res = run_upload(metadata_file=meta_path, dry_run=True)
            self.assertTrue(res["dry_run"])
            self.assertEqual(res["payload"]["tag_name"], "24-2T-20261228")
            self.assertEqual(
                set(res["assets"]),
                {
                    "hogar_data.parquet",
                    "hogar_data.zip",
                    checksums_path.name,
                    meta_path.name,
                },
            )

            # Tampering with an asset triggers QualityCheckError before upload
            hogar_pq.write_bytes(b"TAMPERED")
            with self.assertRaises(QualityCheckError):
                run_upload(metadata_file=meta_path, dry_run=True)

    def test_run_upload_includes_revised_quarters_in_release_notes(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            hogar_pq = tmp / "hogar_data.parquet"
            hogar_pq.write_bytes(b"PAR1fake-hogarPAR1")
            _, infos = write_sha256sums([hogar_pq], tmp / "SHA256SUMS.txt")
            meta = build_release_metadata(
                repo="jpoletti/eph-database",
                tag="26-2T-20261228",
                latest_quarter=Quarter.parse("26-2T"),
                datasets={},
                assets=infos,
                revised_quarters=[Quarter.parse("24-2T"), Quarter.parse("24-4T")],
            )
            meta_path = write_release_metadata(meta, tmp / "metadata.json")

            res = run_upload(metadata_file=meta_path, dry_run=True)
            body = res["payload"]["body"]
            self.assertIn("updated through **26-2T**", body)
            self.assertIn(
                "Revised quarter(s) (upstream INDEC corrections): 24-2T, 24-4T.",
                body,
            )

    def test_start_after_end_quarter_fails_fast_without_http(self):
        with patch(
            "eph_database.pipeline.build_http_session"
        ) as mock_pipeline_session:
            with self.assertRaises(ValueError):
                run_rebuild(
                    start_quarter="26-2T",
                    end_quarter="25-1T",
                    dry_run=True,
                )
            mock_pipeline_session.assert_not_called()

        with patch(
            "eph_database.sources.manifest.build_http_session"
        ) as mock_manifest_session:
            with self.assertRaises(ValueError):
                populate_manifest("25-1T", start_quarter="26-2T")
            mock_manifest_session.assert_not_called()

        with self.assertRaises(ValueError):
            build_quarter_urls("25-1T", start_quarter="26-2T", use_catalog=False)

    def test_run_rebuild_writes_step_summary_on_quality_failure(self):
        q1 = Quarter.parse("24-1T")
        z1 = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH1;1;2024;1\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH1;1;1;2024;1\n",
        )
        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.get.side_effect = lambda url, **kwargs: (
            _make_response(
                200, headers={"Content-Type": "application/zip"}, content=z1
            )
            if url == q1.indec_url()
            else _make_response(404)
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            summary_file = tmp / "step_summary.md"
            cfg = PipelineConfig(
                state_file=tmp / "last_known_quarter.txt",
                manifest_file=tmp / "quarters_manifest.json",
                hogar_zip=tmp / "hogar_data.zip",
                hogar_parquet=tmp / "hogar_data.parquet",
                individual_zip=tmp / "individual_data.zip",
                individual_parquet=tmp / "individual_data.parquet",
                checksums_file=tmp / "SHA256SUMS.txt",
                metadata_file=tmp / "metadata.json",
                min_hogar_rows=50,
                min_individual_rows=1,
            )
            with (
                patch(
                    "eph_database.pipeline.build_http_session",
                    return_value=mock_session,
                ),
                patch.dict(
                    os.environ, {"GITHUB_STEP_SUMMARY": str(summary_file)}
                ),
            ):
                with self.assertRaises(QualityCheckError):
                    run_rebuild(
                        cfg,
                        start_quarter="24-1T",
                        end_quarter="24-1T",
                        dry_run=True,
                        delay=0.0,
                    )

            summary_md = summary_file.read_text(encoding="utf-8")
            self.assertIn("EPH Full Rebuild", summary_md)
            self.assertIn("FAILED", summary_md)

    def test_run_pipeline_writes_step_summary_on_post_merge_failure(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        # Base release contains a null ANO4, which fails validate_merged_dataset
        bad_base_hogar = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([None], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1], dtype=pl.Int8),
            }
        )
        bad_hogar_pq = dataframe_to_parquet_bytes(bad_base_hogar).getvalue()
        q2_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\nH2;1;2024;2\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE\nH2;1;1;2024;2\n",
        )

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url == q2.indec_url()
            else _make_response(404)
        )
        mock_session.get.side_effect = lambda url, **kwargs: (
            _make_response(
                200, headers={"Content-Type": "application/zip"}, content=q2_zip
            )
            if url == q2.indec_url()
            else (
                _make_response(200, content=bad_hogar_pq)
                if url.endswith("/hogar_data.parquet")
                else _make_response(404)
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            summary_file = tmp / "step_summary.md"
            state_file.write_text(q1.code, encoding="utf-8")
            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=tmp / "quarters_manifest.json",
                hogar_zip=tmp / "hogar_data.zip",
                hogar_parquet=tmp / "hogar_data.parquet",
                individual_zip=tmp / "individual_data.zip",
                individual_parquet=tmp / "individual_data.parquet",
                checksums_file=tmp / "SHA256SUMS.txt",
                metadata_file=tmp / "metadata.json",
                lookahead_quarters=1,
                min_hogar_rows=1,
                min_individual_rows=1,
            )
            with (
                patch(
                    "eph_database.pipeline.build_http_session",
                    return_value=mock_session,
                ),
                patch.dict(
                    os.environ, {"GITHUB_STEP_SUMMARY": str(summary_file)}
                ),
            ):
                with self.assertRaises(QualityCheckError):
                    run_pipeline(cfg, dry_run=True, check_revisions=False)

            summary_md = summary_file.read_text(encoding="utf-8")
            self.assertIn("Data quality checks**: FAILED", summary_md)

    def test_run_pipeline_fails_loudly_on_total_indec_outage(self):
        q1 = Quarter.parse("24-1T")
        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.get.side_effect = requests.exceptions.ConnectionError("dns down")
        mock_session.head.side_effect = requests.exceptions.ConnectionError("dns down")

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            manifest_file = tmp / "quarters_manifest.json"
            summary_file = tmp / "step_summary.md"
            state_file.write_text(q1.code, encoding="utf-8")
            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=manifest_file,
                lookahead_quarters=2,
            )

            with (
                patch(
                    "eph_database.pipeline.build_http_session",
                    return_value=mock_session,
                ),
                patch.dict(
                    os.environ, {"GITHUB_STEP_SUMMARY": str(summary_file)}
                ),
            ):
                check_res = run_check(cfg, check_revisions=False)
                self.assertTrue(check_res.indec_unreachable)
                self.assertEqual(len(check_res.discovery.probe_errors), 2)
                self.assertTrue(check_res.to_dict()["indec_unreachable"])

                with self.assertRaises(RuntimeError) as ctx:
                    run_pipeline(cfg, check_revisions=False)
                self.assertIn("INDEC appears unreachable", str(ctx.exception))

            summary_md = summary_file.read_text(encoding="utf-8")
            self.assertIn("INDEC unreachable", summary_md)

            # Also verify all tracked revision checks failing triggers outage
            # even if Layer 1 catalog succeeded (e.g. CDN cache vs FTP down)
            fp1 = QuarterFingerprint(
                url=q1.indec_url(),
                etag='"q1:0"',
                zip_sha256="a" * 64,
                hogar_txt_sha256="b" * 64,
                individual_txt_sha256="c" * 64,
            )
            write_manifest({q1: fp1}, manifest_file)

            rev_session = MagicMock()
            rev_session.__enter__.return_value = rev_session
            rev_session.__exit__.return_value = False
            rev_session.get.return_value = _make_response(
                200,
                text=(
                    "<strong>Base individual y hogar. Primer trimestre 2024.</strong>"
                    '<a href="/ftp/cuadros/menusuperior/eph/EPH_usu_1_Trim_2024_txt.zip">Formato txt</a>'
                ),
            )
            def _rev_head(url, **kwargs):
                if url == q1.indec_url():
                    raise requests.exceptions.ConnectionError("ftp down")
                return _make_response(404)

            rev_session.head.side_effect = _rev_head
            with patch(
                "eph_database.pipeline.build_http_session",
                return_value=rev_session,
            ):
                with self.assertRaises(RuntimeError) as ctx:
                    run_pipeline(cfg, check_revisions=True)
                self.assertIn("all 1 tracked revision check(s) failed", str(ctx.exception))

    def test_run_pipeline_replaces_incoming_quarter_already_in_base_release(self):
        q1 = Quarter.parse("24-1T")
        q2 = Quarter.parse("24-2T")

        # Base release already contains 24-2T (e.g. prior release succeeded, git push failed)
        base_hogar = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2_STALE"],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1, 2], dtype=pl.Int8),
                "ITF": pl.Series([100, 200], dtype=pl.Int64),
            }
        )
        base_ind = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2_STALE"],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1, 2], dtype=pl.Int8),
                "P47T": pl.Series([100, 200], dtype=pl.Int64),
            }
        )
        base_hogar_pq = dataframe_to_parquet_bytes(base_hogar).getvalue()
        base_ind_pq = dataframe_to_parquet_bytes(base_ind).getvalue()

        q2_zip = _make_indec_zip_bytes(
            hogar_content=b"CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\nH2_FRESH;1;2024;2;350\n",
            ind_content=b"CODUSU;NRO_HOGAR;COMPONENTE;ANO4;TRIMESTRE;P47T\nH2_FRESH;1;1;2024;2;350\n",
        )

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url == q2.indec_url()
            else _make_response(404)
        )
        mock_session.get.side_effect = lambda url, **kwargs: (
            _make_response(
                200, headers={"Content-Type": "application/zip"}, content=q2_zip
            )
            if url == q2.indec_url()
            else (
                _make_response(200, content=base_hogar_pq)
                if url.endswith("/hogar_data.parquet")
                else (
                    _make_response(200, content=base_ind_pq)
                    if url.endswith("/individual_data.parquet")
                    else _make_response(404)
                )
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            state_file = tmp / "last_known_quarter.txt"
            state_file.write_text(q1.code, encoding="utf-8")
            cfg = PipelineConfig(
                state_file=state_file,
                manifest_file=tmp / "quarters_manifest.json",
                hogar_zip=tmp / "hogar_data.zip",
                hogar_parquet=tmp / "hogar_data.parquet",
                individual_zip=tmp / "individual_data.zip",
                individual_parquet=tmp / "individual_data.parquet",
                checksums_file=tmp / "SHA256SUMS.txt",
                metadata_file=tmp / "metadata.json",
                lookahead_quarters=1,
                min_hogar_rows=1,
                min_individual_rows=1,
            )

            with (
                patch(
                    "eph_database.pipeline.build_http_session",
                    return_value=mock_session,
                ),
                self.assertLogs("eph_database.pipeline", level=logging.WARNING) as cm,
            ):
                run_pipeline(cfg, skip_upload=True, check_revisions=False)

            merged_hogar = pl.read_parquet(cfg.hogar_parquet)
            merged_ind = pl.read_parquet(cfg.individual_parquet)
            self.assertEqual(merged_hogar["CODUSU"].to_list(), ["H1", "H2_FRESH"])
            self.assertEqual(merged_ind["CODUSU"].to_list(), ["H1", "H2_FRESH"])
            self.assertTrue(
                any("already contains incoming quarter" in line for line in cm.output)
            )

    def test_run_upload_syncs_uploaded_metadata_on_tag_or_repo_override(self):
        uploaded_meta: dict[str, bytes] = {}

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                return _make_response(
                    201,
                    json_data={
                        "id": 321,
                        "tag_name": kwargs["json"]["tag_name"],
                        "draft": True,
                        "html_url": "https://github.com/fork/eph-database/releases/tag/24-2T-custom",
                        "upload_url": "https://uploads.github.com/repos/fork/eph-database/releases/321/assets{?name,label}",
                    },
                )
            name = kwargs["params"]["name"]
            if name == "metadata.json":
                data = kwargs["data"]
                uploaded_meta[name] = data if isinstance(data, bytes) else data.read()
            return _make_response(201, json_data={"name": name})

        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.__exit__.return_value = False
        mock_session.post.side_effect = fake_post
        mock_session.patch.return_value = _make_response(
            200,
            json_data={
                "id": 321,
                "tag_name": "24-2T-custom",
                "draft": False,
                "html_url": "https://github.com/fork/eph-database/releases/tag/24-2T-custom",
            },
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            hogar_pq = tmp / "hogar_data.parquet"
            hogar_pq.write_bytes(b"PAR1fake-hogarPAR1")
            _, infos = write_sha256sums([hogar_pq], tmp / "SHA256SUMS.txt")
            meta = build_release_metadata(
                repo="jpoletti/eph-database",
                tag="24-2T-20261228",
                latest_quarter=Quarter.parse("24-2T"),
                datasets={},
                assets=infos,
                is_rebuild=True,
            )
            meta["quarters_covered"] = ["24-1T", "24-2T"]
            meta_path = write_release_metadata(meta, tmp / "metadata.json")
            disk_before = meta_path.read_text(encoding="utf-8")

            with (
                patch(
                    "eph_database.pipeline.build_http_session",
                    return_value=mock_session,
                ),
                patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}),
            ):
                run_upload(
                    metadata_file=meta_path,
                    repo_override="fork/eph-database",
                    tag_override="24-2T-custom",
                )

            # Uploaded metadata.json matches overrides; local file untouched
            parsed_uploaded = json.loads(uploaded_meta["metadata.json"].decode("utf-8"))
            self.assertEqual(parsed_uploaded["repo"], "fork/eph-database")
            self.assertEqual(parsed_uploaded["release_tag"], "24-2T-custom")
            self.assertEqual(meta_path.read_text(encoding="utf-8"), disk_before)


class TestTrackedStateFiles(unittest.TestCase):
    def test_tracked_state_and_manifest_are_valid_and_consistent(self):
        repo_root = Path(__file__).resolve().parent.parent
        state_file = repo_root / "last_known_quarter.txt"
        manifest_file = repo_root / "quarters_manifest.json"

        self.assertTrue(state_file.is_file())
        self.assertTrue(manifest_file.is_file())

        last_known = read_last_known_quarter(state_file)
        manifest = read_manifest(manifest_file)

        self.assertGreater(len(manifest), 0)
        self.assertIn(last_known, manifest)
        self.assertEqual(max(manifest), last_known)

        sha256_re = re.compile(r"^[0-9a-f]{64}$")
        for quarter, fp in manifest.items():
            self.assertTrue(fp.url.startswith("https://"), quarter.code)
            self.assertRegex(fp.zip_sha256, sha256_re)
            self.assertRegex(fp.hogar_txt_sha256, sha256_re)
            self.assertRegex(fp.individual_txt_sha256, sha256_re)


if __name__ == "__main__":
    unittest.main()
