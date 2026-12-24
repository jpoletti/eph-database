import io
import logging
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
import zipfile

import requests

from main import format_step_summary, write_github_step_summary
from src.backfill import (
    build_dataset_from_zips,
    build_quarter_urls,
    validate_zip_archives,
)
from src.discovery import (
    candidate_quarters,
    discover_new_quarters,
    fetch_indec_catalog_urls,
    find_new_quarters,
    is_zip_available,
    parse_indec_catalog_html,
    parse_quarter_from_filename,
)
from src.download import (
    download_new_zips,
    extract_new_zips,
    extract_txt_from_zip,
    iter_dataset_txts,
)
from src.merge import dataframe_to_zip_bytes
from src.models import (
    INDEC_BASES_PARTIAL_URL,
    INDEC_BASES_SHELL_URL,
    DiscoveredQuarter,
    DiscoveryResult,
    QualityReport,
    Quarter,
)
from src.releases import (
    build_initial_release_notes,
    build_release_notes,
    publish_release,
)
from src.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA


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
        with self.assertLogs("src.discovery", level=logging.WARNING) as cm:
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

    def test_find_new_quarters_returns_available_only(self):
        available_url = Quarter.parse("25-4T").indec_url()
        session = MagicMock()
        session.get.return_value = _make_response(404)
        session.head.side_effect = lambda url, **kwargs: (
            _make_response(200, headers={"Content-Type": "application/zip"})
            if url == available_url
            else _make_response(404)
        )

        found = find_new_quarters(Quarter.parse("25-3T"), n_quarters=2, session=session)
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
        self.assertIn("PASSED (1/1 table(s))", md)


class TestDownloadExtract(unittest.TestCase):
    def test_download_new_zips_downloads_in_memory_with_optional_delay(self):
        q1 = Quarter.parse("25-3T")
        q2 = Quarter.parse("25-4T")
        z1 = _make_indec_zip_bytes()
        z2 = _make_indec_zip_bytes()
        session = MagicMock()
        session.get.side_effect = [
            _make_response(
                200, headers={"Content-Type": "application/zip"}, content=z1
            ),
            _make_response(
                200,
                headers={"Content-Type": "application/octet-stream"},
                content=z2,
            ),
        ]

        with patch("src.download.time.sleep") as mock_sleep:
            zips = download_new_zips(
                {q1: q1.indec_url(), q2: q2.indec_url()},
                session=session,
                delay=0.5,
            )

        self.assertEqual(list(zips.keys()), [q1, q2])
        self.assertEqual(zips[q1].getvalue(), z1)
        self.assertEqual(zips[q2].getvalue(), z2)
        mock_sleep.assert_called_once_with(0.5)

    def test_download_new_zips_rejects_http_200_html_response(self):
        q = Quarter.parse("26-3T")
        session = MagicMock()
        session.get.return_value = _make_response(
            200,
            headers={"Content-Type": "text/html; charset=utf-8"},
            content=b"<html>Not Found</html>",
        )

        with self.assertRaises(RuntimeError) as ctx:
            download_new_zips({q: q.indec_url()}, session=session)
        self.assertIn("text/html", str(ctx.exception))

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
                notes = build_initial_release_notes(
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
    def test_build_initial_release_notes_summarizes_range_and_reports(self):
        q1 = Quarter.parse("16-2T")
        q2 = Quarter.parse("26-2T")
        report = QualityReport(
            dataset="hogar",
            source_name="16-2T-hogar.txt",
            row_count=18000,
            column_count=88,
        )
        notes = build_initial_release_notes([q1, q2], reports=[report])
        self.assertIn("**16-2T** through **26-2T** (2 quarters)", notes)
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

    def test_publish_release_uploads_in_memory_asset_buffers_and_resets_seek(self):
        captured_uploads: list[tuple[str, bytes, str]] = []

        def fake_post(url, **kwargs):
            if url.endswith("/releases"):
                return _make_response(
                    201,
                    json_data={
                        "id": 456,
                        "tag_name": "26-2T",
                        "draft": False,
                        "html_url": "https://github.com/jpoletti/eph-database/releases/tag/26-2T",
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

        session = MagicMock()
        session.post.side_effect = fake_post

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


if __name__ == "__main__":
    unittest.main()
