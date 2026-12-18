import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock
import zipfile

from src.discovery import candidate_quarters, find_new_quarters, is_zip_available
from src.download import extract_new_zips
from src.models import Quarter
from src.releases import build_release_notes, publish_release


def _make_response(status_code: int, *, headers=None, json_data=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    if json_data is not None:
        resp.json.return_value = json_data
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    return resp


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
        session = MagicMock()
        session.head.side_effect = [
            _make_response(200, headers={"Content-Type": "application/zip"}),
            _make_response(404),
        ]

        found = find_new_quarters(Quarter.parse("25-3T"), n_quarters=2, session=session)
        self.assertEqual([q.code for q in found], ["25-4T"])


class TestDownloadExtract(unittest.TestCase):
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


class TestReleases(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
