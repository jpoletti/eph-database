import io
import logging
from pathlib import Path
import tempfile
import unittest
import zipfile

import polars as pl

from src.download import extract_release_csvs
from src.merge import (
    align_and_concat,
    dataframe_to_parquet_bytes,
    dataframe_to_zip_bytes,
    merge_dataset_from_parquet,
    read_release_parquet,
    read_text_and_merge,
    save_dataframe_as_parquet,
    save_dataframe_as_zip,
)
from src.models import Quarter
from src.quality import (
    UnexpectedColumnsError,
    normalize_column_name,
    read_and_validate_eph_table,
    read_eph_table,
)
from src.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA


class TestColumnNormalization(unittest.TestCase):
    def test_variants_normalize_to_canonical_names(self):
        self.assertEqual(normalize_column_name("IX_TOT"), "IX_TOT")
        self.assertEqual(normalize_column_name("IX TOT"), "IX_TOT")
        self.assertEqual(normalize_column_name("IX _Tot"), "IX_TOT")
        self.assertEqual(normalize_column_name("ix_tot"), "IX_TOT")
        self.assertEqual(normalize_column_name("  PP11B2_ ANO "), "PP11B2_ANO")
        self.assertEqual(normalize_column_name("VII 1_1"), "VII1_1")
        self.assertEqual(normalize_column_name("IV1_Esp"), "IV1_ESP")


class TestSafeReadingAndMixedTypes(unittest.TestCase):
    def test_mixed_types_in_numeric_column_converted_to_null(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;ANO4;IX TOT;ITF;IPCF;DECIFR\n"
                "ABC1;2025;4;910000;303333,33;04\n"
                "ABC2;2025;bad_str;NA;not_a_float;  \n"
                "ABC3;2025;3,0;3500000000;0;00\n"
                "ABC4;2025;  ;;12,5;12\n"
            ).encode("utf-8")
        )

        with self.assertLogs("src.quality", level=logging.WARNING) as cm:
            df = read_eph_table(
                raw_txt,
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="25-4T-hogar.txt",
            )

        # Column name normalized from "IX TOT" -> "IX_TOT"
        self.assertIn("IX_TOT", df.columns)
        self.assertEqual(df.schema["ANO4"], pl.Int16)
        self.assertEqual(df.schema["IX_TOT"], pl.Int8)
        self.assertEqual(df.schema["ITF"], pl.Int64)
        self.assertEqual(df.schema["IPCF"], pl.Float64)
        self.assertEqual(df.schema["DECIFR"], pl.String)

        # Valid values parsed, wrong-type rows converted to None (N/A)
        self.assertEqual(df["IX_TOT"].to_list(), [4, None, 3, None])
        self.assertEqual(df["ITF"].to_list(), [910000, None, 3_500_000_000, None])
        self.assertAlmostEqual(df["IPCF"][0], 303333.33, places=2)
        self.assertIsNone(df["IPCF"][1])
        self.assertEqual(df["IPCF"][2], 0.0)
        self.assertEqual(df["IPCF"][3], 12.5)
        # Deciles keep leading zeros as String and whitespace-only becomes None
        self.assertEqual(df["DECIFR"].to_list(), ["04", None, "00", "12"])

        # Warnings logged for invalid values in IX_TOT and IPCF
        log_output = "\n".join(cm.output)
        self.assertIn("IX_TOT", log_output)
        self.assertIn("bad_str", log_output)
        self.assertIn("IPCF", log_output)
        self.assertIn("not_a_float", log_output)

    def test_unknown_future_column_raises_in_strict_mode(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;ANO4;NEW_INDEC_VAR_2027\n"
                "ABC1;2027;10\n"
                "ABC2;2027;20\n"
            ).encode("utf-8")
        )
        with self.assertRaises(UnexpectedColumnsError) as ctx:
            read_eph_table(
                raw_txt,
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="27-1T-hogar.txt",
            )
        self.assertIn("NEW_INDEC_VAR_2027", str(ctx.exception))

    def test_unknown_future_column_inferred_when_strict_false(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;ANO4;NEW_INDEC_VAR_2027\n"
                "ABC1;2027;10\n"
                "ABC2;2027;20\n"
            ).encode("utf-8")
        )
        with self.assertLogs("src.quality", level=logging.WARNING):
            df = read_eph_table(
                raw_txt,
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="27-1T-hogar.txt",
                strict_columns=False,
            )
        self.assertEqual(df.schema["NEW_INDEC_VAR_2027"], pl.Int64)
        self.assertEqual(df["NEW_INDEC_VAR_2027"].to_list(), [10, 20])

    def test_layer1_separator_stripped_header_resolution(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;IX-TOT;VII11\n"
                "ABC1;4;2\n"
            ).encode("utf-8")
        )
        with self.assertLogs("src.quality", level=logging.WARNING):
            df = read_eph_table(
                raw_txt,
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="26-1T-hogar.txt",
            )
        self.assertEqual(df.columns, ["CODUSU", "IX_TOT", "VII1_1"])
        self.assertEqual(df.schema["IX_TOT"], pl.Int8)
        self.assertEqual(df.schema["VII1_1"], pl.Int8)

    def test_layer2_constrained_fuzzy_header_resolution(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;NRO_HGOAR;AGLOMERAD\n"
                "ABC1;1;33\n"
            ).encode("utf-8")
        )
        with self.assertLogs("src.quality", level=logging.WARNING):
            df = read_eph_table(
                raw_txt,
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="26-1T-hogar.txt",
            )
        self.assertEqual(df.columns, ["CODUSU", "NRO_HOGAR", "AGLOMERADO"])
        self.assertEqual(df.schema["NRO_HOGAR"], pl.Int8)
        self.assertEqual(df.schema["AGLOMERADO"], pl.Int8)

    def test_layer2_does_not_fuzzy_match_different_digit_codes(self):
        # PP07F9 has a different digit than PP07F1/PP07F2 -> must NOT match
        raw_txt = io.BytesIO(
            (
                "CODUSU;PP07F9\n"
                "ABC1;1\n"
            ).encode("utf-8")
        )
        with self.assertRaises(UnexpectedColumnsError):
            read_eph_table(
                raw_txt,
                schema=INDIVIDUAL_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="26-1T-individual.txt",
            )


class TestAlignAndConcat(unittest.TestCase):
    def test_reconciles_dtype_mismatch_between_old_and_new(self):
        old_df = pl.DataFrame(
            {
                "CODUSU": ["A1", "A2"],
                "ix_tot": ["3", "bad"],  # String in old_df
                "DECIFR": [4, 12],  # Int in old_df (should be String)
            }
        )
        new_df = pl.DataFrame(
            {
                "CODUSU": ["A3"],
                "IX TOT": pl.Series([5], dtype=pl.Int8),
                "DECIFR": ["07"],
            }
        )

        with self.assertLogs("src.merge", level=logging.WARNING):
            merged = align_and_concat(old_df, new_df, schema=HOGAR_SCHEMA)

        self.assertEqual(merged.schema["IX_TOT"], pl.Int8)
        self.assertEqual(merged["IX_TOT"].to_list(), [3, None, 5])
        self.assertEqual(merged.schema["DECIFR"], pl.String)
        self.assertEqual(merged["DECIFR"].to_list(), ["4", "12", "07"])

    def test_name_based_merge_prevents_positional_column_shift(self):
        # Old CSV has legacy column V5 and different column order than new TXT
        old_csv = io.BytesIO(
            (
                "CODUSU,ANO4,V5,ITF,GDECIFR\n"
                "H1,2022,1,50000,05\n"
            ).encode("utf-8")
        )
        new_txt = [
            io.BytesIO(
                (
                    "CODUSU;ANO4;ITF;GDECIFR;V5_01\n"
                    "H2;2025;928000;04;2\n"
                ).encode("utf-8")
            )
        ]

        merged = read_text_and_merge(old_csv, new_txt, schema=HOGAR_SCHEMA)

        self.assertEqual(merged.height, 2)
        self.assertEqual(merged["ITF"].to_list(), [50000, 928000])
        self.assertEqual(merged["GDECIFR"].to_list(), ["05", "04"])
        self.assertEqual(merged["V5"].to_list(), [1, None])
        self.assertEqual(merged["V5_01"].to_list(), [None, 2])

    def test_individual_schema_has_expected_key_types(self):
        self.assertEqual(INDIVIDUAL_SCHEMA["CH05"], pl.String)
        self.assertEqual(INDIVIDUAL_SCHEMA["CH15_COD"], pl.String)
        self.assertEqual(INDIVIDUAL_SCHEMA["PP3E_TOT"], pl.Float64)
        self.assertEqual(INDIVIDUAL_SCHEMA["PP3F_TOT"], pl.Float64)
        self.assertEqual(INDIVIDUAL_SCHEMA["P47T"], pl.Int64)
        self.assertEqual(INDIVIDUAL_SCHEMA["PONDIIO"], pl.Int32)
        self.assertEqual(INDIVIDUAL_SCHEMA["IPCF"], pl.Float64)
        self.assertEqual(INDIVIDUAL_SCHEMA["P_DECCF"], pl.String)


class TestQualityChecks(unittest.TestCase):
    def test_validate_passes_on_clean_quarter_and_flags_mismatch(self):
        q = Quarter.parse("25-4T")
        clean_txt = io.BytesIO(
            (
                "CODUSU;NRO_HOGAR;ANO4;TRIMESTRE;ITF\n"
                "H1;1;2025;4;500000\n"
                "H2;1;2025;4;750000\n"
            ).encode("utf-8")
        )
        df, report = read_and_validate_eph_table(
            clean_txt,
            schema=HOGAR_SCHEMA,
            dataset="hogar",
            expected_quarter=q,
            source_name="25-4T-hogar.txt",
        )
        self.assertTrue(report.passed)
        self.assertEqual(df.height, 2)
        self.assertEqual(report.duplicate_key_rows, 0)

        wrong_quarter_txt = io.BytesIO(
            (
                "CODUSU;NRO_HOGAR;ANO4;TRIMESTRE\n"
                "H1;1;2025;3\n"
            ).encode("utf-8")
        )
        _, bad_report = read_and_validate_eph_table(
            wrong_quarter_txt,
            schema=HOGAR_SCHEMA,
            dataset="hogar",
            expected_quarter=q,
            source_name="25-4T-hogar.txt",
        )
        self.assertFalse(bad_report.passed)
        self.assertEqual(bad_report.unexpected_quarters, [(2025, 3)])


class TestZipSerialization(unittest.TestCase):
    def test_dataframe_to_zip_bytes_round_trips_in_memory(self):
        hogar_df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2"],
                "NRO_HOGAR": pl.Series([1, 2], dtype=pl.Int8),
                "ANO4": pl.Series([2025, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4], dtype=pl.Int8),
                "ITF": pl.Series([500000, None], dtype=pl.Int64),
                "IPCF": pl.Series([125000.5, 0.0], dtype=pl.Float64),
            }
        )
        ind_df = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4], dtype=pl.Int8),
            }
        )

        hogar_zip = dataframe_to_zip_bytes(hogar_df, "hogar_data.csv")
        ind_zip = dataframe_to_zip_bytes(ind_df, "individual_data.csv")

        self.assertEqual(hogar_zip.tell(), 0)
        with zipfile.ZipFile(hogar_zip, "r") as zf:
            self.assertIsNone(zf.testzip())
            self.assertEqual(zf.namelist(), ["hogar_data.csv"])

        hogar_csv, ind_csv = extract_release_csvs(hogar_zip, ind_zip)
        restored_hogar = read_eph_table(
            hogar_csv,
            schema=HOGAR_SCHEMA,
            separator=",",
            decimal_comma=False,
        )
        restored_ind = read_eph_table(
            ind_csv,
            schema=INDIVIDUAL_SCHEMA,
            separator=",",
            decimal_comma=False,
        )

        self.assertEqual(restored_hogar.to_dict(as_series=False), hogar_df.to_dict(as_series=False))
        self.assertEqual(restored_ind.to_dict(as_series=False), ind_df.to_dict(as_series=False))

    def test_save_dataframe_as_zip_streaming_round_trips(self):
        df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2"],
                "ANO4": pl.Series([2025, 2025], dtype=pl.Int16),
                "ITF": pl.Series([1000, 2000], dtype=pl.Int64),
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            zip_path = Path(tmpdir) / "hogar_data.zip"
            saved = save_dataframe_as_zip(df, zip_path, "hogar_data.csv")
            self.assertEqual(saved, zip_path)
            with zipfile.ZipFile(zip_path, "r") as zf:
                self.assertIsNone(zf.testzip())
                self.assertEqual(zf.namelist(), ["hogar_data.csv"])
                restored = read_eph_table(
                    io.BytesIO(zf.read("hogar_data.csv")),
                    schema=HOGAR_SCHEMA,
                    separator=",",
                    decimal_comma=False,
                )
        self.assertEqual(restored.to_dict(as_series=False), df.to_dict(as_series=False))


class TestParquetSerialization(unittest.TestCase):
    def test_dataframe_to_parquet_bytes_round_trips_exact_dtypes_and_leading_zeros(self):
        hogar_df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2"],
                "NRO_HOGAR": pl.Series([1, 2], dtype=pl.Int8),
                "ANO4": pl.Series([2025, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4], dtype=pl.Int8),
                "PONDERA": pl.Series([120, 450], dtype=pl.Int32),
                "ITF": pl.Series([500000, None], dtype=pl.Int64),
                "IPCF": pl.Series([125000.5, 0.0], dtype=pl.Float64),
                "DECIFR": pl.Series(["04", "00"], dtype=pl.String),
            }
        )

        pq_buf = dataframe_to_parquet_bytes(hogar_df, label="hogar_data.parquet")
        self.assertEqual(pq_buf.tell(), 0)
        self.assertEqual(pq_buf.getvalue()[:4], b"PAR1")
        self.assertEqual(pq_buf.getvalue()[-4:], b"PAR1")

        restored = read_release_parquet(pq_buf, schema=HOGAR_SCHEMA)
        self.assertEqual(restored.schema, hogar_df.schema)
        self.assertEqual(
            restored.to_dict(as_series=False), hogar_df.to_dict(as_series=False)
        )

    def test_save_dataframe_as_parquet_reconciles_dtypes_and_enforces_strict_columns(self):
        # Intentionally store ITF as Int32 and DECIFR as String to check reconciliation
        df = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "ANO4": pl.Series([2025], dtype=pl.Int64),
                "ITF": pl.Series([1000], dtype=pl.Int32),
                "DECIFR": pl.Series(["07"], dtype=pl.String),
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            pq_path = Path(tmpdir) / "hogar_data.parquet"
            saved = save_dataframe_as_parquet(df, pq_path)
            self.assertEqual(saved, pq_path)
            with self.assertLogs("src.merge", level=logging.WARNING):
                restored = read_release_parquet(pq_path, schema=HOGAR_SCHEMA)
            self.assertEqual(restored.schema["ANO4"], pl.Int16)
            self.assertEqual(restored.schema["ITF"], pl.Int64)
            self.assertEqual(restored["DECIFR"].to_list(), ["07"])

            bad_df = df.with_columns(pl.lit(1).alias("UNEXPECTED_COL"))
            bad_path = Path(tmpdir) / "bad.parquet"
            bad_df.write_parquet(bad_path)
            with self.assertRaises(UnexpectedColumnsError):
                read_release_parquet(bad_path, schema=HOGAR_SCHEMA, strict_columns=True)

    def test_merge_dataset_from_parquet_replaces_revised_quarter_and_sorts(self):
        base_df = pl.DataFrame(
            {
                "CODUSU": ["H3", "H1", "H2_OLD"],
                "NRO_HOGAR": pl.Series([1, 1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2024, 2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([3, 1, 2], dtype=pl.Int8),
                "ITF": pl.Series([300, 100, 200], dtype=pl.Int64),
            }
        )
        pq_buf = dataframe_to_parquet_bytes(base_df)
        revised_q2 = pl.DataFrame(
            {
                "CODUSU": ["H2_NEW"],
                "NRO_HOGAR": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([2], dtype=pl.Int8),
                "ITF": pl.Series([999], dtype=pl.Int64),
            }
        )
        merged = merge_dataset_from_parquet(
            pq_buf,
            [revised_q2],
            schema=HOGAR_SCHEMA,
            replace_quarters=[Quarter.parse("24-2T")],
        )
        self.assertEqual(merged["CODUSU"].to_list(), ["H1", "H2_NEW", "H3"])
        self.assertEqual(merged["TRIMESTRE"].to_list(), [1, 2, 3])
        self.assertEqual(merged["ITF"].to_list(), [100, 999, 300])


if __name__ == "__main__":
    unittest.main()
