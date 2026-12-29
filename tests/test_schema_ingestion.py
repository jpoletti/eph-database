import io
import logging
from pathlib import Path
import tempfile
import unittest
import zipfile

import polars as pl

from eph_database.data.merge import (
    concat_aligned,
    dataframe_to_parquet_bytes,
    dataframe_to_zip_bytes,
    merge_dataframe,
    read_release_parquet,
    save_dataframe_as_parquet,
    save_dataframe_as_zip,
)
from eph_database.data.quality import (
    QualityCheckError,
    UnexpectedColumnsError,
    normalize_column_name,
    read_and_validate_eph_table,
    read_eph_table,
    validate_cross_table_by_quarter,
    validate_merged_dataset,
    validate_new_table,
    validate_quarter_pair,
    verify_parquet_file,
)
from eph_database.data.schemas import HOGAR_SCHEMA, INDIVIDUAL_SCHEMA
from eph_database.models import Quarter
from eph_database.sources.download import extract_release_csv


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

        with self.assertLogs("eph_database.data.quality", level=logging.WARNING) as cm:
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
        with self.assertLogs("eph_database.data.quality", level=logging.WARNING):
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
        with self.assertLogs("eph_database.data.quality", level=logging.WARNING):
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
        with self.assertLogs("eph_database.data.quality", level=logging.WARNING):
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

    def test_non_finite_floats_and_nan_tokens_handled_safely(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;ANO4;IX_TOT;IPCF\n"
                "H1;2025;4;NaN\n"
                "H2;2025;inf;inf\n"
                "H3;2025;-Infinity;-inf\n"
                "H4;2025;2;123,5\n"
            ).encode("utf-8")
        )
        with self.assertLogs("eph_database.data.quality", level=logging.WARNING) as cm:
            df = read_eph_table(
                raw_txt,
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="25-4T-hogar.txt",
            )

        self.assertEqual(df["IX_TOT"].to_list(), [4, None, None, 2])
        self.assertEqual(df["IPCF"].to_list(), [None, None, None, 123.5])
        log_output = "\n".join(cm.output)
        self.assertIn("IX_TOT", log_output)
        self.assertIn("IPCF", log_output)
        # NaN is a null token, so only inf/-inf (2 rows) are coerced in IPCF
        self.assertIn("converted 2 invalid value(s)", log_output)

        # Unlisted column containing 'inf' must infer as String, not Float64
        unlisted_txt = io.BytesIO(
            b"CODUSU;ANO4;UNLISTED_COL\nH1;2025;inf\nH2;2025;1.5\n"
        )
        with self.assertLogs("eph_database.data.quality", level=logging.WARNING):
            inferred = read_eph_table(
                unlisted_txt,
                schema=HOGAR_SCHEMA,
                strict_columns=False,
            )
        self.assertEqual(inferred.schema["UNLISTED_COL"], pl.String)

    def test_cp1252_fallback_decodes_accented_spanish_text(self):
        raw_cp1252 = (
            "CODUSU;ANO4;IV1_ESP;IV3_ESP\n"
            "H1;2025;Cabaña;Ladrillo común\n"
        ).encode("cp1252")
        with self.assertLogs("eph_database.data.quality", level=logging.WARNING) as cm:
            df = read_eph_table(
                io.BytesIO(raw_cp1252),
                schema=HOGAR_SCHEMA,
                separator=";",
                decimal_comma=True,
                source_name="25-4T-hogar.txt",
            )
        self.assertEqual(df["IV1_ESP"].to_list(), ["Cabaña"])
        self.assertEqual(df["IV3_ESP"].to_list(), ["Ladrillo común"])
        self.assertTrue(any("cp1252" in line for line in cm.output))

    def test_pp11d_cod_preserves_leading_zeros_as_string(self):
        raw_txt = io.BytesIO(
            (
                "CODUSU;ANO4;PP04D_COD;PP11D_COD\n"
                "P1;2025;01001;02001\n"
                "P2;2025;05002;06001\n"
            ).encode("utf-8")
        )
        df = read_eph_table(
            raw_txt,
            schema=INDIVIDUAL_SCHEMA,
            separator=";",
            decimal_comma=True,
        )
        self.assertEqual(df.schema["PP04D_COD"], pl.String)
        self.assertEqual(df.schema["PP11D_COD"], pl.String)
        self.assertEqual(df["PP04D_COD"].to_list(), ["01001", "05002"])
        self.assertEqual(df["PP11D_COD"].to_list(), ["02001", "06001"])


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

        with self.assertLogs("eph_database.data.merge", level=logging.WARNING):
            merged = concat_aligned([old_df, new_df], schema=HOGAR_SCHEMA)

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
        new_txt = io.BytesIO(
            (
                "CODUSU;ANO4;ITF;GDECIFR;V5_01\n"
                "H2;2025;928000;04;2\n"
            ).encode("utf-8")
        )

        base_df = read_eph_table(
            old_csv,
            schema=HOGAR_SCHEMA,
            separator=",",
            decimal_comma=False,
        )
        new_df = read_eph_table(
            new_txt,
            schema=HOGAR_SCHEMA,
            separator=";",
            decimal_comma=True,
        )
        merged = merge_dataframe(base_df, [new_df], schema=HOGAR_SCHEMA)

        self.assertEqual(merged.height, 2)
        self.assertEqual(merged["ITF"].to_list(), [50000, 928000])
        self.assertEqual(merged["GDECIFR"].to_list(), ["05", "04"])
        self.assertEqual(merged["V5"].to_list(), [1, None])
        self.assertEqual(merged["V5_01"].to_list(), [None, 2])

    def test_individual_schema_has_expected_key_types(self):
        self.assertEqual(INDIVIDUAL_SCHEMA["CH05"], pl.String)
        self.assertEqual(INDIVIDUAL_SCHEMA["CH15_COD"], pl.String)
        self.assertEqual(INDIVIDUAL_SCHEMA["PP04D_COD"], pl.String)
        self.assertEqual(INDIVIDUAL_SCHEMA["PP11D_COD"], pl.String)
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

        hogar_csv = extract_release_csv(hogar_zip)
        ind_csv = extract_release_csv(ind_zip)
        self.assertEqual(hogar_zip.tell(), 0)
        self.assertEqual(ind_zip.tell(), 0)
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
            with self.assertLogs("eph_database.data.merge", level=logging.WARNING):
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
        base_restored = read_release_parquet(pq_buf, schema=HOGAR_SCHEMA)
        merged = merge_dataframe(
            base_restored,
            [revised_q2],
            schema=HOGAR_SCHEMA,
            replace_quarters=[Quarter.parse("24-2T")],
        )
        self.assertEqual(merged["CODUSU"].to_list(), ["H1", "H2_NEW", "H3"])
        self.assertEqual(merged["TRIMESTRE"].to_list(), [1, 2, 3])
        self.assertEqual(merged["ITF"].to_list(), [100, 999, 300])


class TestExpandedQualityGatesAndConcat(unittest.TestCase):
    def test_concat_aligned_merges_multiple_frames_with_schema_evolution(self):
        df1 = pl.DataFrame(
            {
                "CODUSU": ["H1"],
                "ANO4": pl.Series([2023], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([3], dtype=pl.Int8),
                "V2_M": pl.Series([100], dtype=pl.Int64),
            }
        )
        df2 = pl.DataFrame(
            {
                "CODUSU": ["H2"],
                "ANO4": pl.Series([2023], dtype=pl.Int64),
                "TRIMESTRE": pl.Series([4], dtype=pl.Int8),
                "V2_01_M": pl.Series([200], dtype=pl.Int64),
            }
        )
        df3 = pl.DataFrame(
            {
                "V2_01_M": pl.Series([300], dtype=pl.Int64),
                "TRIMESTRE": pl.Series([1], dtype=pl.Int8),
                "ANO4": pl.Series([2024], dtype=pl.Int16),
                "CODUSU": ["H3"],
            }
        )
        with self.assertLogs("eph_database.data.merge", level=logging.WARNING):
            merged = concat_aligned([df1, df2, df3], schema=INDIVIDUAL_SCHEMA)

        self.assertEqual(merged.height, 3)
        self.assertEqual(merged.schema["ANO4"], pl.Int16)
        self.assertEqual(merged["CODUSU"].to_list(), ["H1", "H2", "H3"])
        self.assertEqual(merged["V2_M"].to_list(), [100, None, None])
        self.assertEqual(merged["V2_01_M"].to_list(), [None, 200, 300])

    def test_validate_new_table_checks_min_rows_key_nulls_and_weights(self):
        bad_df = pl.DataFrame(
            {
                "CODUSU": ["H1", None],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2025, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4], dtype=pl.Int8),
                "PONDERA": pl.Series([-5, 0], dtype=pl.Int32),
            }
        )
        report = validate_new_table(
            bad_df,
            dataset="hogar",
            expected_quarter=Quarter.parse("25-4T"),
            min_rows=10,
        )
        self.assertFalse(report.passed)
        joined = "\n".join(report.errors)
        self.assertIn("below minimum plausible threshold of 10", joined)
        self.assertIn("Required key column 'CODUSU'", joined)
        self.assertIn("negative value(s)", joined)
        self.assertIn("has no positive values", joined)

    def test_validate_quarter_pair_checks_row_ratio_and_orphans(self):
        q = Quarter.parse("25-4T")
        hogar = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2"],
                "NRO_HOGAR": pl.Series([1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2025, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4], dtype=pl.Int8),
            }
        )
        clean_ind = pl.DataFrame(
            {
                "CODUSU": ["H1", "H1", "H2"],
                "NRO_HOGAR": pl.Series([1, 1, 1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1, 2, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2025, 2025, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4, 4], dtype=pl.Int8),
            }
        )
        ok_report = validate_quarter_pair(hogar, clean_ind, quarter=q)
        self.assertTrue(ok_report.passed)
        self.assertEqual(ok_report.warnings, [])

        # High orphan ratio fails
        orphan_ind = pl.DataFrame(
            {
                "CODUSU": ["H1", "ORPHAN1", "ORPHAN2"],
                "NRO_HOGAR": pl.Series([1, 1, 1], dtype=pl.Int8),
                "COMPONENTE": pl.Series([1, 1, 1], dtype=pl.Int8),
                "ANO4": pl.Series([2025, 2025, 2025], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([4, 4, 4], dtype=pl.Int8),
            }
        )
        fail_report = validate_quarter_pair(
            hogar, orphan_ind, quarter=q, max_orphan_ratio=0.05
        )
        self.assertFalse(fail_report.passed)
        self.assertIn("referential integrity failed", fail_report.errors[0])

        # Low orphan ratio below threshold warns without failing
        warn_report = validate_quarter_pair(
            hogar, orphan_ind, quarter=q, max_orphan_ratio=0.80
        )
        self.assertTrue(warn_report.passed)
        self.assertEqual(len(warn_report.warnings), 1)

        # Fewer individuals than households fails
        too_few_ind = clean_ind.head(1)
        ratio_fail = validate_quarter_pair(hogar, too_few_ind, quarter=q)
        self.assertFalse(ratio_fail.passed)
        self.assertIn("fewer rows than hogar", ratio_fail.errors[0])

    def test_validate_cross_table_by_quarter_catches_single_bad_quarter(self):
        # 24-1T: 100 clean households, 200 matching individuals (0% orphans)
        # 24-2T: 2 households, 2 individuals with 1 orphan (50% orphans in 24-2T,
        #        but only 1/202 = 0.49% globally, which would pass a global check!)
        hogar = pl.DataFrame(
            {
                "CODUSU": [f"H1_{i}" for i in range(100)] + ["H2_0", "H2_1"],
                "NRO_HOGAR": pl.Series([1] * 102, dtype=pl.Int8),
                "ANO4": pl.Series([2024] * 102, dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1] * 100 + [2, 2], dtype=pl.Int8),
            }
        )
        ind = pl.DataFrame(
            {
                "CODUSU": (
                    [f"H1_{i}" for i in range(100)]
                    + [f"H1_{i}" for i in range(100)]
                    + ["H2_0", "ORPHAN_Q2"]
                ),
                "NRO_HOGAR": pl.Series([1] * 202, dtype=pl.Int8),
                "COMPONENTE": pl.Series(
                    [1] * 100 + [2] * 100 + [1, 1], dtype=pl.Int8
                ),
                "ANO4": pl.Series([2024] * 202, dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1] * 200 + [2, 2], dtype=pl.Int8),
            }
        )
        report = validate_cross_table_by_quarter(
            hogar,
            ind,
            hogar_rows_per_quarter={"24-1T": 100, "24-2T": 2},
            source_name="rebuild-cross-table",
            max_orphan_ratio=0.01,
        )
        self.assertFalse(report.passed)
        self.assertEqual(len(report.errors), 1)
        self.assertIn("Quarter 24-2T", report.errors[0])
        self.assertIn("50.00%", report.errors[0])

        # Also verifies per-quarter individual < hogar failure without duplicates
        low_ind_report = validate_cross_table_by_quarter(
            hogar,
            ind.filter(pl.col("TRIMESTRE") == 1),
            hogar_rows_per_quarter={"24-1T": 100, "24-2T": 2},
            source_name="rebuild-cross-table",
        )
        self.assertFalse(low_ind_report.passed)
        self.assertEqual(len(low_ind_report.errors), 1)
        self.assertIn("Quarter 24-2T", low_ind_report.errors[0])
        self.assertIn("fewer rows than hogar", low_ind_report.errors[0])

    def test_validate_merged_dataset_checks_accounting_and_quarters(self):
        merged = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2"],
                "ANO4": pl.Series([2024, 2024], dtype=pl.Int16),
                "TRIMESTRE": pl.Series([1, 2], dtype=pl.Int8),
            }
        )
        ok = validate_merged_dataset(
            merged,
            dataset="hogar",
            expected_quarters=["24-1T", "24-2T"],
            expected_row_count=2,
        )
        self.assertTrue(ok.passed)

        bad = validate_merged_dataset(
            merged,
            dataset="hogar",
            expected_quarters=["24-1T", "24-3T"],
            expected_row_count=5,
        )
        self.assertFalse(bad.passed)
        joined = "\n".join(bad.errors)
        self.assertIn("row count mismatch", joined)
        self.assertIn("missing expected quarter(s): ['24-3T']", joined)
        self.assertIn("unexpected quarter(s): ['24-2T']", joined)

    def test_verify_parquet_file_passes_and_detects_mismatches(self):
        df = pl.DataFrame(
            {
                "CODUSU": ["H1", "H2"],
                "ANO4": pl.Series([2025, 2025], dtype=pl.Int16),
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            pq_path = Path(tmpdir) / "hogar.parquet"
            save_dataframe_as_parquet(df, pq_path)

            verify_parquet_file(
                pq_path, expected_rows=2, expected_columns=["CODUSU", "ANO4"]
            )

            with self.assertRaises(QualityCheckError):
                verify_parquet_file(pq_path, expected_rows=3)

            with self.assertRaises(QualityCheckError):
                verify_parquet_file(
                    pq_path, expected_rows=2, expected_columns=["CODUSU"]
                )

            corrupt_path = Path(tmpdir) / "corrupt.parquet"
            corrupt_path.write_bytes(b"not-a-parquet-file")
            with self.assertRaises(QualityCheckError):
                verify_parquet_file(corrupt_path, expected_rows=2)


if __name__ == "__main__":
    unittest.main()
