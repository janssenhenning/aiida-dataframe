"""Tests for command line interface."""

from datetime import date, time
from decimal import Decimal
import traceback

from click.testing import CliRunner
import numpy as np
from packaging.version import Version
import pandas as pd
import polars as pl
import pytest

from aiida.plugins import DataFactory

from aiida_dataframe.cli import export, list_, show

pandas_2_xfail = pytest.mark.xfail(
    Version(pd.__version__) >= Version("2.0.0")
    and Version(pd.__version__) < Version("3.0.0"),
    reason="Pandas 2 does not handle datetime64[s] with HDF5 correctly. Correct failure behaviour tested in test_roundtrip",
    raises=ValueError,
)


# pylint: disable=attribute-defined-outside-init
class TestDataCli:
    """Test verdi data cli plugin for the HDF5 Dataframe plugin."""

    def setup_method(self):
        """Prepare nodes for cli tests."""
        PandasFrameData = DataFactory("dataframe.frame")
        # Example from the pandas Docs
        df = pd.DataFrame(
            {
                "A": 1.0,
                "B": pd.Timestamp("20130102"),
                "C": pd.Series(1, index=list(range(4)), dtype="float32"),
                "D": np.array([3] * 4, dtype="int32"),
                "E": pd.Categorical(["test", "train", "test", "train"]),
                "F": "foo",
            }
        )
        self.df_node = PandasFrameData(df)
        self.df_node.store()
        self.runner = CliRunner()

    @pandas_2_xfail
    def test_dataframe_list(self):
        """Test 'verdi data dataframe list'
        Tests that it can be reached and that it lists the node we have set up.
        """
        result = self.runner.invoke(list_, catch_exceptions=False)

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        assert str(self.df_node.pk) in result.output

    @pandas_2_xfail
    def test_dataframe_export(self, file_regression):
        """Test 'verdi dataframe export'
        Tests that it can be reached and that it shows the contents of the node
        we have set up.
        """
        result = self.runner.invoke(
            export, [str(self.df_node.pk)], catch_exceptions=False
        )

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        file_regression.check(result.output.strip("\n"), extension=".csv")

    @pandas_2_xfail
    def test_dataframe_export_to_file(self, file_regression):
        """Test 'verdi dataframe export --outfile <FILENAME>'
        Tests that it can be reached and that it exports the contents of the node we have set up
        to the specified file correctly
        """
        TEST_FILE = "result.csv"

        with self.runner.isolated_filesystem():
            result = self.runner.invoke(
                export,
                [str(self.df_node.pk), "--outfile", TEST_FILE],
                catch_exceptions=False,
            )

            # Check for success
            assert result.exception is None, "".join(
                traceback.format_exception(*result.exc_info)
            )
            assert result.exit_code == 0, result.output

            with open(TEST_FILE, encoding="utf-8") as file:
                content = file.read()

            # The content of result.csv should be the same as in the test without --outfile
            file_regression.check(
                content, basename="test_dataframe_export", extension=".csv"
            )

    @pandas_2_xfail
    def test_dataframe_show(self, file_regression):
        """Test 'verdi dataframe show'
        Tests that it can be reached and that it shows the contents of the node
        we have set up.
        """
        result = self.runner.invoke(
            show, [str(self.df_node.pk)], catch_exceptions=False
        )

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        file_regression.check(result.output)


class TestParquetDataCli:
    """Test the verdi data cli for the pandas Parquet dataframe plugin"""

    def setup_method(self):
        """Prepare nodes for cli tests."""
        PandasFrameData = DataFactory("dataframe.parquet_frame")
        # Example from the pandas Docs
        df = pd.DataFrame(
            {
                "A": 1.0,
                "B": pd.Timestamp("20130102"),
                "C": pd.Series(1, index=list(range(4)), dtype="float32"),
                "D": np.array([3] * 4, dtype="int32"),
                "E": pd.Categorical(["test", "train", "test", "train"]),
                "F": "foo",
            }
        )
        self.df_node = PandasFrameData(df)
        self.df_node.store()
        self.runner = CliRunner()

    def test_dataframe_list(self):
        """Test 'verdi data dataframe list'
        Tests that it can be reached and that it lists the node we have set up.
        """
        result = self.runner.invoke(list_, catch_exceptions=False)

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        assert str(self.df_node.pk) in result.output

    def test_dataframe_export(self, file_regression):
        """Test 'verdi dataframe export'
        Tests that it can be reached and that it shows the contents of the node
        we have set up.
        """
        result = self.runner.invoke(
            export, [str(self.df_node.pk)], catch_exceptions=False
        )

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        file_regression.check(result.output.strip("\n"), extension=".csv")

    def test_dataframe_export_to_file(self, file_regression):
        """Test 'verdi dataframe export --outfile <FILENAME>'
        Tests that it can be reached and that it exports the contents of the node we have set up
        to the specified file correctly
        """
        TEST_FILE = "result.csv"

        with self.runner.isolated_filesystem():
            result = self.runner.invoke(
                export,
                [str(self.df_node.pk), "--outfile", TEST_FILE],
                catch_exceptions=False,
            )

            # Check for success
            assert result.exception is None, "".join(
                traceback.format_exception(*result.exc_info)
            )
            assert result.exit_code == 0, result.output

            with open(TEST_FILE, encoding="utf-8") as file:
                content = file.read()

            # The content of result.csv should be the same as in the test without --outfile
            file_regression.check(
                content, basename="test_dataframe_export", extension=".csv"
            )

    def test_dataframe_show(self, file_regression):
        """Test 'verdi dataframe show'
        Tests that it can be reached and that it shows the contents of the node
        we have set up.
        """
        result = self.runner.invoke(
            show, [str(self.df_node.pk)], catch_exceptions=False
        )

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        file_regression.check(result.output)


class TestPolarsDataCLI:
    """Test the verdi data cli for the polars dataframe plugin"""

    def setup_method(self):
        """Prepare nodes for cli tests."""
        PolarsFrameData = DataFactory("dataframe.polars")
        # Example from the pandas Docs
        df = pl.DataFrame(
            {
                # Numeric (Signed, Unsigned, Float, Decimal)
                "int_col": pl.Series([1, -2, 3], dtype=pl.Int64),
                "uint_col": pl.Series([10, 20, 30], dtype=pl.UInt8),
                "float_col": pl.Series([1.5, 2.75, None], dtype=pl.Float64),
                "decimal_col": pl.Series(
                    [Decimal("12.34"), Decimal("56.78"), Decimal("90.00")],
                    dtype=pl.Decimal(precision=10, scale=2),
                ),
                # Boolean & Binary
                "bool_col": pl.Series([True, False, True], dtype=pl.Boolean),
                # Text & Categorical
                "str_col": pl.Series(["alpha", "beta", "gamma"], dtype=pl.String),
                "cat_col": pl.Series(["low", "high", "low"], dtype=pl.Categorical),
                "enum_col": pl.Series(
                    ["small", "medium", "large"],
                    dtype=pl.Enum(["small", "medium", "large"]),
                ),
                # Temporal (Date, Datetime with unit/tz, Time, Duration)
                "date_col": pl.Series(
                    [date(2026, 1, 1), date(2026, 6, 15), date(2026, 12, 31)],
                    dtype=pl.Date,
                ),
                "time_col": pl.Series(
                    [time(9, 0), time(14, 15), time(23, 59)], dtype=pl.Time
                ),
            }
        )
        self.df_node = PolarsFrameData(df)
        self.df_node.store()
        self.runner = CliRunner()

    def test_dataframe_list(self):
        """Test 'verdi data dataframe list'
        Tests that it can be reached and that it lists the node we have set up.
        """
        result = self.runner.invoke(list_, catch_exceptions=False)

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        assert str(self.df_node.pk) in result.output

    def test_dataframe_export(self, file_regression):
        """Test 'verdi dataframe export'
        Tests that it can be reached and that it shows the contents of the node
        we have set up.
        """
        result = self.runner.invoke(
            export, [str(self.df_node.pk)], catch_exceptions=False
        )

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        file_regression.check(
            result.output.strip("\n"),
            basename="test_dataframe_export_polars",
            extension=".csv",
        )

    def test_dataframe_export_to_file(self, file_regression):
        """Test 'verdi dataframe export --outfile <FILENAME>'
        Tests that it can be reached and that it exports the contents of the node we have set up
        to the specified file correctly
        """
        TEST_FILE = "result.csv"

        with self.runner.isolated_filesystem():
            result = self.runner.invoke(
                export,
                [str(self.df_node.pk), "--outfile", TEST_FILE],
                catch_exceptions=False,
            )

            # Check for success
            assert result.exception is None, "".join(
                traceback.format_exception(*result.exc_info)
            )
            assert result.exit_code == 0, result.output

            with open(TEST_FILE, encoding="utf-8") as file:
                content = file.read()

            # The content of result.csv should be the same as in the test without --outfile
            file_regression.check(
                content, basename="test_dataframe_export_polars", extension=".csv"
            )

    def test_dataframe_show(self, file_regression):
        """Test 'verdi dataframe show'
        Tests that it can be reached and that it shows the contents of the node
        we have set up.
        """
        result = self.runner.invoke(
            show, [str(self.df_node.pk)], catch_exceptions=False
        )

        # Check for success
        assert result.exception is None, "".join(
            traceback.format_exception(*result.exc_info)
        )
        assert result.exit_code == 0, result.output

        file_regression.check(result.output, basename="test_dataframe_show_polars")
