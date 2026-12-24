"""
Tests for the polars Dataframe data plugin
"""

from datetime import date, datetime, time, timedelta
from decimal import Decimal

import polars as pl
from polars.testing import assert_frame_equal  # pylint: disable=wrong-import-position
import pytest

from aiida.common import exceptions
from aiida.orm import QueryBuilder, load_node
from aiida.plugins import DataFactory


class TestPolarsFrameData:
    """
    Test class for the polars dataframe data plugin
    """

    def get_test_dataframe(self):
        """
        Return an example polars dataframe with a variety of different datatypes
        """

        return pl.DataFrame(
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
                "binary_col": pl.Series([b"abc", b"def", b"ghi"], dtype=pl.Binary),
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
                "datetime_s_col": pl.Series(
                    [datetime(2026, 1, 1, 12, 0), datetime(2026, 6, 15, 8, 30), None],
                    dtype=pl.Datetime("ms", time_zone="UTC"),
                ),
                "time_col": pl.Series(
                    [time(9, 0), time(14, 15), time(23, 59)], dtype=pl.Time
                ),
                "duration_col": pl.Series(
                    [timedelta(hours=1), timedelta(minutes=30), timedelta(days=2)],
                    dtype=pl.Duration("ms"),
                ),
                # Nested Types (List, Fixed-size Array, Struct)
                "list_col": pl.Series(
                    [[1, 2], [3], [4, 5, 6]], dtype=pl.List(pl.Int32)
                ),
                "array_col": pl.Series(
                    [[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]], dtype=pl.Array(pl.Float32, 2)
                ),
                "struct_col": pl.Series(
                    [
                        {"real": 1.0, "imag": 2.0},
                        {"real": 3.0, "imag": -1.5},
                        {"real": 0.0, "imag": 4.0},
                    ],
                    dtype=pl.Struct({"real": pl.Float64, "imag": pl.Float64}),
                ),
            }
        )

    def test_roundtrip(self):
        """
        Make sure that the dataframe that is loaded from the file repository
        is equal to the one we put in
        """

        df = self.get_test_dataframe()

        PolarsFrameData = DataFactory("dataframe.polars")

        node = PolarsFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    def test_wrong_inputs(self):
        """
        Wrong inputs given to __init__
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        # No data
        with pytest.raises(TypeError):
            PolarsFrameData(None)

        # Wrong type
        with pytest.raises(TypeError):
            PolarsFrameData([1, 2, 3])

    def test_modification_after_store(self):
        """
        Raise if the dataframe is modified after storing
        """

        PolarsFrameData = DataFactory("dataframe.polars")

        df = self.get_test_dataframe()

        node = PolarsFrameData(df)
        node.store()

        with pytest.raises(exceptions.ModificationNotAllowed):
            node.df = node.df.rename({"int_col": "renamed"})

    def test_modification_before_store(self):
        """
        Test that modifying the dataframe before storing is propagated
        """

        PolarsFrameData = DataFactory("dataframe.polars")

        df = self.get_test_dataframe()

        node = PolarsFrameData(df)
        node.df = node.df.rename({"int_col": "renamed"})
        node.store()

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df.rename({"int_col": "renamed"}))

    def test_empty_dataframe(self):
        """
        Test that storing an empty dataframe works
        """

        PolarsFrameData = DataFactory("dataframe.polars")

        df = pl.DataFrame(schema=["A", "B"])

        node = PolarsFrameData(df)
        node.store()

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    def test_non_default_filename(self):
        """
        Test that modifying the dataframe before storing is propagated
        """

        PolarsFrameData = DataFactory("dataframe.polars")

        df = self.get_test_dataframe()

        node = PolarsFrameData(df, filename="non_default.h5")
        node.store()

        assert node.base.repository.list_object_names() == ["non_default.h5"]

        loaded = load_node(node.pk)
        assert loaded is not node
        assert loaded.base.repository.list_object_names() == ["non_default.h5"]
        assert_frame_equal(loaded.df, df)

    def test_modification_store_already_stored(self):
        """
        Test that callign store on an already stroed node does nothing
        (Including crashes)
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        df = self.get_test_dataframe()

        node = PolarsFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

        loaded_store = loaded.store()
        assert loaded_store is loaded
        assert_frame_equal(loaded_store.df, df)

    def test_query_columns(self):
        """
        Test that the dataframe can be queried for by the column names
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        df = self.get_test_dataframe()

        node_1 = PolarsFrameData(df)
        node_1.store()
        assert node_1.is_stored

        node_2 = PolarsFrameData(df)
        node_2.df = node_2.df.rename({"int_col": "renamed"})
        node_2.store()
        assert node_2.is_stored

        query = QueryBuilder().append(
            PolarsFrameData, filters={"attributes.columns": {"contains": ["int_col"]}}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == node_1.uuid

    def test_query_dtypes(self):
        """
        Test that the dataframe can be queried for by the datatypes of the columns
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        df = self.get_test_dataframe()

        node_1 = PolarsFrameData(df)
        node_1.store()
        assert node_1.is_stored

        node_2 = PolarsFrameData(df)
        node_2.df = node_2.df.drop("bool_col")
        node_2.store()
        assert node_2.is_stored

        query = QueryBuilder().append(
            PolarsFrameData, filters={"attributes.dtypes": {"contains": ["Boolean"]}}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == node_1.uuid

    def test_query_version(self):
        """
        Test that we can query for nodes by the polars version used to create their files
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        df = self.get_test_dataframe()

        node_1 = PolarsFrameData(df)
        node_1.store()
        assert node_1.is_stored

        query = QueryBuilder().append(
            PolarsFrameData, filters={"attributes.polars_version": pl.__version__}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == node_1.uuid

    def test_modification_in_place(self):
        """
        Check that a modification of the dataframe using an in-place
        method is correctly propagated to the database
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        df = self.get_test_dataframe()

        node = PolarsFrameData(df)

        node.df.drop_in_place("int_col")
        assert "int_col" not in node.df.columns
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, node.df)
        assert "int_col" not in loaded.df.columns

    def test_modification_in_place_after_store(self):
        """
        Check that an inplace modification is ignored when performed after the
        store.
        """

        PolarsFrameData = DataFactory("dataframe.polars")
        df = self.get_test_dataframe()

        node = PolarsFrameData(df)
        node.store()
        assert node.is_stored
        node.df.drop_in_place("int_col")
        assert "int_col" in node.df  # The aboe function call is ignored
