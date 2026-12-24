"""Tests for Data plugin."""

import numpy as np
from packaging.version import Version
import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

from aiida.common import exceptions
from aiida.orm import QueryBuilder, load_node
from aiida.plugins import DataFactory

pandas_2_xfail = pytest.mark.xfail(
    Version(pd.__version__) >= Version("2.0.0")
    and Version(pd.__version__) < Version("3.0.0"),
    reason="Pandas 2 does not handle datetime64[s] with HDF5 correctly. Correct failure behaviour tested in test_roundtrip",
    raises=ValueError,
)


def get_test_dataframe():
    """
    Example from pandas docs
    """
    return pd.DataFrame(
        {
            "A": 1.0,
            "B": pd.Timestamp("20130102"),
            "C": pd.Series(1, index=list(range(4))),
            "D": np.array([3] * 4),
            "E": pd.Categorical(["test", "train", "test", "train"]),
            "F": "foo",
        }
    )


@pytest.mark.parametrize(
    "entry_point",
    ("dataframe.frame", "dataframe.parquet_frame"),
)
class TestDataFrameDataClass:
    """
    Class for testing the pandas dataframe plugins
    The class is parametrized to test both the hdf5 and the
    parquet data plugins
    """

    def test_roundtrip(self, entry_point):
        """
        Simple test of storing a Dataframe in the database and ensuring
        the contents stay the same after retrieving it from the DataBase
        """

        df = get_test_dataframe()

        PandasFrameData = DataFactory(entry_point)
        if (
            Version(pd.__version__) >= Version("2.0.0")
            and Version(pd.__version__) < Version("3.0.0")
            and entry_point == "dataframe.frame"
        ):
            with pytest.raises(ValueError) as excinfo:
                node = PandasFrameData(df)
            assert "datetime64" in str(excinfo.value)
        else:
            node = PandasFrameData(df)
            node.store()
            assert node.is_stored

            loaded = load_node(node.pk)
            assert loaded is not node
            assert_frame_equal(loaded.df, df)

    def test_multiindex_columns_roundtrip(self, entry_point):
        """
        Test that MultiIndex columns are correctly reconstructed
        """

        df = pd.DataFrame(
            {
                "row": [0, 1, 2],
                "One_X": [1.1, 1.1, 1.1],
                "One_Y": [1.2, 1.2, 1.2],
                "Two_X": [1.11, 1.11, 1.11],
                "Two_Y": [1.22, 1.22, 1.22],
            }
        )
        df = df.set_index("row")
        df.columns = pd.MultiIndex.from_tuples(
            [tuple(c.split("_")) for c in df.columns]
        )

        PandasFrameData = DataFactory(entry_point)
        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    def test_multiindex_index_roundtrip(self, entry_point):
        """
        Test that MultiIndex indices are correctly reconstructed
        """
        coords = [
            ("AA", "one"),
            ("AA", "six"),
            ("BB", "one"),
            ("BB", "two"),
            ("BB", "six"),
        ]
        index = pd.MultiIndex.from_tuples(coords)
        df = pd.DataFrame([11, 22, 33, 44, 55], index, ["MyData"])

        PandasFrameData = DataFactory(entry_point)
        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    @pandas_2_xfail
    def test_query_columns(self, entry_point):
        """
        Test querying for DataFrames containing specific column names
        """

        PandasFrameData = DataFactory(entry_point)
        df = get_test_dataframe()

        df_node_1 = PandasFrameData(df)
        df_node_1.store()

        df2 = get_test_dataframe()
        df2 = df2.rename(columns={"A": "A_RENAMED"})
        df_node_2 = PandasFrameData(df2)
        df_node_2.store()

        query = QueryBuilder().append(
            PandasFrameData, filters={"attributes.columns": {"contains": ["A"]}}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == df_node_1.uuid

    def test_query_multiindex_columns(self, entry_point):
        """
        Test querying for DataFrames containing specific column names
        """

        PandasFrameData = DataFactory(entry_point)

        df = pd.DataFrame(
            {
                "row": [0, 1, 2],
                "One_X": [1.1, 1.1, 1.1],
                "One_Y": [1.2, 1.2, 1.2],
                "Two_X": [1.11, 1.11, 1.11],
                "Two_Y": [1.22, 1.22, 1.22],
            }
        )
        df = df.set_index("row")
        df.columns = pd.MultiIndex.from_tuples(
            [tuple(c.split("_")) for c in df.columns]
        )

        df_node_1 = PandasFrameData(df)
        df_node_1.store()

        df = pd.DataFrame(
            {
                "row": [0, 1, 2],
                "OneRename_X": [1.1, 1.1, 1.1],
                "One_Y": [1.2, 1.2, 1.2],
                "Two_X": [1.11, 1.11, 1.11],
                "Two_Y": [1.22, 1.22, 1.22],
            }
        )
        df = df.set_index("row")
        df.columns = pd.MultiIndex.from_tuples(
            [tuple(c.split("_")) for c in df.columns]
        )

        df_node_2 = PandasFrameData(df)
        df_node_2.store()

        query = QueryBuilder().append(
            PandasFrameData,
            filters={"attributes.columns": {"contains": [["One", "X"]]}},
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == df_node_1.uuid

    @pandas_2_xfail
    def test_query_index(self, entry_point):
        """
        Test querying for DataFrames on the index attribute
        """
        df = pd.DataFrame(
            {
                "row": [0, 1, 2],
                "One_X": [1.1, 1.1, 1.1],
                "One_Y": [1.2, 1.2, 1.2],
                "Two_X": [1.11, 1.11, 1.11],
                "Two_Y": [1.22, 1.22, 1.22],
            }
        )
        df = df.set_index("row")
        PandasFrameData = DataFactory(entry_point)
        df_node_1 = PandasFrameData(df)
        df_node_1.store()

        df = get_test_dataframe()

        df_node_2 = PandasFrameData(df)
        df_node_2.store()

        query = QueryBuilder().append(
            PandasFrameData, filters={"attributes.index": {"shorter": 4}}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == df_node_1.uuid

    def test_complex_hdf5(self, entry_point):
        """
        Make sure that non-serializable things are caught
        early before storing the Dataframe
        """

        df = pd.DataFrame(
            {
                "A": 1 + 2j,
                "B": np.array([3 + 4j] * 4),
            }
        )

        PandasFrameData = DataFactory(entry_point)
        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    def test_complex_multiindex_columns(self, entry_point):
        """
        Make sure that non-serializable things are caught
        early before storing the Dataframe
        """

        PandasFrameData = DataFactory(entry_point)

        df = pd.DataFrame(
            {
                "row": [0, 1, 2],
                "One_X": np.array([3 + 4j] * 3),
                "One_Y": np.array([3 + 4j] * 3),
                "Two_X": np.array([3 + 4j] * 3),
                "Two_Y": np.array([3 + 4j] * 3),
            }
        )
        df = df.set_index("row")
        df.columns = pd.MultiIndex.from_tuples(
            [tuple(c.split("_")) for c in df.columns]
        )

        PandasFrameData = DataFactory(entry_point)
        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    def test_nan_values_hdf5(self, entry_point):
        """
        Make sure that NaNs are eliminated (transformed to None)
        before being stored in the Database
        """

        df = pd.DataFrame(
            {
                "None": [
                    np.nan,
                    float("NaN"),
                    np.inf,
                    float("inf"),
                ],
            }
        )

        PandasFrameData = DataFactory(entry_point)
        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    def test_wrong_inputs(self, entry_point):
        """
        Wrong inputs given to __init__
        """

        PandasFrameData = DataFactory(entry_point)
        # No data
        with pytest.raises(TypeError):
            PandasFrameData(None)

        # Wrong type
        with pytest.raises(TypeError):
            PandasFrameData([1, 2, 3])

    @pandas_2_xfail
    def test_modification_after_store(self, entry_point):
        """
        Raise if the dataframe is modified after storing
        """

        PandasFrameData = DataFactory(entry_point)

        df = get_test_dataframe()

        node = PandasFrameData(df)
        node.store()

        with pytest.raises(exceptions.ModificationNotAllowed):
            node.df = node.df.rename({"A": "A_rename"})

    @pandas_2_xfail
    def test_modification_before_store(self, entry_point):
        """
        Test that modifying the dataframe before storing is propagated
        """

        PandasFrameData = DataFactory(entry_point)

        df = get_test_dataframe()

        node = PandasFrameData(df)
        node.df = node.df.rename({"A": "A_rename"})
        node.store()

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df.rename({"A": "A_rename"}))

    @pandas_2_xfail
    def test_setitem_modification(self, entry_point):
        """
        Test that modifying the dataframe before storing is propagated
        """

        PandasFrameData = DataFactory(entry_point)

        df = get_test_dataframe()
        df_changed = df.copy(deep=True)
        df_changed["F"] = ["foo", "foo", "bar", "bar"]

        node = PandasFrameData(df)
        node.df["F"] = ["foo", "foo", "bar", "bar"]
        node.store()

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df_changed)

    def test_empty_dataframe(self, entry_point):
        """
        Test that storing an empty dataframe works
        """

        PandasFrameData = DataFactory(entry_point)

        df = pd.DataFrame([], columns=["A", "B"])

        node = PandasFrameData(df)
        node.store()

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

    @pandas_2_xfail
    def test_modification_before_instance_update(self, entry_point):
        """
        Test that modifying the dataframe before storing is propagated
        """

        PandasFrameData = DataFactory(entry_point)

        df = get_test_dataframe()
        df_changed = df.copy(deep=True)
        df_changed = df_changed.set_index("C")

        node = PandasFrameData(df)
        node.df = node.df.set_index("C")
        assert_frame_equal(node.df, df_changed)

    @pandas_2_xfail
    def test_non_default_filename(self, entry_point):
        """
        Test that modifying the dataframe before storing is propagated
        """

        PandasFrameData = DataFactory(entry_point)

        df = get_test_dataframe()

        node = PandasFrameData(df, filename="non_default.h5")
        node.store()

        assert node.base.repository.list_object_names() == ["non_default.h5"]

        loaded = load_node(node.pk)
        assert loaded is not node
        assert loaded.base.repository.list_object_names() == ["non_default.h5"]
        assert_frame_equal(loaded.df, df)

    @pandas_2_xfail
    def test_modification_store_already_stored(self, entry_point):
        """
        Test that callign store on an already stroed node does nothing
        (Including crashes)
        """

        PandasFrameData = DataFactory(entry_point)
        df = get_test_dataframe()

        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        loaded = load_node(node.pk)
        assert loaded is not node
        assert_frame_equal(loaded.df, df)

        loaded_store = loaded.store()
        assert loaded_store is loaded
        assert_frame_equal(loaded_store.df, df)

    @pandas_2_xfail
    def test_query_version(self, entry_point):
        """Test that the dataframe can be queried for via the version attribute"""

        PandasFrameData = DataFactory(entry_point)
        df = get_test_dataframe()

        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        query = QueryBuilder().append(
            PandasFrameData, filters={"attributes.pandas_version": pd.__version__}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == node.uuid

    @pandas_2_xfail
    def test_query_dtypes(self, entry_point):
        """Test that the dataframe can be queried for via the version attribute"""

        PandasFrameData = DataFactory(entry_point)
        df = get_test_dataframe()

        node = PandasFrameData(df)
        node.store()
        assert node.is_stored

        node_2 = PandasFrameData(df)
        node_2.df = node_2.df.drop(columns=["E"])  # Drop categorical data
        node_2.store()
        assert node_2.is_stored

        query = QueryBuilder().append(
            PandasFrameData, filters={"attributes.dtypes": {"contains": ["category"]}}
        )

        assert len(query.all()) == 1
        assert query.one()[0].uuid == node.uuid
