"""
This module defines a AiiDA Data plugin for pandas DataFrames to be
stored in the file repository as Parquet files

The reason for including an additional file plugin for parquet files is the
future inclusion of support for polars dataframes which do not have hdf5 IO support
but support the parquet format
"""

from __future__ import annotations

import hashlib
from pathlib import Path
import tempfile
from typing import Any

import pandas as pd
from pandas.util import hash_pandas_object  # pylint: disable=no-name-in-module

from aiida.common import exceptions
from aiida.orm import SinglefileData


class PandasParquetFrameData(SinglefileData):
    """
    Data plugin for pandas DataFrame objects. Dataframes are stored in the form of parquet files
    using the :py:meth:`~pandas.DataFrame.to_parquet()` method  and stored in the
    file repository and are deserialized using :py:func:`~pandas.read_parquet()`

    The whole DataFrame can be retrieved by using the :py:meth:`df` property
    The names of columns and indices are stored in attributes to be queryable through
    the database

    :param df: pandas Dataframe
    """

    DEFAULT_FILENAME = "dataframe.parquet"

    def __init__(
        self, df: pd.DataFrame, filename: str | None = None, **kwargs: Any
    ) -> None:
        if df is None:
            raise TypeError("the `df` argument cannot be `None`.")

        if not isinstance(df, pd.DataFrame):
            raise TypeError("the `df` argument is not a pandas DataFrame.")

        super().__init__(None, **kwargs)
        self._update_dataframe(df, filename=filename)
        self._df = df

    def _update_dataframe(self, df: pd.DataFrame, filename: str | None = None) -> None:
        """
        Update the stored HDF5 file. Raises if the node is already stored
        """
        if self.is_stored:
            raise exceptions.ModificationNotAllowed(
                "cannot update the DataFrame on a stored node"
            )

        df = df.copy()

        # The filename property on the class might not be set at this point (this happens only after a set_file call)
        # Therefore a fallback is needed when no filename is specified on this method directly
        if filename is None:
            try:
                filename = self.filename
            except AttributeError:
                filename = self.DEFAULT_FILENAME

        # The parquet file does not support timestamps datatypes like datetime64[s] and automatically converts them
        # to datetime64[ms]. Unfortunately it does not roudtrip these columns back to datetime64[s] when reading.
        # Therefore a record has to be kept of which columns are of the problematic datatype and stored as a internal
        # attribute alongside the data hash. Then when reconstructing the conversion back is done according to those
        # stored columns
        datetime_sec_columns = [
            col for col, dtype in df.dtypes.items() if dtype == "datetime64[s]"
        ]

        # parquet also has no native support for complex types. We also need a manual conversion and reconversion here
        # In contrast to the datetime we also need to manually define the format that should be used to store the numbers
        # in the parquet file

        complex_number_columns = df.select_dtypes(include="complex").columns.tolist()
        for col in complex_number_columns:
            arr = df[col].to_numpy()
            df = df.drop(columns=col)
            # Here we need to distiguish the cases of flat and layered columns
            if isinstance(col, str):
                # Flat names
                # internal columns for storing the real/imaginary parts
                df[f"__{col}__real__"] = arr.real
                df[f"__{col}__imag__"] = arr.imag
            else:
                # Layered columns, we use the last layer where we split
                df[tuple([*col[:-1], f"__{col[-1]}__real__"])] = arr.real
                df[tuple([*col[:-1], f"__{col[-1]}__imag__"])] = arr.imag

        # We write the HDF file out to a temporary directory first
        # to reopen it as a byte IO stream as the AiiDA file repository expects
        with tempfile.TemporaryDirectory() as td:
            df.to_parquet(Path(td) / filename, engine="pyarrow")
            with open(Path(td) / filename, "rb") as file:
                self.set_file(file, filename=filename)

        self.base.attributes.set("_pandas_data_hash", self._hash_dataframe(df))
        self.base.attributes.set("_datetime_second_columns", datetime_sec_columns)
        self.base.attributes.set("_complex_number_columns", complex_number_columns)
        self.base.attributes.set("pandas_version", pd.__version__)
        self.base.attributes.set("index", list(df.index))
        self.base.attributes.set("columns", list(df.columns.to_flat_index()))
        self.base.attributes.set("dtypes", [str(dtype) for dtype in df.dtypes])
        self._df = df

    @staticmethod
    def _hash_dataframe(df):
        """
        Return a hash corresponding to the Data inside the dataframe (not column names)
        """
        return hashlib.sha256(hash_pandas_object(df, index=True).to_numpy()).hexdigest()

    def _get_dataframe_from_repo(self) -> pd.DataFrame:
        """
        Get dataframe associated with this node from the file repository.
        """
        with self.open(self.filename, mode="rb") as file:
            df = pd.read_parquet(file)

        # Convert the datetime64[ms] columns that were previously of the type
        # datetime64[s] to their correct type
        for col in self.base.attributes.get("_datetime_second_columns"):
            df[col] = df[col].dt.as_unit("s")

        # Convert the complex numbers back to complex numbers
        for col in self.base.attributes.get("_complex_number_columns"):
            # Here we need to distiguish the cases of flat and layered columns
            # Note we need to provide the index explicitly as tuples
            # for pandas to understand we are talking about multiindices
            # otherwise pandas would iterate over the key and index all items individually
            if isinstance(col, str):
                real_column_name = f"__{col}__real__"
                imag_column_name = f"__{col}__imag__"
                column_name = col
            else:
                real_column_name = tuple([*col[:-1], f"__{col[-1]}__real__"])
                imag_column_name = tuple([*col[:-1], f"__{col[-1]}__imag__"])
                column_name = tuple(col)

            real = df[real_column_name]
            imag = df[imag_column_name]
            df[column_name] = real + 1j * imag
            df = df.drop(columns=[real_column_name, imag_column_name])
        return df

    def _get_dataframe(self) -> pd.DataFrame:
        """
        Get dataframe associated with this node.
        """
        try:
            df = self._df
        except AttributeError:
            df = self._df = self._get_dataframe_from_repo()

        if self.is_stored:
            return df.copy(deep=True)
        return df

    @property
    def df(self) -> pd.DataFrame:
        """
        Return the pandas DataFrame instance associated with this node

        If the node is already stored in the database, each access of this
        property will result in a deep copy of the dataframe being returned
        to avoid the df property coming out of sync with the underlying HDF file
        via e.g. in place modifications methods within pandas
        """
        return self._get_dataframe()

    @df.setter
    def df(self, df: pd.DataFrame) -> None:
        """
        Update the associated dataframe
        """
        self._update_dataframe(df)

    def store(self, *args, **kwargs) -> PandasParquetFrameData:
        """
        Store the node. Before the node is stored
        sync the HDF5 storage with the _df attribute on the node
        This catches changes to the node made by using __setitem__
        on the dataframe e.g. `df["A"] = new_value`
        This is only done if the hashes of the DATA inside the dataframe does not match up
        """
        if not self.is_stored:
            # Check if the dataframe directly attached to the node
            # has been mutated in place before storing
            # If so the underlying file is updated
            current_hash = self._hash_dataframe(self._df)
            if current_hash != self.base.attributes.get("_pandas_data_hash"):
                self._update_dataframe(self._df)

        return super().store(*args, **kwargs)
