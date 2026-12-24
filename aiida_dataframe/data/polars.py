"""
This module defines a AiiDA Data plugin for polars DataFrames to be
stored in the file repository as parquet files
"""

from __future__ import annotations

from pathlib import Path
import tempfile
from typing import Any

import polars as pl

from aiida.common import exceptions
from aiida.orm import SinglefileData


class PolarsFrameData(SinglefileData):
    """
    Data plugin for polars DataFrame objects. Dataframes are serialized to parquet
    using the :py:meth:`~polars.DataFrame.write_parquet()` method  and stored in the
    file repository and are deserialized using :py:func:`~polars.read_parquet()`

    The whole DataFrame can be retrieved by using the :py:meth:`df` property
    The names of columns and indices are stored in attributes to be queryable through
    the database

    :param df: polars Dataframe
    """

    DEFAULT_FILENAME = "dataframe.parquet"

    def __init__(
        self, df: pl.DataFrame, filename: str | None = None, **kwargs: Any
    ) -> None:
        if df is None:
            raise TypeError("the `df` argument cannot be `None`.")

        if not isinstance(df, pl.DataFrame):
            raise TypeError("the `df` argument is not a polars DataFrame.")

        super().__init__(None, **kwargs)
        self._update_dataframe(df, filename=filename)
        self._df = df

    def _update_dataframe(self, df: pl.DataFrame, filename: str | None = None) -> None:
        """
        Update the stored HDF5 file. Raises if the node is already stored
        """
        if self.is_stored:
            raise exceptions.ModificationNotAllowed(
                "cannot update the DataFrame on a stored node"
            )

        # The filename property on the class might not be set at this point (this happens only after a set_file call)
        # Therefore a fallback is needed when no filename is specified on this method directly
        if filename is None:
            try:
                filename = self.filename
            except AttributeError:
                filename = self.DEFAULT_FILENAME

        # We write the HDF file out to a temporary directory first
        # to reopen it as a byte IO stream as the AiiDA file repository expects
        with tempfile.TemporaryDirectory() as td:
            df.write_parquet(Path(td) / filename)
            with open(Path(td) / filename, "rb") as file:
                self.set_file(file, filename=filename)

        self.base.attributes.set("_polars_dataframe_hash", self._hash_dataframe(df))
        self.base.attributes.set("polars_version", pl.__version__)
        self.base.attributes.set("columns", df.columns)
        self.base.attributes.set("dtypes", [str(dtype) for dtype in df.dtypes])
        self._df = df

    @staticmethod
    def _hash_dataframe(df: pl.DataFrame, seed: int = 42) -> int:
        """
        Return a hash of the contents of the dataframe
        """
        return df.hash_rows(seed=seed).hash(seed=seed).sum()  # type: ignore

    def _get_dataframe_from_repo(self) -> pl.DataFrame:
        """
        Get dataframe associated with this node from the file repository.
        """
        with self.open(self.filename, mode="rb") as file:
            df = pl.read_parquet(file)

        return df

    def _get_dataframe(self) -> pl.DataFrame:
        """
        Get dataframe associated with this node.
        """
        try:
            df = self._df
        except AttributeError:
            df = self._df = self._get_dataframe_from_repo()

        if self.is_stored:
            return df.clone()
        return df

    @property
    def df(self) -> pl.DataFrame:
        """
        Return the polars DataFrame instance associated with this node

        If the node is already stored in the database, each access of this
        property will result in a deep copy of the dataframe being returned
        to avoid the df property coming out of sync with the underlying HDF file
        via e.g. in place modifications methods within polars
        """
        return self._get_dataframe()

    @df.setter
    def df(self, df: pl.DataFrame) -> None:
        """
        Update the associated dataframe
        """
        self._update_dataframe(df)

    def store(self, *args, **kwargs) -> PolarsFrameData:
        """
        Store the node. Before the node is stored
        sync the file storage with the _df attribute on the node
        This catches changes to the node made by using in-place methods
        on the dataframe e.g. `df.drop_in_place()`
        This is only done if the hashes of the current dataframe does not match up with the
        last stored hash
        """
        if not self.is_stored:
            # Check if the dataframe directly attached to the node
            # has been mutated in place before storing
            # If so the underlying file is updated
            current_hash = self._hash_dataframe(self._df)
            if current_hash != self.base.attributes.get("_polars_dataframe_hash"):
                self._update_dataframe(self._df)

        return super().store(*args, **kwargs)
