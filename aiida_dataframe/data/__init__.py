"""
Data types provided by plugin

Register data types via the "aiida.data" entry point in pyproject.toml.
"""

from .dataframe import PandasFrameData
from .pandas_parquet import PandasParquetFrameData
from .polars import PolarsFrameData

__all__ = ("PandasFrameData", "PandasParquetFrameData", "PolarsFrameData")
