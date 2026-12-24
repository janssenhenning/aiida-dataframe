# Changes

- Added data plugin "dataframe.parquet_frame". This plugin works equivalent to the original pandas dataframe plugin, but stores the underlying data in the form of a parquet file
- Added data plugin for dataframes from the polars package. Found under the entrypoint "dataframe.polars". The usage is exactly analogous to the pandas plugins. The underlying file in the repository is a parquet file.
