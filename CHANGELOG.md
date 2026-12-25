# Changes

## 0.3.0

- Added data plugin "dataframe.parquet_frame". This plugin works equivalent to the original pandas dataframe plugin, but stores the underlying data in the form of a parquet file
- Added data plugin for dataframes from the polars package. Found under the entrypoint "dataframe.polars". The usage is exactly analogous to the pandas plugins. The underlying file in the repository is a parquet file.
- Dataframe nodes can now be queried by the data types of the contianed columns and the package version of pandas/polars used when creating the node
