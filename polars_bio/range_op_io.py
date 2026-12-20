import itertools
import logging
from typing import Callable, Iterator, Union

import datafusion
import polars as pl
import pyarrow as pa
from datafusion import DataFrame

from polars_bio.polars_bio import (
    BioSessionContext,
    InputFormat,
    RangeOptions,
    ReadOptions,
    py_read_table,
    py_register_table,
    range_operation_frame,
    range_operation_lazy,
    range_operation_scan,
)

from ._io_source import register_io_source
from ._path_utils import path_format_suffix
from ._progress import row_progress_bar

logger = logging.getLogger(__name__)

# Numbers the input tables of each execution of a lazy range operation.
_RANGE_TABLE_COUNTER = itertools.count()
# Input tables of finished executions, dropped at the start of the next one.
_FINISHED_RANGE_TABLES: list[str] = []


def _unused_range_table_names(ctx: BioSessionContext) -> tuple[str, str]:
    # Skip names that the user registered in the shared session: the cleanup
    # after the execution would otherwise drop the user's table.
    while True:
        n = next(_RANGE_TABLE_COUNTER)
        table_names = (f"s1_{n}", f"s2_{n}")
        if not any(ctx.table_exist(name) for name in table_names):
            return table_names


def _drop_finished_range_tables(ctx: BioSessionContext) -> None:
    # A finished execution may have been stopped early, and its aborted
    # DataFusion tasks may still hold batches. Dropping its tables only at the
    # next execution, under the GIL, keeps the last reference to Python-owned
    # batches away from the GIL-free workers (issue #395), as with `s1`/`s2`.
    while _FINISHED_RANGE_TABLES:
        try:
            ctx.deregister_table(_FINISHED_RANGE_TABLES.pop())
        except Exception:
            pass


try:
    import pandas as pd
except ImportError:
    pd = None


def range_lazy_scan(
    df_1: Union[str, pl.DataFrame, pl.LazyFrame, "pd.DataFrame"],
    df_2: Union[str, pl.DataFrame, pl.LazyFrame, "pd.DataFrame"],
    schema: pl.Schema,
    range_options: RangeOptions,
    ctx: BioSessionContext,
    read_options1: Union[ReadOptions, None] = None,
    read_options2: Union[ReadOptions, None] = None,
    projection_pushdown: bool = True,
) -> pl.LazyFrame:
    range_function = None
    use_file_paths = isinstance(df_1, str) and isinstance(df_2, str)
    use_lazy_sources = _is_lazyframe_like(df_1) or _is_lazyframe_like(df_2)

    if use_file_paths:
        range_function = range_operation_scan
        stored_df1, stored_df2 = df_1, df_2
        reader_factory1 = reader_factory2 = None
        lazy_sources = None
    elif use_lazy_sources:
        range_function = range_operation_lazy
        col1, col2 = range_options.columns_1[0], range_options.columns_2[0]
        # Sync batch size with DataFusion's execution.batch_size for consistent processing
        # DataFusion default is 8192, use same default for Polars streaming
        batch_size_str = ctx.get_option("datafusion.execution.batch_size")
        batch_size = int(batch_size_str) if batch_size_str else 8192
        lazy_sources = (
            _prepare_lazy_stream_input(df_1, col1, batch_size),
            _prepare_lazy_stream_input(df_2, col2, batch_size),
        )
        stored_df1 = stored_df2 = None
        reader_factory1 = reader_factory2 = None
    else:
        range_function = range_operation_frame
        col1, col2 = range_options.columns_1[0], range_options.columns_2[0]
        stored_df1 = stored_df2 = None
        reader_factory1 = _make_eager_reader_factory(df_1, col1)
        reader_factory2 = _make_eager_reader_factory(df_2, col2)
        lazy_sources = None

    def _range_source(
        with_columns: Union[pl.Expr, None],
        predicate: Union[pl.Expr, None],
        _n_rows: Union[int, None],
        _batch_size: Union[int, None],
    ) -> Iterator[pl.DataFrame]:
        # The range providers resolve their input tables by name only when the
        # plan is executed. Polars may run several of these sources at once
        # (`pl.collect_all`, joins), so each execution registers its inputs
        # under names of its own.
        _drop_finished_range_tables(ctx)
        table_names = _unused_range_table_names(ctx)
        try:
            yield from _run_range_source(
                with_columns, predicate, _n_rows, _batch_size, table_names
            )
        finally:
            _FINISHED_RANGE_TABLES.extend(table_names)

    def _run_range_source(
        with_columns: Union[pl.Expr, None],
        predicate: Union[pl.Expr, None],
        _n_rows: Union[int, None],
        _batch_size: Union[int, None],
        table_names: tuple[str, str],
    ) -> Iterator[pl.DataFrame]:
        # Extract projected columns if projection pushdown is enabled
        projected_columns = None
        if projection_pushdown and with_columns is not None:
            from .io import _extract_column_names_from_expr

            projected_columns = _extract_column_names_from_expr(with_columns)

        # Apply projection pushdown to range options if enabled
        modified_range_options = range_options
        if projection_pushdown and projected_columns:
            # Create a copy of range options with projection information
            # This is where we would modify the SQL generation in a full implementation
            modified_range_options = range_options

        # Announce chosen algorithm for overlap at execution time
        try:
            alg = getattr(modified_range_options, "overlap_alg", None)
            if alg is not None:
                logger.info(
                    "Optimizing into IntervalJoinExec using %s algorithm",
                    alg,
                )
        except Exception:
            pass

        # For file paths, use stored paths directly.
        # For LazyFrames, create fresh iterators from collect_batches().
        # For DataFrames, create fresh Arrow readers from stored tables.
        if use_file_paths:
            df_lazy: datafusion.DataFrame = range_function(
                ctx,
                stored_df1,
                stored_df2,
                modified_range_options,
                read_options1,
                read_options2,
                _n_rows,
                table_names,
            )
        elif use_lazy_sources:
            assert lazy_sources is not None
            left_schema, left_stream_factory = lazy_sources[0]
            right_schema, right_stream_factory = lazy_sources[1]
            # Call factories to get fresh streams - allows LazyFrame to be collected multiple times
            # Rust extracts Arrow C Stream via __arrow_c_stream__ protocol
            df_lazy = range_function(
                ctx,
                left_stream_factory(),
                right_stream_factory(),
                left_schema,
                right_schema,
                modified_range_options,
                _n_rows,
                table_names,
            )
        else:
            if reader_factory1 is None or reader_factory2 is None:
                raise RuntimeError("reader factories must be set for eager execution")
            # Create fresh readers from eager DataFrames. Polars inputs reuse a
            # pre-converted Arrow table; pandas inputs export a fresh Arrow C
            # stream via the PyCapsule protocol on each execution.
            reader1 = reader_factory1()
            reader2 = reader_factory2()
            df_lazy: datafusion.DataFrame = range_function(
                ctx,
                reader1,
                reader2,
                modified_range_options,
                _n_rows,
                table_names,
            )

        # Apply DataFusion-level projection if enabled
        datafusion_projection_applied = False
        if projection_pushdown and projected_columns:
            try:
                # Try to select only the requested columns at the DataFusion level
                df_lazy = df_lazy.select(projected_columns)
                datafusion_projection_applied = True
            except Exception:
                # Fallback to Python-level selection if DataFusion selection fails
                datafusion_projection_applied = False

        df_lazy.schema()
        df_stream = df_lazy.execute_stream()
        progress_bar = row_progress_bar()
        for r in df_stream:
            py_df = r.to_pyarrow()
            df = pl.DataFrame(py_df)
            # Handle predicate and column projection
            if predicate is not None:
                df = df.filter(predicate)
            # Apply Python-level projection if DataFusion projection failed or projection pushdown is disabled
            if with_columns is not None and (
                not projection_pushdown or not datafusion_projection_applied
            ):
                df = df.select(with_columns)
            progress_bar.update(len(df))
            yield df

    return register_io_source(_range_source, schema=schema)


def _is_lazyframe_like(df: object) -> bool:
    """Return True for Polars LazyFrames or wrappers exposing collect_batches."""

    if isinstance(df, pl.LazyFrame):
        return True
    return hasattr(df, "collect_batches") and hasattr(df, "collect_schema")


def _prepare_lazy_stream_input(
    df: Union[str, pl.DataFrame, pl.LazyFrame, "pd.DataFrame"],
    contig_col: str,
    batch_size: Union[int, None] = None,
) -> tuple[pa.Schema, Callable[[], object]]:
    """Prepare schema + factory for Arrow C Stream exportable objects.

    Returns (arrow_schema, stream_factory) where stream_factory() returns an object
    that implements the Arrow C Stream protocol (__arrow_c_stream__). Rust receives
    the stream via PyO3's PyArrowType which automatically extracts the Arrow C Stream.

    A factory is returned (instead of the stream directly) because Arrow C Streams
    can only be consumed once. This allows the returned LazyFrame to be collected
    multiple times - each collect() will create a fresh stream.

    For LazyFrames, this uses Polars' ArrowStreamExportable feature: the object
    returned by collect_batches(lazy=True) implements __arrow_c_stream__ itself,
    enabling GIL-free streaming:
    - Single GIL acquisition when exporting the stream to Rust
    - All subsequent batch processing happens in pure Rust without GIL
    - True streaming execution - batches are computed on-demand

    For DataFrames, this exports via to_arrow().to_reader() which also supports
    the Arrow C Stream protocol for zero-copy FFI transfer.

    Args:
        df: Input DataFrame or LazyFrame
        contig_col: Name of the contig/chromosome column
        batch_size: Batch size for streaming (synced with datafusion.execution.batch_size)

    Note: For LazyFrames we derive the Arrow schema from `collect_schema().to_arrow()`
    so we do not have to build and consume a temporary Arrow stream just to inspect it.
    """
    if isinstance(df, str):
        suffix = path_format_suffix(df)

        if suffix == ".parquet":
            lazy_df = pl.scan_parquet(df)
        elif suffix == ".csv":
            lazy_df = pl.scan_csv(df)
        else:
            raise ValueError(
                "Mixed LazyFrame + path streaming is only supported for CSV and Parquet inputs."
            )

        arrow_schema = lazy_df.collect_schema().to_arrow()

        def stream_factory():
            batches = lazy_df.collect_batches(
                lazy=True, engine="streaming", chunk_size=batch_size
            )
            return batches

        return arrow_schema, stream_factory

    if isinstance(df, pl.LazyFrame) or _is_lazyframe_like(df):
        arrow_schema = df.collect_schema().to_arrow()

        # Return a factory that creates a fresh stream each time
        # This allows the LazyFrame result to be collected multiple times
        # batch_size is captured in the closure to sync with DataFusion
        def stream_factory():
            batches = df.collect_batches(
                lazy=True, engine="streaming", chunk_size=batch_size
            )
            return batches

        return arrow_schema, stream_factory

    if isinstance(df, pl.DataFrame):
        # DataFrame -> Arrow table (stored for reuse)
        arrow_table = df.to_arrow()
        arrow_schema = arrow_table.schema

        # Factory creates a fresh reader each time
        # Note: PyArrow RecordBatchReader uses its own default batch size
        def stream_factory():
            return arrow_table.to_reader()

        return arrow_schema, stream_factory

    if pd is not None and isinstance(df, pd.DataFrame):
        polars_df = pl.from_pandas(df)
        polars_df = polars_df.with_columns(
            [pl.col(contig_col).cast(pl.Utf8)]
            if contig_col in polars_df.columns
            else []
        )
        arrow_table = polars_df.to_arrow()
        arrow_schema = arrow_table.schema

        # Factory creates a fresh reader each time
        def stream_factory():
            return arrow_table.to_reader()

        return arrow_schema, stream_factory

    raise ValueError(
        "Inputs must be Polars LazyFrame/DataFrame or Pandas DataFrame for streaming operations"
    )


def _schema_to_arrow(schema: pl.Schema) -> pa.Schema:
    """Convert a Polars schema to a PyArrow schema without materializing data."""

    empty_df = pl.DataFrame(schema=schema)
    return empty_df.to_arrow().schema


def _rename_columns_pl(df: pl.DataFrame, suffix: str) -> pl.DataFrame:
    return df.rename({col: f"{col}{suffix}" for col in df.columns})


def _rename_columns(
    df: Union[pl.DataFrame, "pd.DataFrame", pl.LazyFrame], suffix: str
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    if isinstance(df, pl.DataFrame) or isinstance(df, pl.LazyFrame):
        schema = df.collect_schema() if isinstance(df, pl.LazyFrame) else df.schema
        df = pl.DataFrame(schema=schema)
        return _rename_columns_pl(df, suffix)
    elif pd and isinstance(df, pd.DataFrame):
        # Convert to polars while preserving dtypes, then create empty DataFrame with correct schema
        polars_df = pl.from_pandas(df)
        df = pl.DataFrame(schema=polars_df.schema)
        return _rename_columns_pl(df, suffix)
    elif hasattr(df, "_base_lf") and hasattr(df, "collect_schema"):
        # Handle GffLazyFrameWrapper or similar wrapper classes
        schema = df.collect_schema()
        df = pl.DataFrame(schema=schema)
        return _rename_columns_pl(df, suffix)
    else:
        raise ValueError("Only polars and pandas dataframes are supported")


def _get_schema(
    path: Union[str, pl.DataFrame, pl.LazyFrame, "pd.DataFrame"],
    ctx: BioSessionContext,
    suffix=None,
    read_options: Union[ReadOptions, None] = None,
) -> pl.Schema:
    if _is_lazyframe_like(path):
        schema = path.collect_schema()
        return (
            _rename_columns(pl.DataFrame(schema=schema), suffix).schema
            if suffix is not None
            else schema
        )
    if isinstance(path, pl.DataFrame):
        schema = path.schema
        return (
            _rename_columns(pl.DataFrame(schema=schema), suffix).schema
            if suffix is not None
            else schema
        )
    if pd is not None and isinstance(path, pd.DataFrame):
        polars_df = pl.from_pandas(path)
        schema = polars_df.schema
        return (
            _rename_columns(pl.DataFrame(schema=schema), suffix).schema
            if suffix is not None
            else schema
        )

    ext = path_format_suffix(path)
    if ext is None:
        df: DataFrame = py_read_table(ctx, path)
        arrow_schema = df.schema()
        empty_table = pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in arrow_schema],
            schema=arrow_schema,
        )
        df = pl.from_arrow(empty_table)

    elif ext == ".parquet":
        df = pl.read_parquet(path)
    elif ext == ".csv":
        df = pl.read_csv(path)
    elif ext in {".vcf", ".bcf"}:
        table = py_register_table(ctx, path, None, InputFormat.Vcf, read_options)
        df: DataFrame = py_read_table(ctx, table.name)
        arrow_schema = df.schema()
        empty_table = pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in arrow_schema],
            schema=arrow_schema,
        )
        df = pl.from_arrow(empty_table)
    else:
        raise ValueError("Only CSV, Parquet, VCF, and BCF files are supported")
    if suffix is not None:
        df = _rename_columns(df, suffix)
    return df.schema


# since there is an error when Pandas DF are converted to Arrow, we need to use
# the following function to change the type of the columns to largestring (the
# problem is with the string type for larger datasets)


def _string_to_largestring(table: pa.Table, column_name: str) -> pa.Table:
    index = _get_column_index(table, column_name)
    return table.set_column(
        index,
        table.schema.field(index).name,
        pa.compute.cast(table.column(index), pa.large_string()),
    )


def _get_column_index(table: pa.Table, column_name: str) -> int:
    try:
        return table.schema.names.index(column_name)
    except ValueError as exc:
        raise KeyError(f"Column '{column_name}' not found in the table.") from exc


def _df_to_reader(
    df: Union[pl.DataFrame, "pd.DataFrame", pl.LazyFrame],
    col: str,
) -> pa.RecordBatchReader:
    if isinstance(df, pl.LazyFrame):
        df = df.collect()
    if isinstance(df, pl.DataFrame):
        arrow_tbl = df.to_arrow()
    elif pd and isinstance(df, pd.DataFrame):
        if not hasattr(df, "__arrow_c_stream__"):
            arrow_tbl = pa.Table.from_pandas(df)
            arrow_tbl = _string_to_largestring(arrow_tbl, col)
        else:
            reader = pa.RecordBatchReader.from_stream(df)
            target_schema = _schema_with_largestring(reader.schema, col)
            if target_schema == reader.schema:
                return reader
            return pa.RecordBatchReader.from_stream(df, schema=target_schema)
    else:
        raise ValueError("Only polars and pandas are supported")
    return arrow_tbl.to_reader()


def _schema_with_largestring(schema: pa.Schema, column_name: str) -> pa.Schema:
    try:
        index = schema.names.index(column_name)
    except ValueError as exc:
        raise KeyError(f"Column '{column_name}' not found in the schema.") from exc
    field = schema.field(index)
    if pa.types.is_large_string(field.type):
        return schema
    return schema.set(
        index,
        pa.field(
            field.name,
            pa.large_string(),
            nullable=field.nullable,
            metadata=field.metadata,
        ),
    )


def _make_eager_reader_factory(
    df: Union[pl.DataFrame, "pd.DataFrame"],
    col: str,
) -> Callable[[], pa.RecordBatchReader]:
    if isinstance(df, pl.DataFrame):
        arrow_tbl = df.to_arrow()
        # Returning the bound method lets each call create a fresh reader over
        # the same immutable Arrow table without re-converting the DataFrame.
        return arrow_tbl.to_reader
    if pd and isinstance(df, pd.DataFrame):
        return lambda df=df, col=col: _df_to_reader(df, col)
    raise ValueError("df must be a Polars DataFrame or Pandas DataFrame")
