from typing import Union

import polars as pl

from polars_bio.polars_bio import (
    BioSessionContext,
    FilterOp,
    OverlapOutputMode,
    RangeOp,
    RangeOptions,
    ReadOptions,
    drop_released_range_tables,
    range_operation_frame,
    range_operation_scan,
    release_range_tables,
)

from ._metadata import set_coordinate_system
from ._path_utils import path_format_suffix
from .logging import logger
from .range_op_io import (
    _df_to_reader,
    _get_schema,
    _is_lazyframe_like,
    _unused_range_table_names,
    range_lazy_scan,
)

try:
    import pandas as pd
except ImportError:
    pd = None


def _collect_range_result(ctx: BioSessionContext, run, collect):
    # The providers resolve their input tables by name only when the result is
    # collected, and eager calls may run in several threads at once, so each
    # call registers its inputs under names of its own.
    drop_released_range_tables()
    table_names = _unused_range_table_names(ctx)
    try:
        return collect(run(table_names))
    finally:
        release_range_tables(ctx, list(table_names))


def _get_zero_based_from_filter_op(filter_op: FilterOp) -> bool:
    """Derive zero_based value from FilterOp.

    FilterOp.Strict means 0-based (half-open) coordinates.
    FilterOp.Weak means 1-based (closed) coordinates.
    """
    return filter_op == FilterOp.Strict


def _set_result_metadata(
    result: Union[pl.DataFrame, pl.LazyFrame, "pd.DataFrame"],
    zero_based: bool,
) -> Union[pl.DataFrame, pl.LazyFrame, "pd.DataFrame"]:
    """Set coordinate system metadata on a range operation result.

    Args:
        result: The DataFrame result from a range operation.
        zero_based: True for 0-based, False for 1-based coordinates.

    Returns:
        The same result with metadata set.
    """
    if isinstance(result, (pl.DataFrame, pl.LazyFrame)):
        set_coordinate_system(result, zero_based)
    elif pd is not None and isinstance(result, pd.DataFrame):
        set_coordinate_system(result, zero_based)
    return result


def _generate_overlap_schema(
    df1_schema: pl.Schema,
    df2_schema: pl.Schema,
    range_options: RangeOptions,
) -> pl.Schema:
    """Generate schema for overlap operations with correct suffix handling."""
    if range_options.overlap_output == OverlapOutputMode.Left:
        return df1_schema

    merged_schema_dict = {}

    # Add df1 columns with appropriate suffixes
    for col_name, col_type in df1_schema.items():
        # All df1 columns get suffix _1
        merged_schema_dict[f"{col_name}{range_options.suffixes[0]}"] = col_type

    # Add df2 columns with appropriate suffixes
    for col_name, col_type in df2_schema.items():
        # All df2 columns get suffix _2
        merged_schema_dict[f"{col_name}{range_options.suffixes[1]}"] = col_type

    return pl.Schema(merged_schema_dict)


def _generate_merge_schema(columns: list[str]) -> pl.Schema:
    """Generate schema for merge operations.

    MergeProvider outputs: (contig: Utf8, start: Int64, end: Int64, n_intervals: Int64).
    """
    return pl.Schema(
        {
            columns[0]: pl.Utf8,
            columns[1]: pl.Int64,
            columns[2]: pl.Int64,
            "n_intervals": pl.Int64,
        }
    )


def _generate_cluster_schema(
    columns: list[str], input_schema: pl.Schema | None = None
) -> pl.Schema:
    """Generate schema for cluster operations.

    ClusterProvider outputs all input columns + cluster/cluster_start/cluster_end.
    When input has only 3 columns (core interval triplet), output is the classic
    (contig, start, end, cluster, cluster_start, cluster_end).
    When input has extra columns, they are preserved.
    """
    if input_schema is not None and len(input_schema) > 3:
        return pl.Schema(
            {
                **input_schema,
                "cluster": pl.Int64,
                "cluster_start": pl.Int64,
                "cluster_end": pl.Int64,
            }
        )
    return pl.Schema(
        {
            columns[0]: pl.Utf8,
            columns[1]: pl.Int64,
            columns[2]: pl.Int64,
            "cluster": pl.Int64,
            "cluster_start": pl.Int64,
            "cluster_end": pl.Int64,
        }
    )


def _generate_complement_schema(columns: list[str]) -> pl.Schema:
    """Generate schema for complement operations.

    ComplementProvider outputs: (contig: Utf8, start: Int64, end: Int64).
    """
    return pl.Schema(
        {
            columns[0]: pl.Utf8,
            columns[1]: pl.Int64,
            columns[2]: pl.Int64,
        }
    )


def _generate_subtract_schema(
    columns: list[str], input_schema: pl.Schema | None = None
) -> pl.Schema:
    """Generate schema for subtract operations.

    SubtractProvider outputs all left input columns.
    When input has only 3 columns (core interval triplet), output is (contig, start, end).
    When input has extra columns, they are preserved.
    """
    if input_schema is not None and len(input_schema) > 3:
        return input_schema
    return pl.Schema(
        {
            columns[0]: pl.Utf8,
            columns[1]: pl.Int64,
            columns[2]: pl.Int64,
        }
    )


def _lazyframe_to_dataframe(
    df: Union[pl.LazyFrame, "GffLazyFrameWrapper"],
) -> pl.DataFrame:
    """Convert LazyFrame or GffLazyFrameWrapper to DataFrame via collection.

    This is more efficient than writing to parquet now that GIL is released
    during Arrow operations via py.allow_threads().
    """
    return df.collect()


def range_operation(
    df1: Union[str, pl.DataFrame, pl.LazyFrame, "pd.DataFrame", "GffLazyFrameWrapper"],
    df2: Union[str, pl.DataFrame, pl.LazyFrame, "pd.DataFrame", "GffLazyFrameWrapper"],
    range_options: RangeOptions,
    output_type: str,
    ctx: BioSessionContext,
    read_options1: Union[ReadOptions, None] = None,
    read_options2: Union[ReadOptions, None] = None,
    projection_pushdown: bool = True,
) -> Union[pl.LazyFrame, pl.DataFrame, "pd.DataFrame"]:
    ctx.sync_options()

    # For non-LazyFrame outputs, convert LazyFrames to DataFrames directly.
    # This is efficient now that GIL is released during Arrow operations via py.allow_threads().
    # For LazyFrame outputs, we need to collect first since Arrow readers can only be consumed once.
    if output_type != "polars.LazyFrame":
        if isinstance(df1, pl.LazyFrame) or hasattr(df1, "_base_lf"):
            df1 = _lazyframe_to_dataframe(df1)
        if isinstance(df2, pl.LazyFrame) or hasattr(df2, "_base_lf"):
            df2 = _lazyframe_to_dataframe(df2)

    if isinstance(df1, str) and isinstance(df2, str):
        supported_exts = {".parquet", ".csv", ".bed", ".vcf", ".bcf"}
        ext1 = path_format_suffix(df1)
        assert (
            ext1 in supported_exts or ext1 is None
        ), "Dataframe1 must be a Parquet, BED, CSV, VCF or BCF file"
        ext2 = path_format_suffix(df2)
        assert (
            ext2 in supported_exts or ext2 is None
        ), "Dataframe2 must be a Parquet, BED, CSV, VCF or BCF file"
        # use suffixes to avoid column name conflicts

        if range_options.range_op == RangeOp.CountOverlapsNaive:
            # add count column to the schema (Int64 to match engine)
            # Note: Use df2's schema because range_op.py swaps df1/df2 for these operations,
            # and the Rust code iterates over right_table (which is df2 here) and returns its rows
            merged_schema = pl.Schema(
                {
                    **_get_schema(df2, ctx, None, read_options2),
                    **{"count": pl.Int64},
                }
            )
        elif range_options.range_op == RangeOp.Coverage:
            # add coverage column to the schema (Int64 to match engine)
            # Note: Use df2's schema because range_op.py swaps df1/df2 for these operations,
            # and the Rust code iterates over right_table (which is df2 here) and returns its rows
            merged_schema = pl.Schema(
                {
                    **_get_schema(df2, ctx, None, read_options2),
                    **{"coverage": pl.Int64},
                }
            )
        elif range_options.range_op == RangeOp.Merge:
            merged_schema = _generate_merge_schema(range_options.columns_1)
        elif range_options.range_op == RangeOp.Cluster:
            df1_schema = _get_schema(df1, ctx, None, read_options1)
            merged_schema = _generate_cluster_schema(
                range_options.columns_1, df1_schema
            )
        elif range_options.range_op == RangeOp.Complement:
            merged_schema = _generate_complement_schema(range_options.columns_1)
        elif range_options.range_op == RangeOp.Subtract:
            df1_schema = _get_schema(df1, ctx, None, read_options1)
            merged_schema = _generate_subtract_schema(
                range_options.columns_1, df1_schema
            )
        else:
            # Get the base schemas without suffixes first
            df_schema1_base = _get_schema(df1, ctx, None, read_options1)
            df_schema2_base = _get_schema(df2, ctx, None, read_options2)

            # Generate the correct schema using common function
            merged_schema = _generate_overlap_schema(
                df_schema1_base, df_schema2_base, range_options
            )
            # Nearest adds an extra computed column when distance is enabled
            if range_options.range_op == RangeOp.Nearest and (
                range_options.compute_distance is None or range_options.compute_distance
            ):
                merged_schema = pl.Schema({**merged_schema, **{"distance": pl.Int64}})
        # Derive coordinate system from filter_op for metadata propagation
        zero_based = _get_zero_based_from_filter_op(range_options.filter_op)

        if output_type == "polars.LazyFrame":
            result = range_lazy_scan(
                df1,
                df2,
                merged_schema,
                range_options=range_options,
                ctx=ctx,
                read_options1=read_options1,
                read_options2=read_options2,
                projection_pushdown=projection_pushdown,
            )
            return _set_result_metadata(result, zero_based)
        elif output_type == "polars.DataFrame":
            result = _collect_range_result(
                ctx,
                lambda table_names: range_operation_scan(
                    ctx,
                    df1,
                    df2,
                    range_options,
                    read_options1,
                    read_options2,
                    table_names=table_names,
                ),
                lambda df: df.to_polars(),
            )
            return _set_result_metadata(result, zero_based)
        elif output_type == "pandas.DataFrame":
            if pd is None:
                raise ImportError(
                    "pandas is not installed. Install pandas or "
                    "use `polars-bio[pandas]`."
                )
            result = _collect_range_result(
                ctx,
                lambda table_names: range_operation_scan(
                    ctx,
                    df1,
                    df2,
                    range_options,
                    read_options1,
                    read_options2,
                    table_names=table_names,
                ),
                lambda df: df.to_pandas(),
            )
            return _set_result_metadata(result, zero_based)
        elif output_type == "datafusion.DataFrame":
            # The returned DataFrame resolves its input tables by name only
            # when it is executed, so it must not share `s1`/`s2` with later
            # calls. The tables are file providers and stay registered for the
            # life of the process: the DataFrame may be executed at any time,
            # and it cannot hold a weak reference to tie their removal to.
            return range_operation_scan(
                ctx,
                df1,
                df2,
                range_options,
                read_options1,
                read_options2,
                table_names=_unused_range_table_names(ctx),
            )
        else:
            raise ValueError(
                "Only polars.LazyFrame, polars.DataFrame and pandas.DataFrame "
                "are supported"
            )
    else:
        # Derive coordinate system from filter_op for metadata propagation
        zero_based = _get_zero_based_from_filter_op(range_options.filter_op)

        if output_type == "polars.LazyFrame":
            df1_base_schema = _get_schema(df1, ctx, None, read_options1)
            df2_base_schema = _get_schema(df2, ctx, None, read_options2)

            # Generate schema based on operation type
            if range_options.range_op == RangeOp.CountOverlapsNaive:
                merged_schema = pl.Schema({**df2_base_schema, **{"count": pl.Int64}})
            elif range_options.range_op == RangeOp.Coverage:
                merged_schema = pl.Schema({**df2_base_schema, **{"coverage": pl.Int64}})
            elif range_options.range_op == RangeOp.Merge:
                merged_schema = _generate_merge_schema(range_options.columns_1)
            elif range_options.range_op == RangeOp.Cluster:
                merged_schema = _generate_cluster_schema(
                    range_options.columns_1, df1_base_schema
                )
            elif range_options.range_op == RangeOp.Complement:
                merged_schema = _generate_complement_schema(range_options.columns_1)
            elif range_options.range_op == RangeOp.Subtract:
                merged_schema = _generate_subtract_schema(
                    range_options.columns_1, df1_base_schema
                )
            else:
                merged_schema = _generate_overlap_schema(
                    df1_base_schema, df2_base_schema, range_options
                )
                if range_options.range_op == RangeOp.Nearest and (
                    range_options.compute_distance is None
                    or range_options.compute_distance
                ):
                    merged_schema = pl.Schema(
                        {**merged_schema, **{"distance": pl.Int64}}
                    )

            # Use range_lazy_scan which handles LazyFrame collection and
            # creates fresh Arrow readers per streaming call
            result = range_lazy_scan(
                df1,
                df2,
                merged_schema,
                range_options,
                ctx,
                projection_pushdown=projection_pushdown,
            )
            return _set_result_metadata(result, zero_based)
        else:
            # Note: LazyFrames and GffLazyFrameWrapper are already collected
            # at the start of range_operation() when output_type != "polars.LazyFrame"
            df1_reader = _df_to_reader(df1, range_options.columns_1[0])
            df2_reader = _df_to_reader(df2, range_options.columns_2[0])

            def run(table_names):
                return range_operation_frame(
                    ctx, df1_reader, df2_reader, range_options, table_names=table_names
                )

            if output_type == "polars.DataFrame":
                result_df = _collect_range_result(ctx, run, lambda df: df.to_polars())
                return _set_result_metadata(result_df, zero_based)
            elif output_type == "pandas.DataFrame":
                if pd is None:
                    raise ImportError(
                        "pandas is not installed. Install pandas or "
                        "use `polars-bio[pandas]`."
                    )
                result_df = _collect_range_result(ctx, run, lambda df: df.to_pandas())
                return _set_result_metadata(result_df, zero_based)
            else:
                raise ValueError(
                    "Only polars.LazyFrame, polars.DataFrame and pandas "
                    "DataFrame are supported"
                )


def _validate_overlap_input(
    col1,
    col2,
    on_cols,
    suffixes,
    output_type,
):
    """Validate input parameters for range operations.

    Note: Coordinate system is now determined from DataFrame metadata,
    not from an explicit parameter.
    """
    if on_cols is not None:
        if not isinstance(on_cols, list):
            raise TypeError(
                f"on_cols must be a list of column names or None, got {type(on_cols)}"
            )
        if not all(isinstance(col, str) for col in on_cols):
            raise TypeError("All elements in on_cols must be strings")
        if len(on_cols) == 0:
            raise ValueError("on_cols cannot be an empty list, use None instead")
    
    assert output_type in [
        "polars.LazyFrame",
        "polars.DataFrame",
        "pandas.DataFrame",
        "datafusion.DataFrame",
    ], (
        "Only polars.LazyFrame, polars.DataFrame and pandas DataFrame are " "supported"
    )


_SUPPORTED_PATH_SUFFIXES = frozenset({".parquet", ".csv", ".vcf", ".bcf"})
_STREAMABLE_PATH_SUFFIXES = frozenset({".parquet", ".csv"})


def _validate_input_formats(df1, df2, output_type: str) -> None:
    """Reject unsupported input combinations before coordinate validation.

    Mirrors the checks that would otherwise fail later in ``range_op_io`` so that
    the real cause is reported instead of a coordinate-system error or warning.
    ``df2`` is None for single-input operations.
    """
    inputs = [df for df in (df1, df2) if df is not None]
    for df in inputs:
        if isinstance(df, str):
            format_suffix = path_format_suffix(df)
            has_path_separator = "/" in df or "\\" in df
            looks_like_path = has_path_separator or format_suffix is not None
            if looks_like_path and format_suffix not in _SUPPORTED_PATH_SUFFIXES:
                raise ValueError("Only CSV, Parquet, VCF, and BCF files are supported")
    paths = [df for df in inputs if isinstance(df, str)]
    frames = [df for df in inputs if not isinstance(df, str)]
    if len(paths) == 1 and len(frames) == 1:
        # Only LazyFrame + CSV/Parquet path with LazyFrame output is streamed;
        # every other frame + path combination fails later in range_operation.
        lazy_output = output_type == "polars.LazyFrame"
        if lazy_output and _is_lazyframe_like(frames[0]):
            if path_format_suffix(paths[0]) not in _STREAMABLE_PATH_SUFFIXES:
                raise ValueError(
                    "Mixed LazyFrame + path streaming is only supported for CSV and Parquet inputs."
                )
        else:
            raise ValueError(
                "A frame combined with a file path is only supported for a Polars "
                "LazyFrame with a CSV or Parquet path and output_type='polars.LazyFrame'; "
                "load the file with a polars-bio reader (pb.scan_*/pb.read_*) and pass "
                "the frame instead of the path."
            )
