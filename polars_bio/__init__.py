# Metadata must initialize before imports that construct or tag frames.
# ruff: noqa: E402
import os

from ._frame_metadata import initialize as _initialize_frame_metadata

_initialize_frame_metadata()

from polars_bio.polars_bio import BigBedReadOptions, BigWigReadOptions, InputFormat
from polars_bio.polars_bio import PyObjectStorageOptions as ObjectStorageOptions
from polars_bio.polars_bio import ReadOptions, VcfReadOptions, VcfZarrReadOptions

from . import polars_ext as polars_ext  # registers pl.LazyFrame.pb namespace
from . import seq as seq  # registers the pl.Expr.seq namespace
from ._metadata import (
    get_metadata,
    print_metadata_json,
    print_metadata_summary,
    set_source_metadata,
)
from ._progress import set_progress_bar
from ._tabular_io import read_csv, read_parquet, scan_csv, scan_parquet
from .constants import (
    POLARS_BIO_COORDINATE_SYSTEM_CHECK,
    POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED,
    POLARS_BIO_PROGRESS_BAR,
)
from .context import ctx, get_option, set_option
from .exceptions import CoordinateSystemMismatchError, MissingCoordinateSystemError
from .fastqc_op import FastQCOperations as fastqc_operations
from .fastqc_op import FastQCResult
from .genbank import read_genbank, register_genbank, scan_genbank
from .io import IOOperations as data_input
from .io import PgenMatrix
from .logging import set_loglevel
from .pileup_op import PileupOperations as pileup_operations
from .range_op import FilterOp
from .range_op import IntervalOperations as range_operations
from .seq import orfs
from .sql import SQL as data_processing
from .structure import (
    read_foldcomp,
    read_mmcif,
    read_pdb,
    read_structures,
    register_foldcomp,
    register_structure,
    scan_foldcomp,
    scan_mmcif,
    scan_pdb,
    scan_structures,
)

try:
    from .range_utils import Utils
    from .range_utils import Utils as utils

    visualize_intervals = Utils.visualize_intervals
except ImportError:
    pass

# Set POLARS_FORCE_NEW_STREAMING depending on installed Polars version
if "POLARS_FORCE_NEW_STREAMING" not in os.environ:
    try:
        import polars as _pl

        # New engine default on Polars >= 1.32 (safe for >1.31 too)
        _ver = tuple(int(x) for x in _pl.__version__.split(".")[:2])
        os.environ["POLARS_FORCE_NEW_STREAMING"] = "1" if _ver >= (1, 32) else "0"
    except Exception:
        os.environ["POLARS_FORCE_NEW_STREAMING"] = "0"

register_gff = data_processing.register_gff
register_gtf = data_processing.register_gtf
register_vcf = data_processing.register_vcf
register_bcf = data_processing.register_bcf
register_bgen = data_processing.register_bgen
register_pgen = data_processing.register_pgen
register_vcf_zarr = data_processing.register_vcf_zarr
register_fastq = data_processing.register_fastq
register_fasta = data_processing.register_fasta
register_a2m = data_processing.register_a2m
register_a3m = data_processing.register_a3m
register_sto = data_processing.register_sto
register_bam = data_processing.register_bam
register_sam = data_processing.register_sam
register_cram = data_processing.register_cram
register_bed = data_processing.register_bed
register_bigwig = data_processing.register_bigwig
register_cool = data_processing.register_cool
register_bigbed = data_processing.register_bigbed
register_pairs = data_processing.register_pairs
register_view = data_processing.register_view

sql = data_processing.sql

describe_vcf = data_input.describe_vcf
describe_bcf = data_input.describe_bcf
describe_bgen = data_input.describe_bgen
describe_pgen = data_input.describe_pgen
describe_cool = data_input.describe_cool
describe_sto = data_input.describe_sto
describe_vcf_zarr = data_input.describe_vcf_zarr
describe_bam = data_input.describe_bam
describe_sam = data_input.describe_sam
describe_cram = data_input.describe_cram
from_polars = data_input.from_polars
read_bam = data_input.read_bam
read_sam = data_input.read_sam
read_cram = data_input.read_cram
read_fastq = data_input.read_fastq
read_gff = data_input.read_gff
read_gtf = data_input.read_gtf
read_table = data_input.read_table
read_bcf = data_input.read_bcf
read_bgen = data_input.read_bgen
read_pgen = data_input.read_pgen
read_pgen_matrix = data_input.read_pgen_matrix
read_bgen_matrix = data_input.read_bgen_matrix
read_vcf = data_input.read_vcf
read_vcf_zarr = data_input.read_vcf_zarr
read_fastq = data_input.read_fastq
read_bed = data_input.read_bed
read_bigwig = data_input.read_bigwig
read_cool = data_input.read_cool
read_bigbed = data_input.read_bigbed
read_fasta = data_input.read_fasta
read_a2m = data_input.read_a2m
read_a3m = data_input.read_a3m
read_sto = data_input.read_sto
read_pairs = data_input.read_pairs
scan_bam = data_input.scan_bam
scan_sam = data_input.scan_sam
scan_cram = data_input.scan_cram
scan_bed = data_input.scan_bed
scan_bigwig = data_input.scan_bigwig
scan_cool = data_input.scan_cool
scan_bigbed = data_input.scan_bigbed
scan_fasta = data_input.scan_fasta
scan_a2m = data_input.scan_a2m
scan_a3m = data_input.scan_a3m
scan_sto = data_input.scan_sto
scan_fastq = data_input.scan_fastq
scan_gff = data_input.scan_gff
scan_gtf = data_input.scan_gtf
scan_pairs = data_input.scan_pairs
scan_table = data_input.scan_table
scan_bcf = data_input.scan_bcf
scan_bgen = data_input.scan_bgen
scan_pgen = data_input.scan_pgen
scan_vcf = data_input.scan_vcf
scan_vcf_zarr = data_input.scan_vcf_zarr
write_vcf = data_input.write_vcf
sink_vcf = data_input.sink_vcf
write_fasta = data_input.write_fasta
sink_fasta = data_input.sink_fasta
write_fastq = data_input.write_fastq
sink_fastq = data_input.sink_fastq
write_bam = data_input.write_bam
sink_bam = data_input.sink_bam
write_sam = data_input.write_sam
sink_sam = data_input.sink_sam
write_cram = data_input.write_cram
sink_cram = data_input.sink_cram

depth = pileup_operations.depth
fastqc = fastqc_operations.fastqc

overlap = range_operations.overlap
nearest = range_operations.nearest
count_overlaps = range_operations.count_overlaps
coverage = range_operations.coverage
merge = range_operations.merge
cluster = range_operations.cluster
complement = range_operations.complement
subtract = range_operations.subtract

POLARS_BIO_MAX_THREADS = "datafusion.execution.target_partitions"

__version__ = "0.38.0"
__all__ = [
    "ctx",
    "FilterOp",
    "InputFormat",
    "data_processing",
    "pileup_operations",
    "range_operations",
    # "LazyFrame",
    "data_input",
    "utils",
    "ReadOptions",
    "VcfReadOptions",
    "VcfZarrReadOptions",
    "BigWigReadOptions",
    "BigBedReadOptions",
    "ObjectStorageOptions",
    "POLARS_BIO_COORDINATE_SYSTEM_CHECK",
    "POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED",
    "POLARS_BIO_PROGRESS_BAR",
    "get_option",
    "set_option",
    "set_loglevel",
    "set_progress_bar",
    # Exceptions
    "CoordinateSystemMismatchError",
    "MissingCoordinateSystemError",
    # Metadata functions
    "get_metadata",
    "set_source_metadata",
    "print_metadata_json",
    "print_metadata_summary",
    # I/O functions
    "describe_bcf",
    "describe_bgen",
    "describe_pgen",
    "describe_vcf",
    "describe_cool",
    "describe_sto",
    "describe_vcf_zarr",
    "describe_bam",
    "describe_sam",
    "describe_cram",
    "from_polars",
    "read_bam",
    "read_sam",
    "read_cram",
    "read_bed",
    "read_bigwig",
    "read_cool",
    "read_bigbed",
    "read_fasta",
    "read_a2m",
    "read_a3m",
    "read_sto",
    "read_fastq",
    "read_pairs",
    "read_genbank",
    "register_genbank",
    "scan_genbank",
    "read_gff",
    "read_gtf",
    "read_csv",
    "read_parquet",
    "read_table",
    "read_bcf",
    "read_bgen",
    "read_pgen",
    "read_pgen_matrix",
    "read_bgen_matrix",
    "PgenMatrix",
    "read_vcf",
    "read_vcf_zarr",
    "read_pdb",
    "read_mmcif",
    "read_structures",
    "read_foldcomp",
    "scan_bam",
    "scan_sam",
    "scan_cram",
    "scan_bed",
    "scan_bigwig",
    "scan_cool",
    "scan_bigbed",
    "scan_fasta",
    "scan_a2m",
    "scan_a3m",
    "scan_sto",
    "scan_fastq",
    "scan_gff",
    "scan_gtf",
    "scan_pairs",
    "scan_csv",
    "scan_parquet",
    "scan_table",
    "scan_bcf",
    "scan_bgen",
    "scan_pgen",
    "scan_vcf",
    "scan_vcf_zarr",
    "scan_pdb",
    "scan_mmcif",
    "scan_structures",
    "scan_foldcomp",
    "write_vcf",
    "sink_vcf",
    "write_fasta",
    "sink_fasta",
    "write_fastq",
    "sink_fastq",
    "write_bam",
    "sink_bam",
    "write_sam",
    "sink_sam",
    "write_cram",
    "sink_cram",
    "register_gff",
    "register_gtf",
    "register_bcf",
    "register_bgen",
    "register_pgen",
    "register_vcf",
    "register_vcf_zarr",
    "register_fastq",
    "register_fasta",
    "register_a2m",
    "register_a3m",
    "register_sto",
    "register_bam",
    "register_sam",
    "register_cram",
    "register_bed",
    "register_bigwig",
    "register_cool",
    "register_bigbed",
    "register_pairs",
    "register_view",
    "register_structure",
    "register_foldcomp",
    "sql",
    "depth",
    "fastqc",
    "fastqc_operations",
    "orfs",
    "FastQCResult",
    "overlap",
    "nearest",
    "count_overlaps",
    "coverage",
    "merge",
    "cluster",
    "complement",
    "subtract",
    "visualize_intervals",
]
