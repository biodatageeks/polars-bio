## Architecture Overview

polars-bio is a Python library for high-performance genomic data processing. It combines a Python API layer with a Rust-based execution engine powered by Apache DataFusion, extended with bioinformatics-specific capabilities through upstream `datafusion-bio-*` crates.

```mermaid
flowchart TB
    subgraph Python["Python API Layer"]
        direction LR
        io["I/O Operations<br/>(scan/read/write)"]
        range["Range Operations<br/>(overlap, nearest, ...)"]
        pileup["Pileup Operations<br/>(depth)"]
        sql["SQL API"]
    end

    subgraph PyO3["PyO3 Rust Bindings"]
        direction LR
        py_register["py_register_table()"]
        py_read["py_read_table() / py_read_sql()"]
        py_pileup["py_pileup_depth()"]
    end

    subgraph DataFusion["Apache DataFusion Engine"]
        direction LR
        ctx["SessionContext"]
        optimizer["Physical Optimizer"]
        exec["Execution Engine"]
    end

    subgraph Upstream["Upstream Crates"]
        direction LR
        formats["datafusion-bio-formats<br/>(format providers + core)"]
        functions["datafusion-bio-functions<br/>(ranges + pileup + FastQC)"]
    end

    subgraph Storage["Data Sources"]
        direction LR
        local["Local Files"]
        cloud["Cloud Storage<br/>(S3, GCS, Azure)"]
    end

    Python --> PyO3
    PyO3 --> DataFusion
    DataFusion --> Upstream
    Upstream --> Storage
```

The key design principles are:

- **Zero-copy data exchange** between Python (Polars/Pandas) and Rust via the Arrow C Data Interface
- **Predicate and projection pushdown** through DataFusion's optimizer to minimize I/O
- **Streaming execution** for out-of-core processing of datasets larger than memory
- **Parallel execution** via DataFusion's partitioned execution model


## Upstream Repositories

polars-bio relies on two upstream repository families that provide the DataFusion extensions for bioinformatics workloads. These are pinned as git dependencies in `Cargo.toml`.

### datafusion-bio-formats

**Repository**: [github.com/biodatageeks/datafusion-bio-formats](https://github.com/biodatageeks/datafusion-bio-formats)

Provides DataFusion `TableProvider` implementations for bioinformatics file formats, using [noodles](https://github.com/zaeleus/noodles) for low-level format I/O.

| Crate | Format | Features |
|-------|--------|----------|
| `datafusion-bio-format-bam` | BAM | Indexed reads (BAI/CSI), predicate & projection pushdown, parallel partitioning |
| `datafusion-bio-format-cram` | CRAM | Indexed reads (CRAI), predicate & projection pushdown, reference-based compression |
| `datafusion-bio-format-vcf` | VCF, BCF, VCF Zarr | Indexed and region-pruned reads, INFO/FORMAT field extraction, genotype selection |
| `datafusion-bio-format-gff` | GFF3 | Indexed reads (TBI/CSI), predicate & projection pushdown, attribute field extraction |
| `datafusion-bio-format-bed` | BED | Single-threaded reads, limit pushdown |
| `datafusion-bio-format-fastq` | FASTQ | GZI-indexed parallel BGZF decoding, limit pushdown |
| `datafusion-bio-format-fasta` | FASTA | Single-threaded reads, limit pushdown |
| `datafusion-bio-format-pairs` | Pairs | Indexed reads (TBI/CSI), predicate & projection pushdown |
| `datafusion-bio-format-gtf` | GTF | Indexed reads (TBI/CSI), predicate & projection pushdown |
| `datafusion-bio-format-bbi` | BigWig, BigBed | Built-in BBI indexes, parallel scans, predicate & projection pushdown |
| `datafusion-bio-format-bgen` | BGEN | BGI-indexed genotype reads and dense dosage matrices |
| `datafusion-bio-format-pgen` | PGEN | PLINK 2 companion handling, sample selection and dense genotype matrices |
| `datafusion-bio-format-cooler` | Cooler .cool/.mcool | Local HDF5 contact matrices, CSR-indexed reads and parallel scans |
| `datafusion-bio-format-msa` | A2M, A3M, Stockholm | Verbatim alignment sequences, Stockholm annotations and multi-alignment parallel scans |
| `datafusion-bio-format-structure` | PDB, mmCIF | Rust atom/residue readers, conformer selection and backbone geometry |
| `datafusion-bio-format-foldcomp` | Foldcomp | Rust decoding of local FCZ files and selected database entries |
| `datafusion-bio-format-core` | Core | Shared utilities, coordinate system metadata, OpenDAL cloud storage integration |

### datafusion-bio-functions

**Repository**: [github.com/biodatageeks/datafusion-bio-functions](https://github.com/biodatageeks/datafusion-bio-functions)

Provides DataFusion extensions for genomic range operations, pileup computation
and FASTQ quality control.

| Crate | Purpose | Mechanism |
|-------|---------|-----------|
| `datafusion-bio-function-ranges` | Overlap, nearest, coverage, count-overlaps | `PhysicalOptimizerRule` for interval join rewriting + UDTF for coverage/count-overlaps |
| `datafusion-bio-function-pileup` | Per-base read depth (pileup) | UDTF registered as `depth()` in SQL |
| `datafusion-bio-function-fastqc` | FASTQ quality-control modules | Streaming module aggregation exposed through `fastqc()` |

### Dependency pinning

For polars-bio 0.38.0, both repositories are pinned to release tags in
`Cargo.toml`; `Cargo.lock` records the resolved commit hashes:

```toml
# Format crates (all 17 use the same tag)
datafusion-bio-format-vcf = { git = "https://github.com/biodatageeks/datafusion-bio-formats.git", tag = "v1.17.0" }
datafusion-bio-format-bam = { git = "https://github.com/biodatageeks/datafusion-bio-formats.git", tag = "v1.17.0" }
# ... see Cargo.toml for the complete list

# Function crates
datafusion-bio-function-ranges = { git = "https://github.com/biodatageeks/datafusion-bio-functions.git", tag = "v0.27.0" }
datafusion-bio-function-pileup = { git = "https://github.com/biodatageeks/datafusion-bio-functions.git", tag = "v0.27.0", default-features = false }
datafusion-bio-function-fastqc = { git = "https://github.com/biodatageeks/datafusion-bio-functions.git", tag = "v0.27.0" }
datafusion-bio-function-seq = { git = "https://github.com/biodatageeks/datafusion-bio-functions.git", tag = "v0.27.0" }
```

!!! note
    Keep every crate from the same repository on one tag to avoid duplicate
    provider types. `datafusion-bio-function-pileup` uses `default-features = false`
    because polars-bio supplies the BAM provider. DataFusion stays on 53.0.0 to
    match the upstream crates' exact dependency constraint.


## I/O Pipeline & Polars IO Plugin

polars-bio uses the [Polars IO plugin](https://docs.pola.rs/api/python/stable/reference/api/polars.io.plugins.register_io_source.html) mechanism (`register_io_source`) to bridge between DataFusion's streaming execution and Polars' lazy evaluation. This section documents the end-to-end I/O pipeline and the pushdown optimizations applied at each stage.

### Overview

Every `scan_*()` / `read_*()` call flows through the same pipeline:

```mermaid
flowchart TB
    subgraph User["User API"]
        scan["scan_bam() / scan_vcf() / scan_bcf() / scan_gff() / ..."]
    end

    subgraph ReadFile["_read_file()"]
        register["1. py_register_table()<br/>Register DataFusion TableProvider"]
        schema["2. py_get_table_schema()<br/>Extract Arrow schema + metadata"]
        extract["3. extract_all_schema_metadata()<br/>Parse bio.* metadata"]
        lazy["4. _lazy_scan()<br/>Create Polars LazyFrame via IO plugin"]
        meta["5. set_coordinate_system() +<br/>set_source_metadata()"]
    end

    subgraph IOPlugin["Polars IO Plugin (_overlap_source callback)"]
        direction TB
        predicate["Predicate pushdown"]
        projection["Projection pushdown"]
        limit["Limit pushdown"]
        stream["execute_stream()<br/>Yield Arrow batches"]
        safety["Safety net:<br/>client-side filter/select"]
    end

    subgraph DataFusion["DataFusion Engine"]
        tp["TableProvider<br/>(BamTableProvider, VcfTableProvider, ...)"]
        idx["Index-based partition pruning<br/>(BAI/CSI/TBI/CRAI)"]
        record["Record-level filtering"]
        proj["Column-level skip"]
    end

    scan --> ReadFile
    ReadFile --> IOPlugin
    IOPlugin --> DataFusion
```

### Step-by-step

**1. Registration** — `py_register_table()` (Rust/PyO3) creates a DataFusion `TableProvider` for the given format (e.g., `BamTableProvider`, `VcfTableProvider`). The provider handles file opening, index discovery, schema inference, and partition planning.

**2. Schema extraction** — `py_get_table_schema()` returns the Arrow schema with all `bio.*` metadata without reading any data. This is used to derive the Polars schema for the IO plugin.

**3. Metadata parsing** — `extract_all_schema_metadata()` decodes Arrow metadata into format-specific structures (VCF headers, sample names, etc.). See [Metadata Flow](#metadata-flow-polars-arrow) for details.

**4. IO plugin registration** — `_lazy_scan()` calls Polars' `register_io_source()`, providing:

- A **schema** (dict of column name → Polars dtype, derived from the Arrow schema)
- A **callback function** (`_overlap_source`) that receives pushdown hints from Polars' query optimizer

**5. Metadata attachment** — Coordinate system and source metadata are set on the returned LazyFrame via `config_meta`.

### The IO plugin callback (`_overlap_source`)

When Polars collects the LazyFrame (`.collect()` or streaming), it calls the registered `_overlap_source` callback with four parameters provided by the Polars engine:

```python
def _overlap_source(
    with_columns: pl.Expr | None,   # Requested columns (projection)
    predicate: pl.Expr | None,       # Filter expression
    n_rows: int | None,              # Row limit
    _batch_size: int | None,         # Batch size hint
) -> Iterator[pl.DataFrame]:
```

The callback implements three pushdown optimizations, falling back to client-side evaluation when pushdown fails:

### Predicate pushdown

Predicate pushdown translates Polars filter expressions into DataFusion predicates so that filtering happens inside the DataFusion execution engine — before data reaches Python.

The translation has two levels:

**Level 1: Index-based region pruning** — When a genomic region filter is present (e.g., `pl.col("chrom") == "chr1"`) and an index file exists, the upstream `TableProvider` uses the index to skip irrelevant file regions entirely. This is handled automatically by DataFusion's plan optimization — the predicate in the DataFusion `DataFrame.filter()` is propagated to the `TableProvider::scan()` method which performs partition pruning.

**Level 2: Record-level filtering** — For non-genomic predicates (e.g., `pl.col("mapping_quality") >= 30`), the filter is evaluated per-record during parsing, before Arrow RecordBatch construction.

The translation pipeline is:

```
Polars Expr                          (pl.col("chrom") == "chr1")
    ↓ translate_predicate()
DataFusion Expr                      (col("chrom") == lit("chr1"))
    ↓ datafusion_expr_to_sql()
SQL string                           ("chrom = 'chr1'")
    ↓ query_df.parse_sql_expr()
Binding-compatible DataFusion Expr   (same PyO3 compilation unit)
    ↓ query_df.filter()
DataFusion DataFrame with predicate
```

!!! note "Why the SQL roundtrip?"
    The `polars_bio` Rust crate and the `pip install datafusion` Python package are separate PyO3 compilation units. Their `Expr` types are **not interchangeable** at the Python level. The bridge goes through `parse_sql_expr()`, which creates an `Expr` from the *same* compilation unit as the `DataFrame`, avoiding type mismatches.

**Format-aware validation** — The predicate translator knows the column types for each format and validates operator compatibility:

| Column type | Supported operators |
|------------|-------------------|
| String (`chrom`, `name`, ...) | `==`, `!=`, `IN`, `NOT IN` |
| Numeric (`start`, `end`, `mapping_quality`, ...) | `==`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `NOT IN` |
| Unknown (BAM tags, VCF INFO fields, GFF attributes) | All — DataFusion type-checks at execution |
| Compound | `AND` combinations of the above |

**Safety net** — If translation fails (unsupported expression, type error), the callback logs a warning and applies the filter client-side on each batch after streaming:

```python
if predicate is not None and not datafusion_predicate_applied:
    out = out.filter(predicate)  # client-side fallback
```

### Projection pushdown

When Polars' optimizer determines only a subset of columns is needed (e.g., `.select(["name", "chrom"])`), the `with_columns` parameter carries the requested column names. The callback pushes this down to DataFusion:

```python
select_exprs = [query_df.parse_sql_expr(f'"{c}"') for c in requested_cols]
query_df = query_df.select(*select_exprs)
```

This propagates through the DataFusion plan to the `TableProvider`, where **parsing-level projection** skips fields during record decoding:

- **BAM**: Unprojected fields (sequence, quality scores, CIGAR, tags) are not decoded
- **VCF**: Unprojected INFO/FORMAT fields are not parsed
- **GFF/GTF**: Attribute fields are only parsed if requested (the collect registers its table with `attr_fields` when specific attribute columns are projected)

**Safety net** — If DataFusion projection fails, client-side select is applied:

```python
if with_columns is not None and not datafusion_projection_applied:
    out = out.select(with_columns)  # client-side fallback
```

### Limit pushdown

When a `.head(n)` or `.limit(n)` is applied, Polars passes `n_rows` to the callback. This is pushed to DataFusion:

```python
if n_rows and n_rows > 0:
    query_df = query_df.limit(int(n_rows))
```

DataFusion propagates the limit to the `TableProvider`, which stops reading after enough records are produced. An additional client-side limit guard tracks remaining rows across batches.

### Streaming execution

After all pushdowns are applied, the callback executes the query as a stream of Arrow RecordBatches:

```python
df_stream = query_df.execute_stream()
for r in df_stream:
    out = pl.DataFrame(r.to_pyarrow())
    # Apply client-side fallbacks if needed
    yield out
```

Each yielded `pl.DataFrame` batch becomes part of the Polars LazyFrame execution graph. Polars can then apply further operations (joins, aggregations, sinks) on the stream.

### Concurrent collects

The callback registers a fresh `TableProvider` on every collect, under a private name (`_pb_<format>_collect_<uuid>`) leased through `_registered_table_lease()`. The lease is released as soon as the DataFusion `DataFrame` has been created, since the plan already holds the provider. The same LazyFrame can therefore be collected concurrently, for example in a self-join, with `pl.collect_all()`, or from several threads, without one collect replacing or removing another's table.

### GFF special handling

GFF and GTF are the only formats where projection affects table registration. Their files have a semi-structured `attributes` column containing `key=value` pairs. When specific attribute columns are projected (e.g., `gene_id`, `transcript_id`), the callback registers its table with those `attr_fields` so the TableProvider parses them into individual columns:

```python
if projection_pushdown and requested_cols:
    collect_read_options = ropts  # GffReadOptions / GtfReadOptions(attr_fields=...)
```

These options go to the per-collect lease described in [Concurrent collects](#concurrent-collects), so the table registered by `scan_gff()` / `scan_gtf()` keeps its schema.


## Polars Integration

polars-bio leverages deep integration with Polars through the [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html), enabling high-performance zero-copy data exchange between Polars LazyFrames and the Rust-based genomic range operations engine.

### Architecture

```mermaid
flowchart LR
    subgraph Python["Python Layer"]
        LF["Polars LazyFrame"]
        DF["Polars DataFrame"]
    end

    subgraph FFI["Arrow C Data Interface"]
        stream["Arrow C Stream<br/>(__arrow_c_stream__)"]
    end

    subgraph Rust["Rust Layer (polars-bio)"]
        reader["ArrowArrayStreamReader"]
        datafusion["DataFusion Engine"]
        range_ops["Range Operations<br/>(overlap, nearest, etc.)"]
    end

    LF --> |"ArrowStreamExportable"| stream
    DF --> |"to_arrow()"| stream
    stream --> |"Zero-copy FFI"| reader
    reader --> datafusion
    datafusion --> range_ops
```

### How It Works

When you pass a Polars LazyFrame to range operations like `overlap()` or `nearest()`:

1. **Stream Export**: The LazyFrame exports itself as an Arrow C Stream via `collect_batches(lazy=True).__arrow_c_stream__()`
2. **Zero-Copy Transfer**: The stream pointer is passed directly to Rust - no data copying or Python object conversion
3. **GIL-Free Execution**: Once the stream is exported, all data processing happens in Rust without holding Python's GIL
4. **Streaming Execution**: Data flows through DataFusion's streaming engine, processing batches on-demand

### Performance Benefits

| Aspect | Previous Approach | Arrow C Stream |
|--------|------------------|----------------|
| GIL acquisition | Per batch | Once at export |
| Data conversion | Polars -> PyArrow -> Arrow | Direct FFI |
| Memory overhead | Python iterator objects | None |
| Batch processing | Python `__next__()` calls | Native Rust iteration |

### Requirements

- **Polars >= 1.40.0, < 2.3** (polars 1.x, 2.0.x, 2.1.x and 2.2.x are supported)

The upper bound limits Polars to tested minor versions. Validate the full test suite,
including predicate pushdown and Arrow C Stream export, before raising it.
Polars documents the [IO-plugin API](https://docs.pola.rs/api/python/stable/reference/api/polars.io.plugins.register_io_source.html)
as unstable and [expression serialization](https://docs.pola.rs/api/python/stable/reference/expressions/api/polars.Expr.meta.serialize.html)
as not stable across versions.

### Batch Size Configuration

polars-bio automatically synchronizes the batch size between Polars streaming and DataFusion execution. When you set `datafusion.execution.batch_size`, Polars' `collect_batches()` will use the same chunk size:

```python
import polars_bio as pb

# Set batch size for both Polars and DataFusion
pb.set_option("datafusion.execution.batch_size", "8192")

# Now LazyFrame streaming uses 8192-row batches
# This ensures consistent memory usage and processing patterns
```

| Setting | Effect |
|---------|--------|
| `datafusion.execution.batch_size` | Controls batch size for both Polars streaming export and DataFusion processing |
| Default | 8192 rows (synchronized between Polars and DataFusion) |
| `"65536"` | Larger batches for high-throughput scenarios |

!!! tip
    Matching batch sizes between Polars and DataFusion improves cache locality and reduces memory fragmentation when processing large datasets.

### Example

```python
import polars as pl
import polars_bio as pb

# Declare source conventions while scanning interval tables.
lf1 = pb.scan_parquet("variants.parquet", zero_based=True)
lf2 = pb.scan_parquet("regions.parquet", zero_based=True)

# Range operation uses Arrow C Stream for efficient data transfer
result = pb.overlap(
    lf1, lf2,
    cols1=["chrom", "start", "end"],
    cols2=["chrom", "start", "end"],
    output_type="polars.LazyFrame"
)

# Execute with Polars streaming engine
result.collect(engine="streaming")
```


## Metadata Flow: Polars ↔ Arrow

polars-bio maintains rich metadata (coordinate system, source format, file headers) across the boundary between Polars DataFrames and the Arrow/DataFusion layer. This section describes how metadata is stored, transferred, and preserved.

### Overview

```mermaid
flowchart TB
    subgraph Read["Read Path (file → Polars)"]
        direction TB
        file["Genomic File<br/>(BAM, VCF, GFF, ...)"]
        tp["TableProvider<br/>(Rust, datafusion-bio-formats)"]
        arrow_schema["Arrow Schema<br/>with bio.* metadata"]
        extract["extract_all_schema_metadata()<br/>(Python)"]
        polars_meta["Polars config_meta<br/>(coordinate_system, source_format,<br/>source_path, source_header)"]

        file --> tp
        tp --> |"py_get_table_schema()"| arrow_schema
        arrow_schema --> extract
        extract --> |"set_coordinate_system()<br/>set_source_metadata()"| polars_meta
    end

    subgraph Write["Write Path (Polars → file)"]
        direction TB
        polars_meta_w["Polars config_meta<br/>(source_header JSON)"]
        arrow_schema_w["Arrow Schema<br/>with VCF field metadata"]
        tp_w["TableProvider::insert_into()<br/>(Rust)"]
        file_w["Output File"]

        polars_meta_w --> |"apply_vcf_metadata_to_schema()"| arrow_schema_w
        arrow_schema_w --> tp_w
        tp_w --> file_w
    end
```

### Arrow-side metadata (DataFusion/Rust)

When a `TableProvider` registers a file, the upstream `datafusion-bio-formats` crates embed format-specific metadata into the Arrow schema using `bio.*`-prefixed keys:

| Key prefix | Format | Examples |
|------------|--------|----------|
| `bio.coordinate_system_zero_based` | All | `"true"` or `"false"` |
| `bio.vcf.file_format` | VCF | `"VCFv4.2"` |
| `bio.vcf.contigs` | VCF | JSON array of contig definitions |
| `bio.vcf.filters` | VCF | JSON array of filter definitions |
| `bio.vcf.field.*` | VCF | Per-field metadata (`field_type`, `number`, `type`, `description`) |
| `bio.bam.*` | BAM/SAM/CRAM | Format-specific metadata |
| `bio.gff.*` | GFF | Format-specific metadata |
| `bio.fastq.*` | FASTQ | Format-specific metadata |

The Arrow schema is extracted **without materializing any data** via `py_get_table_schema()`, which calls `table.schema().as_arrow()` in Rust.

### Polars-side metadata (Python)

On the Python side, polars-bio stores metadata on each Polars DataFrame/LazyFrame
instance through its owned `config_meta` namespace. A fixed set of 57 method
wrappers preserves metadata through supported transformations and grouping, or
invalidates it after generic multi-input operations. There is no frame-ID registry
or dependency on `polars-config-meta`. See [Frame metadata](features/metadata.md)
for the propagation contract and migration notes.

| Key | Type | Description |
|-----|------|-------------|
| `coordinate_system_zero_based` | `bool` | `True` = 0-based half-open, `False` = 1-based closed |
| `source_format` | `str` | Format identifier (`"vcf"`, `"bam"`, `"gff"`, ...) |
| `source_path` | `str` | Original file path |
| `source_header` | `str` | JSON-encoded format-specific header data |

For Pandas DataFrames, the same keys are stored in `df.attrs`.

### Read path: Arrow → Polars

When `scan_*()` or `read_*()` is called, the I/O pipeline transfers metadata in three steps:

1. **Register table** — `py_register_table()` creates a DataFusion `TableProvider` that embeds `bio.*` metadata in the Arrow schema
2. **Extract schema** — `py_get_table_schema()` returns the PyArrow schema; `extract_all_schema_metadata()` parses all `bio.*` keys into a structured dict with format-specific parsers (VCF fields, sample names, contigs, etc.)
3. **Set Polars metadata** — `set_coordinate_system()` and `set_source_metadata()` attach the parsed metadata to the LazyFrame via `config_meta`

```python
# Internally, _read_file() does:
table = py_register_table(ctx, path, None, input_format, read_options)
schema = py_get_table_schema(ctx, table.name)          # Arrow schema with bio.* metadata
full_metadata = extract_all_schema_metadata(schema)     # Parse into structured dict
lf = _lazy_scan(schema, ...)                            # Create LazyFrame
set_coordinate_system(lf, zero_based)                   # Attach to config_meta
set_source_metadata(lf, format="vcf", path=path, header=header_metadata)
```

### Write path: Polars → Arrow

When writing files (e.g., `write_vcf()`, `sink_bam()`), metadata flows back from the Polars DataFrame to the Arrow schema:

1. **Extract Polars metadata** — `get_metadata()` reads `source_header` JSON from `config_meta`
2. **Apply to Arrow schema** — `apply_vcf_metadata_to_schema()` (Rust) converts the JSON metadata back into Arrow field-level metadata (`bio.vcf.field.*` keys)
3. **Write with headers** — The `TableProvider::insert_into()` implementation uses the schema metadata to write proper file headers (VCF INFO/FORMAT definitions, BAM `@SQ`/`@RG`/`@PG` records, etc.)

### Metadata preservation

Metadata set via `config_meta` is copied through the
[supported transformations and grouping methods](features/metadata.md#supported-transformations):

```python
lf = pb.scan_vcf("variants.vcf")
filtered = lf.filter(pl.col("qual") > 30)    # metadata preserved
selected = lf.select(["chrom", "start"])       # metadata preserved
limited = lf.head(100)                         # metadata preserved

# Metadata values agree; top-level dictionaries are independent.
assert pb.get_metadata(lf)["format"] == pb.get_metadata(filtered)["format"]  # "vcf"
```

### Registered table metadata

For registered DataFusion tables, coordinate system metadata can also be read directly from the Arrow schema:

```python
from polars_bio.context import ctx

pb.register_vcf("variants.vcf", name="my_variants")
df = ctx.table("my_variants")
schema = df.schema()
print(schema.metadata)  # {b'bio.coordinate_system_zero_based': b'false', ...}
```


## Coordinate System Internals

polars-bio supports both **0-based half-open** `[start, end)` and **1-based closed** `[start, end]` coordinate systems. The user-facing API is documented in [Features — Coordinate systems support](features/reading.md#coordinate-systems-support). This section describes how the coordinate system propagates through the internal pipeline and affects query semantics.

### End-to-end flow

```mermaid
flowchart LR
    subgraph IO["I/O Layer"]
        scan["scan_*(use_zero_based=...)"]
    end

    subgraph Meta["Metadata Layer"]
        config["config_meta<br/>coordinate_system_zero_based"]
        validate["validate_coordinate_systems()"]
    end

    subgraph Python["Range Operations (Python)"]
        filter_op["FilterOp.Strict<br/>(0-based)<br/>FilterOp.Weak<br/>(1-based)"]
    end

    subgraph Rust["Range Operations (Rust)"]
        upstream["RangesFilterOp"]
        sql_sign["SQL join condition:<br/>Strict → '>' (exclusive end)<br/>Weak → '>=' (inclusive end)"]
    end

    scan --> config
    config --> validate
    validate --> filter_op
    filter_op --> |"PyO3"| upstream
    upstream --> sql_sign
```

### How it works

1. **I/O sets metadata** — When `scan_*()` or `read_*()` is called, `set_coordinate_system(lf, zero_based)` stores the coordinate system in `config_meta`. The `use_zero_based` parameter defaults to the global session setting `datafusion.bio.coordinate_system_zero_based`.

2. **Validation at operation time** — Before every range operation (`overlap`, `nearest`, `count_overlaps`, `coverage`, `merge`), `validate_coordinate_systems()` reads `config_meta` from both input DataFrames and checks they match. In strict mode (`coordinate_system_check=true`), missing metadata raises `MissingCoordinateSystemError`. In lenient mode (default), it falls back to the global setting with a warning.

3. **Coordinate system → FilterOp** — The validated boolean is mapped to a `FilterOp` enum:

    | `zero_based` | `FilterOp` | Interval semantics |
    |:------------:|:----------:|:------------------:|
    | `True`  | `Strict` | `[start, end)` — end is exclusive |
    | `False` | `Weak`   | `[start, end]` — end is inclusive |

4. **FilterOp → SQL join condition** — In Rust, `FilterOp` controls the comparison operator in the interval overlap predicate:

    - **Strict** (0-based): `a.start < b.end AND a.end > b.start` — strict inequalities because end positions are exclusive
    - **Weak** (1-based): `a.start <= b.end AND a.end >= b.start` — weak inequalities because end positions are inclusive

### Storage locations

The coordinate system is stored in different places depending on the context:

| Context | Storage | Key |
|---------|---------|-----|
| Polars DataFrame/LazyFrame | polars-bio-owned `config_meta` | `coordinate_system_zero_based` |
| Pandas DataFrame | `df.attrs` | `coordinate_system_zero_based` |
| DataFusion registered table | Arrow schema metadata | `bio.coordinate_system_zero_based` |
| Session default | DataFusion config | `datafusion.bio.coordinate_system_zero_based` |

### Session parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `datafusion.bio.coordinate_system_zero_based` | `"false"` (1-based) | Global default applied when `use_zero_based` is not specified |
| `datafusion.bio.coordinate_system_check` | `"false"` (lenient) | `"true"` = raise error on missing metadata; `"false"` = fall back to global default with warning |

### Format defaults

Different file formats have conventional coordinate systems. polars-bio uses the global default (1-based) for all formats, but users can override at I/O time with `use_zero_based=True`:

| Format | Convention | polars-bio default |
|--------|-----------|-------------------|
| VCF | 1-based | 1-based |
| GFF | 1-based | 1-based |
| SAM/BAM/CRAM | 1-based | 1-based |
| BED | 0-based | 1-based (override with `use_zero_based=True`) |
| Pairs | 0-based or 1-based | 1-based |

!!! warning
    BED format conventionally uses 0-based coordinates. If your pipeline mixes BED files with VCF/BAM data, be sure to read BED files with `use_zero_based=True` or set the global default accordingly — otherwise, range operations will produce incorrect results.


## Range Operation Algorithm

`polars-bio` implements a set of interval operations on genomic ranges, including *binary* operations (*overlap*, *nearest*, *count-overlaps*, *coverage*, *subtract*) and *unary* operations (*merge*, *cluster*, *complement*). The binary operations share a very similar algorithmic structure, which is presented in the diagram below. The unary operations (*merge*, *cluster*, *complement*) take a single set of intervals and produce transformed output — merged intervals, cluster assignments, or gap intervals respectively.


``` mermaid
flowchart TB
    %% Define header node
    H["Interval operation"]

    %% Define DataFrame nodes
    I0["left DataFrame"]
    I1["right DataFrame"]

    style I0 stroke-dasharray: 5 5, stroke-width: 1

    %% Draw edges with labels
    H -->|probe /streaming/ side| I0
    H -->|build /search structure/ side| I1

    %% Record batches under left DataFrame within a dotted box
    I0 --> LeftGroup
    subgraph LeftGroup["Record Batches"]
        direction TB
        LB0["Batch 1"]
        LB1["Batch 2"]
        LB2["Batch 3"]
    end
    style LeftGroup stroke-dasharray: 5 5, stroke-width: 1

    %% Record batches under right DataFrame within a dotted box
    I1 --> RightGroup
    subgraph RightGroup["Record Batches"]
        direction TB
        RB0["Batch 1"]
        RB1["Batch 2"]
        RB2["Batch 3"]
    end

```

The basic concept is that each operation consists of two sides: the **probe** side and the **build** side. The **probe** side is the one that is streamed, while the **build** side is the one that is implemented as a search data structure (for generic *overlap* operation the search structure can be changed using [algorithm](/polars-bio/api/operations/#polars_bio.range_operations.overlap) parameter, for other operations is always [Cache Oblivious Interval Trees](https://github.com/dcjones/coitrees) as according to the [benchmark](https://github.com/dcjones/coitrees?tab=readme-ov-file#benchmarks) COITrees outperforms other data structures). In the case of *nearest* operation there is an additional sorted list of intervals used for searching for closest intervals in the case of non-existing overlaps.

!!! note
    Available search structure implementations for overlap operation:

    * [COITrees](https://github.com/dcjones/coitrees)
    * [IITree](https://github.com/rust-bio/rust-bio/blob/master/src/data_structures/interval_tree/array_backed_interval_tree.rs)
    * [AVL-tree](https://github.com/rust-bio/rust-bio/blob/master/src/data_structures/interval_tree/avl_interval_tree.rs)
    * [rust-lapper](https://github.com/sstadick/rust-lapper)
    * [superintervals](https://github.com/kcleal/superintervals/) - available since `polars-bio` version `0.12.0`
Once the **build** side data structure is ready, then records from the **probe** side are processed against the search structure organized as record batches. Each record batch can be processed independently. Search structure nodes contains identifiers of the rows from the **build** side that are then used to construct a new record that is returned as a result of the operation.

### Out-of-core (streaming) processing
This algorithm allows you to process your results without requiring **all** your data to be in memory at the same time. In particular, the **probe** side can be streamed from a file stored locally or on a cloud object storage, while the **build** side needs to be fully materialized in memory. In real applications, the **probe** side is usually a large file with genomic intervals, while the **build** side is a smaller file with annotations or other genomic features. This allows you to process large genomic datasets without running out of memory.

!!! note
    1. In this sense, the **order** of the sides is important, as the **probe** side is streamed and processed in batches, while the **build** side is fully materialized in memory.
    2. The **smaller** the *build* side and **larger** the number of overlaps are, the **higher** is the gain of memory efficiency. For instance, when we compare the real `8-7` (`10^7 vs. 1.2*10^6`) and synthetic (`10^7 vs. 10^7`) datasets, we can see that we benefit more from using streaming mode in the **former** benchmark.

### Parallelization
In the current implementation, the **probe** side can be processed in parallel using multiple threads on partitioned (implicitly or explicitly partitioned inputs — see [parallel engine](features/parallel.md#parallel-engine)). The **build** side is predominantly single-threaded (with the notable exception of BGZF compressed or partitioned Parquet/CSV input data files reading, which can be parallelized).


## Comparison with Existing Tools

The table below compares `polars-bio` with other popular Python libraries for genomic ranges operations.

| Feature/Library                 | polars-bio | Bioframe        | PyRanges0       | PyRanges1  | pybedtools | GenomicRanges |
|---------------------------------|-----------|-----------------|-----------------|------------|------------|---------------|
| out-of-core processing          | ✅         | ❌               | ❌               | ❌          | ❌          | ❌             |
| parallel processing             | ✅         | ❌               | ✅<sup>1</sup>   | ❌          | ❌          | ❌             |
| vectorized execution engine     | ✅         | ❌               | ❌               | ❌          | ❌          | ❌             |
| cloud object storage support    | ✅         | ✅/❌<sup>2</sup> | ❌               | ❌          | ❌          | ✅             |
| Pandas/Polars DataFrame support | ✅/✅       | ✅/❌             | ✅/❌<sup>3</sup> | ✅/❌<sup>4</sup> | ❌/❌       | ✅/✅           |


!!! note
    <sup>1</sup> PyRanges0 supports parallel processing with [Ray](https://github.com/ray-project/ray), but it does not bring any performance benefits over single-threaded [execution](https://github.com/pyranges/pyranges/issues/363) and it is not recommended.

    <sup>2</sup> Some input functions, such as `read_table` support cloud object storage

    <sup>3</sup> Only export/import with data copying is [supported](https://pyranges.readthedocs.io/en/latest/tutorial.html#pandas-vs-pyranges)

    <sup>4</sup> RangeFrame class extends Pandas DataFrame


## DataFusion Extension Points

polars-bio uses the following [Apache DataFusion](https://datafusion.apache.org/) extension points:

### PhysicalOptimizerRule for interval join rewriting

[DefaultPhysicalPlanner](https://docs.rs/datafusion/50.3.0/datafusion/physical_planner/struct.DefaultPhysicalPlanner.html) and [PhysicalOptimizerRule](https://docs.rs/datafusion/50.3.0/datafusion/physical_optimizer/trait.PhysicalOptimizerRule.html) are used for detecting and rewriting **generic** interval join operations (i.e. *overlap* and *nearest*) with optimized execution strategies. This is implemented in [datafusion-bio-function-ranges](https://github.com/biodatageeks/datafusion-bio-functions) which exposes optimized interval join operations for Apache DataFusion with both SQL and DataFrame APIs.

### TableProvider + UDTF for specialized operations

[TableProvider](https://docs.rs/datafusion/50.3.0/datafusion/catalog/trait.TableProvider.html) and [User-Defined Table Function](https://datafusion.apache.org/library-user-guide/functions/adding-udfs.html#adding-a-user-defined-table-function) mechanisms are used for implementing **specialized** operations:

- **coverage** and **count-overlaps**: Implemented as UDTFs in `datafusion-bio-function-ranges`
- **depth (pileup)**: Implemented as a UDTF in `datafusion-bio-function-pileup`, registered as `depth()` in SQL

```python
import polars_bio as pb

# Coverage via UDTF
result = pb.coverage(df1, df2)

# Depth via SQL UDTF
result = pb.sql("SELECT * FROM depth('alignments.bam')").collect()
```


## Predicate & Projection Pushdown Examples

This section provides concrete usage examples and execution plan inspection for the pushdown optimizations described in the [I/O Pipeline](#predicate-pushdown) section above.

### Record-level filter pushdown

Beyond index-based region queries, all formats support **record-level predicate evaluation**. Filters on columns like `mapping_quality`, `flag`, `score`, or `strand` are evaluated as each record is read, filtering early before Arrow RecordBatch construction.

This works **with or without** an index file:

```python
import polars as pl
import polars_bio as pb

# No index needed — filters applied per-record during scan
df = (
    pb.scan_bam("alignments.bam")
    .filter((pl.col("mapping_quality") >= 30) & (pl.col("flag") & 4 == 0))
    .collect()
)

# Combine genomic region (uses index) with record filter (applied per-record)
df = (
    pb.scan_bam("alignments.bam")
    .filter(
        (pl.col("chrom") == "chr1")
        & (pl.col("start") >= 1000000)
        & (pl.col("mapping_quality") >= 30)
    )
    .collect()
)
```

### Projection pushdown

BAM, CRAM, VCF, and Pairs formats support **parsing-level projection pushdown**. When you select a subset of columns, unprojected fields are skipped entirely during record parsing — no string formatting, sequence decoding, map lookups, or memory allocation for those fields. This can significantly reduce I/O and CPU time, especially for wide schemas like BAM (11+ columns) where you only need a few fields.

Projection pushdown is **enabled by default** (`projection_pushdown=True`) on all `scan_*`/`read_*` calls and range operations. To disable it, pass `projection_pushdown=False`.

```python
import polars_bio as pb

# Only name and chrom are parsed from each BAM record (projection pushdown is on by default)
df = (
    pb.scan_bam("alignments.bam")
    .select(["name", "chrom"])
    .collect()
)

# Works the same for CRAM and VCF
df = pb.scan_cram("alignments.cram").select(["name", "chrom"]).collect()

# Works with SQL too — only referenced columns are parsed
pb.register_vcf("variants.vcf.gz", "variants")
result = pb.sql("SELECT chrom, start FROM variants").collect()
```

### Inspecting the execution plan

You can verify pushdown is active by inspecting the physical execution plan:

```python
from polars_bio.context import ctx
from polars_bio.polars_bio import (
    InputFormat, ReadOptions, BamReadOptions,
    py_register_table, py_read_table,
)

read_options = ReadOptions(bam_read_options=BamReadOptions())
table = py_register_table(ctx, "alignments.bam", None, InputFormat.Bam, read_options)
df = py_read_table(ctx, table.name).select_columns("name", "chrom")
print(df.execution_plan())
# CooperativeExec
#   BamExec: projection=[name, chrom]    <-- only 2 of 11 columns parsed
```

!!! tip
    `COUNT(*)` queries also benefit — when no columns are needed, the empty projection path avoids parsing any fields while still counting records correctly.


## Building & Development

### Building from source

polars-bio can be built from source using [maturin](https://github.com/PyO3/maturin) and [uv](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/biodatageeks/polars-bio.git
cd polars-bio
uv sync --all-extras
RUSTFLAGS="-Ctarget-cpu=native" uv run maturin build --release -m Cargo.toml
pip install target/wheels/polars_bio-*.whl
```

For development (installs directly into the uv project environment):

```bash
uv sync --all-extras
RUSTFLAGS="-Ctarget-cpu=native" uv run maturin develop --release -m Cargo.toml
```

!!! tip "Required dependencies"
    - Python >= 3.11, < 3.15 (3.12 or 3.13 recommended, 3.14 is **experimental**)
    - [uv](https://docs.astral.sh/uv/)
    - cmake
    - Rust compiler + Cargo ([rustup](https://rustup.rs/) recommended)

### Running tests

Unit and integration tests use [pytest](https://docs.pytest.org/):

```bash
# Run all tests
python -m pytest tests/ -v

# Run specific test modules
python -m pytest tests/test_io_bam.py -v
python -m pytest tests/test_io_vcf.py -v
```

For cloud storage integration tests (requires `azure-cli` and `docker`):

```bash
cd it
source bin/start.sh
JUPYTER_PLATFORM_DIRS=1 pytest it_object_storage_io.py -o log_cli=true --log-cli-level=INFO
source bin/stop.sh
```

Check the `README` in the `it` directory for more information.

### Building documentation

The documentation is built with [MkDocs](https://www.mkdocs.org/) and the [Material](https://squidfunk.github.io/mkdocs-material/) theme:

```bash
# Full build with all dynamic content
MKDOCS_EXPORTER_PDF=false JUPYTER_PLATFORM_DIRS=1 mkdocs serve -w polars_bio
```

To speed up development builds by disabling dynamic content rendering:

```bash
MKDOCS_EXPORTER_PDF=false ENABLE_MD_EXEC=false ENABLE_MKDOCSTRINGS=false ENABLE_JUPYTER=false JUPYTER_PLATFORM_DIRS=1 mkdocs serve
```

### Rust compilation check

For a quick compilation check without building the full wheel:

```bash
cargo check
```
