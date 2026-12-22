# Reading files

This page covers how polars-bio loads bioinformatics files — the supported formats, the performance machinery shared across them (indexed reads, predicate/projection pushdown, parallel reads), per-format specifics, coordinate-system handling, and the metadata attached to every DataFrame. Files can be read from local disk or streamed directly from [cloud storage](cloud.md#cloud-storage).

**On this page:** [File formats](#file-formats-support) · [Performance features](#performance-features) · [Format-specific notes](#format-specific-notes) · [Schema inspection](#schema-inspection) · [Coordinate systems](#coordinate-systems-support) · [Migrating to 0.37.0](#migrating-from-0362-to-0370) · [File metadata](#file-metadata)

## File formats support

The supported formats expose `read_*` (eager), `scan_*` (lazy) and `register_*`
entry points for Polars DataFrames/LazyFrames or DataFusion tables queried with
SQL. Source support varies by format: Cooler and Foldcomp currently require
local paths. See the format-specific notes and [cloud storage](cloud.md#cloud-storage)
for supported remote sources. Protein structures use physical coordinates rather
than genomic intervals and have a [separate guide](structures.md).

!!! tip "Prefer lazy scans"
    Reach for `scan_*` over `read_*` whenever you can. A lazy scan lets polars-bio push filters and
    column projections down into the reader (and use indexes where available), so only the data you
    actually need is decoded and materialized. See
    [Benchmarking DataFrame paths in polars-bio](../blog/posts/dataframe-paths-benchmark-2026-04.md)
    for a quantitative comparison of the input and execution paths.

The matrix below summarizes which [performance features](#performance-features) each format supports. Format-specific options and behaviors are documented under [format-specific notes](#format-specific-notes).

| Format                                           | Single-threaded    | Parallel (indexed) | Limit pushdown     | Predicate pushdown | Projection pushdown |
|--------------------------------------------------|--------------------|--------------------|--------------------|--------------------|---------------------|
| [BED](../api/reading.md#polars_bio.data_input.read_bed)     | :white_check_mark: | ❌                  | :white_check_mark: | ❌                  | ❌                   |
| [VCF](../api/reading.md#polars_bio.data_input.read_vcf)     | :white_check_mark: | :white_check_mark: (TBI/CSI) | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [BCF](../api/reading.md#polars_bio.data_input.read_bcf)     | :white_check_mark: | :white_check_mark: (CSI) | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [VCF Zarr](../api/reading.md#polars_bio.data_input.read_vcf_zarr) | :white_check_mark: | :white_check_mark: (region index) | ❌ | :white_check_mark: | :white_check_mark: |
| [BAM](../api/reading.md#polars_bio.data_input.read_bam)     | :white_check_mark: | :white_check_mark: (BAI/CSI) | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [CRAM](../api/reading.md#polars_bio.data_input.read_cram)   | :white_check_mark: | :white_check_mark: (CRAI) | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [FASTQ](../api/reading.md#polars_bio.data_input.read_fastq) | :white_check_mark: | :white_check_mark: (GZI) | :white_check_mark: |  ❌  | :white_check_mark: |
| [FASTA](../api/reading.md#polars_bio.data_input.read_fasta) | :white_check_mark: |  ❌  | :white_check_mark: |  ❌  |  ❌   |
| [A2M](../api/reading.md#polars_bio.data_input.read_a2m)     | :white_check_mark: |  ❌  | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [A3M](../api/reading.md#polars_bio.data_input.read_a3m)     | :white_check_mark: |  ❌  | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [Stockholm](../api/reading.md#polars_bio.data_input.read_sto) | :white_check_mark: | :white_check_mark: (multi-alignment files, on `//`) | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| [GenBank](../api/reading.md#polars_bio.genbank.scan_genbank) | :white_check_mark: | :white_check_mark: (record boundaries) | :white_check_mark: | :white_check_mark: (name, record_id, type) | :white_check_mark: |
| [GFF3](../api/reading.md#polars_bio.data_input.read_gff)    | :white_check_mark: | :white_check_mark: (TBI/CSI) | :white_check_mark: | :white_check_mark: | :white_check_mark:  |
| [GTF](../api/reading.md#polars_bio.data_input.read_gtf)     | :white_check_mark: | :white_check_mark: (TBI/CSI) | :white_check_mark: | :white_check_mark: | :white_check_mark:  |
| [Pairs](../api/reading.md#polars_bio.data_input.read_pairs) | :white_check_mark: | :white_check_mark: (TBI/CSI) | :white_check_mark: | :white_check_mark: | :white_check_mark:  |
| [BGEN](../api/reading.md#polars_bio.data_input.read_bgen)   | :white_check_mark: | :white_check_mark: (BGI) | :white_check_mark: | :white_check_mark: | :white_check_mark:  |
| [PGEN](../api/reading.md#polars_bio.data_input.read_pgen)   | :white_check_mark: | :white_check_mark: (embedded/PGI) | :white_check_mark: | :white_check_mark: | :white_check_mark:  |
| [BigWig](../api/reading.md#polars_bio.data_input.read_bigwig) | :white_check_mark: | :white_check_mark: (built-in BBI index) | ❌ | :white_check_mark: | :white_check_mark: |
| [BigBed](../api/reading.md#polars_bio.data_input.read_bigbed) | :white_check_mark: | :white_check_mark: (built-in BBI index) | ❌ | :white_check_mark: | :white_check_mark: |
| [Cooler (.cool/.mcool)](../api/reading.md#polars_bio.data_input.read_cool) | :white_check_mark: | :white_check_mark: (built-in CSR index) | ❌ | :white_check_mark: (first axis) | :white_check_mark: |

## Protein structures

`scan_pdb`, `scan_mmcif`, `scan_structures`, and `scan_foldcomp` provide atom or
residue tables, with matching eager readers. Residue output includes amino-acid
identities, backbone coordinates, phi/psi/outgoing omega, and three bond angles.
Coordinates are Angstroms and angles are degrees, independent of genomic settings.
See [Protein structures](structures.md) for source/selector examples, missing-value
and conformer policies, supported formats and memory limits.

## Performance features

polars-bio applies the same performance machinery — indexing, pushdown, and parallel reads — across most formats. The [capability matrix](#file-formats-support) above shows which format supports what; this section explains each feature and how to use it.

### Progress output

When polars-bio streams batches from DataFusion into Polars, it displays the
number of processed rows and throughput on stderr, once for every collected
LazyFrame. To turn this progress bar off, call `pb.set_progress_bar(False)`:

```python
import polars_bio as pb

pb.set_progress_bar(False)
```

This sets the `datafusion.bio.progress_bar` session option, so
`pb.set_option(pb.POLARS_BIO_PROGRESS_BAR, False)` is equivalent.
`pb.get_option(pb.POLARS_BIO_PROGRESS_BAR)` returns the current value as the
string `"true"` or `"false"`, not as a boolean, so compare it with a string:

```python
pb.get_option(pb.POLARS_BIO_PROGRESS_BAR) == "true"
```

The option affects only polars-bio's own progress bars: bars of your application
and of other libraries that use `tqdm` are still displayed. It is read each time
a LazyFrame is collected, so you can change it at any point of a script or a
notebook session, without restarting it, and it also applies to LazyFrames
created before the change. Set it back to `True` (the default) to show the bar
again.

To suppress the progress output of every library that uses `tqdm`, for the
whole process, set `TQDM_DISABLE=1` when starting Python. It takes precedence
over the polars-bio option:

```bash
TQDM_DISABLE=1 python analysis.py
```

You can also set the environment variable in Python. Set it at the start of the
process, before importing `polars_bio` or any other module that imports `tqdm`,
because `tqdm` reads environment overrides when it is imported:

```python
import os

os.environ["TQDM_DISABLE"] = "1"

import polars_bio as pb
```

### Indexed reads & random access

When an index file is present alongside the data file (BAI/CSI for BAM, CRAI for CRAM, TBI/CSI for VCF, CSI for BCF, and TBI/CSI for GFF and Pairs), polars-bio can push genomic region filters down to the DataFusion execution layer. This enables **index-based random access** — only the relevant genomic regions are read from disk, dramatically improving performance for selective queries on large files.

Index files are **auto-discovered** by convention. Predicate pushdown is **enabled by default** for BAM, CRAM, VCF, BCF, GFF, and Pairs formats — no extra configuration is needed.

#### Supported index formats

| Data Format | Index Formats | Naming Convention |
|-------------|---------------|-------------------|
| BAM | BAI, CSI | `sample.bam.bai` or `sample.bai`, `sample.bam.csi` |
| CRAM | CRAI | `sample.cram.crai` |
| VCF (bgzf) | TBI, CSI | `sample.vcf.gz.tbi`, `sample.vcf.gz.csi` |
| BCF | CSI | `sample.bcf.csi` |
| GFF (bgzf) | TBI, CSI | `sample.gff.gz.tbi`, `sample.gff.gz.csi` |
| GTF (bgzf) | TBI, CSI | `sample.gtf.gz.tbi`, `sample.gtf.gz.csi` |
| Pairs (bgzf) | TBI, CSI | `contacts.pairs.gz.tbi`, `contacts.pairs.gz.csi` |
| FASTQ (bgzf) | GZI | `sample.fastq.bgz.gzi` |

#### Unmapped reads and indexed scans

A whole-file scan returns the same records whether or not an index is present,
including the unplaced, unmapped reads at the end of a file. Those reads carry no
reference, so they surface with a null `chrom`:

```python
import polars as pl
import polars_bio as pb

# sample.cram holds 300 mapped reads and 200 unmapped ones
pb.scan_cram("sample.cram").collect().height    # 500, with or without sample.cram.crai

# the unmapped ones
(
    pb.scan_cram("sample.cram")
    .filter(pl.col("chrom").is_null())
    .collect()
)                                               # 200
```

A region query asks for placed reads by definition, so it never returns the
unmapped tail:

```python
pb.scan_cram("sample.cram").filter(pl.col("chrom") == "chr1").collect().height   # 150
```

BAM behaves the same way, and always has.

!!! note "Versions before 0.34.0"

    An indexed CRAM scan used to drop unmapped reads silently — the example above
    returned 300 rows with a `.crai` alongside the file and 500 without one.
    Working around it by removing the index is no longer necessary. BAM was never
    affected.

#### Region queries with the DataFrame API

Simply use `.filter()` — predicate pushdown is enabled by default for BAM, CRAM, VCF, BCF, GFF, and Pairs:

```python
import polars as pl
import polars_bio as pb

# Single chromosome filter — only chr1 data is read from disk
df = (
    pb.scan_bam("alignments.bam")
    .filter(pl.col("chrom") == "chr1")
    .collect()
)

# Multi-chromosome filter
df = (
    pb.scan_vcf("variants.vcf.gz")
    .filter(pl.col("chrom").is_in(["chr21", "chr22"]))
    .collect()
)

# BCF has a dedicated lazy API; a neighboring variants.bcf.csi is automatic
df = (
    pb.scan_bcf("variants.bcf")
    .filter(
        (pl.col("chrom") == "chr21")
        & (pl.col("start") >= 1_000_000)
        & (pl.col("start") <= 2_000_000)
    )
    .collect()
)

# Region query — combines chromosome and coordinate filters
df = (
    pb.scan_bam("alignments.bam")
    .filter(
        (pl.col("chrom") == "chr1")
        & (pl.col("start") >= 10000)
        & (pl.col("end") <= 50000)
    )
    .collect()
)

# CRAM with predicate pushdown
df = (
    pb.scan_cram("alignments.cram")
    .filter(pl.col("chrom") == "chr1")
    .collect()
)
```

#### Region queries with SQL

The SQL path works automatically — DataFusion parses the WHERE clause and uses the index without any extra flags:

```python
import polars_bio as pb

pb.register_bam("alignments.bam", "reads")

# Single chromosome
result = pb.sql("SELECT * FROM reads WHERE chrom = 'chr1'").collect()

# Region query
result = pb.sql(
    "SELECT * FROM reads WHERE chrom = 'chr1' AND start >= 10000 AND \"end\" <= 50000"
).collect()

# Combined genomic and record filters
result = pb.sql(
    "SELECT * FROM reads WHERE chrom = 'chr1' AND mapping_quality >= 30"
).collect()
```

### Predicate pushdown

All formats support record-level predicate evaluation — filters on columns like `mapping_quality`, `flag`, or `strand` are evaluated per-record during the scan, with or without an index file. When an index is present, genomic-coordinate filters additionally drive [index-based random access](#indexed-reads-random-access).

!!! tip "Supported predicates"
    Predicate pushdown supports: equality (`==`), comparisons (`>=`, `<=`, `>`, `<`), `is_in()`, `is_null()`, `is_not_null()`, and combinations with `&` (AND). Complex predicates like `.str.contains()` or OR logic are automatically filtered client-side. To disable pushdown, pass `predicate_pushdown=False`.

See the [Developers Guide](../developers.md#predicate-pushdown) for the translation pipeline internals and [examples](../developers.md#predicate-projection-pushdown-examples).

### Projection pushdown

BAM, CRAM, VCF, BCF, and Pairs formats support parsing-level projection pushdown — unprojected fields are skipped entirely during record parsing. Enabled by default (`projection_pushdown=True`). See the [Developers Guide](../developers.md#projection-pushdown) for internals and [execution plan inspection](../developers.md#inspecting-the-execution-plan).

### Parallel reads & partitioning

This section covers how *reading* a file is partitioned. The degree of parallelism is the same global
`datafusion.execution.target_partitions` knob that governs every operation — see
[Parallel engine](parallel.md#parallel-engine) for the setting itself and its default.

When an index file is present, DataFusion distributes genomic regions across balanced partitions using index-derived size estimates, enabling parallel
execution. Formats with known contig lengths (BAM, CRAM) can split large regions into sub-regions for full parallelism even on single-chromosome queries. For FASTQ files, a **GZI index** alongside a BGZF-compressed file enables parallel decoding of compressed blocks. This is controlled by the global `target_partitions` setting:

```python
import polars_bio as pb

pb.set_option("datafusion.execution.target_partitions", "8")
df = pb.read_bam("large_file.bam")  # 8 partitions will be used for parallel execution
df = pb.read_fastq("reads.fastq.bgz")  # parallel BGZF decoding when .gzi index is present
```

**Partitioning behavior (BAM, CRAM, VCF, BCF, GFF):**

| Index Available? | SQL Filters | Partitions |
|-----------------|-------------|------------|
| Yes | `chrom = 'chr1' AND start >= 1000` | up to target_partitions (region split into sub-regions) |
| Yes | `chrom IN ('chr1', 'chr2')` | up to target_partitions (both regions split to fill bins) |
| Yes | `mapping_quality >= 30` (no genomic filter) | up to target_partitions (all chroms balanced + split) |
| Yes | None (full scan) | up to target_partitions (all chroms balanced + split) |
| No | Any | 1 (sequential full scan) |

**Partitioning behavior (FASTQ):**

| File type | GZI Index? | Partitions |
|-----------|-----------|------------|
| BGZF (`.fastq.bgz`) | Yes (`.fastq.bgz.gzi`) | up to target_partitions (parallel block decoding) |
| BGZF (`.fastq.bgz`) | No | 1 (sequential read) |
| GZIP (`.fastq.gz`) | N/A | 1 (sequential — GZIP cannot be parallelized) |
| Uncompressed (`.fastq`) | N/A | up to target_partitions (byte-range parallel) |

#### Alignment and structure scaling limits

`target_partitions` is a requested count; actual reader parallelism depends on
the format and available sources:

| Format | Current partition granularity and limits |
|---|---|
| A2M / A3M | One parsing partition per scan, regardless of the requested count. |
| Stockholm | Whole alignments in local, uncompressed files. Parallel planning first scans the complete file serially to find alignment boundaries; this discovery is repeated for each physical plan. One alignment remains indivisible. |
| PDB / mmCIF | Whole input sources, capped by their count. One large structure is not split into atom ranges. |
| Foldcomp | Indexed entries can decode independently; final Polars materialization also contributes to total runtime. |

For mmCIF, more simultaneous sources can improve throughput while increasing
peak memory; see [structure memory limits](structures.md#performance-and-memory-limits).
These limitations are tracked in [polars-bio #471](https://github.com/biodatageeks/polars-bio/issues/471),
with profiling evidence in [bio-formats #256](https://github.com/biodatageeks/datafusion-bio-formats/issues/256).

### Generating index files

!!! tip "Creating index files"
    Create index files using standard bioinformatics tools:

    ```bash
    # BAM: sort and index
    samtools sort input.bam -o sorted.bam
    samtools index sorted.bam                # creates sorted.bam.bai

    # CRAM: sort and index
    samtools sort input.cram -o sorted.cram --reference ref.fa
    samtools index sorted.cram               # creates sorted.cram.crai

    # VCF: sort, compress, and index
    bcftools sort input.vcf -Oz -o sorted.vcf.gz
    bcftools index -t sorted.vcf.gz          # creates sorted.vcf.gz.tbi

    # BCF: coordinate-sort and create a CSI index
    bcftools sort input.bcf -Ob -o sorted.bcf
    bcftools index --csi sorted.bcf           # creates sorted.bcf.csi

    # GFF: sort, compress, and index
    (grep "^#" input.gff; grep -v "^#" input.gff | sort -k1,1 -k4,4n) | bgzip > sorted.gff.gz
    tabix -p gff sorted.gff.gz               # creates sorted.gff.gz.tbi

    # Pairs: sort, compress, and index (col 2=chr1, col 3=pos1)
    sort -k2,2 -k3,3n contacts.pairs | bgzip > contacts.pairs.gz
    tabix -s 2 -b 3 -e 3 contacts.pairs.gz   # creates contacts.pairs.gz.tbi

    # FASTQ: BGZF compress and create GZI index for parallel reads
    bgzip reads.fastq                         # creates reads.fastq.bgz
    bgzip -r reads.fastq.bgz                 # creates reads.fastq.bgz.gzi
    ```

## Format-specific notes

Most formats work through the generic `read_*`/`scan_*`/`register_*` API with no extra options. The formats below expose additional capabilities or behaviors worth knowing about.

### GenBank records and features

Use `pb.scan_genbank(path)` to read one row per LOCUS. The columns are `name`, `length`, `molecule_type`, `topology`, `division`, `date`, `definition`, `accession`, `version`, `organism`, `taxonomy` and `sequence`. The length is the declared number of bases for nucleotide records or amino acids for protein records. Protein records have `molecule_type="protein"`. CONTIG-only records have a null sequence. Select the columns you need to avoid assembling unused sequences.

```python
features = pb.scan_genbank("assembly.gbk.gz", view="features")
proteins = features.filter(pl.col("type") == "CDS").select("record_id", "protein_id", "translation")
```

Feature rows contain `record_id` (the parent LOCUS name), `type`, `start`, `end`, `strand`, `location`, `parts` and `qualifiers`. The qualifier map groups repeated values into lists in file order. A valueless flag has a list containing null. Polars 1.x exposes key/value structs and Polars 2.x exposes a map. Promoting a qualifier returns its first value. Declare `qualifier_fields=["gene", "qualifiers"]` to use both a scalar column and the full map throughout a query. SQL registration accepts the same view and qualifier options.

```python
pb.register_genbank("assembly.gbk", "annotations", view="features", qualifier_fields=["gene"])
genes = pb.sql("SELECT record_id, gene, start, end FROM annotations WHERE type = 'gene'")
```

Numeric bounds follow `use_zero_based`, or the session coordinate setting when omitted. The location text retains GenBank numbering. For local compounds, scalar bounds give the envelope and `parts` gives intervals in traversal order. For origin-spanning or remote locations the scalar bounds are null. Remote parts have null local coordinates. A between-base site is empty in half-open coordinates and has null closed bounds.

Plain files and BGZF files can use multiple partitions at complete record boundaries. Local BGZF reads use a sibling GZI when available. Ordinary gzip uses a single decoding stream. Local files, S3, GCS and Azure use the same reader options as the other sequence formats.

### BGEN

BGEN 1.2 and 1.3 genotype files use `read_bgen` / `scan_bgen`, with
`register_bgen` and `describe_bgen` for registration and schema inspection. One
row is one BGEN variant. Encoded alleles stay ordered in `alleles` and are not
assigned reference/alternate semantics, because BGEN does not define them.

- **Genotype output** — `genotype_output="probability"` (default) emits
  `genotypes.GP`, preserving every format-defined probability state, and
  `genotypes.PLOIDY`, the declared ploidy of each selected sample.
  `genotype_output="dosage"` emits `genotypes.DS` instead, the expected copy
  count of `alleles[1]`, and rejects multiallelic variants.
- **Probability layout** — for an unphased biallelic record `GP` holds one value
  per allele-count state; for a phased record it holds one vector per haplotype,
  haplotype-major. `phased` and `bits` are columns, so a mixed file stays
  interpretable row by row.
- **Probability storage** — `probability_layout="nested"` (default) stores each
  sample's states as a variable-length list, which every BGEN file can use.
  `probability_layout="fixed"` stores them as a fixed-width list instead,
  dropping the per-sample offsets that are about a quarter of the emitted
  probability bytes for a diploid biallelic cohort. It requires every variant to
  store the same number of states and rejects a file that mixes them, so reach
  for it on whole-cohort imputed data and stay on the default otherwise. The
  option has no effect when `genotype_output="dosage"`.
- **Indexes** — a neighbouring `cohort.bgen.bgi` is auto-discovered and used to
  push `chrom`, `id`, `rsid`, `start`, and `end` predicates into the scan. Pass
  `bgi_path` for an index stored elsewhere. Without an index, the provider
  builds a transient in-memory catalog by scanning variant metadata.
- **Samples** — identifiers come from the embedded sample block, an explicit
  `sample_path`, or generated `sample_1`…`sample_N` names. `samples=[...]`
  selects and reorders the emitted samples, and the emitted order is available
  via `meta["header"]["sample_names"]`.
- **Genotype fields** — `genotype_fields` selects children of the `genotypes`
  struct by name, from the output mode's value child — `"DS"` for dosage, `"GP"`
  for probability — and `"PLOIDY"`, emitted in the requested order. All of them
  are emitted by default. `"PLOIDY"` is a byte per genotype, 2.53 GB on a whole
  1000 Genomes chromosome 22, and a NumPy view of the result keeps the whole
  struct alive, so pass `["DS"]` when only the dosages are wanted.
- **Projection** — a scan that selects only metadata columns never reads or
  decompresses probability blocks.

```python
import polars_bio as pb

dosage = pb.scan_bgen("cohort.bgen", genotype_output="dosage")
schema = pb.describe_bgen("cohort.bgen")

# Uniform-width probabilities without the per-sample offsets.
probabilities = pb.scan_bgen("cohort.bgen", probability_layout="fixed")

# Only the dosages, without the per-genotype ploidy byte.
dosage_only = pb.scan_bgen(
    "cohort.bgen", genotype_output="dosage", genotype_fields=["DS"]
)
```

For a whole-cohort dosage matrix, use
[`read_bgen_matrix`](../api/reading.md#polars_bio.data_input.read_bgen_matrix)
instead of consolidating Arrow batches yourself. It decodes each variant
straight to its final address in a dense NumPy array, so the dosages are never
copied, and rows stay in file order at every thread count:

```python
matrix = pb.read_bgen_matrix("chr22.bgen")
matrix.values.shape         # (variants, samples), float32
matrix.values.mean(axis=1)  # per-variant mean dosage
matrix.positions            # one per row
matrix.sample_names         # one per column
```

Dosage only: BGEN probabilities are variable width and have no single dense
shape, so read those with `scan_bgen(genotype_output="probability")`.

!!! note
    A scan with more than one partition may emit rows out of source order,
    because partitions are coalesced as their batches become ready. Sort
    explicitly when row order matters.

BGEN is an input format; polars-bio does not write it.

### PGEN

PLINK 2 filesets use `read_pgen` / `scan_pgen`, with `register_pgen` and
`describe_pgen` for registration and schema inspection. One row is one PVAR
variant, with `ref` and a list-typed `alt` carrying the declared alleles.

For a whole-cohort genotype matrix — what association testing, PCA and
relatedness pipelines consume — use
[`read_pgen_matrix`](../api/reading.md#polars_bio.data_input.read_pgen_matrix)
instead. It returns a dense NumPy array rather than a DataFrame, and decodes
straight into it, so the values are never copied:

```python
matrix = pb.read_pgen_matrix("cohort.pgen", field="ALT_COUNT")
matrix.values.shape         # (variants, samples), int8
matrix.values.mean(axis=1)  # per-variant ALT frequency x 2
matrix.positions            # one per row
matrix.sample_names         # one per column
```

Rows are in PVAR order at every partition count, which a `read_pgen` scan does
not guarantee. `field` takes `"ALT_COUNT"` or `"DS"`; fields with more than one
value per sample have no dense form.

- **Genotype fields** — `genotype_fields` selects children of the `genotypes`
  struct by name, from `"GT"`, `"ALT_COUNT"`, `"PHASED"`, `"DS"`,
  `"DS_STORED"`, and `"HDS"`, emitted in the requested order. It defaults to
  `("GT",)`. This narrows the provider default, which emits all of them:
  reading several representations of the same genotypes is rarely what you
  want, so ask for the others explicitly. `"ALT_COUNT"` is the hardcall ALT
  allele count as `int8`, one byte per genotype rather than the four `"DS"`
  uses; prefer it when the fileset stores only hardcalls.
- **Companions** — the `.pvar` (then `.pvar.zst`) and `.psam` are discovered
  from the `.pgen` basename. Pass `pvar_path`, `psam_path`, or `pgi_path` for
  companions stored elsewhere.
- **Samples** — selectable names are built from PSAM identifiers under
  `psam_id_mode`: `"iid"` (default) uses IID alone and rejects duplicates,
  `"fid_iid"` uses `FID:IID`, and `"fid_iid_sid"` uses `FID:IID:SID`. A PSAM
  without FID or SID columns defaults those parts to `0`. `samples=[...]`
  selects and reorders the emitted samples; `missing_sample_policy="ignore"`
  drops requested names the PSAM does not have, instead of raising.
- **Read coalescing** — `max_range_gap` bounds the run of unselected bytes
  bridged when merging reads. It defaults to 0, so a subset scan issues one
  read per contiguous run of selected variants. Raising it trades wasted bytes
  for fewer requests, which matters most on object storage. `max_range_bytes`
  and `batch_soft_byte_limit` bound the largest coalesced read and the soft
  genotype-byte target per batch. Leave any of them unset to keep the provider
  default.
- **Projection** — a scan that selects only metadata columns never reads
  genotype records.
- **Companion limits** — the `.pvar` and `.psam` are streamed and parsed into
  a compact variant table when the fileset opens, so a panel of tens of
  millions of variants costs a few tens of bytes per variant in memory: the
  published 1000 Genomes reference panel (75M variants) opens in a few
  seconds within about 4 GB. `max_companion_bytes` (4 GiB),
  `max_decompressed_companion_bytes` (16 GiB), and `max_variants` (250
  million) are sanity bounds on that load, accepted by every PGEN entry
  point including `describe_pgen` and `register_pgen`; a fileset over one of
  them fails before any genotype is read, naming the argument to raise.

```python
import polars_bio as pb

dosages = pb.scan_pgen("cohort.pgen", genotype_fields=["DS"])
schema = pb.describe_pgen("cohort.pgen")

# Bridge gaps up to 64 KiB to cut request count on object storage.
subset = pb.scan_pgen(
    "cohort.pgen", samples=["NA12878", "NA12879"], max_range_gap=65536
)
```

!!! note
    A scan with more than one partition may emit rows out of source order,
    because partitions are coalesced as their batches become ready. Sort
    explicitly when row order matters.

PGEN is an input format; polars-bio does not write it.

### VCF, BCF, and VCF Zarr

Text VCF (plain or compressed) uses `read_vcf` / `scan_vcf`, while binary BCF
uses the dedicated `read_bcf` / `scan_bcf` methods. Registration and schema
inspection follow the same split: use `register_vcf` / `describe_vcf` for text
VCF and `register_bcf` / `describe_bcf` for BCF. Local VCF Zarr stores use the
corresponding `*_vcf_zarr` functions. Default BCF output has the same rows,
columns, data types, INFO
handling, and FORMAT layout as an equivalent VCF. Key behaviors:

- **Lazy BCF scans** — use `scan_bcf("cohort.bcf")` to retain streaming execution, projection and predicate pushdown, and CSI-backed parallel partition processing. `read_bcf` is the eager convenience wrapper.
- **BCF indexes** — `cohort.bcf.csi` is auto-discovered. Genomic filters use CSI byte-range reads; full scans use CSI regions to fill `datafusion.execution.target_partitions`. Without CSI, BCF falls back to one sequential input partition.
- **INFO fields** — by default (`info_fields=None`) all header INFO fields are available in the schema. Pass an explicit list to select a subset, or `info_fields=[]` to exclude INFO columns entirely.
- **Single-sample FORMAT** — FORMAT fields are exposed as top-level columns (`GT`, `DP`, `GQ`, ...).
- **Multisample FORMAT** — exposed as a nested `genotypes` column (`struct<GT: list, DP: list, ...>`), where each FORMAT field is a list of values ordered by sample. Sample names are available via `meta["header"]["sample_names"]`.
- **Sample subset selection** — pass `samples=[...]` to the corresponding VCF or BCF read/scan method to keep only selected samples in the nested `genotypes` output. Missing sample names are skipped with a warning.
- **FORMAT metadata fidelity** — `meta["header"]["format_fields"]` preserves each FORMAT field's `number` / `type` / `description`.
- **Range operations** — `.bcf` paths are accepted anywhere the range APIs accept `.vcf` paths and use the same logical VCF schema.

```python
import polars as pl
import polars_bio as pb

# INFO selection: all fields (default) vs none
df_all_info = pb.read_vcf("variants.vcf")                  # all INFO fields
df_no_info  = pb.read_vcf("variants.vcf", info_fields=[])  # no INFO columns

# Multisample FORMAT is exposed as a nested `genotypes` column
df = pb.read_vcf("multisample.vcf", format_fields=["GT", "DP"])
df.select(["chrom", "start", "genotypes"])

# Restrict the nested genotypes output to selected samples
df_subset = pb.read_vcf(
    "multisample.vcf",
    format_fields=["GT"],
    samples=["NA12880", "NA12878"],
)

# BCF remains lazy until collect()
rare = (
    pb.scan_bcf("cohort.bcf", info_fields=["AF"], format_fields=["GT"])
    .filter((pl.col("chrom") == "chr21") & (pl.col("AF").list.first() < 0.01))
    .select(["chrom", "start", "ref", "alt", "AF", "genotypes"])
    .collect()
)

# Optional typed biallelic dosage avoids materializing GT strings. Multisample
# input returns nullable Int8 ALT-allele counts in genotypes.GT; single-sample
# input preserves the FORMAT layout and returns a top-level nullable Int8 GT.
dosage = pb.scan_bcf(
    "cohort.bcf",
    format_fields=["GT"],
    genotype_output="dosage",
)
```

On `read_bcf` and `scan_bcf`, `genotype_output="string"` is the default and
preserves VCF-compatible GT values. `genotype_output="dosage"` requires GT to
be the only selected FORMAT field and returns the number of ALT alleles per
sample as nullable `Int8`—normally 0, 1, or 2 for diploid calls. When
`format_fields` is omitted, all header-defined FORMAT fields are selected, so
pass `format_fields=["GT"]` when the header declares additional fields. A fully
or partially missing GT becomes null. Multiallelic records are rejected instead
of silently collapsing non-reference alleles. Text VCF methods do not expose
this BCF-only option. Neither the VCF nor BCF methods expose
`genotype_encoding_raw`; that option remains specific to `read_vcf_zarr` and
`scan_vcf_zarr`.

BCF is currently an input format. `write_vcf` / `sink_vcf` still write text VCF
(optionally gzip/BGZF compressed). It shares the internal logical VCF schema,
while BCF scan metadata reports `source_format="bcf"`; `source_path` retains
the `.bcf` path.

!!! note "Upgrading from polars-bio < 0.26.0"
    The multisample FORMAT layout changed in 0.26.0: FORMAT data moved from flattened per-sample
    columns (e.g. `NA12878_GT`) to the nested `genotypes` struct described above. Single-sample VCFs
    are unaffected.

### BAM, SAM and CRAM

polars-bio supports reading BAM, SAM, and CRAM optional alignment tags as individual columns.
Tags are only parsed when explicitly requested, ensuring zero overhead for standard reads.

#### Reading optional tags

```python
import polars_bio as pb

# Read BAM with specific tags
df = pb.read_bam(
    "alignments.bam",
    tag_fields=["NM", "AS", "MD"]  # Edit distance, alignment score, mismatch string
)

# Tags appear as regular columns
print(df.select(["name", "chrom", "NM", "AS"]))

# Lazy scan with tag filtering
lf = pb.scan_bam("alignments.bam", tag_fields=["NM", "AS"])
high_quality = lf.filter((pl.col("NM") <= 2) & (pl.col("AS") >= 100)).collect()

# SQL queries (tags must be quoted)
pb.register_bam("alignments.bam", "reads", tag_fields=["NM", "RG"])
result = pb.sql('SELECT name, "NM" FROM reads WHERE "NM" <= 2').collect()

# Exact type hints for custom or array tags
typed = pb.read_bam(
    "alignments.bam",
    tag_fields=["tp", "ML", "FZ"],
    infer_tag_types=False,
    tag_type_hints=["tp:A", "ML:B:C", "FZ:B:S"],
)
```

`tag_type_hints` accepts scalar forms such as `NM:i`, `de:f`, `tp:A`, `XH:H`,
plus array forms `TAG:B` and `TAG:B:SUBTYPE` such as `ML:B:C` or `FZ:B:S`.
Bare `TAG:B` is treated as the default integer-array hint and normalized to
`TAG:B:i` internally, so it reads back as `list[i32]`.

#### Common tags

- **NM** (Int32): Edit distance to reference
- **MD** (Utf8): Mismatch positions string
- **AS** (Int32): Alignment score
- **XS** (Int32): Secondary alignment score
- **RG** (Utf8): Read group identifier
- **CB** (Utf8): Cell barcode (single-cell)
- **UB** (Utf8): UMI barcode (single-cell)

Full registry includes ~40 common SAM tags.

#### Tag reading performance

- Zero overhead when `tag_fields=None` (default)
- Projection pushdown: only selected tags are parsed
- Tags parsed once per batch, not per record

### BigWig and BigBed

[BigWig](https://genome.ucsc.edu/goldenPath/help/bigWig.html) (continuous signal) and
[BigBed](https://genome.ucsc.edu/goldenPath/help/bigBed.html) (feature intervals) are
supported through the same eager/lazy/register access patterns. Predicate pushdown on the
genomic coordinate columns and projection pushdown are enabled by default.

Parallel scans use each file's built-in cir-tree (R-tree) index, so BigWig and
BigBed do not need a sidecar index. The reader balances compressed data blocks
across up to `datafusion.execution.target_partitions` independent partitions;
small files can expose fewer partitions than requested when they contain fewer
independent indexed work units.

```python
import polars as pl
import polars_bio as pb

# Lazy scan with a genomic range filter (predicate pushdown)
signal = (
    pb.scan_bigwig("signal.bw")
    .filter(pl.col("chrom") == "chr1")
    .collect()
)

# Eager read
features = pb.read_bigbed("features.bb")

# Register as a DataFusion table for SQL
pb.register_bigwig("signal.bw", "signal")
pb.sql("SELECT chrom, start, `end`, value FROM signal WHERE chrom = 'chr1'").collect()
```

### Cooler (.cool/.mcool)

[Cooler](https://github.com/open2c/cooler) files store Hi-C contact matrices as
HDF5 containers: `.cool` holds a single resolution, `.mcool` nests one data
collection per resolution. polars-bio reads them natively (statically linked
HDF5, no `cooler`/`h5py` dependency) through the same eager/lazy/register
access patterns.

Each row is one stored (upper-triangle) pixel, joined with bin coordinates by
default: `chrom1`, `start1`, `end1`, `chrom2`, `start2`, `end2`, `count`.
The stored count dtype is preserved as `Int32`, `Int64`, `UInt32`, `UInt64`,
or `Float64`, while joined start/end coordinates use `UInt64` so values beyond
the 32-bit range remain lossless. `join_bins=False`
returns the raw COO triple (`bin1_id`, `bin2_id`, `count`), and
`include_weights=True` adds the `weight1`/`weight2` balancing weights of a
balanced cooler (`NaN` marks bins filtered out by balancing). Coordinates are
natively 0-based half-open and follow the standard `use_zero_based` handling.

Select an `.mcool` resolution with the `resolution` argument or the cooler URI
syntax `file.mcool::/resolutions/10000`; a multi-resolution file with no
selection raises an error listing the stored resolutions. `describe_cool`
lists every data collection (resolution, nbins, nnz, assembly) without
touching pixel data.

Predicate pushdown prunes pixel row ranges through the cooler
`chrom_offset`/`bin1_offset` CSR indexes for filters on the first axis
(`chrom1`, `start1`, `end1`); second-axis and `count` filters are applied
client-side. Projection pushdown reads only the HDF5 datasets the requested
columns need, and `count(*)` is served from the index without reading pixels.
Parallel scans split the (pruned) pixel row space along bin1 boundaries across
`datafusion.execution.target_partitions`; note that libhdf5 serializes raw
reads behind a global lock, so parallel speedups flatten beyond a few
partitions. Only local filesystem paths are supported in this version, and the
single-cell `.scool` layout is not supported.

```python
import polars as pl
import polars_bio as pb

# Available resolutions, without scanning pixels
pb.describe_cool("contacts.mcool")

# Lazy scan of one resolution with a first-axis region filter (pushdown)
cis = (
    pb.scan_cool("contacts.mcool", resolution=10000)
    .filter((pl.col("chrom1") == "chr2") & (pl.col("start1") >= 20_000_000))
    .collect()
)

# Balanced contact counts, computed client-side from the exposed weights
balanced = (
    pb.scan_cool("contacts.mcool", resolution=10000, include_weights=True)
    .with_columns((pl.col("count") * pl.col("weight1") * pl.col("weight2")).alias("balanced"))
    .collect()
)

# Hi-C end to end: raw pairs and the binned matrix side by side
pairs = pb.scan_pairs("sample.pairs.gz")
n_cis_pairs = (
    pairs.filter(pl.col("chr1") == pl.col("chr2")).select(pl.len()).collect().item()
)
n_cis_pixels = (
    pb.scan_cool("contacts.mcool", resolution=10000)
    .filter(pl.col("chrom1") == pl.col("chrom2"))
    .select(pl.len())
    .collect()
    .item()
)

# Register as a DataFusion table for SQL
pb.register_cool("contacts.mcool", "hic", resolution=10000)
pb.sql(
    "SELECT chrom1, start1, count FROM hic WHERE chrom1 = 'chr2' ORDER BY count DESC LIMIT 10"
).collect()
```

### A2M, A3M and Stockholm (multiple sequence alignments)

Protein and RNA multiple-sequence-alignment formats used by hh-suite, HMMER,
AlphaFold/ColabFold MSAs and the Pfam/Rfam databases are read through the same
eager/lazy/register access patterns.

**A2M** (`.a2m`) and **A3M** (`.a3m`) are FASTA at the byte level and share
the `read_fasta` schema: `name`, `description`, `sequence`. Sequences are
returned **verbatim** — letter case (lowercase insert states), `-` and `.` are
preserved and rows may differ in length, because A3M omits insert-state gaps
and A2M's insert-column dots are optional (Easel's own A2M writer omits them).
The header is split on the first whitespace only; a comma is *not* a separator,
so UniRef-style headers keep their identifier intact. `#` lines before the
first `>` (hh-suite's `#A3M#` marker) are skipped. hh-suite's reserved
pseudo-sequences (`ss_pred`, `ss_conf`, `ss_dssp`, …) are ordinary rows.

For files with non-standard comments, pass `comment_prefix=";"` to
`scan_a2m`, `read_a2m`, `register_a2m`, or their A3M counterparts. This skips
lines beginning with the literal prefix anywhere in the file, including between
wrapped sequence lines. It works with plain, GZIP and BGZF input. Matching does
not trim whitespace or remove inline occurrences; multi-character prefixes are
supported. Empty prefixes and prefixes containing line breaks are rejected.
The default `None` keeps sequence lines verbatim, and leading `#` headers are
always skipped independently of this setting.

```python
lf = pb.scan_a3m("alignment.a3m.gz", comment_prefix=";")
lf.select("name", "sequence").collect()
```

**Stockholm** (`.sto`, `.stk`) yields one row per sequence per alignment:
`alignment_id` (`#=GF ID`, else `#=GF AC`, else the alignment's 0-based
ordinal), `name` (verbatim; `name/start-end` is not split), `sequence`
(concatenated across interleaved blocks) and two annotation bags of
`list[struct{tag, value}]`: `gs` for the sequence's `#=GS` lines and `gr` for
its per-residue `#=GR` lines (both null when absent). `gs_fields=["AC", "DE"]`
promotes named `#=GS` features to string columns; include `"gs"` to keep the
bag as well. Alignment-level `#=GF` / `#=GC` lines are exposed by
`describe_sto` as one row per line (repeats such as several `#=GF DR` or
`#=GF CC` lines are preserved in order) together with `n_sequences` and
`alignment_length`. A missing trailing `//` is tolerated; a file whose first
line is not `# STOCKHOLM 1.0` is rejected.

Files with many alignments (`Pfam-A.seed`, `Rfam.seed`) are supported; when
local and uncompressed they are split across `datafusion.execution.target_partitions`
on `//` boundaries. A single-alignment file is one partition and holds that
alignment in memory while it is parsed — interleaving makes that unavoidable —
so memory is bounded by the largest alignment, not the file. `count(*)` and
projections that omit `sequence` do not materialize sequence text.

See [alignment scaling limits](#alignment-and-structure-scaling-limits) for the
serial boundary-discovery cost and A2M/A3M's single parsing partition.

Not covered in this release: writing any of the three formats, A3M→A2M insert
expansion (`expand_inserts`), and `#=GC` as per-column columns.

!!! tip "Reading alignments from S3"
    Whole-file scans from object storage are fastest with several concurrent
    ranged requests:

    ```python
    lf = pb.scan_a3m(
        "s3://openfold/pdb/6r83_10a/a3m/bfd_uniclust_hits.a3m",
        concurrent_fetches=8,
    )
    lf.select(pl.len()).collect()
    ```

    With `concurrent_fetches=1` the file is streamed over one
    connection, which on high-latency links can take about twice as long as
    `aws s3 cp`. This applies to every format read from S3, not only MSAs.

```python
import polars as pl
import polars_bio as pb

# hh-suite MSA: drop the secondary-structure pseudo-sequences, keep homologs
homologs = (
    pb.scan_a3m("query.a3m")
    .filter(~pl.col("name").str.starts_with("ss_"))
    .select("name", pl.col("sequence").str.len_chars().alias("len"))
    .collect()
)

# Pfam seed: one row per sequence, accession promoted from #=GS
seed = pb.read_sto("PF00001.sto", gs_fields=["AC"])

# Alignment-level annotations without touching sequences
pb.describe_sto("PF00001.sto").filter(pl.col("feature").is_in(["ID", "DE", "SQ"]))

# A whole Pfam release: sequences per family, read in parallel
pb.scan_sto("Pfam-A.seed").group_by("alignment_id").len().collect()

# Register as a DataFusion table for SQL
pb.register_sto("Rfam.seed", "rfam")
pb.sql("SELECT alignment_id, count(*) AS n FROM rfam GROUP BY alignment_id ORDER BY n DESC").collect()
```

## Schema inspection

Quickly inspect BAM/CRAM file schemas without reading the entire file:

```python
import polars_bio as pb
import polars as pl

# Get schema information for BAM file
schema = pb.describe_bam("file.bam")
print(schema)
# shape: (11, 2)
# ┌─────────────────┬──────────┐
# │ column          ┆ datatype │
# │ ---             ┆ ---      │
# │ str             ┆ str      │
# ╞═════════════════╪══════════╡
# │ name            ┆ String   │
# │ chrom           ┆ String   │
# │ start           ┆ UInt32   │
# ...

# Include tag columns in schema
schema = pb.describe_bam("file.bam", tag_fields=["NM", "AS", "MD"])
print(schema)  # Shows 14 columns including tags

# CRAM schema
schema = pb.describe_cram("file.cram")

# VCF, BCF, and local VCF Zarr describe output includes INFO and FORMAT rows.
# Nested FORMAT data is reported by its selectable column name, `genotypes`.
vcf_schema = pb.describe_vcf("variants.vcf")
bcf_schema = pb.describe_bcf("variants.bcf")
vcz_schema = pb.describe_vcf_zarr("cohort.vcz")
format_fields = vcf_schema.filter(pl.col("field_type") == "FORMAT")

# VCF/BCF describe columns: name, field_type, data_type, description.
```

## Coordinate systems support

polars-bio supports both **0-based half-open** and **1-based closed** coordinate systems for genomic ranges operations. By **default**, it uses **1-based closed** coordinates, which is the native format for VCF, GFF, and SAM/BAM files.

### Tables registered for SQL

The `register_*` functions follow the same setting as `scan_*` and `read_*`, so
`pb.sql` returns the same `start` values as a scan of the same file. Pass
`use_zero_based=True` or `False` to override the global setting
(`datafusion.bio.coordinate_system_zero_based`) for one table. The registered
table records the coordinate system it uses, which range operations read when
you pass the table name. A bare VCF/BCF path passed to a range operation is
still read **0-based** (see the table below), so pairing it with a table
registered with the defaults raises `CoordinateSystemMismatchError`. To keep
1-based coordinates, register both inputs and pass their table names, or scan
both inputs and pass the two frames. To pair a registered table with a bare
VCF or BCF path using the path reader's default settings, register the table
with `use_zero_based=True`.

```python
import polars_bio as pb

pb.register_vcf("variants.vcf", "variants")  # 1-based closed by default
pb.register_vcf("variants.vcf", "variants_0", use_zero_based=True)  # 0-based half-open
pb.sql('SELECT chrom, start, "end" FROM variants').collect()
```

!!! warning "Changed after 0.38.0"
    Up to 0.38.0, `register_vcf`, `register_bcf`, `register_gff`, `register_gtf`,
    `register_bed`, `register_bam`, `register_sam` and `register_cram` ignored
    the global setting and always registered **0-based** starts, and
    `register_pairs` always registered 1-based positions. Queries that relied on
    the old 0-based starts need `use_zero_based=True`.

### Migrating from 0.36.2 to 0.37.0

The coordinate-safety changes planned for **0.37.0** make missing coordinate
information explicit and add readers that record it. The session defaults remain
**1-based closed** coordinates and **lenient** validation. In this table, a
**tagged** input carries coordinate-system metadata; an **unknown** input is an
untagged frame, a CSV/Parquet path, or a registered table without that metadata.

| Use case | 0.36.2 | 0.37.0 |
|---|---|---|
| Read CSV or Parquet intervals | Plain Polars readers leave the coordinate system unknown; conversion and tagging are manual. | Use `pb.scan_csv`, `pb.scan_parquet`, `pb.read_csv`, or `pb.read_parquet` with required `zero_based=` to declare the stored system. Optional `use_zero_based=` converts the output. |
| Read a tab-delimited table | `pb.scan_table` / `pb.read_table` return untagged frames. | Optional `zero_based=` records the source system and `use_zero_based=` converts it. Omitting both keeps the existing untagged behavior. |
| Pair a tagged input with an unknown input | Lenient mode warns and assumes the global setting for the unknown input. Matching assumptions can hide an off-by-one error; different systems raise `CoordinateSystemMismatchError`. Strict mode raises `MissingCoordinateSystemError`. | Raises `MissingCoordinateSystemError` in **both** modes. Load or tag the unknown input with its actual system, converting when needed. |
| Pair two unknown inputs | Lenient mode warns and uses the global setting; strict mode raises `MissingCoordinateSystemError`. | Unchanged. Use coordinate-aware readers to avoid the assumption. |
| Pair two tagged inputs | Matching systems run; different systems raise `CoordinateSystemMismatchError`. | Unchanged. Range operations use the recorded system. |
| Pass VCF/BCF paths directly, e.g. `pb.overlap("a.vcf", "b.vcf")` | Paths are treated as unknown: lenient mode warns and applies the global setting, which can disagree with the native reader and shift results. Strict mode raises `MissingCoordinateSystemError`. | Uses each native reader's `zero_based` read option, or **0-based** by default. Matching systems run without a missing-metadata warning, including in strict mode. |
| Pair a VCF/BCF path with a CSV/Parquet path | Lenient mode assumes the global system for both paths, potentially filtering native VCF/BCF coordinates incorrectly. | The native path uses its reader's system; the unknown path uses the global setting with a warning. Different systems raise `CoordinateSystemMismatchError`—including with the default settings. Strict mode still rejects the unknown input. |
| Pass a BED path to `merge` or `complement` | Accepted, but could use mismatched coordinates. | Raises a format error. Pass `pb.scan_bed(path, use_zero_based=...)` instead. |
| Pass an unsupported format or an explicit path without an extension | A coordinate warning or error could mask the unsupported input. | Reports the format error before coordinate validation. Bare registered table names remain supported. |

For example, migrate a BED-like CSV containing **0-based** intervals to a frame
that can be compared with **1-based** variants:

```python
import polars_bio as pb

variants = pb.scan_vcf("variants.vcf", use_zero_based=False)
# Replace pl.scan_csv("regions.csv"), which leaves coordinates unknown:
regions = pb.scan_csv("regions.csv", zero_based=True, use_zero_based=False)
hits = pb.overlap(variants, regions).collect()
```

Here `zero_based=True` declares what the CSV contains, while
`use_zero_based=False` shifts `start` to 1-based and records the output system.
Setting metadata by hand only labels existing values; use it when those values
already use the declared system. See the [resolution rules](#how-range-operations-resolve-coordinate-systems)
for the full lenient/strict matrix.

### How it works

The coordinate system is managed through **DataFrame metadata** that is set at I/O time and read by range operations. This ensures consistency throughout your analysis pipeline.

```mermaid
flowchart TB
    subgraph IO["I/O Layer"]
        scan["scan_vcf/bcf/gff/bam/cram/bed()"]
        read["read_vcf/bcf/gff/bam/cram/bed()"]
    end

    subgraph Config["Session Configuration"]
        zero_based["datafusion.bio.coordinate_system_zero_based<br/>(default: false = 1-based)"]
        check["datafusion.bio.coordinate_system_check<br/>(default: false = lenient)"]
    end

    subgraph DF["DataFrame with Metadata"]
        polars_meta["Polars DataFrame/LazyFrame<br/>coordinate_system_zero_based"]
        pandas_meta["Pandas DataFrame<br/>df.attrs"]
    end

    subgraph RangeOps["Range Operations"]
        overlap["overlap()"]
        nearest["nearest()"]
        count["count_overlaps()"]
        coverage["coverage()"]
        merge["merge()"]
        cluster["cluster()"]
        complement["complement()"]
        subtract["subtract()"]
    end

    subgraph Validation["Metadata Validation"]
        validate["validate_coordinate_systems()"]
        error1["MissingCoordinateSystemError"]
        error2["CoordinateSystemMismatchError"]
        fallback["Fallback to global config<br/>+ emit warning"]
    end

    scan --> |"sets metadata"| polars_meta
    read --> |"sets metadata"| polars_meta
    zero_based --> |"use_zero_based param<br/>or default"| scan
    zero_based --> |"use_zero_based param<br/>or default"| read

    polars_meta --> overlap
    polars_meta --> nearest
    polars_meta --> count
    polars_meta --> coverage
    polars_meta --> merge
    polars_meta --> cluster
    polars_meta --> complement
    polars_meta --> subtract
    pandas_meta --> overlap

    overlap --> validate
    nearest --> validate
    count --> validate
    coverage --> validate
    merge --> validate
    cluster --> validate
    complement --> validate
    subtract --> validate

    validate --> |"tagged + unknown"| error1
    validate --> |"unknown without tagged partner"| check
    validate --> |"metadata mismatch"| error2
    check --> |"true (strict)"| error1
    check --> |"false (lenient)"| fallback
    fallback --> zero_based
```

### Session parameters

polars-bio provides two session parameters to control coordinate system behavior:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `datafusion.bio.coordinate_system_zero_based` | `"false"` (1-based) | Default coordinate system for I/O operations when `use_zero_based` is not specified |
| `datafusion.bio.coordinate_system_check` | `"false"` (lenient) | Strict mode rejects every unknown input; a tagged input paired with an unknown one raises in either mode |

```python
import polars_bio as pb

# Check current settings
print(pb.get_option(pb.POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED))  # "false"
print(pb.get_option(pb.POLARS_BIO_COORDINATE_SYSTEM_CHECK))       # "false"

# Change to 0-based coordinates globally
pb.set_option(pb.POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, True)
```

### Reading files with coordinate system metadata

When you read genomic files using polars-bio I/O functions, the coordinate system metadata is automatically set on the returned DataFrame:

```python
import polars_bio as pb

# Default: 1-based coordinates (use_zero_based=False)
df = pb.scan_vcf("variants.vcf")
# Metadata is automatically set: coordinate_system_zero_based=False

# Explicit 0-based coordinates
df_zero = pb.scan_bed("regions.bed", use_zero_based=True)
# Metadata is automatically set: coordinate_system_zero_based=True

# Range operations read coordinate system from metadata
result = pb.overlap(df, df_zero, ...)  # Raises CoordinateSystemMismatchError!
```

### Setting metadata on DataFrames

For genomic interval CSV and Parquet inputs, use `pb.scan_csv()` or
`pb.scan_parquet()` with an explicit `zero_based=` declaration. Their eager
equivalents are `pb.read_csv()` and `pb.read_parquet()`. Use `use_zero_based=` when
the output convention should differ from the source convention.

For existing frames created outside these readers, set the coordinate convention
manually. Tagging alone does not validate or convert the coordinates. See
[Frame metadata](metadata.md) for supported transformations and aggregation.

=== "Polars DataFrame/LazyFrame"

    ```python
    import polars as pl
    import polars_bio as pb

    # Create a DataFrame
    df = pl.DataFrame({
        "chrom": ["chr1", "chr1"],
        "start": [100, 200],
        "end": [150, 250]
    }).lazy()

    # polars-bio initializes config_meta; set() returns None.
    df.config_meta.set(coordinate_system_zero_based=False)  # 1-based

    # Now it can be used with range operations
    result = pb.overlap(df, other_df, ...)
    ```

=== "Pandas DataFrame"

    ```python
    import pandas as pd

    # Create a DataFrame
    pdf = pd.DataFrame({
        "chrom": ["chr1", "chr1"],
        "start": [100, 200],
        "end": [150, 250]
    })

    # Set coordinate system metadata via df.attrs
    pdf.attrs["coordinate_system_zero_based"] = False  # 1-based

    # Now it can be used with range operations
    result = pb.overlap(pdf, other_df, output_type="pandas.DataFrame", ...)
    ```

### Reading CSV and Parquet with a coordinate system

`pb.scan_csv`, `pb.scan_parquet`, `pb.read_csv` and `pb.read_parquet` wrap the Polars readers and record the coordinate system, which polars-bio cannot infer from these formats. `zero_based` is required and declares what the file contains; `use_zero_based` optionally converts the result.

```python
import polars_bio as pb

# BED-like CSV (0-based half-open), converted to 1-based to match VCF/vepyr frames
regions = pb.scan_csv("regions.csv", zero_based=True, use_zero_based=False)

# Differently named columns are renamed to chrom/start/end; end=None for point data
calls = pb.scan_parquet("calls.parquet", zero_based=False, chrom="contig", start="pos", end=None)

hits = pb.overlap(pb.scan_vcf("variants.vcf"), regions)
```

`scan_table` and `read_table` accept the same `zero_based` / `use_zero_based` keywords (the result stays untagged when `zero_based` is omitted).

### How range operations resolve coordinate systems

Each input of a range operation is **tagged** (it carries coordinate-system metadata: polars-bio readers, results of range operations, frames tagged by hand), a **VCF/BCF path** (read by the native VCF reader in the system it actually applies: the `zero_based` of the `VcfReadOptions` passed for that input through `read_options`/`read_options1`/`read_options2`, otherwise 0-based, the reader default; the global `datafusion.bio.coordinate_system_zero_based` setting does not apply) or **unknown** (an untagged frame, a CSV/Parquet path, a table without metadata).

| Inputs | Lenient (default) | Strict |
|---|---|---|
| both known, same system | runs | runs |
| both known, different systems | `CoordinateSystemMismatchError` | `CoordinateSystemMismatchError` |
| one tagged, one unknown | `MissingCoordinateSystemError` | `MissingCoordinateSystemError` |
| one VCF/BCF path, one unknown | warning; the unknown input assumes the global setting and must match the path's system, else `CoordinateSystemMismatchError` | `MissingCoordinateSystemError` |
| both unknown | warning, global setting | `MissingCoordinateSystemError` |

A tagged input paired with an unknown one always raises: polars-bio cannot tell whether the unknown input is 0-based or 1-based, and guessing would shift overlaps by one position. Unsupported inputs are reported before any coordinate check: BED paths (load them with `pb.scan_bed`), and any frame combined with a file path except a Polars LazyFrame with a CSV or Parquet path and `output_type="polars.LazyFrame"` (load the file with a polars-bio reader and pass the frame).

### Error handling

#### MissingCoordinateSystemError

```python
import polars as pl
import polars_bio as pb

variants = pb.scan_vcf("variants.vcf")                       # tagged, 1-based
regions = pl.read_csv("regions.csv")                         # untagged

pb.overlap(variants, regions)
# MissingCoordinateSystemError: Second input (Polars DataFrame) is missing coordinate system
# metadata, while the other input is 1-based. ...
```

**How to fix:** load the data with `pb.scan_csv` / `pb.scan_parquet` (or `read_*`) and `zero_based=...`, or tag the frame (see [Setting metadata on DataFrames](#setting-metadata-on-dataframes)).

#### CoordinateSystemMismatchError

```python
df1 = pb.scan_vcf("file.vcf")                        # 1-based (default)
df2 = pb.scan_bed("file.bed", use_zero_based=True)   # 0-based

pb.overlap(df1, df2)  # CoordinateSystemMismatchError
```

**How to fix:** re-read one input with `use_zero_based=...` so both use the same system; for CSV/Parquet use `pb.scan_csv(..., zero_based=..., use_zero_based=...)`.

### Default behavior (lenient validation)

By default (`coordinate_system_check=false`), when **both inputs are unknown** (for example, two untagged frames), polars-bio uses the global `coordinate_system_zero_based` setting and emits a warning that names the assumed system:

```python
a = pl.DataFrame({"chrom": ["chr1"], "start": [100], "end": [200]})
b = pl.DataFrame({"chrom": ["chr1"], "start": [150], "end": [250]})
pb.overlap(a, b)
# UserWarning: Coordinate system metadata is missing for: Polars DataFrame, Polars DataFrame.
# Assuming 1-based (global POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED). ...
```

### Strict mode

Strict mode raises `MissingCoordinateSystemError` for every unknown input:

```python
pb.set_option(pb.POLARS_BIO_COORDINATE_SYSTEM_CHECK, True)
```

!!! tip
    Enable strict mode in production pipelines so that no input is ever interpreted with an assumed coordinate system.

### Migration from the older coordinate-argument API { #migration-from-previous-versions }

These API changes predate 0.37.0. Use this section when upgrading from a release
that still accepted coordinate arguments on range operations; for 0.36.2, use
the [0.37.0 migration table](#migrating-from-0362-to-0370) above.

1. **Range operations no longer accept `use_zero_based` parameter** - coordinate system is read from DataFrame metadata
2. **I/O functions use `use_zero_based` parameter** (renamed from `one_based` with inverted logic)
3. **Pandas DataFrames require explicit metadata** - set `df.attrs["coordinate_system_zero_based"]` before range operations

```python
# Before (old API)
result = pb.overlap(df1, df2, use_zero_based=True, ...)

# After (new API) - set metadata at I/O time or on DataFrames
df1 = pb.scan_vcf("file.vcf", use_zero_based=True)
df2 = pb.scan_bed("file.bed", use_zero_based=True)
result = pb.overlap(df1, df2, ...)  # Reads from metadata
```

## File metadata

polars-bio automatically attaches comprehensive metadata to DataFrames when reading genomic files. This metadata includes format information, coordinate systems, and format-specific details like VCF header fields.

### Metadata structure

The metadata is stored in a clean, user-friendly structure:

```python
import polars_bio as pb

lf = pb.scan_vcf("variants.vcf")
meta = pb.get_metadata(lf)

# Returns:
{
  "format": "vcf",                           # File format
  "path": "variants.vcf",                    # Source file path
  "coordinate_system_zero_based": False,     # Coordinate system (VCF is 1-based)
  "header": {
    "version": "VCFv4.2",                    # VCF version
    "sample_names": ["Sample1", "Sample2"],  # Sample names
    "info_fields": {                         # INFO field definitions
      "AF": {
        "number": "A",
        "type": "Float",
        "description": "Allele Frequency",
        "id": "AF"
      }
    },
    "format_fields": {                       # FORMAT field definitions
      "GT": {
        "number": "1",
        "type": "String",
        "description": "Genotype"
      }
    },
    "contigs": [...],                        # Contig definitions
    "filters": [...],                        # Filter definitions
    "_datafusion_table_name": "variants"     # Internal table name (for debugging)
  }
}
```

### Accessing metadata

polars-bio provides three main functions for working with metadata:

#### 1. Get all metadata as a dictionary

```python
import polars_bio as pb

lf = pb.scan_vcf("file.vcf")
meta = pb.get_metadata(lf)

# Access different parts
print(meta["format"])                       # "vcf"
print(meta["path"])                         # "file.vcf"
print(meta["coordinate_system_zero_based"]) # False (1-based)

# Access VCF-specific fields
print(meta["header"]["version"])            # "VCFv4.2"
print(meta["header"]["sample_names"])       # ["Sample1", "Sample2"]

# Access INFO field definitions
af_field = meta["header"]["info_fields"]["AF"]
print(af_field["type"])                     # "Float"
print(af_field["description"])              # "Allele Frequency"

# Access FORMAT field definitions
gt_field = meta["header"]["format_fields"]["GT"]
print(gt_field["type"])                     # "String"
```

#### 2. Print metadata as formatted JSON

```python
import polars_bio as pb

lf = pb.scan_vcf("file.vcf")

# Print as pretty JSON
pb.print_metadata_json(lf)

# Customize indentation
pb.print_metadata_json(lf, indent=4)
```

#### 3. Print human-readable summary

```python
import polars_bio as pb

lf = pb.scan_vcf("file.vcf")
pb.print_metadata_summary(lf)
```

Output:
```
======================================================================
Metadata Summary
======================================================================

Format: vcf
Path: file.vcf
Coordinate System: 1-based

Format-specific metadata:
----------------------------------------------------------------------
  VCF Version: VCFv4.2
  Samples (3): Sample1, Sample2, Sample3
  INFO fields: 5
    - AF: Float (Allele Frequency)
    - DP: Integer (Total Depth)
    - AC: Integer (Allele Count)
  FORMAT fields: 3
    - GT: String (Genotype)
    - DP: Integer (Read Depth)
    - GQ: Integer (Genotype Quality)

======================================================================
```

### Format-specific metadata

Different file formats include different metadata:

=== "VCF"

    ```python
    lf = pb.scan_vcf("variants.vcf")
    meta = pb.get_metadata(lf)

    # VCF header metadata
    meta["header"]["version"]          # VCF version
    meta["header"]["sample_names"]     # Sample names
    meta["header"]["info_fields"]      # INFO field definitions
    meta["header"]["format_fields"]    # FORMAT field definitions
    meta["header"]["contigs"]          # Contig definitions
    meta["header"]["filters"]          # Filter definitions
    ```

=== "FASTQ"

    ```python
    lf = pb.scan_fastq("reads.fastq.gz")
    meta = pb.get_metadata(lf)

    # FASTQ-specific metadata
    meta["format"]                     # "fastq"
    meta["path"]                       # "reads.fastq.gz"
    meta["coordinate_system_zero_based"] # None (N/A for FASTQ)
    ```

=== "BED/BAM/GFF"

    ```python
    lf = pb.scan_bed("regions.bed")
    meta = pb.get_metadata(lf)

    # Basic metadata
    meta["format"]                     # "bed"
    meta["coordinate_system_zero_based"] # True (0-based)
    ```

### Setting custom metadata

You can set metadata on DataFrames created from other sources:

```python
import polars as pl
import polars_bio as pb

# Create a DataFrame
df = pl.DataFrame({
    "chrom": ["chr1", "chr1"],
    "start": [100, 200],
    "end": [150, 250]
}).lazy()

# Set metadata
pb.set_source_metadata(
    df,
    format="bed",
    path="custom.bed",
    header={"description": "Custom intervals"}
)

# Now metadata is available
meta = pb.get_metadata(df)
print(meta["format"])  # "bed"
print(meta["header"]["description"])  # "Custom intervals"
```

### Metadata preservation

Metadata is preserved through Polars operations:

```python
lf = pb.scan_vcf("variants.vcf")

# Metadata persists after operations
filtered = lf.filter(pl.col("qual") > 30)
selected = lf.select(["chrom", "start", "end"])
limited = lf.head(100)

# All have the same metadata
meta1 = pb.get_metadata(lf)
meta2 = pb.get_metadata(filtered)
meta3 = pb.get_metadata(selected)

assert meta1["format"] == meta2["format"] == meta3["format"]  # All "vcf"
```

### Using metadata for debugging

The `_datafusion_table_name` field is useful for debugging DataFusion SQL queries:

```python
lf = pb.scan_vcf("variants.vcf")
meta = pb.get_metadata(lf)

# Get internal table name
table_name = meta["header"]["_datafusion_table_name"]
print(f"Table name: {table_name}")  # "variants"

# Use it in SQL queries for debugging
result = pb.sql(f"SELECT COUNT(*) FROM {table_name}")
```

### API reference

| Function | Description |
|----------|-------------|
| [`get_metadata(df)`](../api/auxiliary.md#polars_bio.get_metadata) | Get all metadata as a dictionary |
| [`print_metadata_json(df, indent=2)`](../api/auxiliary.md#polars_bio.print_metadata_json) | Print metadata as formatted JSON |
| [`print_metadata_summary(df)`](../api/auxiliary.md#polars_bio.print_metadata_summary) | Print human-readable metadata summary |
| [`set_source_metadata(df, format, path, header)`](../api/auxiliary.md#polars_bio.set_source_metadata) | Set metadata on a DataFrame |
