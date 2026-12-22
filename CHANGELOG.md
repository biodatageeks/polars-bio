# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Read GenBank records and features with `scan_genbank`, `read_genbank` and `register_genbank`. The custom Rust parser supports qualifier projection, compound locations and plain, gzip and BGZF input (#523).
- `pb.set_loglevel()` accepts `"error"` and `"critical"`, to hide polars-bio warnings (and errors) without calling `logging.getLogger("polars_bio").setLevel()` directly.

### Changed
- `datafusion-bio-formats` moved to v1.17.2 and `datafusion-bio-function-*` to v0.27.4. The fixes below come with them.
- polars-bio no longer sets the `polars_bio` logger to `WARNING` at import. Until `pb.set_loglevel()` is called, its records follow the application's logging configuration: an application whose root logger is at `INFO` or `DEBUG` now also receives polars-bio's own `INFO`/`DEBUG` records, and one without logging configuration still sees warnings only. Call `pb.set_loglevel("warning")` to keep the previous filtering.
- Log records from the Rust dependency crates (DataFusion, `datafusion-bio-format-*`, `datafusion-bio-function-*`) are emitted under the `polars_bio` logger hierarchy, for example `polars_bio.datafusion_bio_function_ranges.physical_planner` instead of `datafusion_bio_function_ranges.physical_planner`. Logging configuration that addressed the old top-level logger names needs the `polars_bio.` prefix (#520).

### Fixed
- `pb.set_loglevel()` now also filters log records from the Rust dependency crates. Since 0.37.0 those records went to top-level Python loggers outside the `polars_bio` hierarchy, so an application with its root logger at `INFO` or `DEBUG` still received the interval-join planner's `INFO` messages after `pb.set_loglevel("warning")` (#520).
- Rust logs now follow application level changes until you set a library level. Calls to `pb.set_loglevel()` also take effect after operations have run.
- Rust logs and Polars IO source errors redact URL credentials and signed query strings, including those in object paths without a URL scheme. Automatically generated table names omit URL queries and fragments.
- VCF: a record at POS 0 (a telomere) no longer panics in plain-gzip and remote files. Scans that need its position return an error that names the chromosome (biodatageeks/datafusion-bio-formats#306).
- VCF: an INFO or FORMAT value that does not fit its declared type now gives an error that names the key, and no longer fails a scan that did not select this key (biodatageeks/datafusion-bio-formats#307).
- VCF: files older than VCFv4.3 with two header lines of the same key and ID, such as two `##GATKCommandLine=<ID=ApplyVQSR,...>` lines written by GATK, can be read. The first line is kept, with a warning (biodatageeks/datafusion-bio-formats#308).
- VCF: writing a record whose FORMAT values are all missing keeps its sample columns (biodatageeks/datafusion-bio-formats#296).
- GFF/GTF: pushed-down filters return the same rows as the same filter applied after the scan. Filters on `start`, `phase`, `score` and repeated attributes could lose rows before, and percent-encoded attribute values are now decoded the same way on every read path (biodatageeks/datafusion-bio-formats#282).
- `pb.depth()` in block mode (`per_base=False`) emits the coverage contig by contig when it merges the dense depth arrays, instead of holding the blocks of all contigs in memory (biodatageeks/datafusion-bio-functions#352).
- `register_vcf`, `register_bcf`, `register_gff`, `register_gtf`, `register_bed`, `register_bam`, `register_sam`, `register_cram` and `register_pairs` now honour the coordinate system setting and take a `use_zero_based` parameter, like `scan_*` and `read_*`. By default they register 1-based starts, as documented, so `pb.sql` returns the same values as `scan_*`. **This changes the `start` values that `register_*` users got before**: all of them except `register_pairs` registered 0-based starts whatever the setting, so `pb.sql` returned `(99, 100)` for a VCF record at POS 100 where `scan_vcf` returned `(100, 100)`. Pass `use_zero_based=True` to keep the old values. `register_pairs` already returned 1-based positions but ignored the global setting (#536).

## [0.38.0] - 2026-11-17

### Added
- A `seq` expression namespace with sequence operations modelled on seqkit and seqfu: `.seq.revcomp()`, `.seq.reverse()`, `.seq.complement()`, `.seq.gc_content()`, `.seq.translate()` and `.seq.mean_quality()`. `.seq.reverse()` reverses a FASTQ quality string alongside `revcomp()`: on 4.25M reads at one thread it adds about 0.2 CPU-seconds, against about 4.2 for Polars' `str.reverse()`, which works on Unicode grapheme clusters. Importing `polars_bio` registers it on every Polars expression, so it works on any String column, also outside polars-bio readers. Each function is a native Polars expression plugin compiled into the polars-bio extension module: it runs in parallel without the GIL and streams with `collect(engine="streaming")`. A null input gives null, and an empty read gives a null GC content or mean quality rather than NaN. Results match seqkit 2.14.0 and Biopython 1.88 on golden test corpora. The same kernels are available in `pb.sql` as `seq_revcomp`, `seq_reverse`, `seq_complement`, `seq_gc_content`, `seq_translate` and `seq_mean_quality`; DataFusion's built-in `translate` string function is unchanged. See the new Sequence operations pages in the docs.
- `pb.set_progress_bar()` and the `datafusion.bio.progress_bar` session option behind it (`pb.POLARS_BIO_PROGRESS_BAR`, default `True`): `pb.set_progress_bar(False)`, or `pb.set_option(pb.POLARS_BIO_PROGRESS_BAR, False)`, turns off the processed-rows progress bar printed while a LazyFrame returned by a reader, `pb.sql`, a range operation or `pb.depth` is collected. Unlike `TQDM_DISABLE`, it affects only polars-bio's own bars and can be changed at any time, also after `polars_bio` is imported. `TQDM_DISABLE=1` still suppresses the bar (#504).

### Changed
- `datafusion-bio-formats` moved to v1.17.0 and `datafusion-bio-function-*` to v0.27.0. The FASTQ and FASTA writers now format Arrow batches straight to bytes through a 4 MiB buffer and accept Utf8View columns (datafusion-bio-formats#276). The writer is single-threaded and had capped multi-threaded pipelines: reverse complement of 24.8M BGZF reads to FASTQ at 8 threads went from 3.29 s to 1.90 s, 4.2× faster than at one thread instead of 2.4×.
- `datafusion-bio-formats` moved to v1.16.1 and `datafusion-bio-function-*` to v0.26.0. Local plain-gzip FASTQ files, BGZF files without a `.gzi` index, and uncompressed files read as one partition are now decoded synchronously instead of through a per-record async stream (datafusion-bio-formats#275). At one thread, a gzip `scan_fastq` pipeline is 35-49% faster: on 24.8M reads, reverse complement to FASTQ went from 15.1 s to 9.9 s and GC + mean quality from 14.5 s to 8.8 s.
- DataFusion moved from 53.0.0 to 55.2.0, along with datafusion-python 55.0.0, PyO3 0.29.3, Arrow 59.3.2 and Rust 1.94.0 (DataFusion 55.2's minimum). The Python requirement is now `datafusion>=55.0.0,<56`, so upgrade `datafusion` together with polars-bio. The bump picks up DataFusion's fix for external sorts that failed with `Resources exhausted` when several partitions sorted at once under `FairSpillPool` (apache/datafusion#20642). Grouped aggregations need slightly more headroom before they can spill: with `datafusion.runtime.memory_limit` at 2 MB a 1M-group aggregation now fails with `Resources exhausted` instead of spilling, while from 4 MB up it spills and completes as before. `datafusion-bio-format-*` moved to v1.16.0 and `datafusion-bio-function-*` to v0.25.0, their DataFusion 55 releases. With bio-formats v1.16.0, a remote read that fails mid-stream (a truncated body, a timeout or a connection reset) now returns an error instead of retrying forever (biodatageeks/datafusion-bio-formats#274).
- The Rust toolchain moved from 1.94.0 to 1.95.0, the minimum for the Polars expression-plugin dependencies that the upcoming sequence operations need (`sysinfo 0.39`). Building from source now needs Rust 1.95 or newer.
- The release workflow checks every wheel and the sdist against PyPI's per-file upload limit (100 MiB by default, set by `PYPI_FILE_LIMIT_MIB`) and fails when one comes within 5 MiB of it, so an oversized wheel is caught in CI instead of at upload. Sizes are printed in each build job's summary.
- Release builds strip the symbol table from the native extension (`[profile.release] strip = "symbols"`). The DataFusion 55 bump had grown the Linux aarch64 wheel from 89.5 MiB to 95.4 MiB, within 5 MiB of PyPI's limit; stripping removes about 11 MiB from each wheel. Native panic backtraces now show addresses instead of function names.
- PyPI wheels are built with a new `dist` profile: the `release` profile plus fat link-time optimisation and one codegen unit. On macOS arm64 the wheel shrank from 79.5 MB to 55.5 MB, and single-threaded FASTQ, VCF and BAM scans got 5-14% faster (#511). `maturin develop --release` and source builds keep the `release` profile; use `maturin build --profile dist` to build a wheel like the published one.
- Fat LTO now runs only where it is needed: tag builds (PyPI releases), a weekly scheduled build, and manual runs with the new `lto` input. Pull requests and pushes to master build the stripped `release` profile, keeping CI as fast as before. With fat LTO, the Linux aarch64 wheel's final link needs about 34 GiB, which does not fit in GitHub's 16 GB ARM runner. That wheel is therefore cross-compiled on a self-hosted x86_64 runner with swap and tested on a native ARM runner. It is now tagged `manylinux_2_28` (glibc 2.28) instead of `manylinux2014`, matching the aarch64 wheels of pyarrow and datafusion, which polars-bio already requires.

### Fixed
- Accessing `df.config_meta` no longer keeps the frame alive until the cyclic garbage collector runs. Polars cached the accessor on the frame, and the accessor referenced the frame, so loops over large tagged frames accumulated native memory (in a 10 × 160 MB loop the peak memory fell from 1.7 GB to 0.33 GB). The accessor is now created on each access and is not stored on the frame, so `df.config_meta is df.config_meta` is `False` (#503).

## [0.37.0] - 2026-11-07

### Added
- Polars 2.0 and 2.1 support. The polars requirement is now `>=1.40.0,<2.2`, retaining polars 1.x support while excluding untested minor releases. CI tests polars 2.1 on every Python version and the newest polars 1.x on Python 3.12.
- `pb.scan_csv`, `pb.scan_parquet`, `pb.read_csv` and `pb.read_parquet`: wrap the Polars readers and record the coordinate system (`zero_based=` required), rename interval columns to `chrom`/`start`/`end`, derive `end` for point data (`end=None`) and optionally convert (`use_zero_based=`) (#486).
- `scan_table` / `read_table` accept `zero_based=` and `use_zero_based=` (#486).

### Changed
- Frame metadata is now owned by polars-bio, replacing the `polars-config-meta` dependency with per-instance storage and a fixed set of propagation methods on ordinary Polars frames. Normal transformation and grouped aggregation chains retain coordinate/source metadata. `config_meta.get_metadata()` returns a shallow snapshot; update entries with `set()`. Generic joins, stacks, and updates clear result metadata, even when input tags agree. The compatibility API is limited to DataFrame/LazyFrame `set()`, `get_metadata()`, and `write_parquet()`; importing the original plugin in the same process is unsupported. See [frame metadata](docs/features/metadata.md) for the method manifest and migration details.
- LazyFrame inputs to range operations are exported through the public `collect_batches().__arrow_c_stream__()` instead of the private `_inner` attribute.
- `uv.lock` now pins polars 2.1.0.
- Updated all `datafusion-bio-format-*` dependencies to v1.15.0 and all `datafusion-bio-function-*` dependencies to v0.24.0. DataFusion remains on 53.0.0 for upstream compatibility (#498).
- Intel macOS wheels now build on `macos-15-intel`, replacing the retired macOS 14 runner (#497).
- Range operations raise `MissingCoordinateSystemError` when one input carries coordinate-system metadata and the other does not (an untagged frame or a CSV/Parquet path), also in the default lenient mode. Previously the untagged input was assumed to use the global setting, which shifted results by one position for 0-based data (#486).
- VCF/BCF paths passed to range operations resolve to the coordinate system the native reader applies: the `zero_based` of the VCF read options passed for that input, otherwise 0-based (the reader default), independent of the global setting. No missing-metadata warning, and no error in strict mode. When a VCF/BCF path is paired with an input of unknown coordinate system (a CSV/Parquet path) in lenient mode, the unknown input is still assumed to use the global setting with a warning, so under the default 1-based setting the pair now raises `CoordinateSystemMismatchError` instead of returning shifted results. Previously a VCF path paired with itself or a 1-based input under the default 1-based setting was filtered as 1-based while read 0-based, shifting results by one position (#486).
- `merge` and `complement` no longer accept BED file paths (their results were computed with mismatched coordinates); load the file with `pb.scan_bed` and pass the frame (#486).
- Missing-metadata errors and warnings name the input, the assumed or conflicting system and the reader that matches the input's format; unsupported inputs (BED paths, and every frame + path combination other than a LazyFrame with a CSV/Parquet path and `output_type="polars.LazyFrame"`) are reported before coordinate checks (#486).

### Fixed
- BAM scans now support CSI-only indexes, including region filtering and parallel partitioning (#488). GTF CSI indexed scans are also covered by regression tests (#489).
- `CoordinateSystemMismatchError` now recommends the supported `use_zero_based` reader argument instead of the nonexistent `one_based` argument (#487).
- `scan_table`/`read_table` with a `schema` failed on polars 2 with `ColumnNotFoundError`. Polars 2 names headerless CSV columns from `column_0` instead of `column_1`; columns are now renamed by position.
- Errors raised while scanning (for example a DataFusion execution error) surface as `pl.exceptions.ComputeError` again on polars 2. Polars 1.x wrapped them automatically, but polars 2.x does not.
- Importing polars-bio and calling `pb.set_loglevel()` no longer configure or change the application's root logger, avoiding duplicated messages and interference with custom handlers such as colorlog. Overlap algorithm announcements now use the library logger. The library still defaults to `WARNING`; applications configure logging output themselves (#291).
- `pb.set_option("datafusion.runtime.memory_limit", ...)` (and the other `datafusion.runtime.*` options) panicked the interpreter, and setting it on the Rust context was silently ignored. Runtime options now reconfigure the DataFusion `RuntimeEnv`, so sorts and aggregates spill or fail with `ResourcesExhausted` under the limit. The memory limit and temp directory also apply to `count_overlaps(..., naive_query=False)`. `pb.get_option()` reports the active runtime value (#484).
- `pb.set_option()` raises `ValueError` for unknown or invalid `datafusion.*` options (outside `datafusion.bio.*`) instead of panicking (#484).
- Collecting the same file-backed scan more than once at a time, for example a self-join on one `scan_vcf()` LazyFrame, `pl.collect_all()`, or several threads, panicked with `Failed to register <format> table: ... already exists` or failed with `Failed to read table`. Every collect now registers its provider under a private name, for all formats, and so does `select()` of GFF/GTF attribute columns.

### Security
- Updated locked Rust TLS dependencies and Python dependencies to address security advisories, including `aws-lc-rs`, `rustls`, `rustls-webpki`, Pillow, filelock, pypdf, virtualenv, Brotli, nbconvert, certifi and Tornado (#492, #495, #499).

### Packaging
- The maintained Bioconda recipe drops `polars-config-meta`, includes its bundled license, and allows `polars>=1.40.0,<2.2`. These changes must also be applied to the upstream Bioconda recipe together with the 0.37.0 source version and checksum; autobump does not update dependencies.

## [0.36.2] - 2026-10-13

### Fixed
- Preserve integer bitwise semantics in SAM/BAM/CRAM flag predicates instead of translating bitwise operators as boolean logic (#480).
- Keep predicate pushdown faithful to Polars for unsupported, nullable, and floating-point predicates, including empty `is_in` lists and Float32 comparisons (#481).

## [0.36.1] - 2026-10-07

### Fixed
- Pin `polars<2`. Polars 2.0.0 (released 2026-10-06) was being pulled in by fresh installs and breaks polars-bio: `scan_table`/`read_table` with a `schema` fail with `ColumnNotFoundError` because headerless CSV columns are now named from `column_0` instead of `column_1`. Polars 2.0 support is planned for 0.37.0.
- `pb.depth(...).select([...])` returned every depth column instead of the selected ones on polars >= 1.41. The depth table provider ignored DataFusion's projection and emitted all columns, which older polars versions silently trimmed. It now applies the projection itself.

### Changed
- Raised the minimum polars to 1.40.0 (was 1.37.1). On polars < 1.40, `count(*)` over `.cool`/`.mcool` scans returned 0 instead of the real counts.
- `uv.lock` now pins polars 1.44.2 (was 1.40.1), so CI tests the newest polars 1.x that users install.

## [0.36.0] - 2026-09-21

### Added

- A2M/A3M `scan_*`, `read_*`, and `register_*` functions accept the keyword-only
  `comment_prefix` option (#459), allowing semicolon comments in files such as
  OpenProteinSet alignments. Matching full lines are skipped throughout the file,
  including compressed inputs. The default `None` preserves current behavior;
  leading `#` headers are still handled automatically.
- `scan_vcf`/`read_vcf(preserve_record_layout=True)` (#468): carries each
  record's own INFO key order and FORMAT key list in `_vcf_info_keys` and
  `_vcf_format_keys`, and `sink_vcf`/`write_vcf` use them to write each
  record's keys in the source's own order. Values are still re-serialized in
  canonical form (`50.0` → `50`), so a line is byte-identical when its values
  already are. Without it a written record follows the header's
  key order (with `GT` first in FORMAT) and omits a FORMAT key that is missing in every sample, which is
  valid VCF with the same content but does not diff cleanly against its input.
  Off by default; text VCF only; the two columns have to stay in the frame.
- Multiple-sequence-alignment readers for A2M, A3M and Stockholm
  (`read_a2m`/`scan_a2m`/`register_a2m`, `read_a3m`/`scan_a3m`/`register_a3m`,
  `read_sto`/`scan_sto`/`register_sto`, `describe_sto`). A2M/A3M share the
  FASTA schema with verbatim, possibly ragged sequences; Stockholm yields one
  row per sequence per alignment with `alignment_id`, `name`, `sequence` and
  `gs`/`gr` annotation bags, supports interleaved blocks and multi-alignment
  files (partitioned on `//`), and promotes `#=GS` features via `gs_fields`.
  Backed by the new `datafusion-bio-format-msa` crate and parity-tested
  against Easel (pyhmmer / `esl-*`), hh-suite `reformat.pl` and Biopython
  (#459, biodatageeks/datafusion-bio-formats#245).
- PDB/mmCIF collection and local Foldcomp subset readers (`scan_*`, `read_*`,
  `register_structure`, `register_foldcomp`) with atom/residue output, raw author
  and label identifiers, coherent conformers, backbone coordinates and six angles
  in physical units (#455). Geometry and decoding run in native format providers.
- PGEN entry points (`read_pgen`, `scan_pgen`, `read_pgen_matrix`,
  `describe_pgen`, `register_pgen`) accept `max_companion_bytes`,
  `max_decompressed_companion_bytes`, and `max_variants`, forwarded to the
  provider like the existing range controls (#453).

### Changed

- `concurrent_fetches` now defaults to `8` in every `read_*`, `scan_*`,
  `describe_*` and `register_*` function that exposes it (43 signatures were still at `1`;
  the SQL `register_*` functions already used `8`). Whole-object reads from
  S3, GCS and HTTP are split into parallel ranged requests by default instead
  of one sequential connection, which on high-latency links took about twice
  as long as `aws s3 cp` ([#459](https://github.com/biodatageeks/polars-bio/issues/459)
  comment). Pass `concurrent_fetches=1` to disable parallel fetching (one
  sequential request for S3; HTTP/GCS may still use HEAD and chunked reads).
  The bio-format v1.13.0 release includes datafusion-bio-formats#253, so S3
  honors the default in this change.
- Updated all `datafusion-bio-format-*` dependencies to v1.13.1 and
  `datafusion-bio-function-ranges`, `-pileup`, and `-fastqc` to the
  `datafusion-bio-functions` v0.22.2 tag. All format crates share one source;
  DataFusion remains on 53.0.0 for upstream compatibility.
- PGEN companions are streamed and parsed into a columnar variant table
  upstream (`datafusion-bio-formats`), so production PLINK 2 filesets open
  without tuning: the PGS Catalog 1000 Genomes GRCh38 panel (75.2M variants,
  541 MiB `.pvar.zst`) opens in about 4 s within about 4 GB, where the
  previous per-row representation would have needed ~45 GB. Provider defaults
  rose to 4 GiB / 16 GiB / 250M variants.
- `read_pgen_matrix` fills its `positions` array from Rust instead of building
  a Python list of one integer per variant first.
- Linux arm64 wheels are built and tested on native ARM runners, including
  the Python test suite and installed-wheel structure-reader smoke tests (#462).

### Fixed

- `sink_vcf`/`write_vcf`: `GT` is written first in FORMAT, as the VCF
  specification requires (a header declaring `DP` before `GT` produced `DP:GT`);
  the source's `##FILTER` and `##ALT` lines and its `##fileformat` are kept
  instead of being dropped; and a column named `INFO_<id>` is written under
  `<id>` when the header declares `<id>`, with a same-named non-INFO column left
  out. The last one is what a frame from `vepyr.annotate` looks like: `AF` is
  VEP's frequency and `INFO_AF` the input's field, and the annotation value was
  being written under the input's key.
- `sink_vcf`/`write_vcf` write the source header back line for line (#467).
  The header used to be rebuilt from typed metadata, which cannot hold
  `##fileDate`, `##source`, tool provenance such as `##bcftools_*`, the `PASS`
  filter, or contig attributes other than `ID` and `length`, so a plain
  `scan_vcf` → `sink_vcf` round trip dropped them all. For a local file the
  reader already captured the header as text (a remote one still has its header
  rebuilt); it is now carried in the frame's metadata as
  `header["raw_lines"]` and handed to the writer, which re-declares only the
  fields whose definition changed and appends new ones. A caller can extend
  the list through `set_source_metadata`, e.g. to record what annotated a file.
- `polars-config-meta>=0.3.2` is now required (was `>=0.3.0`). Older versions
  drop a frame's metadata on `collect()`, so `read_vcf()` and the other eager
  readers returned a DataFrame without its source header, and a following
  `write_vcf()` rebuilt the header from nothing.
- S3 scans of A2M/A3M/Stockholm (and every other text format) can use parallel
  ranged reads via `concurrent_fetches`, matching `aws s3 cp` speed instead of
  one sequential GET; the S3 region is no longer re-detected on every open
  ([#459](https://github.com/biodatageeks/polars-bio/issues/459) comment,
  upstream datafusion-bio-formats#253).
- BED3 files now retain every interval in eager, lazy, and SQL reads, with null
  names for the missing fourth field. Malformed BED records raise errors instead
  of silently disappearing (#456). The upstream fixes also cover compression,
  empty intervals, query row counts, and HTTP sources that deny HEAD requests.
- `describe_pgen`, `scan_pgen`, `read_pgen`, and `read_pgen_matrix` rejected
  the published 1000 Genomes PLINK 2 fileset because its `.pvar.zst` exceeded
  a hard 512 MiB companion cap that no entry point could raise (#453). The
  limit errors now name the argument to change.

### Documentation

- Added alignment and structure readers to the feature overview and home pages;
  refreshed the developer dependency guide and documented VCF `GT` ordering
  and `INFO_<id>` handling. Fixed alignment API cross-references, stale
  format-guide links, and docstring warnings found by the strict docs build.
- Synchronized the conda recipe's `polars-config-meta>=0.3.2` requirement with
  the Python package so eager reads retain source metadata.

## [0.35.1] - 2026-08-28

### Fixed

- Range operations returned wrong results on the **1-based** coordinate path,
  which is the path used when DataFrames carry no coordinate-system metadata.
  Fixed upstream in `datafusion-bio-functions` v0.19.1 and pulled in here
  (#451; reported as #450).

  - `coverage()` added one base per clamped edge, so a target identical to the
    query, a target strictly containing it, and the query's own length were
    three different numbers — a superset could report more covered bases than
    the query spans.
  - `subtract()` emitted half-open boundaries, keeping the first and last base
    of every removed interval.
  - `complement()` did the same for gap bounds, and reported a spurious
    zero-length gap between intervals that are contiguous under 1-based
    coordinates. It also clipped against an explicit `view_df` with half-open
    comparisons, dropping an interval that ends exactly at the view start or
    begins exactly at the view end.
  - `nearest()` reported the distance between neighbours as one base too many.

  0-based half-open results are unchanged throughout.

- `count_overlaps()` and `nearest()` silently missed **0-based** intervals of
  length 1 or less — a SNV or any point feature. `count_overlaps()` returned 0
  and `nearest()` returned no match at all, while `overlap()` and `coverage()`
  correctly reported the shared base on the same input (#451).

### Changed

- `subtract()` is roughly 20-25% faster on larger inputs.
- Bumped `datafusion-bio-function-ranges`, `-pileup` and `-fastqc` from
  v0.18.0 to v0.19.1.

### Added

- `tests/test_coordinate_system_semantics.py` covers every range operation on
  both coordinate paths, against a reference that enumerates the base
  positions an interval occupies rather than restating the implementation.
  The 1-based path previously had no value-level coverage: the bioframe
  comparison tests are pinned to 0-based because bioframe is 0-based, and the
  partitioned-execution suites compare polars-bio against itself (#451).

## [0.35.0] - 2026-08-26

### Added

- Cooler Hi-C contact matrix support (`.cool`/`.mcool`): `read_cool()`,
  `scan_cool()`, `describe_cool()`, and `register_cool()`. Both file layouts
  are handled through a `resolution` argument or the cooler URI syntax
  (`file.mcool::/resolutions/10000`). Pixels are joined with bin coordinates
  by default (`chrom1..count`, optional `weight1`/`weight2` balancing
  weights), with a raw COO mode (`join_bins=False`); the stored `count` dtype
  is preserved as `Int32`, `Int64`, `UInt32`, `UInt64`, or `Float64`, and
  joined coordinates use `UInt64` to preserve values beyond the 32-bit range.
  First-axis predicate pushdown prunes
  pixel row ranges through the cooler CSR indexes, projection pushdown reads
  only the needed HDF5 datasets, `count(*)` is served without touching pixel
  data, and parallel scans split rows along bin1 boundaries. HDF5 is
  statically linked — no system HDF5 or Python `cooler` required. Outputs are
  validated row-for-row against the reference `cooler` implementation.
  Local filesystem paths only in this version. Pixel reads use a
  direct-chunk fast path (chunk addresses indexed once, then plain file
  I/O + zlib-rs inflation + unshuffling outside the libhdf5 global lock),
  so scans parallelize across partitions: a 24.5M-pixel full joined scan
  runs in 0.91 s serial / 0.27 s at 4 partitions vs 2.06 s for the
  cooler chunked-pandas equivalent.

### Fixed

- Numeric predicate pushdown now works on the Polars scan path for every
  format. The Polars optimizer casts filter literals to the column dtype
  before they reach the io-plugin callback (`{"Scalar": {"UInt32": N}}`
  instead of the untyped `Dyn` int), and the predicate translator silently
  kept such conjuncts client-side — so filters like
  `pl.col("start") >= 20_000_000` never pruned at the reader level (results
  were still correct via client-side re-filtering). Typed integer and float
  scalar kinds now translate; a cooler region query went from 1.95 s to
  0.23 s with the fix.

### Changed

- Updated `datafusion-bio-formats` to v1.12.0 and
  `datafusion-bio-functions` to v0.18.0.
- BigWig and BigBed full scans now use their built-in BBI index to balance
  compressed blocks across `datafusion.execution.target_partitions`. No sidecar
  index is required, and partitioned scans preserve every row exactly once.

### Documentation

- The README now shows the supported Python versions and wheel platforms, and
  links directly to the Bioconda installation instructions (#441, #444).
- The format capability matrix now correctly marks indexed GTF scans as parallel
  and FASTQ reads as supporting projection pushdown (#442).

## [0.34.0] - 2026-08-20

### Added

- BGEN 1.2/1.3 support: `read_bgen()`, `scan_bgen()`, `describe_bgen()`, and
  `register_bgen()`. `genotype_output="probability"` preserves every
  format-defined probability state, `genotype_output="dosage"` emits the
  expected copy count of `alleles[1]`, and a neighbouring `.bgi` index is used
  for `chrom`/`rsid`/`id`/`start`/`end` predicate pushdown.
  `probability_layout="fixed"` stores probabilities as a fixed-width list per
  sample, dropping the per-sample offsets, for files whose variants all store
  the same number of states.
- PLINK 2 PGEN support: `read_pgen()`, `scan_pgen()`, `describe_pgen()`, and
  `register_pgen()`. One row is one PVAR variant; `genotype_fields` selects the
  children of the `genotypes` struct — `"GT"`, `"ALT_COUNT"`, `"PHASED"`,
  `"DS"`, `"DS_STORED"`, `"HDS"` — and `max_range_gap`, `max_range_bytes`, and
  `batch_soft_byte_limit` tune read coalescing for object storage.
- `read_pgen_matrix()` and `read_bgen_matrix()` return a whole cohort as a dense
  `(variants, samples)` NumPy array — `values`, `positions`, and `sample_names`
  — instead of a DataFrame. Genotypes are decoded straight to their final
  address rather than consolidated from Arrow batches, and rows stay in source
  order at every thread count. PGEN takes `field="ALT_COUNT"` (`int8`) or
  `field="DS"` (`float32`); BGEN is ALT dosage only, because its probabilities
  are variable width and have no single dense shape.
- `genotype_fields` on `read_bgen()`, `scan_bgen()`, and `register_bgen()`
  selects the children of the BGEN `genotypes` struct — the output mode's value
  child (`"DS"` or `"GP"`) and `"PLOIDY"` — so a dosage read can skip the
  per-genotype ploidy byte.
- Dedicated `read_bcf()`, `scan_bcf()`, `describe_bcf()`, and `register_bcf()`
  APIs. BCF keeps
  `genotype_output="string"|"dosage"`, CSI predicate pushdown, and parallel
  partition processing.
- polars-bio is now published on Bioconda:
  `conda install -c conda-forge -c bioconda polars-bio` (linux-64, osx-64,
  osx-arm64). Its one unpackaged dependency, `polars-config-meta`, was published
  on conda-forge first (#426)

### Changed

- **Breaking:** `read_vcf()`, `scan_vcf()`, `describe_vcf()`, and
  `register_vcf()` now accept text VCF only. The read/scan methods no longer
  expose `genotype_output` or the deprecated, ignored `genotype_encoding_raw`
  argument. Use the corresponding BCF methods for `.bcf` input.
- `genotype_encoding_raw` remains available on `read_vcf_zarr()` and
  `scan_vcf_zarr()`, where it controls the returned genotype representation.

### Fixed

- BCF metadata now identifies its source format as `bcf`, and format detection
  for VCF/BCF range operations ignores signed-URL query parameters and fragments.

### Documentation

- Quickstart documents the conda/mamba install alongside pip, with the platform
  and extras caveats, and the README carries Bioconda version, downloads and
  platform badges. The `update_bioconda_recipe` workflow is removed — Bioconda's
  autobump bot already watches the recipe's PyPI source URL and Mergify
  auto-merges its bump PRs (#438)

## [0.33.1] - 2026-08-02

### Added

- Indexed CRAM scans now return the unplaced, unmapped reads at the end of a file.
  A whole-file `scan_cram`/`read_cram` returns the same records whether or not a
  `.crai` is present; previously the indexed path dropped them silently, so a file
  with 300 mapped and 200 unmapped reads yielded 300 rows with an index alongside
  it and 500 without one. Region queries are unchanged — they ask for placed reads
  by definition. BAM was never affected

### Fixed

- `pb.depth(..., use_zero_based=True)` returned 0-based **closed** coordinate
  blocks instead of the documented 0-based half-open, so every block covered one
  base fewer than its 1-based counterpart and summing block widths understated
  coverage. `pos_end` is now exclusive in 0-based mode. Fixed upstream in
  `datafusion-bio-function-pileup`
  (biodatageeks/datafusion-bio-functions#204, #205); verified against
  `mosdepth --fast-mode` and `samtools depth -a` (#427)
- Reading a CRAM whose bases series uses Huffman coding no longer aborts the query
  with `not yet implemented`. The underlying `noodles` fork has been rebased onto
  upstream master, which picks up the implementation of `Byte::decode_take` for
  Huffman (zaeleus/noodles#393). This affected both `pb.scan_cram`/`pb.read_cram`
  and `pb.depth` on such files (#429)
- Reading a CRAM whose `.crai` holds more than one record no longer fails with
  `invalid digit found in string`. The index reader was reusing its line buffer
  without clearing it, concatenating each record onto the previous one

### Changed

- `datafusion-bio-formats` now points at the rebased `noodles` fork. All `noodles`
  crates resolve to a single revision — previously two divergent revisions were
  pinned at once, so duplicate copies of `noodles-core`, `noodles-csi` and
  `noodles-bgzf` were built

### Documentation

- Document how unmapped reads behave across indexed and sequential scans (see
  [Reading files](https://biodatageeks.github.io/polars-bio/features/reading/#unmapped-reads-and-indexed-scans))
- Explain how to suppress processed-row progress output with `TQDM_DISABLE`
  (#432)

## [0.33.0] - 2026-07-05

### Added

- **FastQC quality control** (`pb.fastqc` / `SELECT * FROM fastqc(...)`): streaming FastQC over FASTQ files (plain, `.gz`, BGZF) in a single out-of-core pass. All 12 core modules implemented and bit-exact against FastQC 0.12.1 (`--nogroup`): `basic_stats`, `per_base_quality`, `per_seq_quality`, `per_base_content`, `per_seq_gc`, `per_base_n`, `seq_length`, `overrepresented`, `adapter_content`, `dup_levels`, `per_tile_quality`, `kmer_content`. Parallel accumulate-then-merge yields partition-invariant output; on a 26.5M-read BGZF it runs ~12× faster than FastQC at 8 cores (#420).

### Fixed

- Prevent a Python 3.12/3.13 segfault when an eager `pb.overlap` is followed by
  a lazy operation. Python-owned Arrow batches registered in the singleton
  context were being freed off-GIL on a tokio worker; batches are now deep-copied
  on registration (#395, #422)

## [0.32.0] - 2026-06-30

### Added
- BigWig and BigBed I/O APIs (#393)
  - `read_bigwig()`, `scan_bigwig()`, `register_bigwig()` and
    `read_bigbed()`, `scan_bigbed()`, `register_bigbed()`
  - Local and cloud storage input, eager/lazy/register access patterns
- VCF Zarr `describe` and registration APIs (#391)
  - `describe_vcf_zarr()` to introspect the logical VCF schema of a store
  - `register_vcf_zarr()` to register a VCF Zarr store as a DataFusion table
- `register_fasta()` to register a FASTA file as a DataFusion table, completing
  the eager/lazy/register triad for FASTA

### Changed
- Robust predicate & projection pushdown across formats (#407, fixes #396)
- Bumped the DataFusion stack to 53 and raised the pyarrow floor (#392)

### Fixed
- `scan_fastq` / `read_fastq` now read **all** members of multi-member
  (concatenated / block) gzip files (pigz, bgzip-as-gzip, fastp output).
  Previously only the first gzip member was decoded, which silently dropped
  reads or raised `DataFusion error: External(Kind(UnexpectedEof))` depending
  on where the member boundary fell. Fixed via the upstream
  datafusion-bio-formats bump (#408)
- `SELECT count(*)` on a FASTQ table registered via `register_fastq()` (#412)
- Removed the unsupported `parallel` kwarg from `register_fastq` (#409, #410)
- Normalize FASTQ columns before writing (#401)
- `read_bed` / `scan_bed` now emit correct 0-based half-open coordinates
  (#413, #415)
- Consume the upstream bare VCF INFO key parser fix (#389)

## [0.31.0] - 2026-05-13

### Added
- VCF Zarr read support (#382)
  - `read_vcf_zarr()` and `scan_vcf_zarr()` for array-native variant analytics
  - Lazy scans, eager reads, projection pushdown, INFO/FORMAT field selection,
    sample selection, raw typed genotype values, and genomic predicate pruning
    via the VCZ region index
  - Backed by a new `datafusion-bio-formats` VCF Zarr provider using the Rust
    `zarrs` crate

## [0.30.0] - 2026-04-29

### Added
- Overlap `left` output mode (#377)

### Changed
- Optimized range operations (#378)

## [0.29.0] - 2026-04-24

### Changed
- Improved eager partitioning (#374)

### Fixed
- Parallelize LazyFrame Arrow C stream inputs (#371)

## [0.28.0] - 2026-04-09

### Added
- Typed BAM/SAM tag roundtrip support (#366)

## [0.27.1] - 2026-04-05

### Fixed
- GTF `attr_fields` now returns all values for duplicate keys (#358, #359)
- BAM/CRAM write position off-by-one (#356, #357)

## [0.27.0] - 2026-04-03

### Added
- FASTA write and sink support (#353)
  - `write_fasta()` and `sink_fasta()`

### Fixed
- Handle INFO/FORMAT column name collision in single-sample VCFs (#354)

## [0.26.0] - 2026-03-07

### Added
- GTF format support with full read/scan/register pipeline (#336)
  - `read_gtf()`, `scan_gtf()`, `register_gtf()` for reading GTF files
  - Attribute flattening via `attr_fields` parameter
  - Predicate pushdown and projection pushdown support
  - Coordinate system support (0-based / 1-based)
  - Compressed file support (gzip, bgzf)
  - Object storage support (S3, GCS, Azure)
- Auto-infer custom SAM tag types from file sampling (#335)
  - New `infer_tag_types` parameter (default: True) for BAM/SAM/CRAM scan/read/describe/pileup
  - New `infer_tag_sample_size` parameter to control sampling depth
  - New `tag_type_hints` parameter for explicit type overrides (format: `["pt:i", "de:f"]`)
  - Previously unknown tags defaulted to Utf8; now correctly inferred as Int32/Float32/etc.
  - 26 nanopore-specific custom tags tested end-to-end

### Fixed
- **Critical**: Coalesce partitions before single-file writes (#338)
  - When `target_partitions > 1`, data from partitions 1..N was silently dropped
  - Affects VCF, BAM, CRAM, FASTQ write paths
- Preserve contig metadata (##contig lines) in VCF write/sink output (#340)
- Multisample VCF memory optimization (#331)
- No-coordinate BAM regression test added (#332)

### Security
- Updated pypdf to 6.7.5 to resolve 4 CVEs (#341)

### Changed
- Deduplicated GffLazyFrameWrapper / GtfLazyFrameWrapper into shared AnnotationLazyFrameWrapper
- Renamed `execute_streaming_write` to `execute_fastq_streaming_write`
- Extracted shared `execute_write()` for all format writers

## [0.22.0] - 2025-02-12

### Added
- Pairs (Hi-C) format scan/read support (#290)
  - `read_pairs()`, `scan_pairs()`, `register_pairs()` for reading Hi-C `.pairs` / `.pairs.gz` / `.pairs.bgz` files
  - Tabix-indexed querying with predicate pushdown on chr1/pos1, residual filters on chr2/pos2
  - Projection pushdown support
- New `template_length` (TLEN) column for BAM/SAM/CRAM (#294)
  - Non-nullable `Int32` column — schema grows from 11 to 12 core columns
- Non-nullable `mapping_quality` (MAPQ) for BAM/SAM/CRAM (#294)
  - Now `UInt32` — value 255 is preserved instead of becoming null
- Non-nullable `name` (QNAME) for BAM/SAM/CRAM (#294)
  - `*` is preserved as a string value instead of becoming null

### Changed
- Bumped datafusion-bio-formats to 0.3.0 (#292)

## [0.21.0] - 2025-02-09

### Added
- VCF and FASTQ write/sink support (#276)
- BAM/CRAM write support using datafusion-bio-formats (#283)
- SAM format read/write support (#285)
  - `read_sam()`, `scan_sam()`, `register_sam()` for reading SAM files
  - SAM write support via the unified write pipeline
- BAM optional tag support via `tag_fields` parameter (#281)
  - Support for ~40 common SAM tags (NM, AS, MD, XS, RG, CB, UB, etc.)
  - Zero-overhead design: tags only parsed when requested
  - Tag-based filtering in SQL queries
  - Projection pushdown optimization for tag columns
  - Added `tag_fields` parameter to:
    - `read_bam()` and `scan_bam()` functions
    - `register_bam()` SQL function
  - CRAM functions (`read_cram`, `scan_cram`, `register_cram`) accept `tag_fields` parameter but currently ignore it with a warning (CRAM tag support coming in future release)
- Indexed reads with predicate pushdown for BAM, CRAM, VCF, and GFF (#286)
  - Index files (BAI/CSI, CRAI, TBI) are auto-discovered by the upstream DataFusion providers
  - New `predicate_pushdown` parameter on `scan_bam`/`read_bam`, `scan_vcf`/`read_vcf`, `scan_cram`/`read_cram`
  - Polars filter expressions (e.g., `pl.col("chrom") == "chr1"`) are converted to SQL WHERE clauses and pushed down to DataFusion for index-based random access
  - SQL path (`register_*` + `pb.sql("SELECT ... WHERE ...")`) works automatically after dependency bump
  - Automatic parallel partitioning by chromosome when index files are present
- Parsing-level projection pushdown for BAM, CRAM, and VCF (#288)
  - Unprojected fields are skipped entirely during record parsing (no string formatting, sequence decoding, map lookups, or memory allocation)
  - Activates automatically when `.select()` or SQL column projection is used
  - `COUNT(*)` queries use an empty projection path — no dummy fields are parsed
- Schema inspection with automatic tag discovery
  - `describe_bam()` - Get comprehensive schema information from BAM files with automatic tag discovery
    - Samples records (default: 100) to discover all present optional tags
    - Returns detailed metadata: column names, data types, nullability, category (core/tag), SAM type, and descriptions
    - Fast operation - only samples N records instead of reading entire file
    - Perfect for exploring unfamiliar BAM files
  - `describe_cram()` - Get schema information from CRAM files

### Changed
- Updated datafusion-bio-formats dependency
  - Integrated upstream PR #51: BAM/CRAM write support
  - Integrated upstream PR #61: indexed & parallel reads for BAM/CRAM/VCF/GFF
  - Integrated upstream `describe()` method with tag auto-discovery
  - Integrated upstream PR #64: parsing-level projection pushdown for BAM, CRAM, and VCF
- Changed `projection_pushdown` default from `False` to `True` for all I/O methods and range operations
  - Applies to: `scan_*`/`read_*`, `overlap()`, `nearest()`, `count_overlaps()`, `coverage()`, `merge()`
  - To opt out, pass `projection_pushdown=False`
- Unified FastqTableProvider with auto parallel reads (#287)

### Fixed
- Move mkdocs-glightbox to dev dependencies (#280)

### Removed
- Removed dead `IndexedBam` and `IndexedVcf` enum variants (indexed reads are now handled automatically by upstream providers)

## [0.20.1] - 2024-01-28

Previous releases...
