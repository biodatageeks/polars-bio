use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};
use std::thread;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::error::ArrowError;
use arrow::ffi_stream::ArrowArrayStreamReader;
use arrow::pyarrow::PyArrowType;
use arrow_schema::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::DataFusionError;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{CsvReadOptions, ParquetReadOptions, SessionContext};
use datafusion_bio_format_bam::table_provider::BamTableProvider;
use datafusion_bio_format_bbi::bigbed::{
    BigBedSchemaMode as NativeBigBedSchemaMode, BigBedTableProvider,
};
use datafusion_bio_format_bbi::bigwig::BigWigTableProvider;
use datafusion_bio_format_bed::table_provider::{BEDFields, BedTableProvider};
use datafusion_bio_format_bgen::matrix::GenotypeMatrixReader as BgenGenotypeMatrixReader;
use datafusion_bio_format_bgen::{
    BgenOutputMode, BgenProbabilityLayout, BgenReadOptions as NativeBgenReadOptions,
    BgenTableProvider,
};
use datafusion_bio_format_cooler::CoolerTableProvider;
use datafusion_bio_format_core::genotype::{CoordinateSystem, MissingSamplePolicy};
use datafusion_bio_format_cram::table_provider::CramTableProvider;
use datafusion_bio_format_fasta::table_provider::FastaTableProvider;
use datafusion_bio_format_fastq::table_provider::FastqTableProvider;
use datafusion_bio_format_gff::table_provider::GffTableProvider;
use datafusion_bio_format_gtf::table_provider::GtfTableProvider;
use datafusion_bio_format_msa::{FastaLikeTableProvider, MsaFlavor, StockholmTableProvider};
use datafusion_bio_format_pairs::table_provider::PairsTableProvider;
use datafusion_bio_format_pgen::matrix::{GenotypeMatrixReader, MatrixData};
use datafusion_bio_format_pgen::{
    PgenReadOptions as NativePgenReadOptions, PgenTableProvider, PsamIdMode,
};
use datafusion_bio_format_vcf::table_provider::{GenotypeOutputMode, VcfTableProvider};
use datafusion_bio_format_vcf::zarr::{
    VcfZarrReadOptions as NativeVcfZarrReadOptions, VcfZarrTableProvider,
};
use futures::Stream;
use log::info;
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tracing::debug;

use crate::context::PyBioSessionContext;
use crate::option::{
    BamReadOptions, BedReadOptions, BgenReadOptions, BigBedReadOptions, BigWigReadOptions,
    CoolReadOptions, CramReadOptions, FastaReadOptions, FastqReadOptions, GffReadOptions,
    GtfReadOptions, InputFormat, MsaReadOptions, PairsReadOptions, PgenReadOptions, ReadOptions,
    VcfReadOptions, VcfZarrReadOptions,
};

type BatchResultReceiver = Receiver<Result<RecordBatch, DataFusionError>>;
type SharedBatchResultReceiver = Arc<Mutex<Option<BatchResultReceiver>>>;

/// Maximum number of RecordBatches buffered per partition when fanning out a LazyFrame
/// Arrow C stream into multiple DataFusion partitions.
///
/// Keeping this small preserves streaming behavior and provides backpressure to the
/// dispatcher thread instead of allowing it to accumulate the full input in memory.
const ARROW_STREAM_PARTITION_BUFFER_SIZE: usize = 2;

/// A PartitionStream that yields pre-collected RecordBatches.
/// Used to enable multi-partition parallel execution for DataFrame inputs.
///
/// Note: RecordBatch::clone() is cheap - it uses Arc internally for column data,
/// so cloning only increments reference counts (O(num_columns)), not copying data.
#[derive(Debug)]
struct RecordBatchPartitionStream {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl RecordBatchPartitionStream {
    fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self { schema, batches }
    }
}

impl PartitionStream for RecordBatchPartitionStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        // Clone is cheap: RecordBatch uses Arc internally, so this just increments
        // reference counts for each column (O(num_columns)), no data copying.
        let batches = self.batches.clone();
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// A PartitionStream that consumes an Arrow C Stream directly.
/// Enables GIL-free streaming from Polars LazyFrame via ArrowStreamExportable.
///
/// This approach uses Polars' `__arrow_c_stream__()` method (available since Polars 1.37.1)
/// to export data via Arrow C FFI, eliminating per-batch GIL acquisition.
pub struct ArrowCStreamPartitionStream {
    schema: SchemaRef,
    stream_reader: Arc<Mutex<Option<ArrowArrayStreamReader>>>,
}

impl ArrowCStreamPartitionStream {
    pub fn new(schema: SchemaRef, stream_reader: ArrowArrayStreamReader) -> Self {
        Self {
            schema,
            stream_reader: Arc::new(Mutex::new(Some(stream_reader))),
        }
    }
}

impl std::fmt::Debug for ArrowCStreamPartitionStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowCStreamPartitionStream")
            .field("schema", &self.schema)
            .finish()
    }
}

impl PartitionStream for ArrowCStreamPartitionStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let reader = self
            .stream_reader
            .lock()
            .unwrap()
            .take()
            .expect("Arrow C Stream already consumed");
        Box::pin(ArrowCStreamBatchStream::new(reader, self.schema.clone()))
    }
}

/// RecordBatchStream that reads from ArrowArrayStreamReader (no GIL needed).
///
/// After the initial stream export from Python (single GIL acquisition),
/// all batch iteration happens in pure Rust without any Python interaction.
pub struct ArrowCStreamBatchStream {
    reader: ArrowArrayStreamReader,
    schema: SchemaRef,
}

impl ArrowCStreamBatchStream {
    pub fn new(reader: ArrowArrayStreamReader, schema: SchemaRef) -> Self {
        Self { reader, schema }
    }
}

impl Stream for ArrowCStreamBatchStream {
    type Item = Result<RecordBatch, DataFusionError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // For single-partition execution we keep the implementation simple and read
        // directly from the Arrow C stream on the consumer task. The multi-partition
        // path uses a dedicated OS thread plus bounded channels so probe-side
        // parallelism does not depend on synchronous reads inside `poll_next`.
        match self.reader.next() {
            Some(Ok(batch)) => Poll::Ready(Some(Ok(batch))),
            Some(Err(e)) => Poll::Ready(Some(Err(DataFusionError::External(Box::new(e))))),
            None => Poll::Ready(None),
        }
    }
}

impl RecordBatchStream for ArrowCStreamBatchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// A PartitionStream backed by a receiver fed from a shared Arrow C stream.
///
/// The source stream is read once and batches are dispatched round-robin to each
/// partition receiver so DataFusion can execute probe-side partitions in parallel.
pub struct ArrowCStreamFanoutPartitionStream {
    schema: SchemaRef,
    receiver: SharedBatchResultReceiver,
}

impl ArrowCStreamFanoutPartitionStream {
    pub fn new(schema: SchemaRef, receiver: BatchResultReceiver) -> Self {
        Self {
            schema,
            receiver: Arc::new(Mutex::new(Some(receiver))),
        }
    }
}

impl std::fmt::Debug for ArrowCStreamFanoutPartitionStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowCStreamFanoutPartitionStream")
            .field("schema", &self.schema)
            .finish()
    }
}

impl PartitionStream for ArrowCStreamFanoutPartitionStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let receiver = self
            .receiver
            .lock()
            .unwrap()
            .take()
            .expect("Arrow C Stream partition already consumed");

        let stream = futures::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|batch| (batch, receiver))
        });

        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// Split eager RecordBatches into row-balanced partitions.
///
/// DataFrame inputs often arrive as a small number of large Arrow batches
/// (for example one batch per Parquet row group). Treating those batches as
/// indivisible caps parallelism at `batches.len()`, even when session
/// `target_partitions` is larger. We instead slice large batches into
/// zero-copy RecordBatch views so eager inputs can fill the requested
/// partitions.
fn partition_record_batches(
    batches: Vec<RecordBatch>,
    target_partitions: usize,
) -> Vec<Vec<RecordBatch>> {
    if batches.is_empty() {
        return vec![vec![]];
    }

    let total_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    if total_rows == 0 {
        return vec![vec![]];
    }

    let num_partitions = target_partitions.max(1).min(total_rows);
    let base_rows_per_partition = total_rows / num_partitions;
    let partitions_with_extra_row = total_rows % num_partitions;
    let mut partition_batches: Vec<Vec<RecordBatch>> =
        (0..num_partitions).map(|_| Vec::new()).collect();
    let mut partition_index = 0usize;
    let mut partition_rows_remaining =
        base_rows_per_partition + usize::from(partition_index < partitions_with_extra_row);

    for batch in batches {
        let batch_rows = batch.num_rows();
        if batch_rows == 0 {
            continue;
        }

        let mut offset = 0usize;
        while offset < batch_rows {
            if partition_rows_remaining == 0 && partition_index + 1 < num_partitions {
                partition_index += 1;
                partition_rows_remaining = base_rows_per_partition
                    + usize::from(partition_index < partitions_with_extra_row);
            }

            let slice_len = (batch_rows - offset).min(partition_rows_remaining);
            partition_batches[partition_index].push(batch.slice(offset, slice_len));
            offset += slice_len;
            partition_rows_remaining -= slice_len;
        }
    }

    partition_batches
}

/// Distributes RecordBatches into PartitionStreams for parallel execution.
fn create_partition_streams(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    target_partitions: usize,
) -> Vec<Arc<dyn PartitionStream>> {
    partition_record_batches(batches, target_partitions)
        .into_iter()
        .map(|batches| {
            Arc::new(RecordBatchPartitionStream::new(schema.clone(), batches))
                as Arc<dyn PartitionStream>
        })
        .collect()
}

fn dispatch_arrow_stream_batches(
    mut stream_reader: ArrowArrayStreamReader,
    senders: Vec<Sender<Result<RecordBatch, DataFusionError>>>,
) {
    let partition_count = senders.len();

    for (batch_index, batch_result) in stream_reader.by_ref().enumerate() {
        match batch_result {
            Ok(batch) => {
                let partition_idx = batch_index % partition_count;
                if senders[partition_idx].blocking_send(Ok(batch)).is_err() {
                    // The query stopped consuming this stream, so stop dispatching.
                    return;
                }
            },
            Err(error) => {
                let message = format!("Arrow C Stream read failed: {}", error);
                for sender in &senders {
                    let _ = sender.blocking_send(Err(DataFusionError::Execution(message.clone())));
                }
                return;
            },
        }
    }
}

fn create_arrow_stream_partition_streams(
    schema: SchemaRef,
    stream_reader: ArrowArrayStreamReader,
    target_partitions: usize,
) -> Vec<Arc<dyn PartitionStream>> {
    let num_partitions = target_partitions.max(1);

    if num_partitions == 1 {
        return vec![
            Arc::new(ArrowCStreamPartitionStream::new(schema, stream_reader))
                as Arc<dyn PartitionStream>,
        ];
    }

    let mut senders = Vec::with_capacity(num_partitions);
    let mut partitions = Vec::with_capacity(num_partitions);

    for _ in 0..num_partitions {
        let (sender, receiver) = channel(ARROW_STREAM_PARTITION_BUFFER_SIZE);
        senders.push(sender);
        partitions.push(Arc::new(ArrowCStreamFanoutPartitionStream::new(
            schema.clone(),
            receiver,
        )) as Arc<dyn PartitionStream>);
    }

    // The bounded fanout queues rely on downstream consumers polling partitions
    // concurrently. That is true for the current DataFusion `execute_stream()`
    // path, which coalesces multi-partition plans by spawning one task per input
    // partition. If a future caller were to drain these partitions strictly
    // sequentially, this fanout design would need to be revisited.
    thread::Builder::new()
        .name("arrow-c-stream-fanout".to_string())
        .spawn(move || dispatch_arrow_stream_batches(stream_reader, senders))
        .expect("failed to spawn Arrow C Stream fanout thread");

    partitions
}

fn register_frame_from_arrow_stream_with_partitions(
    py_ctx: &PyBioSessionContext,
    stream_reader: ArrowArrayStreamReader,
    schema: Arc<arrow::datatypes::Schema>,
    table_name: String,
    target_partitions: usize,
) {
    let ctx = &py_ctx.ctx;
    let partitions =
        create_arrow_stream_partition_streams(schema.clone(), stream_reader, target_partitions);
    let table_source = StreamingTable::try_new(schema, partitions).unwrap();

    ctx.deregister_table(&table_name).unwrap();
    ctx.register_table(&table_name, Arc::new(table_source))
        .unwrap();
}

pub(crate) fn register_frame(
    py_ctx: &PyBioSessionContext,
    df: PyArrowType<ArrowArrayStreamReader>,
    table_name: String,
) {
    // Get the schema from the stream reader before consuming it
    let reader_schema = df.0.schema();
    let batches =
        df.0.collect::<Result<Vec<RecordBatch>, ArrowError>>()
            .unwrap();
    // Use the reader's schema (which is always available) instead of batches[0].schema()
    // This handles the case when batches is empty
    let schema = reader_schema;
    register_frame_from_batches(py_ctx, batches, schema, table_name);
}

/// Register a table from pre-collected RecordBatches and schema.
/// This is used when Arrow streams are consumed with GIL held (to avoid segfault),
/// and then the batches are passed to this function for registration without GIL.
///
/// Uses StreamingTable with multi-partition support for parallel execution,
/// distributing batches across partitions using round-robin for better performance.
pub(crate) fn register_frame_from_batches(
    py_ctx: &PyBioSessionContext,
    batches: Vec<RecordBatch>,
    schema: Arc<arrow::datatypes::Schema>,
    table_name: String,
) {
    let ctx = &py_ctx.ctx;

    // Get target partitions from session config for parallel execution
    let target_partitions = ctx.state().config().options().execution.target_partitions;

    // Create partition streams for parallel execution (instead of single-partition MemTable)
    let partitions = create_partition_streams(schema.clone(), batches, target_partitions);

    // Use StreamingTable instead of MemTable for multi-partition support
    let table_source = StreamingTable::try_new(schema, partitions).unwrap();

    ctx.deregister_table(&table_name).unwrap();
    ctx.register_table(&table_name, Arc::new(table_source))
        .unwrap();
}

/// Register a table from an Arrow C Stream (from Polars LazyFrame via ArrowStreamExportable).
/// This enables GIL-free streaming by using Arrow FFI instead of Python iterators.
///
/// The stream is extracted from a Polars LazyFrame's `__arrow_c_stream__()` method,
/// which provides direct Arrow C Stream access without per-batch GIL acquisition.
pub(crate) fn register_frame_from_arrow_stream(
    py_ctx: &PyBioSessionContext,
    stream_reader: ArrowArrayStreamReader,
    schema: Arc<arrow::datatypes::Schema>,
    table_name: String,
) {
    let target_partitions = py_ctx
        .ctx
        .state()
        .config()
        .options()
        .execution
        .target_partitions;
    register_frame_from_arrow_stream_with_partitions(
        py_ctx,
        stream_reader,
        schema,
        table_name,
        target_partitions,
    );
}

/// Register an Arrow C stream as a single-partition streaming table.
///
/// Writers use this path so their input row order does not depend on session-level
/// partition fanout. Range operations should continue to use the partition-aware path.
pub(crate) fn register_frame_from_arrow_stream_single_partition(
    py_ctx: &PyBioSessionContext,
    stream_reader: ArrowArrayStreamReader,
    schema: Arc<arrow::datatypes::Schema>,
    table_name: String,
) {
    register_frame_from_arrow_stream_with_partitions(py_ctx, stream_reader, schema, table_name, 1);
}

pub(crate) fn get_input_format(path: &str) -> InputFormat {
    let path = if path.contains("://") {
        path.split(['?', '#']).next().unwrap_or(path)
    } else {
        path
    };
    // Cooler URIs address a group inside the file: `x.mcool::/resolutions/N`.
    // Preserve `::` in ordinary object keys so their actual suffix still
    // determines the input format.
    let path = path
        .split_once("::")
        .and_then(|(file, _)| {
            let lowercase_file = file.to_ascii_lowercase();
            (lowercase_file.ends_with(".cool") || lowercase_file.ends_with(".mcool"))
                .then_some(file)
        })
        .unwrap_or(path);
    let path = path.to_lowercase();
    if path.ends_with(".parquet") {
        InputFormat::Parquet
    } else if path.ends_with(".csv") {
        InputFormat::Csv
    } else if path.ends_with(".bed") {
        InputFormat::Bed
    } else if path.ends_with(".bw") || path.ends_with(".bigwig") {
        InputFormat::BigWig
    } else if path.ends_with(".bb") || path.ends_with(".bigbed") {
        InputFormat::BigBed
    } else if path.ends_with(".cool") || path.ends_with(".mcool") {
        InputFormat::Cool
    } else if path.ends_with(".vcf")
        || path.ends_with(".vcf.gz")
        || path.ends_with(".vcf.bgz")
        || path.ends_with(".bcf")
    {
        InputFormat::Vcf
    } else if path.ends_with(".gff") || path.ends_with(".gff.gz") || path.ends_with(".gff.bgz") {
        InputFormat::Gff
    } else if path.ends_with(".gtf") || path.ends_with(".gtf.gz") || path.ends_with(".gtf.bgz") {
        InputFormat::Gtf
    } else if path.ends_with(".cram") {
        InputFormat::Cram
    } else if path.ends_with(".sam") {
        InputFormat::Sam
    } else if path.ends_with(".pairs")
        || path.ends_with(".pairs.gz")
        || path.ends_with(".pairs.bgz")
    {
        InputFormat::Pairs
    } else if path.ends_with(".bgen") {
        InputFormat::Bgen
    } else if path.ends_with(".pgen") {
        InputFormat::Pgen
    } else {
        panic!("Unsupported format")
    }
}

fn bgen_probability_layout(layout: &str) -> datafusion::common::Result<BgenProbabilityLayout> {
    match layout.to_ascii_lowercase().as_str() {
        "nested" => Ok(BgenProbabilityLayout::Nested),
        "fixed" => Ok(BgenProbabilityLayout::Fixed),
        _ => Err(DataFusionError::Execution(format!(
            "Unsupported BGEN probability layout '{layout}'. Expected 'nested' or 'fixed'."
        ))),
    }
}

/// Builds the provider's PGEN options from the Python-facing ones.
///
/// Shared by table registration and the matrix reader, which must agree on how
/// a request is interpreted — a sample selection or a coordinate system that
/// differed between the two would give the same file two different meanings.
pub fn native_pgen_options(
    options: &PgenReadOptions,
) -> datafusion::common::Result<NativePgenReadOptions> {
    // An unset tuning knob keeps the provider default rather than collapsing to
    // zero, which would disable coalescing entirely.
    let defaults = NativePgenReadOptions::default();
    Ok(NativePgenReadOptions {
        genotype_fields: options.genotype_fields.clone(),
        coordinate_system: CoordinateSystem::from_zero_based(options.zero_based),
        object_storage_options: options.object_storage_options.clone(),
        samples: options.samples.clone(),
        missing_sample_policy: pgen_missing_sample_policy(&options.missing_sample_policy)?,
        psam_id_mode: pgen_psam_id_mode(&options.psam_id_mode)?,
        pvar_path: options.pvar_path.clone(),
        psam_path: options.psam_path.clone(),
        pgi_path: options.pgi_path.clone(),
        max_range_gap: options.max_range_gap.unwrap_or(defaults.max_range_gap),
        max_range_bytes: options.max_range_bytes.unwrap_or(defaults.max_range_bytes),
        batch_soft_byte_limit: options
            .batch_soft_byte_limit
            .unwrap_or(defaults.batch_soft_byte_limit),
        max_companion_bytes: options
            .max_companion_bytes
            .unwrap_or(defaults.max_companion_bytes),
        max_decompressed_companion_bytes: options
            .max_decompressed_companion_bytes
            .unwrap_or(defaults.max_decompressed_companion_bytes),
        max_variants: options.max_variants.unwrap_or(defaults.max_variants),
        ..defaults
    })
}

fn pgen_psam_id_mode(mode: &str) -> datafusion::common::Result<PsamIdMode> {
    match mode.to_ascii_lowercase().as_str() {
        "iid" => Ok(PsamIdMode::Iid),
        "fid_iid" => Ok(PsamIdMode::FidIid),
        "fid_iid_sid" => Ok(PsamIdMode::FidIidSid),
        _ => Err(DataFusionError::Plan(format!(
            "Unsupported PGEN psam_id_mode '{mode}'. Expected 'iid', 'fid_iid', or 'fid_iid_sid'."
        ))),
    }
}

fn pgen_missing_sample_policy(policy: &str) -> datafusion::common::Result<MissingSamplePolicy> {
    match policy.to_ascii_lowercase().as_str() {
        "error" => Ok(MissingSamplePolicy::Error),
        "ignore" => Ok(MissingSamplePolicy::Ignore),
        _ => Err(DataFusionError::Plan(format!(
            "Unsupported PGEN missing_sample_policy '{policy}'. Expected 'error' or 'ignore'."
        ))),
    }
}

fn bgen_output_mode(mode: &str) -> datafusion::common::Result<BgenOutputMode> {
    match mode.to_ascii_lowercase().as_str() {
        "probability" => Ok(BgenOutputMode::Probability),
        "dosage" => Ok(BgenOutputMode::Dosage),
        _ => Err(DataFusionError::Execution(format!(
            "Unsupported BGEN genotype output '{mode}'. Expected 'probability' or 'dosage'."
        ))),
    }
}

fn native_bigbed_schema_mode(mode: &str) -> datafusion::common::Result<NativeBigBedSchemaMode> {
    match mode.to_ascii_lowercase().as_str() {
        "auto" => Ok(NativeBigBedSchemaMode::Auto),
        "rest" => Ok(NativeBigBedSchemaMode::Rest),
        _ => Err(DataFusionError::Execution(format!(
            "Unsupported BigBed schema mode '{mode}'. Expected 'auto' or 'rest'."
        ))),
    }
}

static TABLE_NAME_LOCKS: LazyLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Lock to hold while a table is replaced under `table_name` and looked up.
///
/// `register_table` deregisters and registers in two steps, so threads that
/// register the same name at once (e.g. `scan_vcf` of one file) would otherwise
/// see each other's half-done replacement: "already exists" or "No table named".
pub(crate) fn table_name_lock(table_name: &str) -> Arc<Mutex<()>> {
    let mut locks = TABLE_NAME_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
    locks.entry(table_name.to_string()).or_default().clone()
}

pub(crate) async fn register_table(
    ctx: &SessionContext,
    path: &str,
    table_name: &str,
    format: InputFormat,
    read_options: Option<ReadOptions>,
) -> datafusion::common::Result<String> {
    // Opening a provider can fail on user input, so the existing registration is
    // kept aside and put back if it does. Without this, a failed replacement
    // would leave the caller with no table at all.
    let previous = ctx.table_provider(table_name).await.ok();
    ctx.deregister_table(table_name).unwrap();
    let outcome = register_table_provider(ctx, path, table_name, format, read_options).await;
    if outcome.is_err() {
        if let Some(previous) = previous {
            let _ = ctx.register_table(table_name, previous);
        }
    }
    outcome?;
    Ok(table_name.to_string())
}

async fn register_table_provider(
    ctx: &SessionContext,
    path: &str,
    table_name: &str,
    format: InputFormat,
    read_options: Option<ReadOptions>,
) -> datafusion::common::Result<()> {
    match format {
        InputFormat::Parquet => ctx
            .register_parquet(table_name, path, ParquetReadOptions::new())
            .await
            .unwrap(),
        InputFormat::Csv => {
            let csv_read_options = CsvReadOptions::new() //FIXME: expose
                .delimiter(b',')
                .has_header(true);
            ctx.register_csv(table_name, path, csv_read_options)
                .await
                .unwrap()
        },
        InputFormat::Fastq => {
            let fastq_read_options = match &read_options {
                Some(options) => match options.clone().fastq_read_options {
                    Some(opts) => opts,
                    _ => FastqReadOptions::default(),
                },
                _ => FastqReadOptions::default(),
            };
            let table_provider = FastqTableProvider::new(
                path.to_string(),
                fastq_read_options.object_storage_options.clone(),
            )
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register FASTQ table");
        },
        InputFormat::Vcf => {
            let vcf_read_options = match &read_options {
                Some(options) => match options.clone().vcf_read_options {
                    Some(vcf_read_options) => vcf_read_options,
                    _ => VcfReadOptions::default(),
                },
                _ => VcfReadOptions::default(),
            };
            info!(
                "Registering VCF table {} with options: {:?}",
                table_name, vcf_read_options
            );
            let genotype_output_mode = match vcf_read_options.genotype_output.as_str() {
                "string" => GenotypeOutputMode::String,
                "dosage" => GenotypeOutputMode::Dosage,
                value => {
                    return Err(DataFusionError::Plan(format!(
                        "Unsupported VCF genotype_output '{value}'. Expected 'string' or 'dosage'."
                    )));
                },
            };
            let table_provider = VcfTableProvider::new_with_samples(
                path.to_string(),
                vcf_read_options.info_fields,
                vcf_read_options.format_fields,
                vcf_read_options.samples,
                vcf_read_options.object_storage_options.clone(),
                vcf_read_options.zero_based,
            )?
            .with_genotype_output_mode(genotype_output_mode)?;
            let table_provider = if vcf_read_options.preserve_record_layout {
                // `with_record_layout()` refuses a source that declares a field
                // with either reserved name, but looks at top-level columns only.
                // With several samples a FORMAT field is a child of `genotypes`.
                let nested = nested_record_layout_collisions(
                    datafusion::datasource::TableProvider::schema(&table_provider).as_ref(),
                );
                if !nested.is_empty() {
                    return Err(DataFusionError::Plan(format!(
                        "the source VCF declares {} as its own FORMAT field, and carrying \
                         the record layout needs that name; read it without \
                         preserve_record_layout",
                        nested.join(" and ")
                    )));
                }
                table_provider.with_record_layout()?
            } else {
                table_provider
            };
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register VCF table");
        },
        InputFormat::VcfZarr => {
            let vcf_zarr_read_options = match &read_options {
                Some(options) => match options.clone().vcf_zarr_read_options {
                    Some(vcf_zarr_read_options) => vcf_zarr_read_options,
                    _ => VcfZarrReadOptions::default(),
                },
                _ => VcfZarrReadOptions::default(),
            };
            info!(
                "Registering VCF Zarr table {} with options: {:?}",
                table_name, vcf_zarr_read_options
            );
            let table_provider = VcfZarrTableProvider::new(
                path.to_string(),
                NativeVcfZarrReadOptions {
                    info_fields: vcf_zarr_read_options.info_fields,
                    format_fields: vcf_zarr_read_options.format_fields,
                    samples: vcf_zarr_read_options.samples,
                    coordinate_system_zero_based: vcf_zarr_read_options.zero_based,
                    genotype_encoding_raw: vcf_zarr_read_options.genotype_encoding_raw,
                },
            )?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::Gff => {
            let gff_read_options = match &read_options {
                Some(options) => match options.clone().gff_read_options {
                    Some(gff_read_options) => gff_read_options,
                    _ => GffReadOptions::default(),
                },
                _ => GffReadOptions::default(),
            };
            info!(
                "Registering GFF table {} with options: {:?}",
                table_name, gff_read_options
            );
            let table_provider = GffTableProvider::new(
                path.to_string(),
                gff_read_options.attr_fields,
                gff_read_options.object_storage_options.clone(),
                gff_read_options.zero_based,
            )
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register GFF table");
        },
        InputFormat::Bam | InputFormat::Sam => {
            let bam_read_options = match &read_options {
                Some(options) => match options.clone().bam_read_options {
                    Some(bam_read_options) => bam_read_options,
                    _ => BamReadOptions::default(),
                },
                _ => BamReadOptions::default(),
            };
            info!(
                "Registering {} table {} with options: {:?}",
                format, table_name, bam_read_options
            );
            let table_provider = BamTableProvider::new(
                path.to_string(),
                bam_read_options.object_storage_options.clone(),
                bam_read_options.zero_based,
                bam_read_options.tag_fields.clone(),
                false,
                bam_read_options.infer_tag_types,
                bam_read_options.infer_tag_sample_size,
                bam_read_options.tag_type_hints.clone(),
            )
            .await
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register BAM/SAM table");
        },
        InputFormat::Bed => {
            let bed_read_options = match &read_options {
                Some(options) => match options.clone().bed_read_options {
                    Some(bed_read_options) => bed_read_options,
                    _ => BedReadOptions::default(),
                },
                _ => BedReadOptions::default(),
            };
            info!(
                "Registering BED table {} with options: {:?}",
                table_name, bed_read_options
            );
            let table_provider = BedTableProvider::new(
                path.to_string(),
                BEDFields::BED4,
                bed_read_options.object_storage_options.clone(),
                bed_read_options.zero_based,
            )
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register BED table");
        },
        InputFormat::BigWig => {
            let bigwig_read_options = match &read_options {
                Some(options) => match options.clone().bigwig_read_options {
                    Some(bigwig_read_options) => bigwig_read_options,
                    _ => BigWigReadOptions::default(),
                },
                _ => BigWigReadOptions::default(),
            };
            info!(
                "Registering BigWig table {} with options: {:?}",
                table_name, bigwig_read_options
            );
            let table_provider =
                BigWigTableProvider::new(path.to_string(), bigwig_read_options.zero_based)?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::BigBed => {
            let bigbed_read_options = match &read_options {
                Some(options) => match options.clone().bigbed_read_options {
                    Some(bigbed_read_options) => bigbed_read_options,
                    _ => BigBedReadOptions::default(),
                },
                _ => BigBedReadOptions::default(),
            };
            info!(
                "Registering BigBed table {} with options: {:?}",
                table_name, bigbed_read_options
            );
            let table_provider = BigBedTableProvider::new(
                path.to_string(),
                bigbed_read_options.zero_based,
                native_bigbed_schema_mode(&bigbed_read_options.schema)?,
            )?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::Cool => {
            let cool_read_options = match &read_options {
                Some(options) => match options.clone().cool_read_options {
                    Some(cool_read_options) => cool_read_options,
                    _ => CoolReadOptions::default(),
                },
                _ => CoolReadOptions::default(),
            };
            info!(
                "Registering Cooler table {} with options: {:?}",
                table_name, cool_read_options
            );
            let table_provider = CoolerTableProvider::new(
                path.to_string(),
                cool_read_options.resolution,
                cool_read_options.join_bins,
                cool_read_options.include_weights,
                cool_read_options.zero_based,
            )?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },

        InputFormat::Fasta => {
            let fasta_read_options = match &read_options {
                Some(options) => match options.clone().fasta_read_options {
                    Some(fasta_read_options) => fasta_read_options,
                    _ => FastaReadOptions::default(),
                },
                _ => FastaReadOptions::default(),
            };
            info!(
                "Registering FASTA table {} with options: {:?}",
                table_name, fasta_read_options
            );

            let table_provider = FastaTableProvider::new(
                path.to_string(),
                fasta_read_options.object_storage_options.clone(),
            )
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register FASTA table");
        },
        InputFormat::A2m | InputFormat::A3m => {
            let msa_read_options = read_options
                .as_ref()
                .and_then(|options| options.msa_read_options.clone())
                .unwrap_or_else(MsaReadOptions::default);
            let flavor = if format == InputFormat::A2m {
                MsaFlavor::A2m
            } else {
                MsaFlavor::A3m
            };
            info!(
                "Registering {} table {} with options: {:?}",
                flavor, table_name, msa_read_options
            );
            let table_provider = FastaLikeTableProvider::new(
                path.to_string(),
                flavor,
                msa_read_options.object_storage_options.clone(),
            )?
            .with_comment_prefix(msa_read_options.comment_prefix.clone())?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::Sto => {
            let msa_read_options = read_options
                .as_ref()
                .and_then(|options| options.msa_read_options.clone())
                .unwrap_or_else(MsaReadOptions::default);
            info!(
                "Registering Stockholm table {} with options: {:?}",
                table_name, msa_read_options
            );
            let table_provider = StockholmTableProvider::new(
                path.to_string(),
                msa_read_options.object_storage_options.clone(),
                msa_read_options.gs_fields.clone(),
            )?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::Cram => {
            let cram_read_options = match &read_options {
                Some(options) => match options.clone().cram_read_options {
                    Some(cram_read_options) => cram_read_options,
                    _ => CramReadOptions::default(),
                },
                _ => CramReadOptions::default(),
            };
            info!(
                "Registering CRAM table {} with options: {:?}",
                table_name, cram_read_options
            );
            let table_provider = CramTableProvider::new(
                path.to_string(),
                cram_read_options.reference_path,
                cram_read_options.object_storage_options.clone(),
                cram_read_options.zero_based,
                cram_read_options.tag_fields.clone(),
                false,
                cram_read_options.infer_tag_types,
                cram_read_options.infer_tag_sample_size,
                cram_read_options.tag_type_hints.clone(),
            )
            .await
            .expect("Failed to create CRAM table provider. Check that the file exists and requested tags are valid.");
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register CRAM table");
        },
        InputFormat::Pairs => {
            let pairs_read_options = match &read_options {
                Some(options) => match options.clone().pairs_read_options {
                    Some(pairs_read_options) => pairs_read_options,
                    _ => PairsReadOptions::default(),
                },
                _ => PairsReadOptions::default(),
            };
            info!(
                "Registering PAIRS table {} with options: {:?}",
                table_name, pairs_read_options
            );
            let table_provider = PairsTableProvider::new(
                path.to_string(),
                pairs_read_options.object_storage_options.clone(),
                pairs_read_options.zero_based,
            )
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register PAIRS table");
        },
        InputFormat::Bgen => {
            let bgen_read_options = match &read_options {
                Some(options) => match options.clone().bgen_read_options {
                    Some(bgen_read_options) => bgen_read_options,
                    _ => BgenReadOptions::default(),
                },
                _ => BgenReadOptions::default(),
            };
            info!(
                "Registering BGEN table {} with options: {:?}",
                table_name, bgen_read_options
            );
            let output_mode = bgen_output_mode(&bgen_read_options.genotype_output)?;
            let probability_layout =
                bgen_probability_layout(&bgen_read_options.probability_layout)?;
            let native_options = NativeBgenReadOptions {
                output_mode,
                probability_layout,
                sample_path: bgen_read_options.sample_path.clone(),
                bgi_path: bgen_read_options.bgi_path.clone(),
                samples: bgen_read_options.samples.clone(),
                genotype_fields: bgen_read_options.genotype_fields.clone(),
                coordinate_system: CoordinateSystem::from_zero_based(bgen_read_options.zero_based),
                object_storage_options: bgen_read_options.object_storage_options.clone(),
                ..Default::default()
            };
            // Reading a BGEN can fail on user input, such as a sample name that
            // is not in the file, so the error is returned instead of panicking
            // inside the extension.
            let table_provider =
                BgenTableProvider::try_new(path.to_string(), native_options).await?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::Pgen => {
            let pgen_read_options = match &read_options {
                Some(options) => match options.clone().pgen_read_options {
                    Some(pgen_read_options) => pgen_read_options,
                    _ => PgenReadOptions::default(),
                },
                _ => PgenReadOptions::default(),
            };
            info!(
                "Registering PGEN table {} with options: {:?}",
                table_name, pgen_read_options
            );
            let native_options = native_pgen_options(&pgen_read_options)?;
            // Opening a PGEN fileset can fail on user input, such as an absent
            // PVAR companion or an unknown genotype field, so the error is
            // returned instead of panicking inside the extension.
            let table_provider =
                PgenTableProvider::try_new(path.to_string(), native_options).await?;
            ctx.register_table(table_name, Arc::new(table_provider))?;
        },
        InputFormat::Gtf => {
            let gtf_read_options = match &read_options {
                Some(options) => match options.clone().gtf_read_options {
                    Some(gtf_read_options) => gtf_read_options,
                    _ => GtfReadOptions::default(),
                },
                _ => GtfReadOptions::default(),
            };
            info!(
                "Registering GTF table {} with options: {:?}",
                table_name, gtf_read_options
            );
            let table_provider = GtfTableProvider::new(
                path.to_string(),
                gtf_read_options.attr_fields,
                gtf_read_options.object_storage_options.clone(),
                gtf_read_options.zero_based,
            )
            .unwrap();
            ctx.register_table(table_name, Arc::new(table_provider))
                .expect("Failed to register GTF table");
        },
    };
    Ok(())
}

pub(crate) fn maybe_register_table(
    df_path_or_table: String,
    default_table: &String,
    read_options: Option<ReadOptions>,
    ctx: &SessionContext,
    rt: &Runtime,
) -> String {
    let ext: Vec<&str> = df_path_or_table.split('.').collect();
    debug!("ext: {:?}", ext);
    if ext.len() == 1 {
        return df_path_or_table;
    }
    match ext.last() {
        Some(_ext) => {
            rt.block_on(register_table(
                ctx,
                &df_path_or_table,
                default_table,
                get_input_format(&df_path_or_table),
                read_options,
            ))
            .expect("Failed to register table");
            default_table.to_string()
        },
        _ => df_path_or_table,
    }
    .to_string()
}
#[pyo3::pyfunction]
#[pyo3(signature = (py_ctx, path, object_storage_options=None, zero_based=true, tag_fields=None, sample_size=None))]
pub fn py_describe_bam(
    py: pyo3::Python<'_>,
    py_ctx: &crate::context::PyBioSessionContext,
    path: String,
    object_storage_options: Option<crate::option::PyObjectStorageOptions>,
    zero_based: bool,
    tag_fields: Option<Vec<String>>,
    sample_size: Option<usize>,
) -> pyo3::PyResult<datafusion_python::dataframe::PyDataFrame> {
    use crate::option::pyobject_storage_options_to_object_storage_options;
    use datafusion::datasource::MemTable;
    use pyo3::exceptions::PyRuntimeError;

    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let object_storage_opts =
            pyobject_storage_options_to_object_storage_options(object_storage_options);

        let df = rt
            .block_on(async {
                // Create table provider
                let table_provider = BamTableProvider::new(
                    path.clone(),
                    object_storage_opts,
                    zero_based,
                    tag_fields,
                    false,
                    true,
                    100,
                    None,
                )
                .await
                .map_err(|e| format!("Failed to create BAM table provider: {}", e))?;

                // Call describe - returns a DataFrame
                let describe_df = table_provider
                    .describe(ctx, sample_size)
                    .await
                    .map_err(|e| format!("Failed to describe BAM: {}", e))?;

                // Execute to get RecordBatches
                let batches = describe_df
                    .collect()
                    .await
                    .map_err(|e| format!("Failed to collect batches: {}", e))?;

                // Register result as temporary table
                let schema = if let Some(first_batch) = batches.first() {
                    first_batch.schema()
                } else {
                    return Err("No batches returned from describe".to_string());
                };

                let mem_table = MemTable::try_new(schema, vec![batches])
                    .map_err(|e| format!("Failed to create memory table: {}", e))?;
                let random_table_name = format!("bam_schema_{}", rand::random::<u32>());
                ctx.register_table(random_table_name.clone(), Arc::new(mem_table))
                    .map_err(|e| format!("Failed to register table: {}", e))?;
                let df = ctx
                    .table(random_table_name)
                    .await
                    .map_err(|e| format!("Failed to get table: {}", e))?;
                Ok::<datafusion::dataframe::DataFrame, String>(df)
            })
            .map_err(|e| PyRuntimeError::new_err(format!("BAM schema extraction failed: {}", e)))?;
        Ok(datafusion_python::dataframe::PyDataFrame::new(df))
    })
}

#[pyo3::pyfunction]
#[pyo3(signature = (py_ctx, path, reference_path=None, object_storage_options=None, zero_based=true, tag_fields=None, sample_size=None))]
#[allow(unused_variables)]
#[allow(clippy::too_many_arguments)]
pub fn py_describe_cram(
    py: pyo3::Python<'_>,
    py_ctx: &crate::context::PyBioSessionContext,
    path: String,
    reference_path: Option<String>,
    object_storage_options: Option<crate::option::PyObjectStorageOptions>,
    zero_based: bool,
    tag_fields: Option<Vec<String>>,
    sample_size: Option<usize>,
) -> pyo3::PyResult<datafusion_python::dataframe::PyDataFrame> {
    use crate::option::pyobject_storage_options_to_object_storage_options;
    use datafusion::datasource::MemTable;
    use pyo3::exceptions::PyRuntimeError;

    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let object_storage_opts =
            pyobject_storage_options_to_object_storage_options(object_storage_options);

        let df = rt
            .block_on(async {
                let table_provider = CramTableProvider::new(
                    path.clone(),
                    reference_path,
                    object_storage_opts,
                    zero_based,
                    tag_fields,
                    false,
                    true,
                    100,
                    None,
                )
                .await
                .map_err(|e| format!("Failed to create CRAM table provider: {}", e))?;

                let describe_df = table_provider
                    .describe(ctx, sample_size)
                    .await
                    .map_err(|e| format!("Failed to describe CRAM: {}", e))?;

                let batches = describe_df
                    .collect()
                    .await
                    .map_err(|e| format!("Failed to collect batches: {}", e))?;

                let schema = if let Some(first_batch) = batches.first() {
                    first_batch.schema()
                } else {
                    return Err("No batches returned from describe".to_string());
                };

                let mem_table = MemTable::try_new(schema, vec![batches])
                    .map_err(|e| format!("Failed to create memory table: {}", e))?;
                let random_table_name = format!("cram_schema_{}", rand::random::<u32>());
                ctx.register_table(random_table_name.clone(), Arc::new(mem_table))
                    .map_err(|e| format!("Failed to register table: {}", e))?;
                let df = ctx
                    .table(random_table_name)
                    .await
                    .map_err(|e| format!("Failed to get table: {}", e))?;
                Ok::<datafusion::dataframe::DataFrame, String>(df)
            })
            .map_err(|e| {
                PyRuntimeError::new_err(format!("CRAM schema extraction failed: {}", e))
            })?;
        Ok(datafusion_python::dataframe::PyDataFrame::new(df))
    })
}

/// Opens a PGEN fileset for matrix reads.
///
/// Kept open across the shape query and the decode so the 108 MB PVAR is parsed
/// once. Answering "how big is it" and "give me the values" as two separate
/// calls would otherwise parse it twice, which on the hardcall workload is a
/// fifth of the whole operation.
pub struct OpenPgenMatrix {
    reader: GenotypeMatrixReader,
    runtime: tokio::runtime::Runtime,
}

impl OpenPgenMatrix {
    /// Opens a fileset and reads its companions.
    pub fn open(path: String, options: &PgenReadOptions) -> datafusion::common::Result<Self> {
        let native = native_pgen_options(options)?;
        // A private runtime: this is driven from Python, so there is no ambient
        // one, and the provider spawns its decode threads inside it.
        let runtime = tokio::runtime::Runtime::new().map_err(|error| {
            datafusion::error::DataFusionError::Execution(format!(
                "failed to start a runtime for the PGEN matrix read: {error}"
            ))
        })?;
        let reader = runtime.block_on(GenotypeMatrixReader::open(path, &native))?;
        Ok(Self { reader, runtime })
    }

    /// Rows and columns the decode will fill.
    pub fn shape(&self) -> (usize, usize) {
        let shape = self.reader.shape();
        (shape.variants, shape.samples)
    }

    /// Selected sample names, in column order.
    pub fn sample_names(&self) -> Vec<String> {
        self.reader.sample_names().to_vec()
    }

    /// Fills `out` with the variant start positions, in row order.
    ///
    /// The panel-scale filesets have tens of millions of rows, so the
    /// positions are streamed into the caller's buffer rather than collected.
    pub fn positions_into(&self, out: &mut [i64]) -> datafusion::common::Result<()> {
        let (variants, _) = self.shape();
        if out.len() != variants {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "PGEN positions destination holds {} values; expected {variants}",
                out.len()
            )));
        }
        fill_pgen_positions(self.reader.positions_iter(), out)
    }

    /// Decodes into memory the caller owns.
    ///
    /// # Safety
    ///
    /// `values` must point to at least `len` writable, C-contiguous, correctly
    /// aligned elements of the type `field` implies — `i8` for `ALT_COUNT`,
    /// `f32` for `DS` — and must stay valid and unaliased for the call.
    /// Alignment is the requirement `from_raw_parts_mut` makes that
    /// C-contiguity and writability do not imply, and `f32` wants four bytes.
    pub unsafe fn read_into(
        &self,
        field: &str,
        values: *mut u8,
        len: usize,
        threads: usize,
        missing: f64,
    ) -> datafusion::common::Result<()> {
        let (variants, samples) = self.shape();
        let expected = variants.saturating_mul(samples);
        if len != expected {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "PGEN matrix destination holds {len} values; expected {expected}"
            )));
        }
        match field {
            "ALT_COUNT" => {
                // `missing as i8` saturates and turns NaN into 0, so a sentinel
                // int8 cannot hold would come back indistinguishable from a
                // homozygous-reference call. `read_pgen_matrix` rejects those
                // before the fileset is opened; this is the same check at the
                // boundary every caller crosses, including one holding the
                // reader directly.
                if !missing.is_finite()
                    || missing.fract() != 0.0
                    || !(-128.0..=127.0).contains(&missing)
                {
                    return Err(datafusion::error::DataFusionError::Execution(format!(
                        "missing={missing} is not representable as the int8 ALT_COUNT \
                         matrix stores; pass a whole number in [-128, 127]"
                    )));
                }
                // SAFETY: the caller guarantees `values` addresses `len`
                // writable, correctly aligned `i8`s, and `len` has just been
                // checked against the shape, so the decoder cannot index past
                // the end.
                let slice = unsafe { std::slice::from_raw_parts_mut(values as *mut i8, expected) };
                self.runtime.block_on(self.reader.read_into(
                    MatrixData::AltCount {
                        values: slice,
                        missing: missing as i8,
                    },
                    threads,
                ))
            },
            "DS" => {
                // SAFETY: as above, for `f32`.
                let slice = unsafe { std::slice::from_raw_parts_mut(values as *mut f32, expected) };
                self.runtime.block_on(self.reader.read_into(
                    MatrixData::Dosage {
                        values: slice,
                        missing: missing as f32,
                    },
                    threads,
                ))
            },
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "read_pgen_matrix supports ALT_COUNT and DS, not {other}"
            ))),
        }
    }
}

/// An open BGEN, read as a dense dosage matrix.
///
/// The BGEN counterpart of [`OpenPgenMatrix`], and a handle for the same
/// reason: a caller must learn the shape before it can allocate, and reopening
/// would rebuild the catalog — which for a file without a usable index is a
/// walk of every record.
pub struct OpenBgenMatrix {
    reader: BgenGenotypeMatrixReader,
    runtime: tokio::runtime::Runtime,
}

impl OpenBgenMatrix {
    /// Opens a BGEN and reads its metadata.
    pub fn open(path: String, options: &BgenReadOptions) -> datafusion::common::Result<Self> {
        // Dosage only, and only the value child: the matrix produces one value
        // per genotype by construction, so PLOIDY has nowhere to go and
        // probabilities, being variable width, have no dense shape to land in.
        // The mode is fixed here rather than read from `options`, so there is
        // no probability request to reject: `read_bgen_matrix` exposes no
        // output mode for one to arrive through.
        let native = NativeBgenReadOptions {
            output_mode: BgenOutputMode::Dosage,
            genotype_fields: Some(vec!["DS".to_string()]),
            sample_path: options.sample_path.clone(),
            bgi_path: options.bgi_path.clone(),
            samples: options.samples.clone(),
            coordinate_system: CoordinateSystem::from_zero_based(options.zero_based),
            object_storage_options: options.object_storage_options.clone(),
            ..Default::default()
        };
        let runtime = tokio::runtime::Runtime::new().map_err(|error| {
            datafusion::error::DataFusionError::Execution(format!(
                "failed to start a runtime for the BGEN matrix read: {error}"
            ))
        })?;
        let reader = runtime.block_on(BgenGenotypeMatrixReader::open(path, native))?;
        Ok(Self { reader, runtime })
    }

    /// Rows and columns the decode will fill.
    pub fn shape(&self) -> (usize, usize) {
        let shape = self.reader.shape();
        (shape.variants, shape.samples)
    }

    /// Selected sample names, in column order.
    pub fn sample_names(&self) -> Vec<String> {
        self.reader.sample_names().to_vec()
    }

    /// Variant start positions, in row order.
    pub fn positions(&self) -> Vec<u64> {
        self.reader.positions()
    }

    /// Decodes into memory the caller owns.
    ///
    /// # Safety
    ///
    /// `values` must point to at least `len` writable, C-contiguous,
    /// 4-byte-aligned `f32`s that stay valid and unaliased for the call.
    /// Alignment is the requirement `from_raw_parts_mut` makes that
    /// C-contiguity and writability do not imply.
    pub unsafe fn read_into(
        &self,
        values: *mut u8,
        len: usize,
        threads: usize,
        missing: f64,
    ) -> datafusion::common::Result<()> {
        let (variants, samples) = self.shape();
        let expected = variants.saturating_mul(samples);
        if len != expected {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "BGEN matrix destination holds {len} values; expected {expected}"
            )));
        }
        // SAFETY: the caller guarantees `values` addresses `len` writable,
        // C-contiguous, 4-byte-aligned `f32`s that stay alive and unaliased for
        // this call. Alignment is the one `from_raw_parts_mut` requires that
        // C-contiguity and writability do not imply.
        let slice = unsafe { std::slice::from_raw_parts_mut(values as *mut f32, len) };
        self.runtime
            .block_on(self.reader.read_into(slice, missing as f32, threads))?;
        Ok(())
    }
}

fn fill_pgen_positions(
    mut positions: impl Iterator<Item = u64>,
    out: &mut [i64],
) -> datafusion::common::Result<()> {
    let variants = out.len();
    for (filled, slot) in out.iter_mut().enumerate() {
        let position = positions.next().ok_or_else(|| {
            DataFusionError::Execution(format!(
                "PGEN reported {variants} variants but {filled} positions"
            ))
        })?;
        *slot = i64::try_from(position).map_err(|_| {
            DataFusionError::Execution(format!("PGEN position {position} does not fit int64"))
        })?;
    }
    // One extra next() detects an overlong iterator without rescanning a panel.
    if positions.next().is_some() {
        return Err(DataFusionError::Execution(format!(
            "PGEN reported {variants} variants but more than {variants} positions"
        )));
    }
    Ok(())
}

/// Reserved record-layout names used by a field nested below the top level of
/// a VCF schema, which is where a multi-sample file keeps its FORMAT fields.
fn nested_record_layout_collisions(schema: &arrow_schema::Schema) -> Vec<String> {
    use arrow_schema::{DataType, Field};
    use datafusion_bio_format_core::metadata::{VCF_FORMAT_KEYS_COLUMN, VCF_INFO_KEYS_COLUMN};

    fn walk(field: &Field, top_level: bool, found: &mut Vec<String>) {
        let name = field.name().as_str();
        if !top_level
            && (name == VCF_INFO_KEYS_COLUMN || name == VCF_FORMAT_KEYS_COLUMN)
            && !found.iter().any(|seen| seen == name)
        {
            found.push(name.to_string());
        }
        match field.data_type() {
            DataType::Struct(children) => {
                children.iter().for_each(|child| walk(child, false, found))
            },
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::FixedSizeList(item, _)
            | DataType::Map(item, _) => walk(item, false, found),
            _ => {},
        }
    }

    let mut found = Vec::new();
    schema
        .fields()
        .iter()
        .for_each(|field| walk(field, true, &mut found));
    found
}

#[cfg(test)]
mod tests {
    #[test]
    fn nested_layout_collisions_are_found_below_the_top_level_only() {
        use arrow_schema::{DataType, Field, Fields, Schema};
        use datafusion_bio_format_core::metadata::{VCF_FORMAT_KEYS_COLUMN, VCF_INFO_KEYS_COLUMN};

        let values = DataType::Struct(Fields::from(vec![
            Field::new("GT", DataType::Utf8, true),
            Field::new(VCF_FORMAT_KEYS_COLUMN, DataType::Utf8, true),
        ]));
        let sample = DataType::Struct(Fields::from(vec![
            Field::new("sample_id", DataType::Utf8, false),
            Field::new("values", values, true),
        ]));
        let schema = Schema::new(vec![
            Field::new("chrom", DataType::Utf8, false),
            // A top-level use is `with_record_layout()`'s to refuse, not ours.
            Field::new(VCF_INFO_KEYS_COLUMN, DataType::Utf8, true),
            Field::new(
                "genotypes",
                DataType::List(std::sync::Arc::new(Field::new("item", sample, true))),
                true,
            ),
        ]);
        assert_eq!(
            super::nested_record_layout_collisions(&schema),
            vec![VCF_FORMAT_KEYS_COLUMN.to_string()]
        );
    }

    use std::sync::Arc;

    use arrow::array::{Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use super::RecordBatch;
    use super::{fill_pgen_positions, get_input_format, partition_record_batches};
    use crate::option::InputFormat;

    #[test]
    fn pgen_positions_enforce_exact_iterator_length() {
        let mut out = [0; 2];
        fill_pgen_positions([10, 20].into_iter(), &mut out).unwrap();
        assert_eq!(out, [10, 20]);
        let short = fill_pgen_positions([10].into_iter(), &mut out).unwrap_err();
        assert!(short.to_string().contains("2 variants but 1 positions"));
        let long = fill_pgen_positions([10, 20, 30].into_iter(), &mut out).unwrap_err();
        assert!(long.to_string().contains("more than 2 positions"));
        fill_pgen_positions(std::iter::empty(), &mut []).unwrap();
        assert!(fill_pgen_positions(std::iter::once(10), &mut []).is_err());
    }

    #[test]
    fn pgen_positions_reject_int64_overflow() {
        let error = fill_pgen_positions(std::iter::once(u64::MAX), &mut [0]).unwrap_err();
        assert!(error.to_string().contains("does not fit int64"));
    }

    #[test]
    fn pgen_unset_caps_use_native_provider_defaults() {
        let options = crate::option::PgenReadOptions::default();
        let actual = super::native_pgen_options(&options).unwrap();
        let expected = super::NativePgenReadOptions::default();
        assert_eq!(actual.max_companion_bytes, expected.max_companion_bytes);
        assert_eq!(
            actual.max_decompressed_companion_bytes,
            expected.max_decompressed_companion_bytes
        );
        assert_eq!(actual.max_variants, expected.max_variants);
    }

    fn make_batch(start: i32, len: usize) -> RecordBatch {
        let contigs = StringArray::from_iter_values((0..len).map(|_| "chr1"));
        let starts = Int32Array::from_iter_values((0..len).map(|offset| start + offset as i32));
        let ends = Int32Array::from_iter_values((0..len).map(|offset| start + offset as i32 + 10));
        let schema = Arc::new(Schema::new(vec![
            Field::new("contig", DataType::Utf8, false),
            Field::new("start", DataType::Int32, false),
            Field::new("end", DataType::Int32, false),
        ]));

        RecordBatch::try_new(
            schema,
            vec![Arc::new(contigs), Arc::new(starts), Arc::new(ends)],
        )
        .unwrap()
    }

    fn partition_sizes(partitions: &[Vec<RecordBatch>]) -> Vec<usize> {
        partitions
            .iter()
            .map(|partition| partition.iter().map(RecordBatch::num_rows).sum())
            .collect()
    }

    #[test]
    fn eager_partitioning_splits_large_batches_to_fill_target_partitions() {
        let batches = vec![make_batch(0, 10), make_batch(10, 10)];

        let partitions = partition_record_batches(batches, 4);

        assert_eq!(partitions.len(), 4);
        assert_eq!(partition_sizes(&partitions), vec![5, 5, 5, 5]);
        assert_eq!(
            partitions
                .iter()
                .flatten()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![5, 5, 5, 5]
        );
    }

    #[test]
    fn eager_partitioning_balances_rows_when_total_rows_not_divisible() {
        let batches = vec![make_batch(0, 10), make_batch(10, 3)];

        let partitions = partition_record_batches(batches, 4);

        assert_eq!(partitions.len(), 4);
        assert_eq!(partition_sizes(&partitions), vec![4, 3, 3, 3]);
    }

    #[test]
    fn eager_partitioning_caps_partitions_at_total_rows() {
        let batches = vec![make_batch(0, 2)];

        let partitions = partition_record_batches(batches, 8);

        assert_eq!(partitions.len(), 2);
        assert_eq!(partition_sizes(&partitions), vec![1, 1]);
    }

    #[test]
    fn eager_partitioning_merges_batches_when_target_partitions_is_smaller() {
        let batches = vec![
            make_batch(0, 2),
            make_batch(2, 2),
            make_batch(4, 2),
            make_batch(6, 2),
        ];

        let partitions = partition_record_batches(batches, 2);

        assert_eq!(partitions.len(), 2);
        assert_eq!(partition_sizes(&partitions), vec![4, 4]);
    }

    #[test]
    fn eager_partitioning_uses_one_partition_when_target_is_zero() {
        let batches = vec![make_batch(0, 3), make_batch(3, 2)];

        let partitions = partition_record_batches(batches, 0);

        assert_eq!(partitions.len(), 1);
        assert_eq!(partition_sizes(&partitions), vec![5]);
    }

    #[test]
    fn bcf_paths_use_the_vcf_logical_input_format() {
        assert_eq!(get_input_format("cohort.bcf"), InputFormat::Vcf);
        assert_eq!(get_input_format("COHORT.BCF"), InputFormat::Vcf);
        assert_eq!(
            get_input_format("https://host/cohort.bcf?token=secret"),
            InputFormat::Vcf
        );
        assert_eq!(
            get_input_format("s3://bucket/cohort.BCF#download"),
            InputFormat::Vcf
        );
        assert_eq!(get_input_format("/data/cohort#1.bcf"), InputFormat::Vcf);
        assert_eq!(get_input_format("/data/cohort?1.BCF"), InputFormat::Vcf);
    }

    #[test]
    fn cooler_group_suffix_is_stripped_only_for_cooler_files() {
        assert_eq!(
            get_input_format("contacts.mcool::/resolutions/10000"),
            InputFormat::Cool
        );
        assert_eq!(
            get_input_format("s3://bucket/run::lane/variants.vcf"),
            InputFormat::Vcf
        );
        assert_eq!(
            get_input_format("s3://bucket/run::lane/alignments.cram"),
            InputFormat::Cram
        );
    }
}
